//! Typed access to etcd: versioned reads, consistent snapshots, guarded
//! transactions, leases and watches.

use std::time::Duration;

use etcd_client::{
    Client, Compare, CompareOp, ConnectOptions, DeleteOptions, EventType, GetOptions, PutOptions,
    SortOrder, SortTarget, Txn, TxnOp, WatchOptions, WatchStream,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::keys::Keys;

/// etcd's default `--max-txn-ops` is 128; stay well below it.
pub const MAX_TXN_OPS: usize = 100;
const PAGE: i64 = 500;

#[derive(Debug, thiserror::Error)]
pub enum MetaError {
    #[error("etcd: {0}")]
    Etcd(#[from] etcd_client::Error),
    #[error("decoding {key}: {source}")]
    Decode {
        key: String,
        source: serde_json::Error,
    },
    #[error("etcd lease {0} expired")]
    LeaseExpired(i64),
    /// The watch fell behind etcd's compaction; take a new snapshot.
    #[error("watch revision {0} was compacted")]
    Compacted(i64),
    #[error("watch stream closed")]
    WatchClosed,
}

pub type Result<T> = std::result::Result<T, MetaError>;

/// A decoded value with the revisions a later compare-and-swap needs.
#[derive(Debug, Clone, PartialEq)]
pub struct Versioned<T> {
    pub key: String,
    pub value: T,
    pub create_revision: i64,
    pub mod_revision: i64,
    pub lease: i64,
}

/// Every raw key/value under a prefix at one revision.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub revision: i64,
    pub kvs: Vec<RawKv>,
}

#[derive(Debug, Clone)]
pub struct RawKv {
    pub key: String,
    pub value: Vec<u8>,
    pub create_revision: i64,
    pub mod_revision: i64,
    pub lease: i64,
}

impl RawKv {
    pub fn decode<T: DeserializeOwned>(&self) -> Result<Versioned<T>> {
        Ok(Versioned {
            key: self.key.clone(),
            value: decode(&self.key, &self.value)?,
            create_revision: self.create_revision,
            mod_revision: self.mod_revision,
            lease: self.lease,
        })
    }
}

fn raw(kv: &etcd_client::KeyValue) -> RawKv {
    RawKv {
        key: String::from_utf8_lossy(kv.key()).into_owned(),
        value: kv.value().to_vec(),
        create_revision: kv.create_revision(),
        mod_revision: kv.mod_revision(),
        lease: kv.lease(),
    }
}

pub fn decode<T: DeserializeOwned>(key: &str, value: &[u8]) -> Result<T> {
    serde_json::from_slice(value).map_err(|source| MetaError::Decode {
        key: key.to_owned(),
        source,
    })
}

/// Records are plain structs with string-keyed maps, so encoding cannot fail.
pub fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("metadata records always serialize")
}

/// The smallest key greater than every key starting with `prefix`.
fn prefix_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    while let Some(last) = end.pop() {
        if last < 0xff {
            end.push(last + 1);
            return end;
        }
    }
    vec![0]
}

/// Proof of leadership: every controller write compares the leader key's
/// create revision, so a deposed leader's writes fail instead of racing the new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fence {
    pub key: String,
    pub create_revision: i64,
}

impl Fence {
    fn compare(&self) -> Compare {
        Compare::create_revision(self.key.as_str(), CompareOp::Equal, self.create_revision)
    }
}

#[derive(Clone)]
pub struct MetaStore {
    client: Client,
    keys: Keys,
}

impl MetaStore {
    pub async fn connect(endpoints: &[String], root: &str) -> Result<Self> {
        let opts = ConnectOptions::new()
            .with_connect_timeout(Duration::from_secs(5))
            .with_timeout(Duration::from_secs(10))
            .with_keep_alive(Duration::from_secs(5), Duration::from_secs(3));
        let client = Client::connect(endpoints, Some(opts)).await?;
        Ok(Self {
            client,
            keys: Keys::new(root),
        })
    }

    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    /// The raw client, for the election API.
    pub fn client(&self) -> Client {
        self.client.clone()
    }

    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<Versioned<T>>> {
        let resp = self.client.clone().get(key, None).await?;
        resp.kvs().first().map(|kv| raw(kv).decode()).transpose()
    }

    /// Every key under `prefix` at one revision, paging through large ranges.
    pub async fn snapshot(&self, prefix: &str) -> Result<Snapshot> {
        let end = prefix_end(prefix);
        let mut client = self.client.clone();
        let mut out = Snapshot::default();
        let mut from = prefix.as_bytes().to_vec();
        loop {
            let mut opts = GetOptions::new()
                .with_range(end.clone())
                .with_limit(PAGE)
                .with_sort(SortTarget::Key, SortOrder::Ascend);
            if out.revision != 0 {
                opts = opts.with_revision(out.revision);
            }
            let resp = client.get(from.clone(), Some(opts)).await?;
            if out.revision == 0 {
                out.revision = resp.header().map_or(0, |h| h.revision());
            }
            out.kvs.extend(resp.kvs().iter().map(raw));
            if !resp.more() {
                return Ok(out);
            }
            let Some(last) = resp.kvs().last() else {
                return Ok(out);
            };
            from = last.key().to_vec();
            from.push(0);
        }
    }

    /// Decodes every value under `prefix`.
    pub async fn list<T: DeserializeOwned>(&self, prefix: &str) -> Result<Vec<Versioned<T>>> {
        self.snapshot(prefix)
            .await?
            .kvs
            .iter()
            .map(RawKv::decode)
            .collect()
    }

    /// Up to `limit` values under `prefix` with keys greater than `prefix + after`.
    /// Returns whether more follow.
    pub async fn list_page<T: DeserializeOwned>(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Versioned<T>>, bool)> {
        let start = match after {
            Some(a) => format!("{prefix}{a}\0"),
            None => prefix.to_owned(),
        };
        let opts = GetOptions::new()
            .with_range(prefix_end(prefix))
            .with_limit(limit as i64)
            .with_sort(SortTarget::Key, SortOrder::Ascend);
        let resp = self.client.clone().get(start, Some(opts)).await?;
        let items = resp
            .kvs()
            .iter()
            .map(|kv| raw(kv).decode())
            .collect::<Result<_>>()?;
        Ok((items, resp.more()))
    }

    /// Unconditional put, optionally under a lease. Returns the new revision.
    pub async fn put<T: Serialize>(&self, key: &str, value: &T, lease: Option<i64>) -> Result<i64> {
        let opts = lease.map(|l| PutOptions::new().with_lease(l));
        let resp = self.client.clone().put(key, encode(value), opts).await?;
        Ok(resp.header().map_or(0, |h| h.revision()))
    }

    /// Unconditional delete; whether the key existed.
    pub async fn delete(&self, key: &str) -> Result<bool> {
        let resp = self.client.clone().delete(key, None).await?;
        Ok(resp.deleted() > 0)
    }

    pub fn txn(&self) -> TxnBuilder {
        TxnBuilder {
            client: self.client.clone(),
            compares: vec![],
            ops: vec![],
        }
    }

    pub async fn grant_lease(&self, ttl: Duration) -> Result<i64> {
        let resp = self
            .client
            .clone()
            .lease_grant(ttl.as_secs().max(1) as i64, None)
            .await?;
        Ok(resp.id())
    }

    pub async fn revoke_lease(&self, id: i64) -> Result<()> {
        self.client.clone().lease_revoke(id).await?;
        Ok(())
    }

    /// Keeps `lease` alive until it expires or etcd is unreachable for too long;
    /// returns why it stopped. Renews every `every`.
    pub async fn keep_alive(&self, lease: i64, every: Duration) -> MetaError {
        let (mut keeper, mut stream) = match self.client.clone().lease_keep_alive(lease).await {
            Ok(k) => k,
            Err(e) => return e.into(),
        };
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = keeper.keep_alive().await {
                return e.into();
            }
            match tokio::time::timeout(every * 3, stream.message()).await {
                Ok(Ok(Some(r))) if r.ttl() > 0 => {}
                Ok(Ok(Some(_))) => return MetaError::LeaseExpired(lease),
                Ok(Ok(None)) => return MetaError::WatchClosed,
                Ok(Err(e)) => return e.into(),
                Err(_) => return MetaError::LeaseExpired(lease),
            }
        }
    }

    /// Watches every key under `prefix` from `start_revision` on.
    pub async fn watch(&self, prefix: &str, start_revision: i64) -> Result<Watch> {
        let opts = WatchOptions::new()
            .with_range(prefix_end(prefix))
            .with_start_revision(start_revision)
            .with_prev_key();
        let stream = self.client.clone().watch(prefix, Some(opts)).await?;
        Ok(Watch { stream })
    }
}

#[derive(Debug, Clone)]
pub enum WatchEvent {
    Put(RawKv),
    /// `prev` is the value before the delete, when etcd still had it.
    Delete {
        key: String,
        prev: Option<RawKv>,
    },
}

impl WatchEvent {
    pub fn key(&self) -> &str {
        match self {
            WatchEvent::Put(kv) => &kv.key,
            WatchEvent::Delete { key, .. } => key,
        }
    }
}

pub struct Watch {
    stream: WatchStream,
}

impl Watch {
    /// The next batch of events (one etcd revision each, in order).
    pub async fn next(&mut self) -> Result<Vec<WatchEvent>> {
        loop {
            let Some(resp) = self.stream.message().await? else {
                return Err(MetaError::WatchClosed);
            };
            if resp.compact_revision() > 0 {
                return Err(MetaError::Compacted(resp.compact_revision()));
            }
            if resp.canceled() {
                return Err(MetaError::WatchClosed);
            }
            if resp.events().is_empty() {
                continue;
            }
            return Ok(resp
                .events()
                .iter()
                .filter_map(|ev| {
                    let kv = ev.kv()?;
                    Some(match ev.event_type() {
                        EventType::Put => WatchEvent::Put(raw(kv)),
                        EventType::Delete => WatchEvent::Delete {
                            key: String::from_utf8_lossy(kv.key()).into_owned(),
                            prev: ev.prev_kv().map(raw),
                        },
                    })
                })
                .collect());
        }
    }
}

/// One etcd transaction: every compare must hold for the ops to apply.
pub struct TxnBuilder {
    client: Client,
    compares: Vec<Compare>,
    ops: Vec<TxnOp>,
}

impl TxnBuilder {
    pub fn fence(mut self, fence: &Fence) -> Self {
        self.compares.push(fence.compare());
        self
    }

    pub fn when_absent(mut self, key: &str) -> Self {
        self.compares
            .push(Compare::create_revision(key, CompareOp::Equal, 0));
        self
    }

    /// The key is unchanged since it was read at `mod_revision`.
    pub fn when_unchanged(mut self, key: &str, mod_revision: i64) -> Self {
        self.compares
            .push(Compare::mod_revision(key, CompareOp::Equal, mod_revision));
        self
    }

    pub fn put<T: Serialize>(mut self, key: &str, value: &T) -> Self {
        self.ops.push(TxnOp::put(key, encode(value), None));
        self
    }

    /// Puts an already-encoded value (see [`encode`]).
    pub fn put_bytes(mut self, key: &str, value: Vec<u8>) -> Self {
        self.ops.push(TxnOp::put(key, value, None));
        self
    }

    pub fn put_leased<T: Serialize>(mut self, key: &str, value: &T, lease: i64) -> Self {
        self.ops.push(TxnOp::put(
            key,
            encode(value),
            Some(PutOptions::new().with_lease(lease)),
        ));
        self
    }

    pub fn delete(mut self, key: &str) -> Self {
        self.ops.push(TxnOp::delete(key, None));
        self
    }

    /// Deletes every key under `prefix`, atomically with the rest of the txn.
    pub fn delete_prefix(mut self, prefix: &str) -> Self {
        self.ops.push(TxnOp::delete(
            prefix,
            Some(DeleteOptions::new().with_range(prefix_end(prefix))),
        ));
        self
    }

    pub fn op_count(&self) -> usize {
        self.ops.len() + self.compares.len()
    }

    /// Applies the txn. `Ok(false)`: a compare failed and nothing changed.
    pub async fn commit(self) -> Result<bool> {
        Ok(self.commit_rev().await?.is_some())
    }

    /// Like [`Self::commit`], returning the revision the txn created (the new
    /// `mod_revision` of every key it put) on success.
    pub async fn commit_rev(mut self) -> Result<Option<i64>> {
        let txn = Txn::new().when(self.compares).and_then(self.ops);
        let resp = self.client.txn(txn).await?;
        Ok(resp
            .succeeded()
            .then(|| resp.header().map_or(0, |h| h.revision())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_ends() {
        assert_eq!(prefix_end("/a/"), b"/a0".to_vec());
        assert_eq!(prefix_end("a\u{7f}"), vec![b'a', 0x80]);
        assert_eq!(prefix_end(""), vec![0]);
    }
}
