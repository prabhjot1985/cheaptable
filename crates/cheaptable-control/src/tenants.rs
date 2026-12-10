//! Tenants and API keys (spec §5.2.B, §8.1): operator-only records the
//! controller publishes to the proxy (see [`crate::apg`]).
//!
//! An API key is `ct_live_<key_id>_<secret>`: 16 hex digits of id, 64 of
//! secret (244 random bits). Only its SHA-256 is stored, at
//! `apikeys/<tenant_id>/<key_id>`; the key itself is returned once.

use cheaptable_meta::{
    ApiKeyRecord, ApiRole, JwtConfig, Quotas, TableRecord, TenantRecord, TenantStatus, TenantTier,
    now_ms,
};
use cheaptable_proto::v1 as pb;
use sha2::{Digest, Sha256};

use crate::apg::valid_tenant_id;
use crate::controller::{Controller, Unit};
use crate::error::{ControlError, Result};

const MAX_DESCRIPTION: usize = 256;

fn tier(t: pb::TenantTier) -> TenantTier {
    match t {
        pb::TenantTier::Dedicated => TenantTier::Dedicated,
        pb::TenantTier::Shared | pb::TenantTier::Unspecified => TenantTier::Shared,
    }
}

fn quotas(q: Option<&pb::TenantQuotas>) -> Quotas {
    q.map(|q| Quotas {
        max_tables: q.max_tables,
        max_shards: q.max_shards,
        max_wcu: q.max_wcu,
        max_rcu: q.max_rcu,
        max_bytes_per_sec: q.max_bytes_per_sec,
        max_concurrent_inflight: q.max_concurrent_inflight,
        max_memtable_bytes: q.max_memtable_bytes,
        max_cache_bytes: q.max_cache_bytes,
    })
    .unwrap_or_default()
}

fn jwt(j: &pb::JwtConfig) -> Result<JwtConfig> {
    if j.issuer.is_empty() {
        return Err(ControlError::Invalid("jwt.issuer is required".into()));
    }
    if !(j.jwks_url.starts_with("https://") || j.jwks_url.starts_with("http://")) {
        return Err(ControlError::Invalid(
            "jwt.jwks_url must be an http(s) URL".into(),
        ));
    }
    Ok(JwtConfig {
        issuer: j.issuer.clone(),
        jwks_url: j.jwks_url.clone(),
        audiences: j.audiences.clone(),
        role_claim: if j.role_claim.is_empty() {
            "ct_role".into()
        } else {
            j.role_claim.clone()
        },
    })
}

fn check_tenant_id(id: &str) -> Result<()> {
    if !valid_tenant_id(id) {
        return Err(ControlError::Invalid(format!(
            "tenant id {id:?} must be a DNS label: lower-case letters, digits and '-', 1-63 characters"
        )));
    }
    Ok(())
}

pub fn quotas_pb(q: &Quotas) -> pb::TenantQuotas {
    pb::TenantQuotas {
        max_tables: q.max_tables,
        max_shards: q.max_shards,
        max_wcu: q.max_wcu,
        max_rcu: q.max_rcu,
        max_bytes_per_sec: q.max_bytes_per_sec,
        max_concurrent_inflight: q.max_concurrent_inflight,
        max_memtable_bytes: q.max_memtable_bytes,
        max_cache_bytes: q.max_cache_bytes,
    }
}

/// The tenant's quotas, each one falling back to the default.
fn effective(q: &Quotas, d: &Quotas) -> Quotas {
    Quotas {
        max_tables: q.max_tables.or(d.max_tables),
        max_shards: q.max_shards.or(d.max_shards),
        max_wcu: q.max_wcu.or(d.max_wcu),
        max_rcu: q.max_rcu.or(d.max_rcu),
        max_bytes_per_sec: q.max_bytes_per_sec.or(d.max_bytes_per_sec),
        max_concurrent_inflight: q.max_concurrent_inflight.or(d.max_concurrent_inflight),
        max_memtable_bytes: q.max_memtable_bytes.or(d.max_memtable_bytes),
        max_cache_bytes: q.max_cache_bytes.or(d.max_cache_bytes),
    }
}

pub fn tenant_pb(t: &TenantRecord, endpoint_host: String) -> pb::Tenant {
    pb::Tenant {
        tenant_id: t.tenant_id.clone(),
        tier: match t.tier {
            TenantTier::Shared => pb::TenantTier::Shared,
            TenantTier::Dedicated => pb::TenantTier::Dedicated,
        } as i32,
        status: match t.status {
            TenantStatus::Active => pb::TenantStatus::Active,
            TenantStatus::Suspended => pb::TenantStatus::Suspended,
        } as i32,
        quotas: Some(quotas_pb(&t.quotas)),
        kms_key_arn: t.kms_key_arn.clone().unwrap_or_default(),
        jwt: t.jwt.as_ref().map(|j| pb::JwtConfig {
            issuer: j.issuer.clone(),
            jwks_url: j.jwks_url.clone(),
            audiences: j.audiences.clone(),
            role_claim: j.role_claim.clone(),
        }),
        created_at_ms: t.created_at_ms,
        updated_at_ms: t.updated_at_ms,
        endpoint_host,
    }
}

pub fn role_pb(r: ApiRole) -> pb::ApiKeyRole {
    match r {
        ApiRole::ReadOnly => pb::ApiKeyRole::ReadOnly,
        ApiRole::ReadWrite => pb::ApiKeyRole::ReadWrite,
        ApiRole::TenantAdmin => pb::ApiKeyRole::TenantAdmin,
    }
}

pub fn api_key_pb(k: &ApiKeyRecord) -> pb::ApiKey {
    pb::ApiKey {
        tenant_id: k.tenant_id.clone(),
        key_id: k.key_id.clone(),
        role: role_pb(k.role) as i32,
        description: k.description.clone(),
        created_at_ms: k.created_at_ms,
        expires_at_ms: k.expires_at_ms.unwrap_or(0),
    }
}

/// Lower-case hex SHA-256.
pub fn sha256_hex(s: &str) -> String {
    Sha256::digest(s.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A new key: (key id, the whole key).
fn new_key() -> (String, String) {
    let id = uuid::Uuid::new_v4().simple().to_string()[..16].to_owned();
    let secret = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let key = format!("ct_live_{id}_{secret}");
    (id, key)
}

impl Controller {
    /// The host tenants' APIs are served on, when the proxy is configured.
    pub fn tenant_host(&self, tenant_id: &str) -> String {
        self.config()
            .apg
            .as_ref()
            .map(|a| a.tenant_host(tenant_id))
            .unwrap_or_default()
    }

    pub async fn create_tenant(&self, r: &pb::CreateTenantRequest) -> Result<TenantRecord> {
        check_tenant_id(&r.tenant_id)?;
        let now = now_ms();
        let t = TenantRecord {
            tenant_id: r.tenant_id.clone(),
            tier: tier(r.tier()),
            status: TenantStatus::Active,
            quotas: quotas(r.quotas.as_ref()),
            kms_key_arn: (!r.kms_key_arn.is_empty()).then(|| r.kms_key_arn.clone()),
            jwt: r.jwt.as_ref().map(jwt).transpose()?,
            created_at_ms: now,
            updated_at_ms: now,
        };
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let key = self.meta().keys().tenant(&t.tenant_id);
        if self.meta().get::<TenantRecord>(&key).await?.is_some() {
            return Err(ControlError::TenantAlreadyExists(t.tenant_id));
        }
        self.commit(&fence, vec![Unit::default().absent(&key).put(&key, &t)])
            .await
            .map_err(|e| match e {
                ControlError::Conflict => ControlError::TenantAlreadyExists(t.tenant_id.clone()),
                e => e,
            })?;
        tracing::info!(tenant = %t.tenant_id, tier = ?t.tier, "tenant created");
        self.kick_apg();
        Ok(t)
    }

    pub async fn get_tenant(&self, tenant_id: &str) -> Result<TenantRecord> {
        self.meta()
            .get::<TenantRecord>(&self.meta().keys().tenant(tenant_id))
            .await?
            .map(|v| v.value)
            .ok_or_else(|| ControlError::TenantNotFound(tenant_id.to_owned()))
    }

    /// Tenants after `cursor` (a tenant id), in id order.
    pub async fn list_tenants(
        &self,
        cursor: &str,
        limit: u32,
    ) -> Result<(Vec<TenantRecord>, Option<String>)> {
        let limit = match limit {
            0 => 100,
            n => n.min(1000),
        } as usize;
        let after = (!cursor.is_empty()).then_some(cursor);
        let (items, more) = self
            .meta()
            .list_page::<TenantRecord>(&self.meta().keys().tenants(), after, limit)
            .await?;
        let tenants: Vec<TenantRecord> = items.into_iter().map(|v| v.value).collect();
        let next = more
            .then(|| tenants.last().map(|t| t.tenant_id.clone()))
            .flatten();
        Ok((tenants, next))
    }

    pub async fn update_tenant(&self, r: &pb::UpdateTenantRequest) -> Result<TenantRecord> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let key = self.meta().keys().tenant(&r.tenant_id);
        let v = self
            .meta()
            .get::<TenantRecord>(&key)
            .await?
            .ok_or_else(|| ControlError::TenantNotFound(r.tenant_id.clone()))?;
        let mut t = v.value.clone();
        if let Some(x) = r.tier {
            let x = pb::TenantTier::try_from(x)
                .map_err(|_| ControlError::Invalid(format!("unknown tier {x}")))?;
            // Placement follows the tier for new shards and moves.
            t.tier = tier(x);
        }
        if let Some(x) = r.status {
            t.status = match pb::TenantStatus::try_from(x) {
                Ok(pb::TenantStatus::Suspended) => TenantStatus::Suspended,
                Ok(pb::TenantStatus::Active | pb::TenantStatus::Unspecified) => {
                    TenantStatus::Active
                }
                Err(_) => return Err(ControlError::Invalid(format!("unknown status {x}"))),
            };
        }
        if let Some(q) = &r.quotas {
            t.quotas = quotas(Some(q));
        }
        if let Some(k) = &r.kms_key_arn {
            t.kms_key_arn = (!k.is_empty()).then(|| k.clone());
        }
        if r.clear_jwt {
            t.jwt = None;
        }
        if let Some(j) = &r.jwt {
            t.jwt = Some(jwt(j)?);
        }
        if t == v.value {
            return Ok(t);
        }
        t.updated_at_ms = now_ms();
        self.commit(&fence, vec![Unit::default().unchanged(&v).put(&key, &t)])
            .await?;
        tracing::info!(tenant = %t.tenant_id, "tenant updated");
        self.kick_apg();
        Ok(t)
    }

    pub async fn delete_tenant(&self, tenant_id: &str) -> Result<()> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let keys = self.meta().keys();
        let key = keys.tenant(tenant_id);
        let v = self
            .meta()
            .get::<TenantRecord>(&key)
            .await?
            .ok_or_else(|| ControlError::TenantNotFound(tenant_id.to_owned()))?;
        let tables = self
            .meta()
            .list::<TableRecord>(&keys.tenant_tables(tenant_id))
            .await?;
        if !tables.is_empty() {
            return Err(ControlError::TenantNotEmpty(format!(
                "tenant {tenant_id} still has {} table(s); delete them first",
                tables.len()
            )));
        }
        self.commit(
            &fence,
            vec![
                Unit::default()
                    .unchanged(&v)
                    .delete(&key)
                    .delete_prefix(&keys.tenant_api_keys(tenant_id)),
            ],
        )
        .await?;
        tracing::info!(tenant = %tenant_id, "tenant deleted");
        self.kick_apg();
        Ok(())
    }

    /// A new API key for the tenant: its record and the key itself.
    pub async fn create_api_key(
        &self,
        r: &pb::CreateApiKeyRequest,
    ) -> Result<(ApiKeyRecord, String)> {
        let role = match r.role() {
            pb::ApiKeyRole::ReadOnly => ApiRole::ReadOnly,
            pb::ApiKeyRole::ReadWrite => ApiRole::ReadWrite,
            pb::ApiKeyRole::TenantAdmin => ApiRole::TenantAdmin,
            pb::ApiKeyRole::Unspecified => {
                return Err(ControlError::Invalid(
                    "role is required: READ_ONLY, READ_WRITE or TENANT_ADMIN".into(),
                ));
            }
        };
        if r.description.len() > MAX_DESCRIPTION {
            return Err(ControlError::Invalid(format!(
                "description is at most {MAX_DESCRIPTION} bytes"
            )));
        }
        let now = now_ms();
        if r.expires_at_ms != 0 && r.expires_at_ms <= now {
            return Err(ControlError::Invalid("expires_at_ms is in the past".into()));
        }
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let keys = self.meta().keys();
        let tenant = self
            .meta()
            .get::<TenantRecord>(&keys.tenant(&r.tenant_id))
            .await?
            .ok_or_else(|| ControlError::TenantNotFound(r.tenant_id.clone()))?;
        let (key_id, key) = new_key();
        let rec = ApiKeyRecord {
            tenant_id: r.tenant_id.clone(),
            key_id: key_id.clone(),
            role,
            description: r.description.clone(),
            key_sha256: sha256_hex(&key),
            created_at_ms: now,
            expires_at_ms: (r.expires_at_ms != 0).then_some(r.expires_at_ms),
        };
        let k = keys.api_key(&r.tenant_id, &key_id);
        // The tenant must still exist: a concurrent delete wins.
        self.commit(
            &fence,
            vec![Unit::default().unchanged(&tenant).absent(&k).put(&k, &rec)],
        )
        .await?;
        tracing::info!(tenant = %r.tenant_id, %key_id, ?role, "API key created");
        self.kick_apg();
        Ok((rec, key))
    }

    pub async fn revoke_api_key(&self, tenant_id: &str, key_id: &str) -> Result<()> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let k = self.meta().keys().api_key(tenant_id, key_id);
        let v = self
            .meta()
            .get::<ApiKeyRecord>(&k)
            .await?
            .ok_or_else(|| ControlError::ApiKeyNotFound(key_id.to_owned()))?;
        self.commit(&fence, vec![Unit::default().unchanged(&v).delete(&k)])
            .await?;
        tracing::info!(tenant = %tenant_id, %key_id, "API key revoked");
        self.kick_apg();
        Ok(())
    }

    /// `GetTenantUsage`: tables, shards and (with an object store) the bytes
    /// of live SSTs in each shard's manifest.
    pub async fn tenant_usage(&self, tenant_id: &str) -> Result<pb::TenantUsage> {
        let keys = self.meta().keys();
        let record = self
            .meta()
            .get::<TenantRecord>(&keys.tenant(tenant_id))
            .await?
            .map(|v| v.value);
        let tables: Vec<TableRecord> = self
            .meta()
            .list::<TableRecord>(&keys.tenant_tables(tenant_id))
            .await?
            .into_iter()
            .map(|v| v.value)
            .collect();
        if record.is_none() && tables.is_empty() {
            return Err(ControlError::TenantNotFound(tenant_id.to_owned()));
        }
        let quotas = effective(
            &record.map(|t| t.quotas).unwrap_or_default(),
            &self.config().default_quotas,
        );
        let store = self.config().object_store.clone();
        let mut out = pb::TenantUsage {
            tenant_id: tenant_id.to_owned(),
            quotas: Some(quotas_pb(&quotas)),
            tables: tables.len() as u32,
            shards: tables.iter().map(|t| t.shard_count).sum(),
            stored_bytes: store.as_ref().map(|_| 0),
            api_keys: self.list_api_keys(tenant_id).await?.len() as u32,
            ..Default::default()
        };
        for t in &tables {
            let mut u = pb::TableUsage {
                table_name: t.table_name.clone(),
                table_id: t.table_id.clone(),
                status: format!("{:?}", t.status).to_uppercase(),
                shard_count: t.shard_count,
                ..Default::default()
            };
            if let Some(store) = &store {
                let reads = (0..t.shard_count).map(|s| {
                    let prefix = cheaptable_storage::shard_prefix(tenant_id, &t.table_id, s);
                    let store = std::sync::Arc::clone(store);
                    async move { cheaptable_storage::shard_storage(store, &prefix).await }
                });
                let mut bytes = Some(0u64);
                for r in futures::future::join_all(reads).await {
                    match r {
                        Ok(Some(s)) => {
                            bytes = bytes.map(|b| b + s.sst_bytes);
                            u.l0_ssts += s.l0_ssts;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            tracing::warn!(tenant = %tenant_id, table = %t.table_name,
                                error = %e, "cannot read a shard manifest");
                            bytes = None;
                        }
                    }
                }
                u.stored_bytes = bytes;
                out.stored_bytes = out.stored_bytes.zip(bytes).map(|(a, b)| a + b);
            }
            out.table_usage.push(u);
        }
        Ok(out)
    }

    pub async fn list_api_keys(&self, tenant_id: &str) -> Result<Vec<ApiKeyRecord>> {
        Ok(self
            .meta()
            .list::<ApiKeyRecord>(&self.meta().keys().tenant_api_keys(tenant_id))
            .await?
            .into_iter()
            .map(|v| v.value)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_well_formed_and_hashed() {
        let (id, key) = new_key();
        assert_eq!(id.len(), 16);
        assert!(key.starts_with(&format!("ct_live_{id}_")));
        assert_eq!(key.len(), "ct_live_".len() + 16 + 1 + 64);
        assert_ne!(new_key().1, key);
        assert_eq!(
            sha256_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn validation() {
        assert!(check_tenant_id("acme-1").is_ok());
        assert!(check_tenant_id("Acme").is_err());
        let ok = pb::JwtConfig {
            issuer: "https://idp".into(),
            jwks_url: "https://idp/jwks".into(),
            ..Default::default()
        };
        assert_eq!(jwt(&ok).unwrap().role_claim, "ct_role");
        assert!(
            jwt(&pb::JwtConfig {
                jwks_url: "ftp://x".into(),
                ..ok.clone()
            })
            .is_err()
        );
        assert!(
            jwt(&pb::JwtConfig {
                issuer: String::new(),
                ..ok
            })
            .is_err()
        );
    }
}
