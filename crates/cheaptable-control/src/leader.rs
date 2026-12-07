//! Leader election through etcd's election API (spec §5.1), and the background
//! tasks of a running controller.
//!
//! Each controller campaigns on `control/leader` with a lease (`election_ttl`,
//! renewed every third of it). The winner's election key is the [`Fence`] every
//! controller write compares, so a deposed leader cannot write even before it
//! notices. A leader steps down when its lease cannot be renewed or its key
//! disappears, and campaigns again.

use std::sync::Arc;
use std::time::Duration;

use cheaptable_meta::{Fence, LeaderRecord, MetaStore, encode, now_ms};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::controller::Controller;

/// A running controller: election, reconciler and change watcher.
pub struct ControllerHandle {
    pub controller: Arc<Controller>,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl ControllerHandle {
    pub fn spawn(controller: Arc<Controller>) -> Self {
        let (stop, rx) = watch::channel(false);
        let tasks = vec![
            tokio::spawn(election_loop(Arc::clone(&controller), rx.clone())),
            tokio::spawn(reconcile_loop(Arc::clone(&controller), rx.clone())),
            tokio::spawn(change_watcher(Arc::clone(&controller), rx.clone())),
            tokio::spawn(crate::apg::apg_loop(Arc::clone(&controller), rx)),
        ];
        Self {
            controller,
            stop,
            tasks,
        }
    }

    /// Resigns leadership (if held) and stops every task.
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
    }
}

async fn election_loop(c: Arc<Controller>, mut stop: watch::Receiver<bool>) {
    while !*stop.borrow() {
        if let Err(e) = campaign(&c, &mut stop).await {
            tracing::warn!(error = %e, "election round failed");
            c.leadership().send_replace(None);
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                // The handle is gone (dropped without shutdown): stop.
                r = stop.changed() => if r.is_err() { return; },
            }
        }
    }
}

/// One election round: campaign, lead until the lease or key is lost, return.
async fn campaign(c: &Controller, stop: &mut watch::Receiver<bool>) -> anyhow::Result<()> {
    let meta = c.meta().clone();
    let cfg = c.config();
    let lease = meta.grant_lease(cfg.election_ttl).await?;
    let renew = (cfg.election_ttl / 3).max(Duration::from_millis(200));
    let keeper = {
        let meta = meta.clone();
        tokio::spawn(async move { meta.keep_alive(lease, renew).await })
    };
    let record = LeaderRecord {
        controller_id: cfg.controller_id.clone(),
        endpoint: cfg.endpoint.clone(),
        started_at_ms: now_ms(),
    };
    let name = meta.keys().leader_election();
    let mut client = meta.client();
    let result = async {
        let won: etcd_client::CampaignResponse = tokio::select! {
            r = client.campaign(name.as_str(), encode(&record), lease) => r?,
            _ = stop.changed() => return Ok(()),
        };
        let key = won
            .leader()
            .ok_or_else(|| anyhow::anyhow!("campaign returned no leader key"))?
            .clone();
        let fence = Fence {
            key: String::from_utf8_lossy(key.key()).into_owned(),
            create_revision: key.rev(),
        };
        tracing::info!(controller = %cfg.controller_id, key = %fence.key, "elected leader");
        c.leadership().send_replace(Some(fence.clone()));
        c.kick();
        c.kick_apg();
        let mut check = tokio::time::interval(renew);
        loop {
            tokio::select! {
                _ = stop.changed() => {
                    c.leadership().send_replace(None);
                    let _ = client
                        .resign(Some(etcd_client::ResignOptions::new().with_leader(key)))
                        .await;
                    tracing::info!("resigned leadership");
                    return Ok(());
                }
                _ = check.tick() => {
                    if c.leadership().borrow().is_none() {
                        anyhow::bail!("lost leadership (a fenced write failed)");
                    }
                    let held = meta.client().get(fence.key.as_str(), None).await?
                        .kvs().first().is_some_and(|kv| kv.create_revision() == fence.create_revision);
                    if !held {
                        anyhow::bail!("lost leadership: election key is gone");
                    }
                }
            }
        }
    };
    let out = tokio::select! {
        r = result => r,
        e = keeper => Err(anyhow::anyhow!("election lease lost: {}", e.map_or_else(|e| e.to_string(), |e| e.to_string()))),
    };
    c.leadership().send_replace(None);
    let _ = meta.revoke_lease(lease).await;
    out
}

async fn reconcile_loop(c: Arc<Controller>, mut stop: watch::Receiver<bool>) {
    let every = c.config().reconcile_interval;
    loop {
        tokio::select! {
            _ = c.kicked() => {}
            _ = tokio::time::sleep(every) => {}
            _ = stop.changed() => return,
        }
        if !c.is_leader() {
            continue;
        }
        match c.reconcile().await {
            Ok(()) => {}
            Err(crate::ControlError::NotLeader { .. }) => {}
            Err(crate::ControlError::Conflict) => c.kick(),
            Err(e) => tracing::warn!(error = %e, "reconcile failed"),
        }
    }
}

/// Kicks the reconciler on every change under the root (node registrations,
/// reports, drains...), so sagas advance as soon as nodes report.
async fn change_watcher(c: Arc<Controller>, mut stop: watch::Receiver<bool>) {
    let meta: MetaStore = c.meta().clone();
    let root = meta.keys().all();
    loop {
        let run = async {
            let rev = meta.snapshot(&meta.keys().nodes()).await?.revision;
            let mut w = meta.watch(&root, rev + 1).await?;
            loop {
                w.next().await?;
                if c.is_leader() {
                    c.kick();
                    c.kick_apg();
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), cheaptable_meta::MetaError>(())
        };
        tokio::select! {
            r = run => {
                if let Err(e) = r {
                    tracing::debug!(error = %e, "change watch restarting");
                }
            }
            _ = stop.changed() => return,
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = stop.changed() => return,
        }
    }
}
