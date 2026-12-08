//! gRPC client for `cheaptable-control`. Writes that reach a follower are
//! retried once on the leader it names (`x-ct-leader-endpoint`), as
//! `cheaptable-ctl` does.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cheaptable_net::InternalTls;
use cheaptable_proto::v1 as pb;
use pb::admin_client::AdminClient;
use pb::cluster_admin_client::ClusterAdminClient;
use pb::tenant_admin_client::TenantAdminClient;
use tonic::transport::Channel;

pub struct Control {
    endpoint: String,
    tls: Option<Arc<InternalTls>>,
    channels: Mutex<HashMap<String, Channel>>,
}

/// The leader a follower pointed at, if `s` is a `NotLeader` redirect.
fn leader_of(s: &tonic::Status) -> Option<String> {
    s.metadata()
        .get("x-ct-leader-endpoint")?
        .to_str()
        .ok()
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
}

impl Control {
    /// `endpoint`: any controller, e.g. `http://control:7300`.
    pub fn new(endpoint: impl Into<String>, tls: Option<Arc<InternalTls>>) -> Self {
        Self {
            endpoint: endpoint.into(),
            tls,
            channels: Mutex::new(HashMap::new()),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn channel(&self, ep: &str) -> Result<Channel, tonic::Status> {
        let mut m = self.channels.lock().unwrap();
        if let Some(c) = m.get(ep) {
            return Ok(c.clone());
        }
        let c = cheaptable_net::endpoint(ep, self.tls.as_deref())
            .map_err(|e| tonic::Status::unavailable(format!("control endpoint {ep}: {e}")))?
            .connect_timeout(Duration::from_secs(3))
            // A drain waits up to its own timeout.
            .timeout(Duration::from_secs(150))
            .connect_lazy();
        m.insert(ep.to_owned(), c.clone());
        Ok(c)
    }

    /// Runs `f` against the configured controller, then once more against the
    /// leader if redirected.
    async fn call<C, F, Fut, T>(&self, mk: fn(Channel) -> C, f: F) -> Result<T, tonic::Status>
    where
        F: Fn(C) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        match f(mk(self.channel(&self.endpoint)?)).await {
            Ok(r) => Ok(r.into_inner()),
            Err(s) => match leader_of(&s) {
                Some(l) if l != self.endpoint => {
                    tracing::debug!(leader = %l, "following the control leader");
                    f(mk(self.channel(&l)?)).await.map(|r| r.into_inner())
                }
                _ => Err(s),
            },
        }
    }

    pub async fn admin<F, Fut, T>(&self, f: F) -> Result<T, tonic::Status>
    where
        F: Fn(AdminClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        self.call(AdminClient::new, f).await
    }

    pub async fn tenants<F, Fut, T>(&self, f: F) -> Result<T, tonic::Status>
    where
        F: Fn(TenantAdminClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        self.call(TenantAdminClient::new, f).await
    }

    pub async fn cluster<F, Fut, T>(&self, f: F) -> Result<T, tonic::Status>
    where
        F: Fn(ClusterAdminClient<Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        self.call(ClusterAdminClient::new, f).await
    }
}
