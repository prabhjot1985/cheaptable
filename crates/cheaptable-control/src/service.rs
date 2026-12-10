//! `Admin`, `TenantAdmin` and `ClusterAdmin` gRPC services (spec §5.2.A,
//! §5.2.B, §5.2.D), plus the REST table API ([`crate::rest`]).
//!
//! Writes go to the leader; a follower answers `UNAVAILABLE` / `NotLeader` with
//! the leader's endpoint in `x-ct-leader-endpoint`. Reads are served by any
//! controller straight from etcd.
//!
//! Through the proxy, `Admin` calls carry the tenant in `x-ct-tenant` (set
//! by the proxy for the workspace the request came in on); it wins over the
//! tenant in the request body. `TenantAdmin` and `ClusterAdmin` are not
//! routed through the proxy.

use std::sync::Arc;
use std::time::Duration;

use cheaptable_proto::v1 as pb;
use pb::admin_server::{Admin, AdminServer};
use pb::cluster_admin_server::{ClusterAdmin, ClusterAdminServer};
use pb::tenant_admin_server::{TenantAdmin, TenantAdminServer};
use tonic::{Request, Response, Status};

use crate::audit::Actor;
use crate::controller::Controller;
use crate::error::ControlError;
use crate::spec;
use crate::tenants::{api_key_pb, tenant_pb};

/// The tenant the proxy authenticated the request for, if it came through it.
pub fn proxy_tenant(md: &tonic::metadata::MetadataMap) -> Option<String> {
    md.get(crate::apg::TENANT_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
}

/// Sets the request's tenant to the proxy's, when there is one.
fn bind_tenant(md: &tonic::metadata::MetadataMap, t: &mut Option<pb::TenantContext>) {
    if let Some(id) = proxy_tenant(md) {
        t.get_or_insert_with(Default::default).tenant_id = id;
    }
}

/// `tenant/<t>/table/<name>` for audit events.
pub(crate) fn table_resource(t: &Option<pb::TenantContext>, name: &str) -> String {
    let tenant = t.as_ref().map_or("", |t| t.tenant_id.as_str());
    format!("tenant/{tenant}/table/{name}")
}

const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct ControlService {
    c: Arc<Controller>,
}

impl ControlService {
    pub fn new(c: Arc<Controller>) -> Self {
        Self { c }
    }

    pub fn admin_server(&self) -> AdminServer<Self> {
        AdminServer::new(self.clone())
    }

    pub fn cluster_server(&self) -> ClusterAdminServer<Self> {
        ClusterAdminServer::new(self.clone())
    }

    pub fn tenant_server(&self) -> TenantAdminServer<Self> {
        TenantAdminServer::new(self.clone())
    }

    pub fn controller(&self) -> &Arc<Controller> {
        &self.c
    }

    pub async fn status(&self, e: ControlError) -> Status {
        match e {
            ControlError::NotLeader {
                leader_endpoint: None,
            } => ControlError::NotLeader {
                leader_endpoint: self.c.leader_endpoint().await,
            }
            .to_status(),
            e => e.to_status(),
        }
    }

    async fn or_status<T>(&self, r: crate::Result<T>) -> Result<T, Status> {
        match r {
            Ok(v) => Ok(v),
            Err(e) => Err(self.status(e).await),
        }
    }
}

#[tonic::async_trait]
impl Admin for ControlService {
    async fn create_table(
        &self,
        req: Request<pb::CreateTableRequest>,
    ) -> Result<Response<pb::TableMetadata>, Status> {
        let md = req.metadata().clone();
        let mut r = req.into_inner();
        bind_tenant(&md, &mut r.tenant);
        let res = self.c.create_table(&r).await;
        Actor::from_metadata(&md).record(
            "CreateTable",
            &table_resource(&r.tenant, &r.table_name),
            &res,
        );
        Ok(Response::new(spec::table_pb(&self.or_status(res).await?)))
    }

    async fn get_table(
        &self,
        req: Request<pb::GetTableRequest>,
    ) -> Result<Response<pb::TableMetadata>, Status> {
        let md = req.metadata().clone();
        let mut r = req.into_inner();
        bind_tenant(&md, &mut r.tenant);
        let res = async {
            let tenant = spec::tenant_id(r.tenant.as_ref())?;
            self.c.get_table(&tenant, &r.table_name).await
        }
        .await;
        Ok(Response::new(spec::table_pb(
            &self.or_status(res).await?.value,
        )))
    }

    async fn list_tables(
        &self,
        req: Request<pb::ListTablesRequest>,
    ) -> Result<Response<pb::ListTablesResponse>, Status> {
        let md = req.metadata().clone();
        let mut r = req.into_inner();
        bind_tenant(&md, &mut r.tenant);
        let res = async {
            let tenant = spec::tenant_id(r.tenant.as_ref())?;
            self.c
                .list_tables(&tenant, &r.prefix, &r.cursor, r.limit)
                .await
        }
        .await;
        let (tables, next) = self.or_status(res).await?;
        Ok(Response::new(pb::ListTablesResponse {
            tables: tables.iter().map(spec::table_pb).collect(),
            next_cursor: next.unwrap_or_default(),
        }))
    }

    async fn update_table(
        &self,
        req: Request<pb::UpdateTableRequest>,
    ) -> Result<Response<pb::TableMetadata>, Status> {
        let md = req.metadata().clone();
        let mut r = req.into_inner();
        bind_tenant(&md, &mut r.tenant);
        let res = self.c.update_table(&r).await;
        Actor::from_metadata(&md).record(
            "UpdateTable",
            &table_resource(&r.tenant, &r.table_name),
            &res,
        );
        Ok(Response::new(spec::table_pb(&self.or_status(res).await?)))
    }

    async fn delete_table(
        &self,
        req: Request<pb::DeleteTableRequest>,
    ) -> Result<Response<pb::DeleteTableResponse>, Status> {
        let md = req.metadata().clone();
        let mut r = req.into_inner();
        bind_tenant(&md, &mut r.tenant);
        let res = async {
            let tenant = spec::tenant_id(r.tenant.as_ref())?;
            self.c
                .delete_table(&tenant, &r.table_name, r.if_exists)
                .await
        }
        .await;
        Actor::from_metadata(&md).record(
            "DeleteTable",
            &table_resource(&r.tenant, &r.table_name),
            &res,
        );
        self.or_status(res).await?;
        Ok(Response::new(pb::DeleteTableResponse {}))
    }
}

#[tonic::async_trait]
impl TenantAdmin for ControlService {
    async fn create_tenant(
        &self,
        req: Request<pb::CreateTenantRequest>,
    ) -> Result<Response<pb::Tenant>, Status> {
        let res = self.c.create_tenant(req.get_ref()).await;
        Actor::from_metadata(req.metadata()).record(
            "CreateTenant",
            &format!("tenant/{}", req.get_ref().tenant_id),
            &res,
        );
        let t = self.or_status(res).await?;
        Ok(Response::new(tenant_pb(
            &t,
            self.c.tenant_host(&t.tenant_id),
        )))
    }

    async fn get_tenant(
        &self,
        req: Request<pb::GetTenantRequest>,
    ) -> Result<Response<pb::Tenant>, Status> {
        let r = self.c.get_tenant(&req.get_ref().tenant_id).await;
        let t = self.or_status(r).await?;
        Ok(Response::new(tenant_pb(
            &t,
            self.c.tenant_host(&t.tenant_id),
        )))
    }

    async fn list_tenants(
        &self,
        req: Request<pb::ListTenantsRequest>,
    ) -> Result<Response<pb::ListTenantsResponse>, Status> {
        let r = req.into_inner();
        let res = self.c.list_tenants(&r.cursor, r.limit).await;
        let (tenants, next) = self.or_status(res).await?;
        Ok(Response::new(pb::ListTenantsResponse {
            tenants: tenants
                .iter()
                .map(|t| tenant_pb(t, self.c.tenant_host(&t.tenant_id)))
                .collect(),
            next_cursor: next.unwrap_or_default(),
        }))
    }

    async fn update_tenant(
        &self,
        req: Request<pb::UpdateTenantRequest>,
    ) -> Result<Response<pb::Tenant>, Status> {
        let res = self.c.update_tenant(req.get_ref()).await;
        Actor::from_metadata(req.metadata()).record(
            "UpdateTenant",
            &format!("tenant/{}", req.get_ref().tenant_id),
            &res,
        );
        let t = self.or_status(res).await?;
        Ok(Response::new(tenant_pb(
            &t,
            self.c.tenant_host(&t.tenant_id),
        )))
    }

    async fn delete_tenant(
        &self,
        req: Request<pb::DeleteTenantRequest>,
    ) -> Result<Response<pb::DeleteTenantResponse>, Status> {
        let res = self.c.delete_tenant(&req.get_ref().tenant_id).await;
        Actor::from_metadata(req.metadata()).record(
            "DeleteTenant",
            &format!("tenant/{}", req.get_ref().tenant_id),
            &res,
        );
        self.or_status(res).await?;
        Ok(Response::new(pb::DeleteTenantResponse {}))
    }

    async fn create_api_key(
        &self,
        req: Request<pb::CreateApiKeyRequest>,
    ) -> Result<Response<pb::CreateApiKeyResponse>, Status> {
        let res = self.c.create_api_key(req.get_ref()).await;
        let resource = match &res {
            Ok((k, _)) => format!("tenant/{}/apikey/{}", k.tenant_id, k.key_id),
            Err(_) => format!("tenant/{}/apikey", req.get_ref().tenant_id),
        };
        Actor::from_metadata(req.metadata()).record("CreateApiKey", &resource, &res);
        let (rec, key) = self.or_status(res).await?;
        Ok(Response::new(pb::CreateApiKeyResponse {
            key: Some(api_key_pb(&rec)),
            api_key: key,
        }))
    }

    async fn revoke_api_key(
        &self,
        req: Request<pb::RevokeApiKeyRequest>,
    ) -> Result<Response<pb::RevokeApiKeyResponse>, Status> {
        let r = req.get_ref();
        let res = self.c.revoke_api_key(&r.tenant_id, &r.key_id).await;
        Actor::from_metadata(req.metadata()).record(
            "RevokeApiKey",
            &format!("tenant/{}/apikey/{}", r.tenant_id, r.key_id),
            &res,
        );
        self.or_status(res).await?;
        Ok(Response::new(pb::RevokeApiKeyResponse {}))
    }

    async fn list_api_keys(
        &self,
        req: Request<pb::ListApiKeysRequest>,
    ) -> Result<Response<pb::ListApiKeysResponse>, Status> {
        let r = self.c.list_api_keys(&req.get_ref().tenant_id).await;
        let keys = self.or_status(r).await?;
        Ok(Response::new(pb::ListApiKeysResponse {
            keys: keys.iter().map(api_key_pb).collect(),
        }))
    }

    async fn get_tenant_usage(
        &self,
        req: Request<pb::GetTenantUsageRequest>,
    ) -> Result<Response<pb::TenantUsage>, Status> {
        let r = self.c.tenant_usage(&req.get_ref().tenant_id).await;
        Ok(Response::new(self.or_status(r).await?))
    }
}

#[tonic::async_trait]
impl ClusterAdmin for ControlService {
    async fn list_nodes(
        &self,
        req: Request<pb::ListNodesRequest>,
    ) -> Result<Response<pb::ListNodesResponse>, Status> {
        let r = req.into_inner();
        let res = self.c.list_nodes(&r.az_filter, r.state_filter()).await;
        Ok(Response::new(pb::ListNodesResponse {
            nodes: self.or_status(res).await?,
        }))
    }

    async fn drain_node(
        &self,
        req: Request<pb::DrainNodeRequest>,
    ) -> Result<Response<pb::DrainNodeResponse>, Status> {
        let actor = Actor::from_metadata(req.metadata());
        let r = req.into_inner();
        let timeout = match r.timeout_sec {
            0 => DEFAULT_DRAIN_TIMEOUT,
            s => Duration::from_secs(s as u64),
        };
        let res = self.c.drain_node(&r.node_id, timeout, r.force).await;
        let action = if r.force {
            "DrainNode(force)"
        } else {
            "DrainNode"
        };
        actor.record(action, &format!("node/{}", r.node_id), &res);
        Ok(Response::new(self.or_status(res).await?))
    }

    async fn undrain_node(
        &self,
        req: Request<pb::UndrainNodeRequest>,
    ) -> Result<Response<pb::UndrainNodeResponse>, Status> {
        let res = self.c.undrain_node(&req.get_ref().node_id).await;
        Actor::from_metadata(req.metadata()).record(
            "UndrainNode",
            &format!("node/{}", req.get_ref().node_id),
            &res,
        );
        self.or_status(res).await?;
        Ok(Response::new(pb::UndrainNodeResponse {}))
    }

    async fn force_failover(
        &self,
        req: Request<pb::ForceFailoverRequest>,
    ) -> Result<Response<pb::ForceFailoverResponse>, Status> {
        let actor = Actor::from_metadata(req.metadata());
        let r = req.into_inner();
        let timeout = match r.timeout_sec {
            0 => Duration::from_secs(30),
            s => Duration::from_secs(s as u64),
        };
        let res = self
            .c
            .force_failover(&r.table_id, r.shard_id, &r.target_node_id, timeout)
            .await;
        actor.record(
            "ForceFailover",
            &format!("shard/{}/{}", r.table_id, r.shard_id),
            &res,
        );
        Ok(Response::new(self.or_status(res).await?))
    }

    async fn get_shard_map(
        &self,
        req: Request<pb::GetShardMapRequest>,
    ) -> Result<Response<pb::GetShardMapResponse>, Status> {
        let r = req.into_inner();
        let res = async {
            let tenant = spec::tenant_id(r.tenant.as_ref())?;
            self.c.shard_map(&tenant, &r.table_name).await
        }
        .await;
        let (table, shards) = self.or_status(res).await?;
        Ok(Response::new(pb::GetShardMapResponse {
            table: Some(spec::table_pb(&table)),
            shards,
        }))
    }
}

/// Serves the gRPC services and the REST table API (HTTP/1.1 and h2c) plus
/// `GET /healthz` on one listener until
/// `shutdown` resolves.
pub async fn serve(
    listener: tokio::net::TcpListener,
    c: Arc<Controller>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let svc = ControlService::new(c);
    let router = tonic::service::Routes::new(svc.admin_server())
        .add_service(svc.cluster_server())
        .add_service(svc.tenant_server())
        .into_axum_router()
        .merge(crate::rest::router(svc.clone()))
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/metrics",
            axum::routing::get(cheaptable_obs::metrics::handler),
        );
    let tls = svc.controller().config().tls.clone();
    cheaptable_net::serve(listener, router, tls, shutdown).await
}
