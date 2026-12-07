//! `Admin` and `ClusterAdmin` gRPC services (spec §5.2.A, §5.2.D).
//!
//! Writes go to the leader; a follower answers `UNAVAILABLE` / `NotLeader` with
//! the leader's endpoint in `x-ct-leader-endpoint`. Reads are served by any
//! controller straight from etcd.

use std::sync::Arc;
use std::time::Duration;

use cheaptable_proto::v1 as pb;
use pb::admin_server::{Admin, AdminServer};
use pb::cluster_admin_server::{ClusterAdmin, ClusterAdminServer};
use tonic::{Request, Response, Status};

use crate::controller::Controller;
use crate::error::ControlError;
use crate::spec;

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

    async fn status(&self, e: ControlError) -> Status {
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
        let r = self.c.create_table(req.get_ref()).await;
        Ok(Response::new(spec::table_pb(&self.or_status(r).await?)))
    }

    async fn get_table(
        &self,
        req: Request<pb::GetTableRequest>,
    ) -> Result<Response<pb::TableMetadata>, Status> {
        let r = req.into_inner();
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
        let r = req.into_inner();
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
        let r = self.c.update_table(req.get_ref()).await;
        Ok(Response::new(spec::table_pb(&self.or_status(r).await?)))
    }

    async fn delete_table(
        &self,
        req: Request<pb::DeleteTableRequest>,
    ) -> Result<Response<pb::DeleteTableResponse>, Status> {
        let r = req.into_inner();
        let res = async {
            let tenant = spec::tenant_id(r.tenant.as_ref())?;
            self.c
                .delete_table(&tenant, &r.table_name, r.if_exists)
                .await
        }
        .await;
        self.or_status(res).await?;
        Ok(Response::new(pb::DeleteTableResponse {}))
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
        let r = req.into_inner();
        let timeout = match r.timeout_sec {
            0 => DEFAULT_DRAIN_TIMEOUT,
            s => Duration::from_secs(s as u64),
        };
        let res = self.c.drain_node(&r.node_id, timeout, r.force).await;
        Ok(Response::new(self.or_status(res).await?))
    }

    async fn undrain_node(
        &self,
        req: Request<pb::UndrainNodeRequest>,
    ) -> Result<Response<pb::UndrainNodeResponse>, Status> {
        let res = self.c.undrain_node(&req.get_ref().node_id).await;
        self.or_status(res).await?;
        Ok(Response::new(pb::UndrainNodeResponse {}))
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

/// Serves both services (h2c) plus `GET /healthz` on one listener until
/// `shutdown` resolves.
pub async fn serve(
    listener: tokio::net::TcpListener,
    c: Arc<Controller>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let svc = ControlService::new(c);
    let router = tonic::service::Routes::new(svc.admin_server())
        .add_service(svc.cluster_server())
        .into_axum_router()
        .route("/healthz", axum::routing::get(|| async { "ok" }));
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}
