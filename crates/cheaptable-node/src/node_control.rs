//! `NodeControl`: calls from the control plane on the node's API port.
//!
//! `ReleaseShards` is the first step of a graceful drain, before anything is
//! written to etcd: the node stops serving each shard and flushes it to S3 as
//! one step (a failed flush leaves the shard served), so the new owner starts
//! from everything this node acknowledged. It works whether or not the node can
//! reach etcd.
//!
//! TODO(M4): mTLS; until then this port is as trusted as `DataPlane`.

use std::sync::Arc;
use std::time::Duration;

use cheaptable_proto::v1 as pb;
use tonic::{Request, Response, Status};

use crate::node::{Node, Released};

/// Hold when the request names none.
const DEFAULT_HOLD: Duration = Duration::from_secs(30);

pub struct NodeControlService {
    node: Arc<Node>,
}

impl NodeControlService {
    pub fn new(node: Arc<Node>) -> Self {
        Self { node }
    }
}

#[tonic::async_trait]
impl pb::node_control_server::NodeControl for NodeControlService {
    async fn release_shards(
        &self,
        req: Request<pb::ReleaseShardsRequest>,
    ) -> Result<Response<pb::ReleaseShardsResponse>, Status> {
        let req = req.into_inner();
        match self.node.node_id() {
            Some(id) if id == req.node_id => {}
            Some(id) => {
                return Err(Status::failed_precondition(format!(
                    "this is node {id}, not {}",
                    req.node_id
                )));
            }
            None => return Err(Status::failed_precondition("node is not in cluster mode")),
        }
        let hold = match req.hold_ms {
            0 => DEFAULT_HOLD,
            ms => Duration::from_millis(ms),
        };
        let mut results = Vec::with_capacity(req.shards.len());
        for s in req.shards {
            let r = self
                .node
                .release_shard(&s.table_id, s.shard_id, s.new_epoch, hold)
                .await;
            let error = match &r {
                Ok(Released::Flushed) => {
                    tracing::info!(table = %s.table_id, shard = s.shard_id, epoch = s.new_epoch,
                        "released shard for a drain (flushed to S3, no longer serving it)");
                    String::new()
                }
                Ok(Released::NotHosted) => String::new(),
                Err(e) => {
                    tracing::warn!(table = %s.table_id, shard = s.shard_id, error = %e,
                        "could not release shard (flush failed); still serving it");
                    e.to_string()
                }
            };
            results.push(pb::ShardReleaseResult {
                table_id: s.table_id,
                shard_id: s.shard_id,
                released: r.is_ok(),
                error,
            });
        }
        Ok(Response::new(pb::ReleaseShardsResponse { results }))
    }
}
