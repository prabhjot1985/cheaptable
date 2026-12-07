//! `NodeControl`: calls from the control plane on the node's API port.
//!
//! `ReleaseShards` lets the controller take shards from a node whose etcd lease
//! lapsed but that may still be serving (cut off from etcd only): the node stops
//! serving them, flushes them to S3, and never reopens them below the new epoch,
//! so the new owner starts from everything this node acknowledged.
//!
//! TODO(M4): mTLS; until then this port is as trusted as `DataPlane`.

use std::sync::Arc;

use cheaptable_proto::v1 as pb;
use tonic::{Request, Response, Status};

use crate::node::{Node, Released};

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
        let mut results = Vec::with_capacity(req.shards.len());
        for s in req.shards {
            let r = self
                .node
                .release_shard(&s.table_id, s.shard_id, s.new_epoch)
                .await;
            let error = match &r {
                Ok(Released::Flushed) => {
                    tracing::warn!(table = %s.table_id, shard = s.shard_id, epoch = s.new_epoch,
                        "released shard on the controller's request (flushed to S3)");
                    String::new()
                }
                Ok(Released::NotHosted) => String::new(),
                Err(e) => {
                    tracing::error!(table = %s.table_id, shard = s.shard_id, error = %e,
                        "released shard on the controller's request, but its flush failed");
                    e.to_string()
                }
            };
            results.push(pb::ShardReleaseResult {
                table_id: s.table_id,
                shard_id: s.shard_id,
                released: true,
                error,
            });
        }
        Ok(Response::new(pb::ReleaseShardsResponse { results }))
    }
}
