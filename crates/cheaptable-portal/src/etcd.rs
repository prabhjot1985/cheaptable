//! etcd cluster health: each configured endpoint's status, the member list
//! and active alarms.

use std::time::Duration;

use etcd_client::{AlarmAction, AlarmType, Client, ConnectOptions};
use serde_json::{Value, json};

async fn connect(ep: &str) -> Result<Client, etcd_client::Error> {
    let opts = ConnectOptions::new()
        .with_connect_timeout(Duration::from_secs(2))
        .with_timeout(Duration::from_secs(3));
    Client::connect([ep], Some(opts)).await
}

async fn endpoint_status(ep: &str) -> Value {
    let started = std::time::Instant::now();
    let res = async {
        let mut c = connect(ep).await?;
        c.status().await
    };
    match tokio::time::timeout(Duration::from_secs(4), res).await {
        Ok(Ok(s)) => {
            let member = s.header().map_or(0, |h| h.member_id());
            json!({
                "endpoint": ep,
                "healthy": s.errors().is_empty(),
                "member_id": format!("{member:x}"),
                "is_leader": member != 0 && member == s.leader(),
                "leader_id": format!("{:x}", s.leader()),
                "version": s.version(),
                "db_size": s.db_size(),
                "raft_term": s.raft_term(),
                "raft_index": s.raft_index(),
                "is_learner": s.is_learner(),
                "errors": s.errors(),
                "latency_ms": started.elapsed().as_millis() as u64,
            })
        }
        Ok(Err(e)) => json!({ "endpoint": ep, "healthy": false, "error": e.to_string() }),
        Err(_) => json!({ "endpoint": ep, "healthy": false, "error": "timed out" }),
    }
}

/// `{ endpoints: [...], members: [...], alarms: [...], healthy, quorum }`.
pub async fn health(client: Client, endpoints: &[String]) -> Value {
    let statuses = futures::future::join_all(endpoints.iter().map(|ep| endpoint_status(ep))).await;
    let mut c = client;
    let members = match tokio::time::timeout(Duration::from_secs(4), c.member_list()).await {
        Ok(Ok(m)) => m
            .members()
            .iter()
            .map(|m| {
                json!({
                    "id": format!("{:x}", m.id()),
                    "name": m.name(),
                    "peer_urls": m.peer_urls(),
                    "client_urls": m.client_urls(),
                    "is_learner": m.is_learner(),
                })
            })
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    let alarms = match tokio::time::timeout(
        Duration::from_secs(4),
        c.alarm(AlarmAction::Get, AlarmType::None, None),
    )
    .await
    {
        Ok(Ok(a)) => a
            .alarms()
            .iter()
            .map(|a| json!({ "member_id": format!("{:x}", a.member_id()), "alarm": format!("{:?}", a.alarm()) }))
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    let up = statuses
        .iter()
        .filter(|s| s["healthy"].as_bool() == Some(true))
        .count();
    let total = members.len().max(endpoints.len());
    let quorum = up > total / 2;
    json!({
        "healthy": quorum && alarms.is_empty() && up == total,
        "quorum": quorum,
        "up": up,
        "total": total,
        "endpoints": statuses,
        "members": members,
        "alarms": alarms,
    })
}
