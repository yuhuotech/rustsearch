use crate::coordinator::{ClusterCoordinator, compute_transport_token};
use crate::raft::{ClusterCommand, NodeDescriptor, RsTypeConfig};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};
use rs_common::{PrimaryTerm, SeqNo, ShardId};
use rs_query::SearchRequest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcWriteOp {
    Put {
        id: String,
        source: Vec<u8>,
        create_only: bool,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    Delete {
        id: String,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    Update {
        id: String,
        doc_patch: Value,
        doc_as_upsert: bool,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    ScriptUpdate {
        id: String,
        script: rs_schema::ScriptSpec,
        upsert: Option<Value>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardExportSinceReq {
    pub index: String,
    pub shard_id: ShardId,
    pub from_seq_no: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardExportSinceResp {
    pub primary_term: u64,
    pub max_seq_no: u64,
    pub ops: Vec<(u64, String, Option<Vec<u8>>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardSyncAllReq {
    pub index: String,
    pub shard_id: ShardId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardSyncAllResp {
    pub primary_term: u64,
    pub max_seq_no: u64,
    pub docs: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardWriteRpcReq {
    pub index: String,
    pub shard_id: ShardId,
    pub is_replica_sync: bool,
    pub refresh: bool,
    pub ops: Vec<RpcWriteOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardWriteRpcOutcome {
    pub ok: bool,
    pub id: String,
    pub version: u64,
    pub seq_no: u64,
    pub primary_term: u64,
    pub result: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardWriteRpcResp {
    pub outcomes: Vec<ShardWriteRpcOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardGetRpcReq {
    pub index: String,
    pub shard_id: ShardId,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardGetRpcResp {
    pub found: bool,
    pub version: u64,
    pub seq_no: u64,
    pub primary_term: u64,
    pub source: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchPartialRpcReq {
    pub targets: Vec<(String, Vec<ShardId>)>,
    pub request: SearchRequest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CountRpcReq {
    pub targets: Vec<(String, Vec<ShardId>)>,
    pub query: rs_query::QueryNode,
    pub now_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaintenanceRpcReq {
    pub pattern: Option<String>,
    pub max_segments: usize,
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

async fn transport_auth_middleware(
    State(coord): State<Arc<ClusterCoordinator>>,
    req: Request,
    next: Next,
) -> Response {
    let cfg = &coord.engine.config;
    if let Some(cluster_hdr) = req
        .headers()
        .get("X-RustSearch-Cluster")
        .and_then(|v| v.to_str().ok())
    {
        if cluster_hdr != cfg.cluster_name {
            return (StatusCode::FORBIDDEN, "cluster name mismatch").into_response();
        }
    } else if cfg.security_enabled {
        return (StatusCode::UNAUTHORIZED, "missing cluster transport header").into_response();
    }

    if cfg.security_enabled {
        let expected = compute_transport_token(cfg);
        let provided = req
            .headers()
            .get("X-RustSearch-Transport-Token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !ct_eq(provided.as_bytes(), expected.as_bytes()) {
            return (StatusCode::UNAUTHORIZED, "invalid internal transport credentials")
                .into_response();
        }
    }
    next.run(req).await
}

/// Builds the internal node-to-node transport HTTP/2 RPC router (mounted on `transport_port`, default 9300).
pub fn transport_router(coord: Arc<ClusterCoordinator>) -> Router {
    Router::new()
        // OpenRaft Consensus RPCs
        .route("/raft/append_entries", post(rpc_raft_append))
        .route("/raft/vote", post(rpc_raft_vote))
        .route("/raft/install_snapshot", post(rpc_raft_snapshot))
        .route("/raft/join", post(rpc_raft_join))
        .route("/raft/propose", post(rpc_raft_propose))
        // Distributed Data, Recovery & Query RPCs
        .route("/rpc/ping", get(rpc_ping))
        .route("/rpc/shard_write", post(rpc_shard_write))
        .route("/rpc/shard_get", post(rpc_shard_get))
        .route("/rpc/shard_export_since", post(rpc_shard_export_since))
        .route("/rpc/shard_sync_all", post(rpc_shard_sync_all))
        .route("/rpc/search_partial", post(rpc_search_partial))
        .route("/rpc/count", post(rpc_count))
        .route("/rpc/refresh", post(rpc_refresh))
        .route("/rpc/forcemerge", post(rpc_forcemerge))
        .layer(middleware::from_fn_with_state(
            coord.clone(),
            transport_auth_middleware,
        ))
        .layer(DefaultBodyLimit::max(256 * 1024 * 1024))
        .with_state(coord)
}

async fn rpc_raft_append(
    State(coord): State<Arc<ClusterCoordinator>>,
    body: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<AppendEntriesRequest<RsTypeConfig>>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid append_entries").into_response();
    };
    let res = coord.raft.append_entries(req).await;
    (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response()
}

async fn rpc_raft_vote(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<VoteRequest<u64>>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid vote").into_response();
    };
    let res = coord.raft.vote(req).await;
    (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response()
}

async fn rpc_raft_snapshot(
    State(coord): State<Arc<ClusterCoordinator>>,
    body: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<InstallSnapshotRequest<RsTypeConfig>>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid snapshot").into_response();
    };
    let res = coord.raft.install_snapshot(req).await;
    (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response()
}

async fn rpc_raft_join(
    State(coord): State<Arc<ClusterCoordinator>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(node) = serde_json::from_slice::<NodeDescriptor>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid join descriptor").into_response();
    };
    let already_forwarded = headers.contains_key("X-RustSearch-Forwarded");
    // If we are not the Leader, forward join request to Leader once (no forwarding loops).
    let metrics = coord.raft.metrics().borrow().clone();
    if let Some(leader_id) = metrics.current_leader {
        if leader_id != coord.node_id {
            if already_forwarded {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "join forwarding loop: node is not leader",
                )
                    .into_response();
            }
            if let Some(leader_node) = coord.store.state_snapshot().nodes.get(&leader_id) {
                let url = format!(
                    "{}://{}/raft/join",
                    coord.transport_scheme(),
                    leader_node.transport_addr
                );
                return match coord
                    .rpc_client
                    .post(&url)
                    .header("X-RustSearch-Forwarded", "1")
                    .json(&node)
                    .send()
                    .await
                {
                    Ok(r) => {
                        let st = r.status();
                        let b = r.bytes().await.unwrap_or_default();
                        (st, b).into_response()
                    }
                    Err(e) => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("forward join to leader failed: {e}"),
                    )
                        .into_response(),
                };
            }
            return (StatusCode::SERVICE_UNAVAILABLE, "unknown leader address").into_response();
        }
    }

    if let Err(e) = coord.raft.add_learner(node.node_id, node.clone(), true).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("add_learner: {e}")).into_response();
    }
    let mut voters: BTreeSet<u64> = coord
        .raft
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    voters.insert(node.node_id);
    if let Err(e) = coord.raft.change_membership(voters, true).await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("change_membership: {e}"),
        )
            .into_response();
    }
    let _ = coord
        .raft
        .client_write(ClusterCommand::RegisterNode(node))
        .await;
    (StatusCode::OK, "joined").into_response()
}

async fn rpc_raft_propose(
    State(coord): State<Arc<ClusterCoordinator>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok(cmd) = serde_json::from_slice::<ClusterCommand>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid cluster command").into_response();
    };
    let already_forwarded = headers.contains_key("X-RustSearch-Forwarded");
    match coord.propose_command_inner(cmd, already_forwarded).await {
        Ok(resp) => (StatusCode::OK, serde_json::to_vec(&resp).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_ping() -> Response {
    (StatusCode::OK, "pong").into_response()
}

async fn rpc_shard_export_since(
    State(coord): State<Arc<ClusterCoordinator>>,
    body: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<ShardExportSinceReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid shard_export_since payload").into_response();
    };
    match coord.handle_local_shard_export_since(req) {
        Ok(resp) => (StatusCode::OK, serde_json::to_vec(&resp).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_shard_sync_all(
    State(coord): State<Arc<ClusterCoordinator>>,
    body: Bytes,
) -> Response {
    let Ok(req) = serde_json::from_slice::<ShardSyncAllReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid shard_sync_all payload").into_response();
    };
    match coord.handle_local_shard_sync_all(req) {
        Ok(resp) => (StatusCode::OK, serde_json::to_vec(&resp).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_shard_write(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<ShardWriteRpcReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid shard_write payload").into_response();
    };
    match coord.handle_local_shard_write_rpc(req).await {
        Ok(resp) => (StatusCode::OK, serde_json::to_vec(&resp).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_shard_get(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<ShardGetRpcReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid shard_get payload").into_response();
    };
    match coord.handle_local_shard_get_rpc(req) {
        Ok(resp) => (StatusCode::OK, serde_json::to_vec(&resp).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_search_partial(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<SearchPartialRpcReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid search_partial payload").into_response();
    };
    match coord.handle_local_search_partial_rpc(req).await {
        Ok(partial) => {
            (StatusCode::OK, serde_json::to_vec(&partial).unwrap_or_default()).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_count(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(req) = serde_json::from_slice::<CountRpcReq>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid count payload").into_response();
    };
    let count = coord.handle_local_count_rpc(req);
    (StatusCode::OK, serde_json::to_vec(&count).unwrap_or_default()).into_response()
}

async fn rpc_refresh(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let req: MaintenanceRpcReq = if body.is_empty() {
        MaintenanceRpcReq {
            pattern: None,
            max_segments: 1,
        }
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(_) => return (StatusCode::BAD_REQUEST, "invalid refresh payload").into_response(),
        }
    };
    match coord.engine.refresh_indices(req.pattern.as_deref()) {
        Ok(res) => (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn rpc_forcemerge(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let req: MaintenanceRpcReq = if body.is_empty() {
        MaintenanceRpcReq {
            pattern: None,
            max_segments: 1,
        }
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(_) => {
                return (StatusCode::BAD_REQUEST, "invalid forcemerge payload").into_response();
            }
        }
    };
    let _ = coord.engine.refresh_indices(req.pattern.as_deref());
    match coord
        .engine
        .force_merge_indices(req.pattern.as_deref(), req.max_segments)
    {
        Ok(res) => (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_common::NodeConfig;
    use rs_storage::StorageEngine;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_transport_enforces_auth_body_limit_and_rejects_malformed_maintenance() {
        let dir = tempdir().unwrap();
        let cfg = NodeConfig {
            node_id: 1,
            node_name: "sec-node-1".into(),
            cluster_name: "sec-cluster".into(),
            transport_port: 29511,
            data_dir: dir.path().to_path_buf(),
            security_enabled: true,
            bootstrap_password: Some("cluster-secret-pw".into()),
            ..Default::default()
        };
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let base = format!("http://{}", coord.self_desc.transport_addr);

        // 1. Unauthenticated client hitting port 9300 must be rejected (401/403)
        let raw_client = reqwest::Client::new();
        let r_unauth = raw_client
            .post(format!("{base}/rpc/shard_sync_all"))
            .body(r#"{"index":"foo","shard_id":0}"#)
            .send()
            .await
            .unwrap();
        assert!(
            r_unauth.status() == reqwest::StatusCode::UNAUTHORIZED
                || r_unauth.status() == reqwest::StatusCode::FORBIDDEN,
            "expected 401/403 on unauthenticated 9300 RPC, got {}",
            r_unauth.status()
        );

        // 2. Malformed JSON on /rpc/forcemerge and /rpc/refresh must return 400 (not silently merge all!)
        let r_bad_fm = coord
            .rpc_client
            .post(format!("{base}/rpc/forcemerge"))
            .body("{not-json")
            .send()
            .await
            .unwrap();
        assert_eq!(r_bad_fm.status(), reqwest::StatusCode::BAD_REQUEST);

        let r_bad_rf = coord
            .rpc_client
            .post(format!("{base}/rpc/refresh"))
            .body("{not-json")
            .send()
            .await
            .unwrap();
        assert_eq!(r_bad_rf.status(), reqwest::StatusCode::BAD_REQUEST);

        // 3. Payload > 2 MiB on internal RPC must NOT fail with 413 Payload Too Large
        let big_payload = vec![b' '; 3 * 1024 * 1024];
        let r_big = coord
            .rpc_client
            .post(format!("{base}/rpc/shard_write"))
            .body(big_payload)
            .send()
            .await
            .unwrap();
        assert_ne!(
            r_big.status(),
            reqwest::StatusCode::PAYLOAD_TOO_LARGE,
            "internal transport RPC rejected >2 MiB body with 413"
        );
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod transport_tests;
