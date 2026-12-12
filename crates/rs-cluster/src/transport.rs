use crate::coordinator::ClusterCoordinator;
use crate::raft::{ClusterCommand, NodeDescriptor, RsTypeConfig};
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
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

async fn rpc_raft_join(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(node) = serde_json::from_slice::<NodeDescriptor>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid join descriptor").into_response();
    };
    // If we are not the Leader, forward join request to Leader!
    let metrics = coord.raft.metrics().borrow().clone();
    if let Some(leader_id) = metrics.current_leader {
        if leader_id != coord.node_id {
            if let Some(leader_node) = coord.store.state_snapshot().nodes.get(&leader_id) {
                let url = format!(
                    "{}://{}/raft/join",
                    coord.transport_scheme(),
                    leader_node.transport_addr
                );
                if let Ok(r) = coord.rpc_client.post(&url).json(&node).send().await {
                    let st = r.status();
                    let b = r.bytes().await.unwrap_or_default();
                    return (st, b).into_response();
                }
            }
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

async fn rpc_raft_propose(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let Ok(cmd) = serde_json::from_slice::<ClusterCommand>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid cluster command").into_response();
    };
    match coord.propose_command(cmd).await {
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
    let req: MaintenanceRpcReq = serde_json::from_slice(&body).unwrap_or(MaintenanceRpcReq {
        pattern: None,
        max_segments: 1,
    });
    let res = coord.engine.refresh_indices(req.pattern.as_deref()).unwrap_or(0);
    (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response()
}

async fn rpc_forcemerge(State(coord): State<Arc<ClusterCoordinator>>, body: Bytes) -> Response {
    let req: MaintenanceRpcReq = serde_json::from_slice(&body).unwrap_or(MaintenanceRpcReq {
        pattern: None,
        max_segments: 1,
    });
    let _ = coord.engine.refresh_indices(req.pattern.as_deref());
    let res = coord
        .engine
        .force_merge_indices(req.pattern.as_deref(), req.max_segments)
        .unwrap_or(0);
    (StatusCode::OK, serde_json::to_vec(&res).unwrap_or_default()).into_response()
}
