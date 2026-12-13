use super::*;
use openraft::{SnapshotMeta, Vote};
use rs_common::NodeConfig;
use rs_query::QueryNode;
use rs_storage::{StorageEngine, WriteOpType};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn test_ct_eq_different_lengths_and_values() {
    assert!(ct_eq(b"secret", b"secret"));
    assert!(!ct_eq(b"secret", b"secrex"));
    assert!(!ct_eq(b"short", b"longer"));
}

#[tokio::test]
async fn test_transport_auth_and_all_rpc_endpoints_success_and_errors() {
    let dir = tempdir().unwrap();
    let cfg = NodeConfig {
        node_id: 1,
        node_name: "tr-node-1".into(),
        cluster_name: "tr-cluster".into(),
        http_port: 31201,
        transport_port: 31101,
        data_dir: dir.path().to_path_buf(),
        security_enabled: true,
        bootstrap_password: Some("tr-secret".into()),
        ..Default::default()
    };
    let engine = Arc::new(StorageEngine::open(cfg).unwrap());
    let coord = ClusterCoordinator::start(engine).await.unwrap();
    let base = format!("http://{}", coord.self_desc.transport_addr);

    // Prepare an index with 1 doc for RPC endpoints
    coord.create_index("tr-idx", None, None, None).await.unwrap();
    coord
        .distributed_put_doc(
            "tr-idx",
            "doc1".into(),
            br#"{"msg":"hello"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .await
        .unwrap();

    // 1. Auth middleware branches:
    //    - Wrong cluster header -> 403 FORBIDDEN
    //    - Missing cluster header when security_enabled -> 401 UNAUTHORIZED
    //    - Correct cluster header + wrong token -> 401 UNAUTHORIZED
    let raw = reqwest::Client::new();
    let r_wrong_cluster = raw
        .get(format!("{base}/rpc/ping"))
        .header("X-RustSearch-Cluster", "wrong-cluster")
        .send()
        .await
        .unwrap();
    assert_eq!(r_wrong_cluster.status(), reqwest::StatusCode::FORBIDDEN);

    let r_no_cluster = raw.get(format!("{base}/rpc/ping")).send().await.unwrap();
    assert_eq!(r_no_cluster.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_bad_tok = raw
        .get(format!("{base}/rpc/ping"))
        .header("X-RustSearch-Cluster", "tr-cluster")
        .header("X-RustSearch-Transport-Token", "wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(r_bad_tok.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Authorized ping succeeds
    let r_ping = coord
        .rpc_client
        .get(format!("{base}/rpc/ping"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ping.status(), reqwest::StatusCode::OK);

    // 2. Malformed JSON payloads -> 400 BAD_REQUEST across all endpoints
    for path in [
        "/raft/append_entries",
        "/raft/vote",
        "/raft/install_snapshot",
        "/raft/join",
        "/raft/propose",
        "/rpc/shard_export_since",
        "/rpc/shard_sync_all",
        "/rpc/shard_write",
        "/rpc/shard_get",
        "/rpc/search_partial",
        "/rpc/count",
    ] {
        let resp = coord
            .rpc_client
            .post(format!("{base}{path}"))
            .body("{invalid-json")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "expected 400 for malformed payload on {path}"
        );
    }

    // 3. Valid Raft RPCs: /raft/vote and /raft/install_snapshot
    let vote_req = VoteRequest::new(Vote::new(1, 1), None);
    let r_vote = coord
        .rpc_client
        .post(format!("{base}/raft/vote"))
        .json(&vote_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r_vote.status(), reqwest::StatusCode::OK);

    let snap_req = InstallSnapshotRequest::<RsTypeConfig> {
        vote: Vote::new(1, 1),
        meta: SnapshotMeta::default(),
        offset: 0,
        data: vec![],
        done: true,
    };
    let r_snap = coord
        .rpc_client
        .post(format!("{base}/raft/install_snapshot"))
        .json(&snap_req)
        .send()
        .await
        .unwrap();
    assert_eq!(r_snap.status(), reqwest::StatusCode::OK);

    // 4. /rpc/shard_export_since (200 ok + 500 missing index)
    let r_exp = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_export_since"))
        .json(&ShardExportSinceReq {
            index: "tr-idx".into(),
            shard_id: 0,
            from_seq_no: 0,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_exp.status(), reqwest::StatusCode::OK);
    let exp_body: ShardExportSinceResp = r_exp.json().await.unwrap();
    assert!(!exp_body.ops.is_empty());

    let r_exp_err = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_export_since"))
        .json(&ShardExportSinceReq {
            index: "missing-idx".into(),
            shard_id: 0,
            from_seq_no: 0,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_exp_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    // 5. /rpc/shard_sync_all (200 ok + 500 missing index)
    let r_sync = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_sync_all"))
        .json(&ShardSyncAllReq {
            index: "tr-idx".into(),
            shard_id: 0,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_sync.status(), reqwest::StatusCode::OK);
    let sync_body: ShardSyncAllResp = r_sync.json().await.unwrap();
    assert_eq!(sync_body.docs.len(), 1);

    let r_sync_err = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_sync_all"))
        .json(&ShardSyncAllReq {
            index: "missing-idx".into(),
            shard_id: 0,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_sync_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    // 6. /rpc/shard_write missing index -> 500
    let r_wr_err = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_write"))
        .json(&ShardWriteRpcReq {
            index: "missing-idx".into(),
            shard_id: 0,
            is_replica_sync: false,
            refresh: false,
            ops: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_wr_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    // 7. /rpc/shard_get (200 found, 200 not found, 500 missing index)
    let r_get = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_get"))
        .json(&ShardGetRpcReq {
            index: "tr-idx".into(),
            shard_id: 0,
            id: "doc1".into(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_get.status(), reqwest::StatusCode::OK);
    let get_body: ShardGetRpcResp = r_get.json().await.unwrap();
    assert!(get_body.found);

    let r_get_err = coord
        .rpc_client
        .post(format!("{base}/rpc/shard_get"))
        .json(&ShardGetRpcReq {
            index: "missing-idx".into(),
            shard_id: 0,
            id: "doc1".into(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_get_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    // 8. /rpc/count (200 ok)
    let r_cnt = coord
        .rpc_client
        .post(format!("{base}/rpc/count"))
        .json(&CountRpcReq {
            targets: vec![("tr-idx".into(), vec![0])],
            query: QueryNode::MatchAll { boost: 1.0 },
            now_ms: 0,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_cnt.status(), reqwest::StatusCode::OK);
    let cnt: u64 = r_cnt.json().await.unwrap();
    assert_eq!(cnt, 1);

    // 9. /rpc/refresh & /rpc/forcemerge with empty body (200), valid JSON (200), missing index (500)
    let r_rf_empty = coord
        .rpc_client
        .post(format!("{base}/rpc/refresh"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_rf_empty.status(), reqwest::StatusCode::OK);

    let r_rf_ok = coord
        .rpc_client
        .post(format!("{base}/rpc/refresh"))
        .json(&MaintenanceRpcReq {
            pattern: Some("tr-idx".into()),
            max_segments: 1,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_rf_ok.status(), reqwest::StatusCode::OK);

    let r_rf_err = coord
        .rpc_client
        .post(format!("{base}/rpc/refresh"))
        .json(&MaintenanceRpcReq {
            pattern: Some("does-not-exist".into()),
            max_segments: 1,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_rf_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    let r_fm_empty = coord
        .rpc_client
        .post(format!("{base}/rpc/forcemerge"))
        .send()
        .await
        .unwrap();
    assert_eq!(r_fm_empty.status(), reqwest::StatusCode::OK);

    let r_fm_ok = coord
        .rpc_client
        .post(format!("{base}/rpc/forcemerge"))
        .json(&MaintenanceRpcReq {
            pattern: Some("tr-idx".into()),
            max_segments: 1,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_fm_ok.status(), reqwest::StatusCode::OK);

    let r_fm_err = coord
        .rpc_client
        .post(format!("{base}/rpc/forcemerge"))
        .json(&MaintenanceRpcReq {
            pattern: Some("does-not-exist".into()),
            max_segments: 1,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_fm_err.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn test_transport_follower_join_and_propose_forwarding_and_loop_guards() {
    let d1 = tempdir().unwrap();
    let d2 = tempdir().unwrap();
    let d3 = tempdir().unwrap();

    let make_cfg = |id: u64, tport: u16, hport: u16, dir: &std::path::Path, seeds: Vec<String>| {
        NodeConfig {
            node_id: id,
            node_name: format!("fw-node-{id}"),
            cluster_name: "fw-cluster".into(),
            http_port: hport,
            transport_port: tport,
            data_dir: dir.to_path_buf(),
            seed_nodes: seeds,
            ..Default::default()
        }
    };

    let c1 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(1, 31102, 31202, d1.path(), vec![])).unwrap(),
    ))
    .await
    .unwrap();
    let c2 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(
            2,
            31103,
            31203,
            d2.path(),
            vec!["127.0.0.1:31102".into()],
        ))
        .unwrap(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // 1. Node 3 joins via FOLLOWER node 2 -> exercises follower-to-leader /raft/join forwarding!
    let c3 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(
            3,
            31104,
            31204,
            d3.path(),
            vec!["127.0.0.1:31103".into()],
        ))
        .unwrap(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(c1.cluster_nodes().len(), 3);
    assert_eq!(c3.cluster_nodes().len(), 3);

    // Identify a follower node (not current leader)
    let leader_id = c1.current_leader_id().unwrap();
    let follower = if c2.node_id != leader_id { &c2 } else { &c3 };
    let follower_base = format!("http://{}", follower.self_desc.transport_addr);

    // 2. /raft/join with X-RustSearch-Forwarded: 1 on follower -> 503 loop detected
    let r_join_loop = follower
        .rpc_client
        .post(format!("{follower_base}/raft/join"))
        .header("X-RustSearch-Forwarded", "1")
        .json(&NodeDescriptor {
            node_id: 99,
            node_name: "loop-node".into(),
            http_addr: "127.0.0.1:0".into(),
            transport_addr: "127.0.0.1:0".into(),
            roles: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_join_loop.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    // 3. /raft/propose with X-RustSearch-Forwarded: 1 on follower -> 500 loop detected
    let r_prop_loop = follower
        .rpc_client
        .post(format!("{follower_base}/raft/propose"))
        .header("X-RustSearch-Forwarded", "1")
        .json(&ClusterCommand::UpdateClusterSettings {
            persistent: Default::default(),
            transient: Default::default(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_prop_loop.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);

    // 4. /raft/propose valid command on follower without forwarded header succeeds via leader
    let r_prop_ok = follower
        .rpc_client
        .post(format!("{follower_base}/raft/propose"))
        .json(&ClusterCommand::UpdateClusterSettings {
            persistent: Default::default(),
            transient: std::collections::BTreeMap::from([("k".into(), json!(1))]),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_prop_ok.status(), reqwest::StatusCode::OK);
}
