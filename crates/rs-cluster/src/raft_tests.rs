use super::*;
use axum::Router;
use axum::extract::{OriginalUri, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use openraft::network::RPCOption;
use openraft::{LeaderId, Membership};
use rs_common::NodeConfig;
use serde_json::json;
use tempfile::tempdir;
use tokio::net::TcpListener;

fn make_desc(id: NodeId, port: u16) -> NodeDescriptor {
    NodeDescriptor {
        node_id: id,
        node_name: format!("node-{id}"),
        http_addr: format!("127.0.0.1:{}", port + 1000),
        transport_addr: format!("127.0.0.1:{port}"),
        roles: vec!["master".into(), "data".into()],
    }
}

#[tokio::test]
async fn test_raft_store_all_commands_log_ops_snapshot_install_and_reload() {
    let dir = tempdir().unwrap();
    let eng = Arc::new(
        StorageEngine::open(NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let store = RaftStore::open(dir.path(), eng.clone()).unwrap();
    let mut handle = RaftStoreHandle(store.clone());

    // NodeDescriptor Display formatting
    let d1 = make_desc(1, 31501);
    assert_eq!(format!("{d1}"), "node-1(127.0.0.1:31501)");

    // Save vote, committed, and append logs
    let vote = Vote::new(1, 1);
    handle.save_vote(&vote).await.unwrap();
    assert_eq!(handle.read_vote().await.unwrap(), Some(vote));

    let log_id = |idx: u64| LogId::new(LeaderId::new(1, 1), idx);
    let mut assignments = BTreeMap::new();
    assignments.insert(
        0,
        ShardAssignment {
            primary_node: 1,
            replica_nodes: vec![2],
        },
    );

    let mut pers = BTreeMap::new();
    pers.insert("cluster.routing.allocation.enable".into(), json!("all"));
    pers.insert("cluster.max_shards_per_node".into(), json!(1500));
    let mut trans = BTreeMap::new();
    trans.insert("indices.recovery.max_bytes_per_sec".into(), json!("100mb"));

    let mapping: IndexMapping =
        serde_json::from_value(json!({ "properties": { "title": { "type": "text" } } })).unwrap();

    let mem = Membership::new(vec![BTreeSet::from([1u64])], BTreeMap::from([(1u64, d1.clone())]));

    let entries = vec![
        Entry {
            log_id: log_id(1),
            payload: EntryPayload::Blank,
        },
        Entry {
            log_id: log_id(2),
            payload: EntryPayload::Membership(mem),
        },
        Entry {
            log_id: log_id(3),
            payload: EntryPayload::Normal(ClusterCommand::RegisterNode(d1.clone())),
        },
        Entry {
            log_id: log_id(4),
            payload: EntryPayload::Normal(ClusterCommand::CreateIndex {
                name: "raft-idx".into(),
                settings: IndexSettings::default(),
                mapping: IndexMapping::default(),
                aliases: BTreeSet::new(),
                assignments: assignments.clone(),
            }),
        },
        // Invalid index name -> CreateIndex returns ok=false
        Entry {
            log_id: log_id(5),
            payload: EntryPayload::Normal(ClusterCommand::CreateIndex {
                name: "../INVALID".into(),
                settings: IndexSettings::default(),
                mapping: IndexMapping::default(),
                aliases: BTreeSet::new(),
                assignments: BTreeMap::new(),
            }),
        },
        // UpdateMapping ok & err
        Entry {
            log_id: log_id(6),
            payload: EntryPayload::Normal(ClusterCommand::UpdateMapping {
                index: "raft-idx".into(),
                mapping: mapping.clone(),
            }),
        },
        Entry {
            log_id: log_id(7),
            payload: EntryPayload::Normal(ClusterCommand::UpdateMapping {
                index: "missing-idx".into(),
                mapping,
            }),
        },
        // UpdateAliases ok & err
        Entry {
            log_id: log_id(8),
            payload: EntryPayload::Normal(ClusterCommand::UpdateAliases {
                actions: vec![json!({ "add": { "index": "raft-idx", "alias": "raft-alias" } })],
            }),
        },
        Entry {
            log_id: log_id(9),
            payload: EntryPayload::Normal(ClusterCommand::UpdateAliases {
                actions: vec![json!({ "add": { "index": "missing-idx", "alias": "bad" } })],
            }),
        },
        // UpdateShardRouting (updates shard primary term)
        Entry {
            log_id: log_id(10),
            payload: EntryPayload::Normal(ClusterCommand::UpdateShardRouting {
                index: "raft-idx".into(),
                shard_id: 0,
                assignment: ShardAssignment {
                    primary_node: 1,
                    replica_nodes: vec![2],
                },
                primary_term: 7,
            }),
        },
        // UpdateClusterSettings set persistent + transient
        Entry {
            log_id: log_id(11),
            payload: EntryPayload::Normal(ClusterCommand::UpdateClusterSettings {
                persistent: pers,
                transient: trans,
            }),
        },
        // UpdateClusterSettings clear with Value::Null
        Entry {
            log_id: log_id(12),
            payload: EntryPayload::Normal(ClusterCommand::UpdateClusterSettings {
                persistent: BTreeMap::from([(
                    "cluster.max_shards_per_node".into(),
                    Value::Null,
                )]),
                transient: BTreeMap::from([(
                    "indices.recovery.max_bytes_per_sec".into(),
                    Value::Null,
                )]),
            }),
        },
        // DeleteIndex removes routing, primary terms & local engine index
        Entry {
            log_id: log_id(13),
            payload: EntryPayload::Normal(ClusterCommand::DeleteIndex {
                name: "raft-idx".into(),
            }),
        },
    ];

    handle.append_to_log(entries.clone()).await.unwrap();
    handle.save_committed(Some(log_id(13))).await.unwrap();
    assert_eq!(handle.read_committed().await.unwrap(), Some(log_id(13)));

    let resps = handle.apply_to_state_machine(&entries).await.unwrap();
    assert!(resps[0].ok); // Blank
    assert!(resps[1].ok); // Membership
    assert!(resps[2].ok); // RegisterNode
    assert!(resps[3].ok); // CreateIndex ok
    assert!(!resps[4].ok); // CreateIndex invalid name
    assert!(resps[5].ok); // UpdateMapping ok
    assert!(!resps[6].ok); // UpdateMapping missing
    assert!(resps[7].ok); // UpdateAliases ok
    assert!(!resps[8].ok); // UpdateAliases missing
    assert!(resps[9].ok); // UpdateShardRouting
    assert!(resps[10].ok); // UpdateClusterSettings set
    assert!(resps[11].ok); // UpdateClusterSettings null remove
    assert!(resps[12].ok); // DeleteIndex

    assert!(!eng.index_exists("raft-idx"));
    let sm = store.state_snapshot();
    assert!(!sm.shard_routing.contains_key("raft-idx"));
    assert!(sm.persistent_settings.contains_key("cluster.routing.allocation.enable"));
    assert!(!sm.persistent_settings.contains_key("cluster.max_shards_per_node"));
    assert!(!sm.transient_settings.contains_key("indices.recovery.max_bytes_per_sec"));

    // Log reader, delete_conflict_logs_since, purge_logs_upto
    let mut reader = handle.get_log_reader().await;
    assert_eq!(reader.try_get_log_entries(1..=13).await.unwrap().len(), 13);
    handle.delete_conflict_logs_since(log_id(11)).await.unwrap();
    assert_eq!(reader.try_get_log_entries(1..=13).await.unwrap().len(), 10);
    handle.purge_logs_upto(log_id(5)).await.unwrap();
    let log_state = handle.get_log_state().await.unwrap();
    assert_eq!(log_state.last_purged_log_id, Some(log_id(5)));
    assert_eq!(log_state.last_log_id, Some(log_id(10)));

    // Build snapshot via get_snapshot_builder + begin_receiving_snapshot
    let mut builder = handle.get_snapshot_builder().await;
    let built = builder.build_snapshot().await.unwrap();
    let recv_buf = handle.begin_receiving_snapshot().await.unwrap();
    assert!(recv_buf.into_inner().is_empty());

    // Reopen RaftStore from disk -> exercises loading existing raft_log.json, cluster_state.json, raft_snapshot.json
    let reopened = RaftStore::open(dir.path(), eng.clone()).unwrap();
    assert_eq!(
        reopened.state_snapshot().last_applied_log,
        Some(log_id(13))
    );
    let mut handle2 = RaftStoreHandle(reopened);
    assert_eq!(
        handle2.get_log_state().await.unwrap().last_purged_log_id,
        Some(log_id(5))
    );
    assert!(handle2.get_current_snapshot().await.unwrap().is_some());

    // install_snapshot: invalid JSON returns StorageError
    assert!(
        handle2
            .install_snapshot(&built.meta, Box::new(Cursor::new(b"{bad-snap".to_vec())))
            .await
            .is_err()
    );

    // install_snapshot: valid snapshot containing an index missing from local engine materializes it!
    let mut snap_sm = ClusterStateMachineData::default();
    snap_sm.last_applied_log = Some(log_id(20));
    snap_sm.shard_routing.insert(
        "snap-materialized".into(),
        BTreeMap::from([
            (
                0,
                ShardAssignment {
                    primary_node: 1,
                    replica_nodes: vec![],
                },
            ),
            (
                1,
                ShardAssignment {
                    primary_node: 1,
                    replica_nodes: vec![],
                },
            ),
        ]),
    );
    let snap_bytes = serde_json::to_vec(&snap_sm).unwrap();
    let meta = SnapshotMeta {
        last_log_id: Some(log_id(20)),
        last_membership: StoredMembership::default(),
        snapshot_id: "1-20-9".into(),
    };
    handle2
        .install_snapshot(&meta, Box::new(Cursor::new(snap_bytes)))
        .await
        .unwrap();
    assert!(eng.index_exists("snap-materialized"));
    assert_eq!(eng.get_index("snap-materialized").unwrap().shards.len(), 2);

    // Persist IO error paths: block atomic_write_fsync by making `.json.tmp` a directory
    let raft_dir = dir.path().join("raft");
    let log_tmp = raft_dir.join("raft_log.json.tmp");
    std::fs::create_dir(&log_tmp).unwrap();
    assert!(handle2.save_vote(&Vote::new(2, 1)).await.is_err());
    std::fs::remove_dir(&log_tmp).unwrap();

    let sm_tmp = raft_dir.join("cluster_state.json.tmp");
    std::fs::create_dir(&sm_tmp).unwrap();
    assert!(handle2.apply_to_state_machine(&[]).await.is_err());
    std::fs::remove_dir(&sm_tmp).unwrap();

    let snap_tmp = raft_dir.join("raft_snapshot.json.tmp");
    std::fs::create_dir(&snap_tmp).unwrap();
    assert!(handle2.build_snapshot().await.is_err());
    std::fs::remove_dir(&snap_tmp).unwrap();
}

#[tokio::test]
async fn test_http_raft_network_rpcs_errors_and_default_startup() {
    #[derive(Clone, Copy)]
    enum StubMode {
        Ok,
        Http500,
        RemoteErr,
        BadJson,
    }
    let mode = Arc::new(parking_lot::RwLock::new(StubMode::Ok));
    let mode_srv = mode.clone();

    let app = Router::new()
        .fallback(
            move |State(m): State<Arc<parking_lot::RwLock<StubMode>>>, OriginalUri(uri): OriginalUri| async move {
                let cur = *m.read();
                match cur {
                    StubMode::Http500 => {
                        return (StatusCode::INTERNAL_SERVER_ERROR, "raft peer down")
                            .into_response();
                    }
                    StubMode::BadJson => {
                        return (StatusCode::OK, b"not-json".to_vec()).into_response();
                    }
                    StubMode::RemoteErr => {
                        let body = match uri.path() {
                            "/raft/install_snapshot" => {
                                let res: std::result::Result<
                                    InstallSnapshotResponse<NodeId>,
                                    RaftError<NodeId, InstallSnapshotError>,
                                > = Err(RaftError::Fatal(openraft::error::Fatal::Stopped));
                                serde_json::to_vec(&res).unwrap()
                            }
                            _ => {
                                let res: std::result::Result<
                                    VoteResponse<NodeId>,
                                    RaftError<NodeId>,
                                > = Err(RaftError::Fatal(openraft::error::Fatal::Stopped));
                                serde_json::to_vec(&res).unwrap()
                            }
                        };
                        return (StatusCode::OK, body).into_response();
                    }
                    StubMode::Ok => {}
                }
                let body = match uri.path() {
                    "/raft/append_entries" => {
                        let res: std::result::Result<
                            AppendEntriesResponse<NodeId>,
                            RaftError<NodeId>,
                        > = Ok(AppendEntriesResponse::Success);
                        serde_json::to_vec(&res).unwrap()
                    }
                    "/raft/vote" => {
                        let res: std::result::Result<VoteResponse<NodeId>, RaftError<NodeId>> =
                            Ok(VoteResponse::new(Vote::new(1, 1), None, true));
                        serde_json::to_vec(&res).unwrap()
                    }
                    "/raft/install_snapshot" => {
                        let res: std::result::Result<
                            InstallSnapshotResponse<NodeId>,
                            RaftError<NodeId, InstallSnapshotError>,
                        > = Ok(InstallSnapshotResponse {
                            vote: Vote::new(1, 1),
                        });
                        serde_json::to_vec(&res).unwrap()
                    }
                    _ => return (StatusCode::NOT_FOUND, "").into_response(),
                };
                (StatusCode::OK, body).into_response()
            },
        )
        .with_state(mode_srv);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut factory = HttpRaftNetworkFactory::default();
    let target_desc = NodeDescriptor {
        node_id: 2,
        node_name: "peer-2".into(),
        http_addr: "127.0.0.1:0".into(),
        transport_addr: addr.to_string(),
        roles: vec!["master".into()],
    };
    let mut client = factory.new_client(2, &target_desc).await;
    let opt = RPCOption::new(std::time::Duration::from_secs(2));

    // 1. Happy paths: append_entries, vote, install_snapshot
    let ae = client
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new(1, 1),
                prev_log_id: None,
                entries: vec![],
                leader_commit: None,
            },
            opt.clone(),
        )
        .await
        .unwrap();
    assert_eq!(ae, AppendEntriesResponse::Success);

    let vr = client
        .vote(VoteRequest::new(Vote::new(1, 1), None), opt.clone())
        .await
        .unwrap();
    assert!(vr.vote_granted);

    let isr = client
        .install_snapshot(
            InstallSnapshotRequest {
                vote: Vote::new(1, 1),
                meta: SnapshotMeta::default(),
                offset: 0,
                data: vec![],
                done: true,
            },
            opt.clone(),
        )
        .await
        .unwrap();
    assert_eq!(isr.vote, Vote::new(1, 1));

    // 2. HTTP 500 -> RPCError::Network
    *mode.write() = StubMode::Http500;
    let err_500 = client
        .vote(VoteRequest::new(Vote::new(1, 1), None), opt.clone())
        .await
        .unwrap_err();
    assert!(matches!(err_500, RPCError::Network(_)));

    // 3. RemoteError from peer RaftError
    *mode.write() = StubMode::RemoteErr;
    let err_rem = client
        .vote(VoteRequest::new(Vote::new(1, 1), None), opt.clone())
        .await
        .unwrap_err();
    assert!(matches!(err_rem, RPCError::RemoteError(_)));

    // 4. Invalid JSON body -> RPCError::Network
    *mode.write() = StubMode::BadJson;
    let err_json = client
        .vote(VoteRequest::new(Vote::new(1, 1), None), opt.clone())
        .await
        .unwrap_err();
    assert!(matches!(err_json, RPCError::Network(_)));

    // 5. Unreachable peer -> RPCError::Unreachable
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let mut bad_client = factory
        .new_client(
            99,
            &NodeDescriptor {
                node_id: 99,
                node_name: "dead".into(),
                http_addr: "127.0.0.1:0".into(),
                transport_addr: closed_addr.to_string(),
                roles: vec![],
            },
        )
        .await;
    let err_unreach = bad_client
        .vote(VoteRequest::new(Vote::new(1, 1), None), opt)
        .await
        .unwrap_err();
    assert!(matches!(err_unreach, RPCError::Unreachable(_)));

    // 6. start_raft_node with rpc_client = None uses default HttpRaftNetworkFactory::new()
    let dir = tempdir().unwrap();
    let eng = Arc::new(
        StorageEngine::open(NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    );
    let store = RaftStore::open(dir.path(), eng).unwrap();
    let raft = start_raft_node(1, "default-net-cluster", store, None, false)
        .await
        .unwrap();
    let _ = raft.shutdown().await;
}
