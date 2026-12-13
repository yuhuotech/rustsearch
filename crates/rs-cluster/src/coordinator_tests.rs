use super::*;
use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use rs_common::NodeConfig;
use rs_schema::ScriptSpec;
use serde_json::json;
use std::process::Command;
use tempfile::tempdir;

#[tokio::test]
async fn test_single_node_coordinator_crud_writes_queries_and_helpers() {
    let dir = tempdir().unwrap();
    let cfg = NodeConfig {
        node_id: 1,
        node_name: "sn-node-1".into(),
        cluster_name: "sn-cluster".into(),
        http_port: 31211,
        transport_port: 31111,
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let engine = Arc::new(StorageEngine::open(cfg).unwrap());
    let coord = ClusterCoordinator::start(engine).await.unwrap();
    assert!(coord.is_single_node());

    // 1. create_index default settings, duplicate error, update_mapping, update_aliases, delete_index
    coord
        .create_index("sn-idx", None, None, None)
        .await
        .unwrap();
    assert!(matches!(
        coord.create_index("sn-idx", None, None, None).await,
        Err(RsError::ResourceAlreadyExists(_))
    ));

    let mapping: IndexMapping =
        serde_json::from_value(json!({ "properties": { "count": { "type": "long" } } })).unwrap();
    coord.update_mapping("sn-idx", mapping.clone()).await.unwrap();
    assert!(matches!(
        coord.update_mapping("missing-idx", mapping).await,
        Err(RsError::MapperParsing(_))
    ));

    coord
        .update_aliases(vec![json!({ "add": { "index": "sn-idx", "alias": "sn-alias" } })])
        .await
        .unwrap();
    assert!(matches!(
        coord
            .update_aliases(vec![
                json!({ "add": { "index": "missing-idx", "alias": "bad" } })
            ])
            .await,
        Err(RsError::IllegalArgument(_))
    ));

    // create_index with invalid index name triggers Raft !resp.ok branch
    assert!(coord.create_index("../INVALID", None, None, None).await.is_err());

    // 2. Single-node put (auto-create), update (doc_as_upsert auto-create), script_update (upsert auto-create), delete
    let (_, _, put_out) = coord
        .distributed_put_doc(
            "sn-auto-put",
            "p1".into(),
            br#"{"v":1}"#.to_vec(),
            None,
            WriteOpType::Create,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(put_out.result, "created");

    let (_, _, upd_out) = coord
        .distributed_update_doc(
            "sn-auto-upd",
            "u1".into(),
            json!({ "v": 10 }),
            true,
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(upd_out.result, "created");

    let script = ScriptSpec::from_es_json(&json!({
        "source": "ctx._source.count += params.inc",
        "params": { "inc": 5 }
    }))
    .unwrap();
    let (_, _, scr_out) = coord
        .distributed_script_update_doc(
            "sn-auto-script",
            "s1".into(),
            script.clone(),
            Some(json!({ "count": 1 })),
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(scr_out.result, "created");
    let (_, _, scr_out2) = coord
        .distributed_script_update_doc(
            "sn-auto-script",
            "s1".into(),
            script,
            None,
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(scr_out2.result, "updated");
    let (_, got_s1) = coord
        .distributed_get_doc("sn-auto-script", "s1", None)
        .await
        .unwrap();
    let got_s1_json: Value = serde_json::from_slice(&got_s1.unwrap().source).unwrap();
    assert_eq!(got_s1_json["count"], 6);

    let (_, _, del_out) = coord
        .distributed_delete_doc("sn-auto-put", "p1".into(), None, None, None, true)
        .await
        .unwrap();
    assert_eq!(del_out.result, "deleted");

    // 3. Single-node bulk, search, count, refresh, forcemerge, rebalance_shards
    let bulk_res = coord
        .distributed_bulk(
            vec![
                BulkAction {
                    index: "sn-idx".into(),
                    id: "b1".into(),
                    routing: None,
                    request: ShardWriteRequest::Put {
                        id: "b1".into(),
                        source: br#"{"count":100}"#.to_vec(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
                BulkAction {
                    index: "sn-idx".into(),
                    id: "b2".into(),
                    routing: None,
                    request: ShardWriteRequest::Put {
                        id: "b2".into(),
                        source: br#"{"count":200}"#.to_vec(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(bulk_res.len(), 2);
    assert!(bulk_res.iter().all(|r| r.outcome.is_ok()));

    let search_resp = coord
        .distributed_search(
            "sn-idx",
            SearchRequest::from_es_json(&json!({ "query": { "match_all": {} } })).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search_resp.total_hits, 2);

    let (cnt, shards) = coord
        .distributed_count("sn-idx", QueryNode::MatchAll { boost: 1.0 }, 0)
        .await
        .unwrap();
    assert_eq!(cnt, 2);
    assert!(shards >= 1);

    // Write an unrefreshed doc so distributed_refresh flushes at least 1 segment
    coord
        .distributed_put_doc(
            "sn-idx",
            "b3".into(),
            br#"{"count":300}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            false,
        )
        .await
        .unwrap();
    assert!(coord.distributed_refresh(Some("sn-idx")).await.unwrap() >= 1);
    assert!(coord.distributed_forcemerge(Some("sn-idx"), 1).await.is_ok());
    assert_eq!(coord.rebalance_shards().await.unwrap(), 0);

    // 4. allocation_explain: invalid shard & unassigned replica
    assert!(matches!(
        coord.allocation_explain("sn-idx", 99, true),
        Err(RsError::IllegalArgument(_))
    ));
    let unass = coord.allocation_explain("sn-idx", 0, false).unwrap();
    assert_eq!(unass["current_state"], "unassigned");
    assert!(unass["current_node"].is_null());
    assert_eq!(unass["can_remain_on_current_node"], "no");

    // 5. delete_index (missing + existing)
    assert!(matches!(
        coord.delete_index("does-not-exist").await,
        Err(RsError::IndexNotFound(_))
    ));
    let deleted = coord.delete_index("sn-auto-put").await.unwrap();
    assert_eq!(deleted, vec!["sn-auto-put"]);

    // 6. Helper unit assertions: resolve_node_id, map_rpc_write_error, pick_live_shard_owner
    let sm = coord.store.state_snapshot();
    assert_eq!(resolve_node_id(&sm, "1").unwrap(), 1);
    assert_eq!(resolve_node_id(&sm, "sn-node-1").unwrap(), 1);
    assert_eq!(resolve_node_id(&sm, "node-1").unwrap(), 1);
    assert!(matches!(
        resolve_node_id(&sm, "unknown-node"),
        Err(RsError::IllegalArgument(_))
    ));

    assert!(matches!(
        ClusterCoordinator::map_rpc_write_error("i", "d1".into(), "version conflict: x".into()),
        RsError::VersionConflict { .. }
    ));
    assert!(matches!(
        ClusterCoordinator::map_rpc_write_error("i", "d1".into(), "doc not found in index".into()),
        RsError::DocumentMissing { .. }
    ));
    assert!(matches!(
        ClusterCoordinator::map_rpc_write_error("i", "d1".into(), "document_missing".into()),
        RsError::DocumentMissing { .. }
    ));
    assert!(matches!(
        ClusterCoordinator::map_rpc_write_error("i", "d1".into(), "other failure".into()),
        RsError::Internal(_)
    ));

    // pick_live_shard_owner: neither primary nor replica is self (1)
    let assign = ShardAssignment {
        primary_node: 2,
        replica_nodes: vec![3],
    };
    assert_eq!(coord.pick_live_shard_owner(&assign), 2);
    coord.unreachable_nodes.write().insert(2);
    assert_eq!(coord.pick_live_shard_owner(&assign), 3);
    coord.unreachable_nodes.write().insert(3);
    assert_eq!(coord.pick_live_shard_owner(&assign), 2);
    coord.unreachable_nodes.write().clear();
}

#[tokio::test]
async fn test_multi_node_ops_bulk_recovery_failover_reroute_and_rebalance() {
    let d1 = tempdir().unwrap();
    let d2 = tempdir().unwrap();
    let d3 = tempdir().unwrap();

    let make_cfg = |id: u64, tport: u16, hport: u16, dir: &std::path::Path, seeds: Vec<String>| {
        NodeConfig {
            node_id: id,
            node_name: format!("mn-node-{id}"),
            cluster_name: "mn-cluster".into(),
            http_port: hport,
            transport_port: tport,
            data_dir: dir.to_path_buf(),
            seed_nodes: seeds,
            ..Default::default()
        }
    };

    let c1 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(1, 31121, 31221, d1.path(), vec![])).unwrap(),
    ))
    .await
    .unwrap();
    let c2 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(
            2,
            31122,
            31222,
            d2.path(),
            vec!["127.0.0.1:31121".into()],
        ))
        .unwrap(),
    ))
    .await
    .unwrap();
    let c3 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_cfg(
            3,
            31123,
            31223,
            d3.path(),
            vec!["127.0.0.1:31121".into()],
        ))
        .unwrap(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(c1.cluster_nodes().len(), 3);
    let nodes_arr = [&c1, &c2, &c3];
    let coord_by_id = |nid: NodeId| -> &Arc<ClusterCoordinator> {
        nodes_arr.iter().find(|c| c.node_id == nid).unwrap()
    };

    // 1. Multi-node distributed_put_doc (auto-create + Create + VersionConflict + Index update)
    let (_, _, put1) = c2
        .distributed_put_doc(
            "mn-auto-put",
            "k1".into(),
            br#"{"v":1}"#.to_vec(),
            None,
            WriteOpType::Create,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(put1.result, "created");

    // Duplicate Create on multi-node must return VersionConflict (409) with preserved doc id!
    let dup_err = c3
        .distributed_put_doc(
            "mn-auto-put",
            "k1".into(),
            br#"{"v":2}"#.to_vec(),
            None,
            WriteOpType::Create,
            None,
            None,
            true,
        )
        .await
        .unwrap_err();
    match dup_err {
        RsError::VersionConflict { id, .. } => assert_eq!(id, "k1"),
        other => panic!("expected VersionConflict, got {other:?}"),
    }

    let (_, _, put2) = c3
        .distributed_put_doc(
            "mn-auto-put",
            "k1".into(),
            br#"{"v":3}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(put2.result, "updated");

    // 2. Multi-node distributed_update_doc (auto-create upsert + DocumentMissing with preserved id)
    let (_, _, u_created) = c2
        .distributed_update_doc(
            "mn-auto-upd",
            "u1".into(),
            json!({ "x": 1 }),
            true,
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(u_created.result, "created");

    let miss_err = c3
        .distributed_update_doc(
            "mn-auto-upd",
            "u-missing".into(),
            json!({ "x": 2 }),
            false,
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap_err();
    match miss_err {
        RsError::DocumentMissing { index, id } => {
            assert_eq!(index, "mn-auto-upd");
            assert_eq!(id, "u-missing");
        }
        other => panic!("expected DocumentMissing, got {other:?}"),
    }

    // 3. Multi-node distributed_script_update_doc (auto-create upsert + remote script execution)
    let script = ScriptSpec::from_es_json(&json!({
        "source": "ctx._source.score += params.delta",
        "params": { "delta": 7 }
    }))
    .unwrap();
    let (_, _, sc1) = c3
        .distributed_script_update_doc(
            "mn-auto-script",
            "s1".into(),
            script.clone(),
            Some(json!({ "score": 3 })),
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(sc1.result, "created");
    let (_, _, sc2) = c2
        .distributed_script_update_doc(
            "mn-auto-script",
            "s1".into(),
            script.clone(),
            None,
            None,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(sc2.result, "updated");

    // 4. Multi-node distributed_bulk covering all 4 ShardWriteRequest variants + early_errors + item error
    let bulk_actions = vec![
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b1".into(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: "b1".into(),
                source: br#"{"n":1}"#.to_vec(),
                op_type: WriteOpType::Create,
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        // Duplicate Create on same doc triggers item-level VersionConflict
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b1".into(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: "b1".into(),
                source: br#"{"n":2}"#.to_vec(),
                op_type: WriteOpType::Create,
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b2".into(),
            routing: None,
            request: ShardWriteRequest::Update {
                id: "b2".into(),
                doc_patch: json!({ "n": 20 }),
                doc_as_upsert: true,
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b3".into(),
            routing: None,
            request: ShardWriteRequest::ScriptUpdate {
                id: "b3".into(),
                script,
                upsert: Some(json!({ "score": 10 })),
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b1".into(),
            routing: None,
            request: ShardWriteRequest::Delete {
                id: "b1".into(),
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        BulkAction {
            index: "mn-bulk-auto".into(),
            id: "b-never-existed".into(),
            routing: None,
            request: ShardWriteRequest::Delete {
                id: "b-never-existed".into(),
                if_seq_no: None,
                if_primary_term: None,
            },
        },
        // Delete on nonexistent index is NOT auto-created -> early_errors path
        BulkAction {
            index: "mn-nonexistent-bulk".into(),
            id: "x1".into(),
            routing: None,
            request: ShardWriteRequest::Delete {
                id: "x1".into(),
                if_seq_no: None,
                if_primary_term: None,
            },
        },
    ];
    let bulk_out = c2.distributed_bulk(bulk_actions, true).await.unwrap();
    assert_eq!(bulk_out.len(), 7);
    assert_eq!(bulk_out[0].outcome.as_ref().unwrap().result, "created");
    assert!(matches!(bulk_out[1].outcome, Err(RsError::VersionConflict { .. })));
    assert_eq!(bulk_out[2].outcome.as_ref().unwrap().result, "created");
    assert_eq!(bulk_out[3].outcome.as_ref().unwrap().result, "created");
    assert_eq!(bulk_out[4].outcome.as_ref().unwrap().result, "deleted");
    assert_eq!(bulk_out[5].outcome.as_ref().unwrap().result, "not_found");
    assert!(bulk_out[6].outcome.is_err());

    // 5. Guaranteed remote /rpc/shard_get (found & not_found) on a 1-shard, 0-replica index
    let mut s_0rep = IndexSettings::default();
    s_0rep.number_of_shards = 1;
    s_0rep.number_of_replicas = 0;
    c1.create_index("mn-0rep-get", Some(s_0rep), None, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    c1.distributed_put_doc(
        "mn-0rep-get",
        "g1".into(),
        br#"{"val":"remote-ok"}"#.to_vec(),
        None,
        WriteOpType::Index,
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let owner_0 = c1.store.state_snapshot().shard_routing["mn-0rep-get"][&0].primary_node;
    let non_owner = nodes_arr.iter().find(|c| c.node_id != owner_0).unwrap();
    let (_, found_doc) = non_owner
        .distributed_get_doc("mn-0rep-get", "g1", None)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&found_doc.unwrap().source).contains("remote-ok"));
    let (_, missing_doc) = non_owner
        .distributed_get_doc("mn-0rep-get", "g-nope", None)
        .await
        .unwrap();
    assert!(missing_doc.is_none());
    assert!(
        non_owner
            .handle_local_shard_get_rpc(ShardGetRpcReq {
                index: "mn-0rep-get".into(),
                shard_id: 99,
                id: "g1".into(),
            })
            .is_err()
    );

    // 6. Multi-node distributed_count, distributed_refresh, distributed_forcemerge
    let mut s_3sh = IndexSettings::default();
    s_3sh.number_of_shards = 3;
    s_3sh.number_of_replicas = 0;
    c1.create_index("mn-cnt", Some(s_3sh), None, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    for i in 0..9 {
        c2.distributed_put_doc(
            "mn-cnt",
            format!("d{i}"),
            format!(r#"{{"i":{i}}}"#).into_bytes(),
            None,
            WriteOpType::Index,
            None,
            None,
            false,
        )
        .await
        .unwrap();
    }
    assert!(c1.distributed_refresh(Some("mn-cnt")).await.unwrap() >= 3);
    let (cnt, total_sh) = c3
        .distributed_count("mn-cnt", QueryNode::MatchAll { boost: 1.0 }, 0)
        .await
        .unwrap();
    assert_eq!(cnt, 9);
    assert_eq!(total_sh, 3);
    assert!(c1.distributed_forcemerge(Some("mn-cnt"), 1).await.is_ok());

    // 7. Multi-node update_mapping, update_aliases, delete_index through follower
    let map_upd: IndexMapping =
        serde_json::from_value(json!({ "properties": { "tag": { "type": "keyword" } } })).unwrap();
    c2.update_mapping("mn-cnt", map_upd).await.unwrap();
    c2.update_aliases(vec![json!({ "add": { "index": "mn-cnt", "alias": "mn-cnt-alias" } })])
        .await
        .unwrap();
    let del_names = c2.delete_index("mn-auto-script").await.unwrap();
    assert_eq!(del_names, vec!["mn-auto-script"]);

    // 8. Reroute: non-object skip, allocate_replica, move replica, move remote->local, move empty, same-node
    let mut s_rr = IndexSettings::default();
    s_rr.number_of_shards = 2;
    s_rr.number_of_replicas = 0;
    c1.create_index("mn-rr", Some(s_rr), None, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    c1.distributed_put_doc(
        "mn-rr",
        "r0".into(),
        br#"{"k":"v"}"#.to_vec(),
        Some("r0"),
        WriteOpType::Index,
        None,
        None,
        true,
    )
    .await
    .unwrap();
    let p_rr0 = c1.store.state_snapshot().shard_routing["mn-rr"][&0].primary_node;
    let rep_a = if p_rr0 == 1 { 2 } else { 1 };
    let rep_b = 6 - p_rr0 - rep_a; // the third node in {1,2,3}

    // allocate_replica on shard 0 to rep_a
    let alloc_res = c1
        .reroute(&[
            json!("non-object-skipped"),
            json!({
                "allocate_replica": {
                    "index": "mn-rr",
                    "shard": 0,
                    "node": format!("mn-node-{rep_a}")
                }
            }),
        ])
        .await
        .unwrap();
    assert_eq!(alloc_res["moved_shards"], 1);
    assert!(
        c1.store.state_snapshot().shard_routing["mn-rr"][&0]
            .replica_nodes
            .contains(&rep_a)
    );
    // allocation_explain for replica now reports "started"
    let rep_exp = c1.allocation_explain("mn-rr", 0, false).unwrap();
    assert_eq!(rep_exp["current_state"], "started");

    // move replica from rep_a -> rep_b (exercises replica move branch!)
    let mv_rep = c1
        .reroute(&[json!({
            "move": {
                "index": "mn-rr",
                "shard": 0,
                "from_node": format!("mn-node-{rep_a}"),
                "to_node": format!("mn-node-{rep_b}")
            }
        })])
        .await
        .unwrap();
    assert_eq!(mv_rep["moved_shards"], 1);
    let r_after = c1.store.state_snapshot().shard_routing["mn-rr"][&0]
        .replica_nodes
        .clone();
    assert!(r_after.contains(&rep_b) && !r_after.contains(&rep_a));

    // move primary from remote node TO self (c1) + same-node no-op move + empty shard move
    let p_rr1 = c1.store.state_snapshot().shard_routing["mn-rr"][&1].primary_node;
    let dst_coord = if p_rr1 == 1 { &c2 } else { &c1 };
    let mv_to_self = dst_coord
        .reroute(&[
            json!({
                "move": {
                    "index": "mn-rr",
                    "shard": 1,
                    "from_node": format!("mn-node-{p_rr1}"),
                    "to_node": dst_coord.self_desc.node_name
                }
            }),
            json!({
                "move": {
                    "index": "mn-rr",
                    "shard": 1,
                    "from_node": dst_coord.self_desc.node_name,
                    "to_node": dst_coord.self_desc.node_name
                }
            }),
        ])
        .await
        .unwrap();
    assert_eq!(mv_to_self["moved_shards"], 2);

    // allocate_replica missing-field / missing-index error branches
    assert!(
        c1.reroute(&[json!({ "allocate_replica": { "shard": 0, "node": "mn-node-1" } })])
            .await
            .is_err()
    );
    assert!(
        c1.reroute(&[json!({ "allocate_replica": { "index": "mn-rr", "node": "mn-node-1" } })])
            .await
            .is_err()
    );
    assert!(
        c1.reroute(&[json!({ "allocate_replica": { "index": "mn-rr", "shard": 0 } })])
            .await
            .is_err()
    );
    assert!(
        c1.reroute(&[json!({ "allocate_replica": { "index": "no-such-idx", "shard": 0, "node": "mn-node-1" } })])
            .await
            .is_err()
    );

    // 9. Rebalance shards: stack all 6 primaries on node 1, then rebalance evenly!
    let mut s_6 = IndexSettings::default();
    s_6.number_of_shards = 6;
    s_6.number_of_replicas = 0;
    c1.create_index("mn-rebal", Some(s_6), None, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    for sid in 0..6u32 {
        c1.propose_command(ClusterCommand::UpdateShardRouting {
            index: "mn-rebal".into(),
            shard_id: sid,
            assignment: ShardAssignment {
                primary_node: 1,
                replica_nodes: vec![],
            },
            primary_term: 1,
        })
        .await
        .unwrap();
    }
    let moved_cnt = c1.rebalance_shards().await.unwrap();
    assert!(moved_cnt > 0, "expected overloaded node 1 to shed primaries");
    // Second rebalance when balanced returns 0
    assert_eq!(c1.rebalance_shards().await.unwrap(), 0);

    // 10. Peer Recovery (recover_replica_from_primary + check_and_failover_once recovery callback)
    let mut s_ha = IndexSettings::default();
    s_ha.number_of_shards = 1;
    s_ha.number_of_replicas = 1;
    c1.create_index("mn-ha", Some(s_ha), None, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let ha_assign = c1.store.state_snapshot().shard_routing["mn-ha"][&0].clone();
    let p_ha = ha_assign.primary_node;
    let r_ha = ha_assign.replica_nodes[0];
    let primary_coord = coord_by_id(p_ha);
    let replica_coord = coord_by_id(r_ha);

    // Write directly to primary's local engine (bypassing replica sync) so replica lags behind
    primary_coord
        .engine
        .index_doc(
            "mn-ha",
            "missed-1".into(),
            br#"{"v":"caught-up-1"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    assert!(
        replica_coord
            .engine
            .get_doc("mn-ha", "missed-1", None)
            .unwrap()
            .1
            .is_none()
    );

    let recovered = replica_coord
        .recover_replica_from_primary("mn-ha", 0, p_ha)
        .await
        .unwrap();
    assert_eq!(recovered, 1);
    assert!(
        replica_coord
            .engine
            .get_doc("mn-ha", "missed-1", None)
            .unwrap()
            .1
            .is_some()
    );
    // Already caught up -> 0
    assert_eq!(
        replica_coord
            .recover_replica_from_primary("mn-ha", 0, p_ha)
            .await
            .unwrap(),
        0
    );
    // Self as primary -> 0; unknown primary / bad shard -> error
    assert_eq!(
        primary_coord
            .recover_replica_from_primary("mn-ha", 0, p_ha)
            .await
            .unwrap(),
        0
    );
    assert!(
        replica_coord
            .recover_replica_from_primary("mn-ha", 0, 999)
            .await
            .is_err()
    );
    assert!(
        replica_coord
            .recover_replica_from_primary("mn-ha", 99, p_ha)
            .await
            .is_err()
    );

    // Trigger recovery via check_and_failover_once when primary transitions dead -> alive
    primary_coord
        .engine
        .index_doc(
            "mn-ha",
            "missed-2".into(),
            br#"{"v":"caught-up-2"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    replica_coord.unreachable_nodes.write().insert(p_ha);
    let _ = replica_coord.check_and_failover_once().await.unwrap();
    assert!(!replica_coord.unreachable_nodes.read().contains(&p_ha));
    assert!(
        replica_coord
            .engine
            .get_doc("mn-ha", "missed-2", None)
            .unwrap()
            .1
            .is_some()
    );

    // 11. Failover primary promotion after 3 consecutive ping failures to a dead node
    let closed_sock = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = closed_sock.local_addr().unwrap();
    drop(closed_sock);
    let leader_id = c1.current_leader_id().unwrap();
    let leader_coord = coord_by_id(leader_id);

    leader_coord
        .propose_command(ClusterCommand::RegisterNode(NodeDescriptor {
            node_id: 4,
            node_name: "dead-node-4".into(),
            http_addr: "127.0.0.1:0".into(),
            transport_addr: dead_addr.to_string(),
            roles: vec!["data".into()],
        }))
        .await
        .unwrap();
    leader_coord
        .propose_command(ClusterCommand::UpdateShardRouting {
            index: "mn-ha".into(),
            shard_id: 0,
            assignment: ShardAssignment {
                primary_node: 4,
                replica_nodes: vec![1],
            },
            primary_term: 1,
        })
        .await
        .unwrap();

    // 3 consecutive failed pings mark node 4 dead and promote replica 1 to primary with term 2
    assert_eq!(leader_coord.check_and_failover_once().await.unwrap(), 0);
    assert_eq!(leader_coord.check_and_failover_once().await.unwrap(), 0);
    let promoted = leader_coord.check_and_failover_once().await.unwrap();
    assert!(promoted >= 1);
    let new_assign = leader_coord.store.state_snapshot().shard_routing["mn-ha"][&0].clone();
    assert_eq!(new_assign.primary_node, 1);
    assert_eq!(
        leader_coord.store.state_snapshot().shard_primary_terms["mn-ha"][&0],
        2
    );

    // Primary write with unreachable replica (node 4) still succeeds and logs replica sync warning
    let (_, _, warn_out) = c1
        .distributed_put_doc(
            "mn-ha",
            "rep-warn-1".into(),
            br#"{"v":"ok-despite-dead-replica"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(warn_out.result, "created");

    // 12. Bulk shard-level RPC failure when primary_node is missing from cluster state
    leader_coord
        .propose_command(ClusterCommand::UpdateShardRouting {
            index: "mn-0rep-get".into(),
            shard_id: 0,
            assignment: ShardAssignment {
                primary_node: 777,
                replica_nodes: vec![],
            },
            primary_term: 1,
        })
        .await
        .unwrap();
    let bulk_fail = leader_coord
        .distributed_bulk(
            vec![BulkAction {
                index: "mn-0rep-get".into(),
                id: "fail-1".into(),
                routing: None,
                request: ShardWriteRequest::Put {
                    id: "fail-1".into(),
                    source: br#"{"a":1}"#.to_vec(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            }],
            false,
        )
        .await
        .unwrap();
    assert!(bulk_fail[0].outcome.is_err());
}

fn generate_ephemeral_tls_bundle(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let ca_key = dir.join("ca.key");
    let ca_pem = dir.join("ca.pem");
    let node_key = dir.join("node.key");
    let node_csr = dir.join("node.csr");
    let node_pem = dir.join("node.pem");
    let ext_cnf = dir.join("ext.cnf");

    std::fs::write(
        &ext_cnf,
        "basicConstraints=CA:FALSE\n\
         subjectAltName=IP:127.0.0.1,DNS:localhost\n\
         keyUsage=digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth,clientAuth\n",
    )
    .unwrap();

    let st1 = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            ca_key.to_str().unwrap(),
            "-out",
            ca_pem.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=rs-test-ca",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ])
        .output()
        .expect("openssl must be available");
    assert!(st1.status.success(), "openssl CA gen failed: {}", String::from_utf8_lossy(&st1.stderr));

    let st2 = Command::new("openssl")
        .args([
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            node_key.to_str().unwrap(),
            "-out",
            node_csr.to_str().unwrap(),
            "-subj",
            "/CN=127.0.0.1",
        ])
        .output()
        .unwrap();
    assert!(st2.status.success(), "openssl CSR gen failed: {}", String::from_utf8_lossy(&st2.stderr));

    let st3 = Command::new("openssl")
        .args([
            "x509",
            "-req",
            "-in",
            node_csr.to_str().unwrap(),
            "-CA",
            ca_pem.to_str().unwrap(),
            "-CAkey",
            ca_key.to_str().unwrap(),
            "-CAcreateserial",
            "-out",
            node_pem.to_str().unwrap(),
            "-days",
            "1",
            "-extfile",
            ext_cnf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(st3.status.success(), "openssl sign failed: {}", String::from_utf8_lossy(&st3.stderr));

    (ca_pem, node_pem, node_key)
}

#[tokio::test]
async fn test_transport_tls_mtls_validation_and_real_https_cluster() {
    let dir = tempdir().unwrap();
    let (ca_pem, node_pem, node_key) = generate_ephemeral_tls_bundle(dir.path());
    let empty_pem = dir.path().join("empty.pem");
    std::fs::write(&empty_pem, b"").unwrap();
    let bad_pem = dir.path().join("bad.pem");
    std::fs::write(&bad_pem, b"not a pem").unwrap();

    // 1. Client TLS/mTLS validation errors
    let mut c_only_cert = NodeConfig::default();
    c_only_cert.transport_tls_cert_path = Some(node_pem.clone());
    assert!(matches!(
        build_transport_client(&c_only_cert),
        Err(RsError::IllegalArgument(_))
    ));

    let mut c_only_ca = NodeConfig::default();
    c_only_ca.transport_tls_ca_path = Some(ca_pem.clone());
    assert!(matches!(
        build_transport_client(&c_only_ca),
        Err(RsError::IllegalArgument(_))
    ));

    // 2. Server TLS/mTLS validation errors & valid builders (with and without CA)
    assert!(matches!(
        build_transport_server_tls(&empty_pem, &node_key, None),
        Err(RsError::IllegalArgument(_))
    ));
    assert!(build_transport_server_tls(&node_pem, &bad_pem, None).is_err());
    assert!(matches!(
        build_transport_server_tls(&node_pem, &node_key, Some(&empty_pem)),
        Err(RsError::IllegalArgument(_))
    ));
    assert!(build_transport_server_tls(&node_pem, &node_key, None).is_ok());
    assert!(build_transport_server_tls(&node_pem, &node_key, Some(&ca_pem)).is_ok());

    // 3. Self-signed TLS client & coordinator (no separate CA)
    let self_key = dir.path().join("self.key");
    let self_pem = dir.path().join("self.pem");
    let st_self = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            self_key.to_str().unwrap(),
            "-out",
            self_pem.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "basicConstraints=CA:FALSE",
            "-addext",
            "subjectAltName=IP:127.0.0.1,DNS:localhost",
            "-addext",
            "keyUsage=digitalSignature,keyEncipherment",
            "-addext",
            "extendedKeyUsage=serverAuth,clientAuth",
        ])
        .output()
        .unwrap();
    assert!(st_self.status.success());

    let d_tls = tempdir().unwrap();
    let cfg_tls = NodeConfig {
        node_id: 1,
        node_name: "tls-node-1".into(),
        cluster_name: "tls-cluster".into(),
        http_port: 31231,
        transport_port: 31131,
        data_dir: d_tls.path().to_path_buf(),
        transport_tls_cert_path: Some(self_pem),
        transport_tls_key_path: Some(self_key),
        ..Default::default()
    };
    let coord_tls = ClusterCoordinator::start(Arc::new(StorageEngine::open(cfg_tls).unwrap()))
        .await
        .unwrap();
    assert!(coord_tls.transport_tls);
    assert_eq!(coord_tls.transport_scheme(), "https");
    let ping_resp = coord_tls
        .rpc_client
        .get(format!("https://{}/rpc/ping", coord_tls.self_desc.transport_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(ping_resp.status(), reqwest::StatusCode::OK);

    // 4. Two-node mTLS cluster (with CA + client cert verification!)
    let d_m1 = tempdir().unwrap();
    let d_m2 = tempdir().unwrap();
    let make_mtls = |id: u64, tport: u16, hport: u16, data_dir: &std::path::Path, seeds: Vec<String>| {
        NodeConfig {
            node_id: id,
            node_name: format!("mtls-node-{id}"),
            cluster_name: "mtls-cluster".into(),
            http_port: hport,
            transport_port: tport,
            data_dir: data_dir.to_path_buf(),
            seed_nodes: seeds,
            transport_tls_cert_path: Some(node_pem.clone()),
            transport_tls_key_path: Some(node_key.clone()),
            transport_tls_ca_path: Some(ca_pem.clone()),
            ..Default::default()
        }
    };
    let m1 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_mtls(1, 31132, 31232, d_m1.path(), vec![])).unwrap(),
    ))
    .await
    .unwrap();
    let m2 = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(make_mtls(
            2,
            31133,
            31233,
            d_m2.path(),
            vec!["127.0.0.1:31132".into()],
        ))
        .unwrap(),
    ))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(m1.cluster_nodes().len(), 2);
    assert_eq!(m2.cluster_nodes().len(), 2);
}

#[tokio::test]
async fn test_coordinator_cold_store_init_error_rpc_http_error_and_join_seed_failure() {
    // 1. Invalid cold_store_uri endpoint fails ClusterCoordinator::start
    let d_bad = tempdir().unwrap();
    let bad_cfg = NodeConfig {
        node_id: 1,
        node_name: "bad-cold".into(),
        http_port: 31240,
        transport_port: 31140,
        data_dir: d_bad.path().to_path_buf(),
        cold_store_uri: Some("s3://bucket/prefix".into()),
        s3_endpoint: Some("ftp://invalid-scheme".into()),
        ..Default::default()
    };
    assert!(
        ClusterCoordinator::start(Arc::new(StorageEngine::open(bad_cfg).unwrap()))
            .await
            .is_err()
    );

    // 2. Local HTTP 500 stub for send_bincode_rpc_static error & join_seed_cluster failure
    let app = Router::new().fallback(|| async {
        (StatusCode::INTERNAL_SERVER_ERROR, "peer error body").into_response()
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stub_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = reqwest::Client::new();
    let rpc_err = send_bincode_rpc_static::<Value, Value>(
        &client,
        "http",
        &stub_addr.to_string(),
        "/rpc/test",
        &json!({ "a": 1 }),
    )
    .await
    .unwrap_err();
    assert!(rpc_err.to_string().contains("HTTP 500"));

    // 3. join_seed_cluster retries against both HTTP-500 seed and unreachable closed port, then errors
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);

    let d_join = tempdir().unwrap();
    let coord = ClusterCoordinator::start(Arc::new(
        StorageEngine::open(NodeConfig {
            node_id: 1,
            node_name: "join-err-node".into(),
            http_port: 31241,
            transport_port: 31141,
            data_dir: d_join.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap(),
    ))
    .await
    .unwrap();

    let join_err = coord
        .join_seed_cluster(&[stub_addr.to_string(), closed_addr.to_string()])
        .await
        .unwrap_err();
    assert!(join_err.to_string().contains("failed to join seed cluster"));
}
