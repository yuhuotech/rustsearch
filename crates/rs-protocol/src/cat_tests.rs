use super::*;
use crate::test_support::TestHarness;
use axum::http::{Method, StatusCode};
use rs_cluster::{ClusterCommand, NodeDescriptor, ShardAssignment};
use serde_json::{Value, json};
use std::sync::atomic::Ordering as AtomicOrdering;

#[tokio::test]
async fn test_cat_helpers_sorting_projection_formatting_and_text_alignment() {
    // CatParams::show_header branches (line 27)
    assert!(!CatParams::default().show_header());
    assert!(CatParams { v: Some("".into()), ..Default::default() }.show_header());
    assert!(CatParams { v: Some("true".into()), ..Default::default() }.show_header());
    assert!(!CatParams { v: Some("false".into()), ..Default::default() }.show_header());
    assert!(!CatParams { v: Some("0".into()), ..Default::default() }.show_header());

    // parse_cat_sortable_number all branches (lines 39, 42-45, 63-65)
    assert_eq!(parse_cat_sortable_number(""), None);
    assert_eq!(parse_cat_sortable_number("   "), None);
    assert_eq!(parse_cat_sortable_number("42.5"), Some(42.5));
    assert_eq!(parse_cat_sortable_number("NaN"), None);
    assert_eq!(parse_cat_sortable_number("inf"), None);
    assert_eq!(parse_cat_sortable_number("1tb"), Some(1024.0_f64.powi(4)));
    assert_eq!(parse_cat_sortable_number("2gb"), Some(2.0 * 1024.0_f64.powi(3)));
    assert_eq!(parse_cat_sortable_number("3mb"), Some(3.0 * 1024.0_f64.powi(2)));
    assert_eq!(parse_cat_sortable_number("4kb"), Some(4.0 * 1024.0));
    assert_eq!(parse_cat_sortable_number("50ms"), Some(50.0));
    assert_eq!(parse_cat_sortable_number("8b"), Some(8.0));
    assert_eq!(parse_cat_sortable_number("2s"), Some(2_000.0));
    assert_eq!(parse_cat_sortable_number("3m"), Some(180_000.0));
    assert_eq!(parse_cat_sortable_number("1h"), Some(3_600_000.0));
    assert_eq!(parse_cat_sortable_number("abcgb"), None);
    assert_eq!(parse_cat_sortable_number("infgb"), None);
    assert_eq!(parse_cat_sortable_number("plain_text"), None);

    // format_bytes all magnitude tiers (lines 73, 75, 79)
    assert_eq!(format_bytes(512), "512b");
    assert_eq!(format_bytes(2048), "2.0kb");
    assert_eq!(format_bytes(3 * 1024 * 1024), "3.0mb");
    assert_eq!(format_bytes(2 * 1024 * 1024 * 1024), "2.0gb");

    // render_cat_table: empty sort token, implicit asc, desc, tie-break Ordering::Equal,
    // unknown ?h= fallback to all headers (lines 93, 97, 116, 118, 133)
    let params = CatParams {
        format: Some("json".into()),
        v: None,
        h: Some("unknown_col_only".into()),
        s: Some(" , score:desc , name ".into()),
    };
    let rows = vec![
        vec!["b".into(), "10".into()],
        vec!["a".into(), "10".into()],
        vec!["a".into(), "10".into()],
        vec!["c".into(), "20".into()],
    ];
    let resp = render_cat_table(&["name", "score"], rows, &params);
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let arr: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(arr.len(), 4);
    assert_eq!(arr[0]["name"], "c");
    assert_eq!(arr[1]["name"], "a");
    assert_eq!(arr[2]["name"], "a");
    assert_eq!(arr[3]["name"], "b");

    // Plain-text output with ?v=true where value is wider than header -> header padding (lines 188-189, 192)
    let txt_params = CatParams {
        format: None,
        v: Some("true".into()),
        h: Some("k,val".into()),
        s: None,
    };
    let resp_txt = render_cat_table(
        &["k", "val"],
        vec![vec!["very_long_key".into(), "999999".into()]],
        &txt_params,
    );
    assert_eq!(
        resp_txt.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );
    let txt = String::from_utf8(
        axum::body::to_bytes(resp_txt.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let lines: Vec<&str> = txt.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].starts_with("k "));
    assert_eq!(lines[0].chars().count(), lines[1].chars().count());
}

#[tokio::test]
async fn test_cat_all_14_endpoints_patterns_routing_cold_segments_and_tasks() {
    let h = TestHarness::new().await;

    // 1. Create indices, aliases, templates, docs (with flush/refresh so segments exist), and a closed index
    let (st, _) = h
        .send(
            Method::PUT,
            "/alpha",
            Some(json!({
                "settings": { "number_of_shards": 1, "number_of_replicas": 1 },
                "mappings": {
                    "properties": {
                        "title": { "type": "text" },
                        "category": { "type": "keyword" }
                    }
                },
                "aliases": { "alpha_alias": {} }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h
        .send(
            Method::PUT,
            "/alpha/_doc/1?refresh=true",
            Some(json!({ "title": "hello world", "category": "news" })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = h.send(Method::PUT, "/beta", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h.send(Method::POST, "/beta/_close", None).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(
            Method::PUT,
            "/_index_template/tpl_logs",
            Some(json!({ "index_patterns": ["logs-*"], "priority": 10 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    // Before shard_routing is populated, /_cat/allocation hits the `shard_cnt == 0` fallback (line 520)
    let (st, alloc_fallback) = h
        .send(Method::GET, "/_cat/allocation?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!alloc_fallback.as_array().unwrap().is_empty());

    // Register a second node & shard routing (primary on node 1, replica on node 2) via Raft
    let self_id = h.state.coord.node_id;
    let peer_id = self_id + 1;
    h.state
        .coord
        .propose_command(ClusterCommand::RegisterNode(NodeDescriptor {
            node_id: peer_id,
            node_name: "node-peer".into(),
            http_addr: "127.0.0.1:19200".into(),
            transport_addr: "127.0.0.1:19300".into(),
            roles: vec!["data".into()],
        }))
        .await
        .unwrap();
    h.state
        .coord
        .propose_command(ClusterCommand::UpdateShardRouting {
            index: "alpha".into(),
            shard_id: 0,
            assignment: ShardAssignment {
                primary_node: self_id,
                replica_nodes: vec![peer_id],
            },
            primary_term: 1,
        })
        .await
        .unwrap();

    // Mark a segment on `alpha` as cold-archived so /_cat/segments covers the `"cold"` branch (line 591)
    let alpha_handle = h.state.engine.get_index("alpha").unwrap();
    for seg in alpha_handle.shards[0].segments_snapshot().iter() {
        seg.is_cold_archived.store(true, AtomicOrdering::Relaxed);
    }

    // Start an active task so /_cat/tasks exercises row formatting (lines 732-742)
    let task_id = h
        .state
        .coord
        .tasks
        .start_task("indices:monitor/test", "cat task test", true);

    // Exercise ALL 14 _cat endpoints + pattern variants in JSON and plain-text `?v` modes
    // 1. /_cat/indices & /_cat/indices/{index}
    let (st, idxs) = h
        .send(Method::GET, "/_cat/indices?format=json&s=index:asc", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(idxs.as_array().unwrap().len(), 2);
    let (st, idxs_pat) = h
        .send(Method::GET, "/_cat/indices/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(idxs_pat.as_array().unwrap().len(), 1);
    assert_eq!(idxs_pat[0]["index"], "alpha");
    let (st, _, idxs_txt) = h.send_text(Method::GET, "/_cat/indices?v&h=index,status").await;
    assert_eq!(st, StatusCode::OK);
    assert!(idxs_txt.contains("index"));
    assert!(idxs_txt.contains("alpha"));
    assert!(idxs_txt.contains("close"));

    // 2. /_cat/health
    let (st, health_j) = h.send(Method::GET, "/_cat/health?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(health_j[0]["status"], "green");
    let (st, _, health_txt) = h.send_text(Method::GET, "/_cat/health?v").await;
    assert_eq!(st, StatusCode::OK);
    assert!(health_txt.contains("epoch"));

    // 3. /_cat/shards & /_cat/shards/{index} (live primary + live replica, then dead replica & dead primary)
    let (st, shards_j) = h.send(Method::GET, "/_cat/shards?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    let shards_arr = shards_j.as_array().unwrap();
    assert!(shards_arr.iter().any(|r| r["prirep"] == "p" && r["state"] == "STARTED"));
    assert!(shards_arr.iter().any(|r| r["prirep"] == "r" && r["state"] == "STARTED"));

    // Mark peer_id unreachable -> replica becomes UNASSIGNED; mark self_id unreachable -> primary UNASSIGNED
    h.state.coord.unreachable_nodes.write().insert(peer_id);
    let (st, shards_pat) = h
        .send(Method::GET, "/_cat/shards/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        shards_pat
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["prirep"] == "r" && r["state"] == "UNASSIGNED")
    );
    h.state.coord.unreachable_nodes.write().insert(self_id);
    let (st, shards_dead_p) = h
        .send(Method::GET, "/_cat/shards/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        shards_dead_p
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["prirep"] == "p" && r["state"] == "UNASSIGNED")
    );
    h.state.coord.unreachable_nodes.write().clear();

    // 4. /_cat/count & /_cat/count/{index}
    let (st, cnt_all) = h.send(Method::GET, "/_cat/count?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt_all[0]["count"], "1");
    let (st, cnt_pat) = h
        .send(Method::GET, "/_cat/count/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt_pat[0]["count"], "1");

    // 5. /_cat/aliases
    let (st, aliases_j) = h.send(Method::GET, "/_cat/aliases?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(aliases_j[0]["alias"], "alpha_alias");
    assert_eq!(aliases_j[0]["index"], "alpha");

    // 6. /_cat/nodes (leader '*' and non-leader '-')
    let (st, nodes_j) = h.send(Method::GET, "/_cat/nodes?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    let nodes_arr = nodes_j.as_array().unwrap();
    assert_eq!(nodes_arr.len(), 2);
    assert!(nodes_arr.iter().any(|n| n["master"] == "*"));
    assert!(nodes_arr.iter().any(|n| n["master"] == "-"));

    // 7. /_cat/master
    let (st, master_j) = h.send(Method::GET, "/_cat/master?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(master_j.as_array().unwrap().len(), 1);

    // 8. /_cat/allocation (with populated shard_routing -> lines 512-515)
    let (st, alloc_j) = h
        .send(Method::GET, "/_cat/allocation?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(alloc_j.as_array().unwrap().len(), 2);
    assert!(alloc_j.as_array().unwrap().iter().all(|r| r["shards"] == "1"));

    // 9. /_cat/segments & /_cat/segments/{index}
    let (st, segs_all) = h
        .send(Method::GET, "/_cat/segments?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(segs_all.as_array().unwrap().iter().any(|r| r["tier"] == "cold"));
    let (st, segs_pat) = h
        .send(Method::GET, "/_cat/segments/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!segs_pat.as_array().unwrap().is_empty());

    // 10. /_cat/recovery & /_cat/recovery/{index}
    let (st, rec_all) = h
        .send(Method::GET, "/_cat/recovery?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!rec_all.as_array().unwrap().is_empty());
    let (st, rec_pat) = h
        .send(Method::GET, "/_cat/recovery/alpha?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rec_pat[0]["index"], "alpha");

    // 11. /_cat/templates & /_cat/templates/{name}
    let (st, tpls_all) = h
        .send(Method::GET, "/_cat/templates?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tpls_all[0]["name"], "tpl_logs");
    let (st, tpls_pat) = h
        .send(Method::GET, "/_cat/templates/tpl_*?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tpls_pat.as_array().unwrap().len(), 1);

    // 12. /_cat/tasks
    let (st, tasks_j) = h.send(Method::GET, "/_cat/tasks?format=json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        tasks_j
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["task_id"] == task_id)
    );

    // 13. /_cat/thread_pool
    let (st, tp_j) = h
        .send(Method::GET, "/_cat/thread_pool?format=json&s=name:desc", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tp_j.as_array().unwrap().len(), 7);
    assert_eq!(tp_j[0]["name"], "write");

    // 14. /_cat/fielddata & /_cat/fielddata/{fields}
    let (st, fd_all) = h
        .send(Method::GET, "/_cat/fielddata?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(fd_all.as_array().unwrap().len() >= 2);
    let (st, fd_pat) = h
        .send(Method::GET, "/_cat/fielddata/title?format=json", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fd_pat.as_array().unwrap().len(), 1);
    assert_eq!(fd_pat[0]["field"], "title");
}
