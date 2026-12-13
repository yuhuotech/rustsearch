use super::*;
use crate::test_support::{TestHarness, basic_auth};
use axum::http::{Method, StatusCode};
use rs_cluster::{ClusterCommand, NodeDescriptor, ShardAssignment};
use rs_query::SearchRequest;
use serde_json::json;

#[tokio::test]
async fn test_handlers_root_cluster_nodes_health_states_and_multinode_paths() {
    let h = TestHarness::new().await;

    // 1. Root GET/HEAD, /_ping GET/HEAD, /_metrics
    let (st, root_v) = h.send(Method::GET, "/", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(root_v["tagline"], "You Know, for Search");
    assert_eq!(root_v["version"]["number"], "8.15.0");

    let (st, _, _) = h
        .send_raw(Method::HEAD, "/", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = h
        .send_raw(Method::GET, "/_ping", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/_ping", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, hdrs, metrics_txt) = h.send_text(Method::GET, "/_metrics").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        hdrs.get(header::CONTENT_TYPE).unwrap(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
    assert!(!metrics_txt.is_empty());

    // 2. Empty cluster health -> green, active_pct == 100.0
    let (st, ch0) = h.send(Method::GET, "/_cluster/health", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ch0["status"], "green");
    assert_eq!(ch0["active_shards_percent_as_number"], 100.0);

    // 3. Create index in single-node mode (no shard_routing entry -> fallback branch lines 114-116)
    let (st, _) = h
        .send(
            Method::PUT,
            "/local_idx",
            Some(json!({
                "settings": {
                    "index": {
                        "number_of_shards": "2",
                        "number_of_replicas": "1",
                        "refresh_interval": "2s",
                        "hidden": false
                    }
                },
                "mappings": { "properties": { "title": { "type": "text" } } },
                "aliases": { "local_alias": {} }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, ch_local) = h.send(Method::GET, "/_cluster/health/local_idx", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ch_local["status"], "green");
    assert_eq!(ch_local["active_primary_shards"], 2);

    // Cluster stats, state, nodes, nodes/stats
    let (st, cstats) = h.send(Method::GET, "/_cluster/stats", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cstats["indices"]["count"], 1);

    let (st, cstate) = h.send(Method::GET, "/_cluster/state", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(cstate["metadata"]["indices"].get("local_idx").is_some());

    let (st, ninfo) = h.send(Method::GET, "/_nodes", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ninfo["_nodes"]["total"], 1);
    let (st, nstats) = h.send(Method::GET, "/_nodes/stats", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(nstats["_nodes"]["successful"], 1);

    // 4. Register a second node so `is_single_node()` == false -> exercise multi-node branches
    //    on create_index, put_mapping, post_aliases, put_alias_index, delete_alias_index, delete_index,
    //    AND green/yellow/red cluster health with shard_routing!
    let self_id = h.state.coord.node_id;
    let peer_id = self_id + 1;
    h.state
        .coord
        .propose_command(ClusterCommand::RegisterNode(NodeDescriptor {
            node_id: peer_id,
            node_name: "node-2".into(),
            http_addr: "127.0.0.1:29200".into(),
            transport_addr: "127.0.0.1:29300".into(),
            roles: vec!["data".into()],
        }))
        .await
        .unwrap();
    assert!(!h.state.coord.is_single_node());

    // Multi-node create_index (lines 282-285) with 1 shard, 1 replica -> assigns primary=self, replica=peer
    let (st, _) = h
        .send(
            Method::PUT,
            "/replicated_idx",
            Some(json!({
                "settings": { "number_of_shards": 1, "number_of_replicas": 1 },
                "mappings": { "properties": { "name": { "type": "keyword" } } }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    // Ensure shard_routing has primary=self_id, replica=[peer_id]
    h.state
        .coord
        .propose_command(ClusterCommand::UpdateShardRouting {
            index: "replicated_idx".into(),
            shard_id: 0,
            assignment: ShardAssignment {
                primary_node: self_id,
                replica_nodes: vec![peer_id],
            },
            primary_term: 1,
        })
        .await
        .unwrap();

    // Green health (both primary & replica live)
    let (st, ch_green) = h
        .send(Method::GET, "/_cluster/health/replicated_idx", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ch_green["status"], "green");
    assert_eq!(ch_green["active_shards"], 2);
    assert_eq!(ch_green["unassigned_shards"], 0);

    // Mark peer_id unreachable -> replica unassigned -> YELLOW health
    h.state.coord.unreachable_nodes.write().insert(peer_id);
    let (st, ch_yellow) = h
        .send(Method::GET, "/_cluster/health/replicated_idx", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ch_yellow["status"], "yellow");
    assert_eq!(ch_yellow["unassigned_shards"], 1);

    // Mark self_id unreachable -> primary unassigned -> RED health
    h.state.coord.unreachable_nodes.write().insert(self_id);
    let (st, ch_red) = h
        .send(Method::GET, "/_cluster/health/replicated_idx", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ch_red["status"], "red");
    assert_eq!(ch_red["unassigned_shards"], 2);
    h.state.coord.unreachable_nodes.write().clear();

    // Multi-node put_mapping (line 340), post_aliases (line 415), put_alias_index (line 477),
    // delete_alias_index (line 490), delete_index (line 324)
    let (st, _) = h
        .send(
            Method::PUT,
            "/replicated_idx/_mapping",
            Some(json!({ "properties": { "score": { "type": "double" } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(
            Method::POST,
            "/_aliases",
            Some(json!({ "actions": [{ "add": { "index": "replicated_idx", "alias": "rep_a1" } }] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(Method::PUT, "/replicated_idx/_alias/rep_a2", Some(json!({})))
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(Method::DELETE, "/replicated_idx/_alias/rep_a2", None)
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h.send(Method::DELETE, "/replicated_idx", None).await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn test_handlers_index_lifecycle_settings_mappings_aliases_stats_validate_and_analyze() {
    let h = TestHarness::new().await;

    // 1. Create index with custom analysis, field analyzer, mappings, settings & aliases
    let (st, bad_c) = h
        .send_str(Method::PUT, "/bad_json_idx", "{bad", "application/json")
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "expected 400: {bad_c}");

    let (st, _) = h
        .send(
            Method::PUT,
            "/books",
            Some(json!({
                "settings": {
                    "number_of_shards": 2,
                    "number_of_replicas": 0,
                    "refresh_interval": "1s",
                    "analysis": {
                        "filter": { "syn": { "type": "synonym", "synonyms": ["quick, fast"] } },
                        "analyzer": { "book_an": { "tokenizer": "standard", "filter": ["lowercase", "syn"] } }
                    }
                },
                "mappings": {
                    "properties": {
                        "title": { "type": "text", "analyzer": "book_an" },
                        "price": { "type": "long" }
                    }
                },
                "aliases": { "books_read": {} }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    // GET/HEAD existing & missing index
    let (st, gi) = h.send(Method::GET, "/books", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(gi.get("books").is_some());
    assert_eq!(h.send(Method::GET, "/no_such_idx", None).await.0, StatusCode::NOT_FOUND);

    let (st, _, _) = h
        .send_raw(Method::HEAD, "/books", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/no_such_idx", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Mappings GET/PUT/POST
    let (st, _) = h
        .send(
            Method::PUT,
            "/books/_mapping",
            Some(json!({ "properties": { "author": { "type": "keyword" } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        h.send_str(Method::POST, "/books/_mapping", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (st, m_all) = h.send(Method::GET, "/_mapping", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(m_all["books"]["mappings"]["properties"].get("author").is_some());
    let (st, m_idx) = h.send(Method::GET, "/books/_mapping", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(m_idx["books"]["mappings"]["properties"].get("title").is_some());

    // Settings GET/PUT (valid, empty body, invalid JSON)
    let (st, _) = h
        .send(
            Method::PUT,
            "/books/_settings",
            Some(json!({ "index": { "refresh_interval": "5s" } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(h.send(Method::PUT, "/books/_settings", None).await.0, StatusCode::OK);
    assert_eq!(
        h.send_str(Method::PUT, "/books/_settings", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (st, s_all) = h.send(Method::GET, "/_settings", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(s_all["books"].get("settings").is_some());
    let (st, s_idx) = h.send(Method::GET, "/books/_settings", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(s_idx["books"].get("settings").is_some());

    // Aliases full suite
    assert_eq!(
        h.send_str(Method::POST, "/_aliases", "{bad", "application/json").await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send(Method::POST, "/_aliases", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    let (st, al_all) = h.send(Method::GET, "/_aliases", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(al_all["books"]["aliases"].get("books_read").is_some());
    let (st, al_all2) = h.send(Method::GET, "/_alias", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(al_all2["books"]["aliases"].get("books_read").is_some());
    let (st, al_idx) = h.send(Method::GET, "/books/_aliases", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(al_idx["books"]["aliases"].get("books_read").is_some());

    assert_eq!(
        h.send_str(Method::PUT, "/books/_alias/bad_a", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send(Method::PUT, "/books/_alias/books_v2", Some(json!({}))).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::GET, "/books/_alias/missing_alias", None).await.0,
        StatusCode::NOT_FOUND
    );

    // Seed a document
    let (st, _) = h
        .send(
            Method::PUT,
            "/books/_doc/b1?refresh=true",
            Some(json!({ "title": "Quick Rust Guide", "author": "alice", "price": 50 })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);

    // Refresh, flush, forcemerge (global & index)
    assert_eq!(h.send(Method::POST, "/_refresh", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::POST, "/books/_refresh", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::POST, "/_flush", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::POST, "/books/_flush", None).await.0, StatusCode::OK);
    assert_eq!(
        h.send(Method::POST, "/_forcemerge?max_num_segments=1", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::POST, "/books/_forcemerge?max_num_segments=1", None)
            .await
            .0,
        StatusCode::OK
    );

    // Shrink & Split (empty body + explicit settings body)
    let (st, sh1) = h.send(Method::POST, "/books/_shrink/books_shrunk", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sh1["copied_docs"], 1);
    let (st, sh2) = h
        .send(
            Method::POST,
            "/books/_shrink/books_shrunk2",
            Some(json!({ "settings": { "index": { "number_of_shards": 1 } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sh2["copied_docs"], 1);

    let (st, sp1) = h.send(Method::POST, "/books_shrunk/_split/books_split", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sp1["copied_docs"], 1);
    let (st, sp2) = h
        .send(
            Method::POST,
            "/books_shrunk/_split/books_split2",
            Some(json!({ "settings": { "number_of_shards": 3 } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sp2["copied_docs"], 1);

    // Global & index stats, segments, recovery, field_caps, cache/clear
    assert_eq!(h.send(Method::GET, "/_stats", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/books/_stats", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/_segments", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/books/_segments", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/_recovery", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/books/_recovery", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/_field_caps?fields=title,price", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::GET, "/books/_field_caps?fields=*", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::POST, "/_cache/clear", None).await.0, StatusCode::OK);
    assert_eq!(h.send(Method::POST, "/books/_cache/clear", None).await.0, StatusCode::OK);

    // Create a data stream so /_resolve/index/{name} covers indices + aliases + data_streams (lines 2128-2147)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_index_template/ds_books_tpl",
            Some(json!({ "index_patterns": ["books_ds*"], "data_stream": {} }))
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::PUT, "/_data_stream/books_ds", None).await.0,
        StatusCode::OK
    );
    let (st, resolved) = h.send(Method::GET, "/_resolve/index/books*", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!resolved["indices"].as_array().unwrap().is_empty());
    assert!(!resolved["aliases"].as_array().unwrap().is_empty());
    assert_eq!(resolved["data_streams"][0]["name"], "books_ds");

    // _validate/query (global empty body, valid, invalid DSL -> valid:false, invalid JSON -> 400)
    let (st, v_empty) = h.send(Method::POST, "/_validate/query", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v_empty["valid"], true);
    let (st, v_bad_dsl) = h
        .send(
            Method::POST,
            "/books/_validate/query",
            Some(json!({ "query": { "unknown_query_clause_xyz": {} } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(v_bad_dsl["valid"], false);
    assert!(v_bad_dsl.get("error").is_some());
    assert_eq!(
        h.send_str(Method::POST, "/_validate/query", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // _analyze global & index-level field analyzer resolution (lines 2240-2282)
    let (st, an_g) = h
        .send(
            Method::POST,
            "/_analyze",
            Some(json!({ "analyzer": "standard", "text": "Hello RustSearch" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(an_g["tokens"].as_array().unwrap().len(), 2);

    let (st, an_field) = h
        .send(
            Method::POST,
            "/books/_analyze",
            Some(json!({ "field": "title", "text": "Quick" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let toks: Vec<&str> = an_field["tokens"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["token"].as_str().unwrap())
        .collect();
    assert!(toks.contains(&"quick") && toks.contains(&"fast"));

    // _explain with empty body (line 2163)
    let (st, exp_empty) = h.send(Method::POST, "/books/_explain/b1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(exp_empty["matched"], true);

    // Delete index
    assert_eq!(h.send(Method::DELETE, "/books_split2", None).await.0, StatusCode::OK);
    assert_eq!(
        h.send(Method::DELETE, "/books_split2", None).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn test_handlers_doc_crud_mget_search_msearch_count_dbq_and_legacy() {
    let h = TestHarness::new().await;

    // Drop pipeline for single-doc noop test (lines 570-576)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ingest/pipeline/drop_all",
            Some(json!({ "processors": [{ "drop": {} }] }))
        )
        .await
        .0,
        StatusCode::OK
    );

    // 1. Single-doc CRUD: auto-id, put create/overwrite, op_type=create, _create/{id}, pipeline drop,
    //    _update (doc, doc_as_upsert, missing doc/script, invalid JSON), _source, HEAD, DELETE
    let (st, auto_r) = h
        .send(
            Method::POST,
            "/docs/_doc?refresh=true",
            Some(json!({ "title": "auto", "price": 10 })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(!auto_r["_id"].as_str().unwrap().is_empty());

    let (st, noop_r) = h
        .send(
            Method::PUT,
            "/docs/_doc/dropped?pipeline=drop_all",
            Some(json!({ "title": "ignored" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(noop_r["result"], "noop");

    let (st, cr1) = h
        .send(
            Method::PUT,
            "/docs/_doc/d1?op_type=create&refresh=true&routing=r1",
            Some(json!({ "title": "rust book", "price": 30 })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(cr1["result"], "created");
    // Duplicate op_type=create -> 409
    assert_eq!(
        h.send(
            Method::PUT,
            "/docs/_doc/d1?op_type=create",
            Some(json!({ "title": "dup" }))
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    // Overwrite d1 -> 200 OK (line 596)
    let (st, ow) = h
        .send(
            Method::PUT,
            "/docs/_doc/d1?refresh=true",
            Some(json!({ "title": "rust handbook", "price": 40 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ow["result"], "updated");

    // _create/{id} (lines 547-554)
    let (st, _) = h
        .send(
            Method::PUT,
            "/docs/_create/d2?refresh=true",
            Some(json!({ "title": "go book", "price": 20 })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        h.send(Method::POST, "/docs/_create/d2", Some(json!({ "title": "dup" })))
            .await
            .0,
        StatusCode::CONFLICT
    );

    // _update/{id}: doc patch -> 200, doc_as_upsert -> 201, missing doc/script -> 400, bad JSON -> 400
    let (st, u1) = h
        .send(
            Method::POST,
            "/docs/_update/d1?refresh=true",
            Some(json!({ "doc": { "rating": 5 } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(u1["result"], "updated");

    let (st, u2) = h
        .send(
            Method::POST,
            "/docs/_update/d3?refresh=true",
            Some(json!({ "doc": { "title": "python book", "price": 25 }, "doc_as_upsert": true })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(u2["result"], "created");

    assert_eq!(
        h.send(Method::POST, "/docs/_update/d1", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(Method::POST, "/docs/_update/d1", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // GET _doc (found + 404), GET _source (found + 404), HEAD _doc & _source (200 + 404), DELETE _doc (200 + 404)
    let (st, g1) = h.send(Method::GET, "/docs/_doc/d1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(g1["_source"]["rating"], 5);
    let (st, gm) = h.send(Method::GET, "/docs/_doc/missing", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(gm["found"], false);

    let (st, src1) = h.send(Method::GET, "/docs/_source/d1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(src1["title"], "rust handbook");
    assert_eq!(
        h.send(Method::GET, "/docs/_source/missing", None).await.0,
        StatusCode::NOT_FOUND
    );

    let (st, _, _) = h
        .send_raw(Method::HEAD, "/docs/_doc/d1", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/docs/_doc/missing", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/docs/_source/d1", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);

    // 2. _mget (index-scoped `ids`, global `docs` with found, missing doc, missing index, and errors)
    let (st, mg1) = h
        .send(
            Method::POST,
            "/docs/_mget",
            Some(json!({ "ids": ["d1", "d2", "no_doc"] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(mg1["docs"][0]["found"], true);
    assert_eq!(mg1["docs"][1]["found"], true);
    assert_eq!(mg1["docs"][2]["found"], false);

    let (st, mg2) = h
        .send(
            Method::POST,
            "/_mget",
            Some(json!({
                "docs": [
                    { "_index": "docs", "_id": "d1", "routing": "r1" },
                    { "_index": "no_such_index", "_id": "x1" }
                ]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(mg2["docs"][0]["found"], true);
    assert_eq!(mg2["docs"][1]["found"], false);

    assert_eq!(
        h.send(Method::POST, "/_mget", Some(json!({ "ids": ["d1"] }))).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(Method::POST, "/_mget", "{bad", "application/json").await.0,
        StatusCode::BAD_REQUEST
    );

    // 3. GET _search with URL query params: q, from, size, sort (desc/asc/bare), routing, timeout,
    //    terminate_after, search_type=dfs_query_then_fetch, profile=true
    let (st, qs) = h
        .send(
            Method::GET,
            "/docs/_search?q=book&from=0&size=2&sort=price:desc,title:asc,price&routing=r1&timeout=5s&terminate_after=100&search_type=dfs_query_then_fetch&profile=true",
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(qs.get("profile").is_some());
    assert!(qs["hits"]["hits"].as_array().unwrap().len() <= 2);

    // 4. _msearch index-scoped with blank lines, empty header, empty array, per-item bad query,
    //    per-item missing index error, invalid index array elem, invalid index type
    let ms_body = concat!(
        "\n",
        "{}\n",
        "{\"query\":{\"match_all\":{}}}\n",
        "{\"index\":[]}\n",
        "{\"size\":1}\n",
        "{\"index\":\"docs\"}\n",
        "{bad-query-json}\n",
        "{\"index\":\"nonexistent_msearch_idx\"}\n",
        "{\"query\":{\"match_all\":{}}}\n",
    );
    let (st, ms_v) = h
        .send_str(Method::POST, "/docs/_msearch", ms_body, "application/x-ndjson")
        .await;
    assert_eq!(st, StatusCode::OK);
    let resps = ms_v["responses"].as_array().unwrap();
    assert_eq!(resps.len(), 4);
    assert_eq!(resps[0]["status"], 200);
    assert_eq!(resps[1]["status"], 200);
    assert!(resps[2].get("error").is_some());
    assert!(resps[3].get("error").is_some());

    assert_eq!(
        h.send_str(
            Method::POST,
            "/_msearch",
            "{\"index\":[123]}\n{}\n",
            "application/x-ndjson"
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(
            Method::POST,
            "/_msearch",
            "{\"index\":123}\n{}\n",
            "application/x-ndjson"
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    // 5. _count (root + index, empty body + query body + invalid JSON)
    let (st, c_all) = h.send(Method::GET, "/_count", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(c_all["count"], 4);
    let (st, c_idx) = h
        .send(
            Method::POST,
            "/docs/_count",
            Some(json!({ "query": { "range": { "price": { "gte": 25 } } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(c_idx["count"], 2);
    assert_eq!(
        h.send_str(Method::POST, "/docs/_count", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // 6. _delete_by_query (sync with query, async wait_for_completion=false, empty body, bad JSON)
    let (st, dbq_sync) = h
        .send(
            Method::POST,
            "/docs/_delete_by_query?refresh=true",
            Some(json!({ "query": { "ids": { "values": ["d3"] } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dbq_sync["deleted"], 1);

    let (st, dbq_async) = h
        .send(
            Method::POST,
            "/docs/_delete_by_query?wait_for_completion=false&refresh=true",
            Some(json!({ "query": { "ids": { "values": ["d2"] } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let tid = dbq_async["task"].as_str().unwrap().to_string();
    let task_done = h.wait_task_completed(&tid, None).await;
    assert_eq!(task_done["response"]["deleted"], 1);

    // Async delete_by_query against nonexistent index exercises background fail_task path
    let (st, dbq_fail) = h
        .send(
            Method::POST,
            "/no_such_dbq_idx/_delete_by_query?wait_for_completion=false",
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let fail_tid = dbq_fail["task"].as_str().unwrap().to_string();
    let fail_done = h.wait_task_completed(&fail_tid, None).await;
    assert!(fail_done.get("error").is_some());

    assert_eq!(
        h.send_str(Method::POST, "/docs/_delete_by_query", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // Delete single doc (existing -> 200, missing -> 404)
    let (st, del1) = h.send(Method::DELETE, "/docs/_doc/d1?refresh=true", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del1["result"], "deleted");
    let (st, del2) = h.send(Method::DELETE, "/docs/_doc/d1", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(del2["result"], "not_found");

    // 7. ES 7.x Legacy typed endpoints (POST auto-id, PUT op_type=create, GET, HEAD, DELETE + `_` guards)
    let (st, lp) = h
        .send(
            Method::POST,
            "/legacy_idx/item?refresh=true",
            Some(json!({ "k": "auto" })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(!lp["_id"].as_str().unwrap().is_empty());
    assert_eq!(
        h.send(Method::POST, "/_bad/item", Some(json!({}))).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send(Method::POST, "/legacy_idx/_bad", Some(json!({}))).await.0,
        StatusCode::NOT_FOUND
    );

    let (st, _) = h
        .send(
            Method::PUT,
            "/legacy_idx/item/l1?op_type=create&refresh=true",
            Some(json!({ "k": "v1" })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        h.send(Method::PUT, "/legacy_idx/item/l1?op_type=create", Some(json!({ "k": "v2" })))
            .await
            .0,
        StatusCode::CONFLICT
    );

    assert_eq!(h.send(Method::GET, "/_bad/item/l1", None).await.0, StatusCode::NOT_FOUND);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/legacy_idx/item/l1", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/_bad/item/l1", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, ldel) = h.send(Method::DELETE, "/legacy_idx/item/l1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ldel["result"], "deleted");
    assert_eq!(
        h.send(Method::DELETE, "/_bad/item/l1", None).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn test_handlers_security_dls_fls_count_mget_source_pit_dbq_and_helpers() {
    let h = TestHarness::new_with_security("adminpass").await;
    let admin = basic_auth("elastic", "adminpass");

    // Seed indices: pub_a, pub_b (unrestricted), sec_a (DLS tenant=acme + FLS -secret),
    //               and admin_only (not readable by reader_u)
    for (uri, doc) in [
        ("/pub_a/_doc/p1?refresh=true", json!({ "msg": "hello public one", "score": 10 })),
        ("/pub_b/_doc/p2?refresh=true", json!({ "msg": "hello public two", "score": 20 })),
        (
            "/sec_a/_doc/s1?refresh=true",
            json!({ "tenant": "acme", "msg": "hello acme", "secret": "s_acme", "score": 30 }),
        ),
        (
            "/sec_a/_doc/s2?refresh=true",
            json!({ "tenant": "beta", "msg": "hello beta", "secret": "s_beta", "score": 40 }),
        ),
        (
            "/admin_only/_doc/a1?refresh=true",
            json!({ "msg": "restricted" }),
        ),
    ] {
        assert_eq!(
            h.send_auth(Method::PUT, uri, &admin, Some(doc)).await.0,
            StatusCode::CREATED
        );
    }

    // Create roles & users
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/mixed_reader",
            &admin,
            Some(json!({
                "cluster": ["monitor"],
                "indices": [
                    { "names": ["pub_*"], "privileges": ["read", "write"] },
                    {
                        "names": ["sec_*"],
                        "privileges": ["read", "write"],
                        "query": { "term": { "tenant": "acme" } },
                        "field_security": { "grant": ["*"], "except": ["secret"] }
                    }
                ]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/reader_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["mixed_reader"] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/empty_role",
            &admin,
            Some(json!({ "cluster": ["monitor"], "indices": [] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/empty_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["empty_role"] })),
        )
        .await
        .0,
        StatusCode::OK
    );

    let reader = basic_auth("reader_u", "pw");
    let empty_user = basic_auth("empty_u", "pw");

    // 1. GET _doc, _source, HEAD on DLS-allowed (with FLS) vs DLS-blocked vs missing
    let (st, g_ok) = h.send_auth(Method::GET, "/sec_a/_doc/s1", &reader, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(g_ok["_source"]["tenant"], "acme");
    assert!(g_ok["_source"].get("secret").is_none());

    let (st, src_ok) = h.send_auth(Method::GET, "/sec_a/_source/s1", &reader, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(src_ok["tenant"], "acme");
    assert!(src_ok.get("secret").is_none());

    assert_eq!(
        h.send_auth(Method::GET, "/sec_a/_source/s2", &reader, None).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send_auth(Method::GET, "/sec_a/_source/no_id", &reader, None).await.0,
        StatusCode::NOT_FOUND
    );

    let (st, _, _) = h
        .send_raw(Method::HEAD, "/sec_a/_doc/s1", Some(&reader), Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = h
        .send_raw(Method::HEAD, "/sec_a/_doc/s2", Some(&reader), Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 2. _mget with DLS-allowed (FLS applied), DLS-blocked (found:false), missing
    let (st, mg) = h
        .send_auth(
            Method::POST,
            "/sec_a/_mget",
            &reader,
            Some(json!({ "ids": ["s1", "s2", "missing"] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(mg["docs"][0]["found"], true);
    assert!(mg["docs"][0]["_source"].get("secret").is_none());
    assert_eq!(mg["docs"][1]["found"], false);
    assert_eq!(mg["docs"][2]["found"], false);

    // 3. _count under security: superuser, mixed DLS/unrestricted user, empty user (allowed.is_empty -> 0)
    let (st, cnt_admin) = h.send_auth(Method::GET, "/_count", &admin, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt_admin["count"], 5);

    let (st, cnt_reader) = h.send_auth(Method::GET, "/_count", &reader, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt_reader["count"], 3); // p1 + p2 + s1 (NOT s2, NOT a1)

    let (st, cnt_empty) = h.send_auth(Method::GET, "/_count", &empty_user, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt_empty["count"], 0);

    // 4. Multi-policy search (aggs + suggest + size=0 + from>=len + sort) & empty-user search (line 1612)
    let (st, empty_s) = h
        .send_auth(Method::POST, "/_search", &empty_user, Some(json!({})))
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(empty_s["hits"]["total"]["value"], 0);

    let (st, multi_s) = h
        .send_auth(
            Method::POST,
            "/pub_a,pub_b,sec_a/_search",
            &reader,
            Some(json!({
                "query": { "match_all": {} },
                "aggs": { "max_sc": { "max": { "field": "score" } } },
                "suggest": { "typo": { "text": "hellp", "term": { "field": "msg" } } }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(multi_s["hits"]["total"]["value"], 3);
    assert!(multi_s.get("aggregations").is_some());
    assert!(multi_s.get("suggest").is_some());

    // Multi-policy with size=0 (line 1671) & from >= len (line 1673)
    let (st, ms_zero) = h
        .send_auth(
            Method::POST,
            "/pub_a,sec_a/_search",
            &reader,
            Some(json!({ "size": 0 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ms_zero["hits"]["hits"].as_array().unwrap().len(), 0);
    let (st, ms_skip) = h
        .send_auth(
            Method::POST,
            "/pub_a,sec_a/_search",
            &reader,
            Some(json!({ "from": 100, "size": 5 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ms_skip["hits"]["hits"].as_array().unwrap().len(), 0);

    // 5. PIT search branches under security:
    //    - superuser PIT (lines 1703-1708)
    //    - single-policy-group PIT with 2 indices sharing policy (lines 1727, 1738-1748)
    //    - multi-policy PIT with aggs, suggest, size=0, from>=len (lines 1781-1799)
    //    - PIT whose index permission was later revoked -> continue (line 1719) & groups.is_empty (1733-1735)
    let (st, pit_admin) = h
        .send_auth(Method::POST, "/pub_a/_pit?keep_alive=1m", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, pit_admin_s) = h
        .send_auth(
            Method::POST,
            "/_search",
            &admin,
            Some(json!({ "pit": { "id": pit_admin["id"] } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pit_admin_s["hits"]["total"]["value"], 1);

    // 2 indices sharing the same unrestricted policy -> single group with 2 snaps (lines 1727, 1738-1748)
    let (st, pit_same) = h
        .send_auth(Method::POST, "/pub_a,pub_b/_pit?keep_alive=1m", &reader, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, pit_same_s) = h
        .send_auth(
            Method::POST,
            "/_search",
            &reader,
            Some(json!({ "pit": { "id": pit_same["id"] } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pit_same_s["hits"]["total"]["value"], 2);

    // Multi-policy PIT with aggs, suggest, size=0, from>=len
    let (st, pit_multi) = h
        .send_auth(Method::POST, "/pub_a,sec_a/_pit?keep_alive=1m", &reader, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, pit_m_res) = h
        .send_auth(
            Method::POST,
            "/_search",
            &reader,
            Some(json!({
                "pit": { "id": pit_multi["id"] },
                "aggs": { "max_sc": { "max": { "field": "score" } } },
                "suggest": { "typo": { "text": "hellp", "term": { "field": "msg" } } }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pit_m_res["hits"]["total"]["value"], 2);
    assert!(pit_m_res.get("aggregations").is_some());
    assert!(pit_m_res.get("suggest").is_some());

    let (st, pit_m_zero) = h
        .send_auth(
            Method::POST,
            "/_search",
            &reader,
            Some(json!({ "pit": { "id": pit_multi["id"] }, "size": 0 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pit_m_zero["hits"]["hits"].as_array().unwrap().len(), 0);

    // Revoke reader's access via a separate role so PIT snapshots get skipped -> groups.is_empty (lines 1719, 1733-1735)
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/temp_ro",
            &admin,
            Some(json!({ "cluster": [], "indices": [{ "names": ["pub_a"], "privileges": ["read"] }] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/temp_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["temp_ro"] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let temp_auth = basic_auth("temp_u", "pw");
    let (st, pit_rev) = h
        .send_auth(Method::POST, "/pub_a/_pit?keep_alive=1m", &temp_auth, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    // Remove privileges from temp_ro
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/temp_ro",
            &admin,
            Some(json!({ "cluster": [], "indices": [] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let (st, pit_rev_s) = h
        .send_auth(
            Method::POST,
            "/_search",
            &temp_auth,
            Some(json!({ "pit": { "id": pit_rev["id"] } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pit_rev_s["hits"]["total"]["value"], 0);

    // 6. _delete_by_query under security: DLS user only deletes DLS-visible doc `s1`, leaves `s2` intact!
    let (st, dbq_dls) = h
        .send_auth(
            Method::POST,
            "/sec_a/_delete_by_query?refresh=true",
            &reader,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dbq_dls["deleted"], 1);
    // Admin verifies s2 still exists
    assert_eq!(
        h.send_auth(Method::GET, "/sec_a/_doc/s2", &admin, None).await.0,
        StatusCode::OK
    );
    // Unrestricted index delete_by_query for non-superuser (line 1844) & superuser (line 1828)
    let (st, dbq_pub) = h
        .send_auth(
            Method::POST,
            "/pub_a/_delete_by_query?refresh=true",
            &reader,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dbq_pub["deleted"], 1);
    let (st, dbq_admin) = h
        .send_auth(
            Method::POST,
            "/admin_only/_delete_by_query?refresh=true",
            &admin,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dbq_admin["deleted"], 1);

    // 7. _explain with principal who has NO DLS on pub_b (line 2184)
    let (st, exp_pub) = h
        .send_auth(Method::POST, "/pub_b/_explain/p2", &reader, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(exp_pub["matched"], true);

    // 8. _clone / _shrink / _split unauthorized target -> 403 (lines 1901, 1921, 1953)
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/pub_mgr",
            &admin,
            Some(json!({ "cluster": [], "indices": [{ "names": ["pub_*"], "privileges": ["manage", "read"] }] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/mgr_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["pub_mgr"] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let mgr_auth = basic_auth("mgr_u", "pw");
    assert_eq!(
        h.send_auth(Method::POST, "/pub_b/_clone/admin_stolen", &mgr_auth, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(Method::POST, "/pub_b/_shrink/admin_stolen", &mgr_auth, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(Method::POST, "/pub_b/_split/admin_stolen", &mgr_auth, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    // 9. Direct unit tests for helper functions & None-principal security checks
    let p_reader = AuthenticatedPrincipal {
        username: "reader_u".into(),
        roles: vec!["mixed_reader".into()],
        auth_type: "native".into(),
    };
    let mut sreq = SearchRequest::default();
    apply_dls_fls_to_search(&h.state, &p_reader, "sec_a", &mut sreq).unwrap();
    assert!(sreq.dls_filter.is_some());
    assert_eq!(sreq.fls_excludes, vec!["secret".to_string()]);

    // Missing principal checks (lines 1282, 1606, 1699, 1822)
    let err = execute_authorized_search_with_dls_fls(&h.state, None, "pub_b", SearchRequest::default())
        .await
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    let pit_obj = h.state.coord.sessions.get_pit(pit_admin["id"].as_str().unwrap()).unwrap();
    let err = execute_authorized_pit_search(&h.state, None, &pit_obj, SearchRequest::default())
        .await
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    let err = collect_authorized_matching_ids(
        &h.state,
        None,
        "pub_b",
        &QueryNode::MatchAll { boost: 1.0 },
        0,
    )
    .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    let c_err = count_impl(h.state.clone(), None, "pub_b".into(), Bytes::new()).await;
    assert!(c_err.is_err());

    // doc_matches_dls_value with invalid DLS JSON -> false (line 1853)
    assert!(!doc_matches_dls_value(&json!({"a": 1}), &json!({"invalid_query_op": {}})));

    // apply_fls_to_json empty vs non-empty (lines 1858-1864)
    let mut v1 = json!({ "a": 1, "secret": "x" });
    apply_fls_to_json(&mut v1, &[], &[]);
    assert_eq!(v1["secret"], "x");
    apply_fls_to_json(&mut v1, &[], &["secret".into()]);
    assert!(v1.get("secret").is_none());
}

#[tokio::test]
async fn test_typed_keys_query_param_for_search_msearch_and_async_search() {
    let h = TestHarness::new().await;
    assert_eq!(
        h.send(
            Method::PUT,
            "/tk-idx",
            Some(json!({"mappings": {"properties": {"cat": {"type": "keyword"}, "price": {"type": "double"}}}})),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::PUT, "/tk-idx/_doc/1?refresh=true", Some(json!({"cat": "books", "price": 50.0}))).await.0,
        StatusCode::CREATED
    );

    let agg_body = json!({
        "size": 0,
        "aggs": {
            "by_cat": {
                "terms": { "field": "cat" },
                "aggs": { "avg_price": { "avg": { "field": "price" } } }
            },
            "price_stats": { "stats": { "field": "price" } },
            "uniq_cat": { "cardinality": { "field": "cat" } }
        }
    });

    // _search?typed_keys=true
    let (st, sr) = h.send(Method::POST, "/tk-idx/_search?typed_keys=true", Some(agg_body.clone())).await;
    assert_eq!(st, StatusCode::OK);
    assert!(sr["aggregations"].get("sterms#by_cat").is_some(), "{sr}");
    assert!(sr["aggregations"]["sterms#by_cat"]["buckets"][0].get("avg#avg_price").is_some());
    assert!(sr["aggregations"].get("stats#price_stats").is_some());
    assert!(sr["aggregations"].get("cardinality#uniq_cat").is_some());

    // _msearch?typed_keys=true
    let ndjson = format!("{{\"index\":\"tk-idx\"}}\n{}\n", serde_json::to_string(&agg_body).unwrap());
    let (st, _, raw) = h
        .send_raw(
            Method::POST,
            "/_msearch?typed_keys=true",
            None,
            ndjson.into_bytes(),
            "application/x-ndjson",
            &[],
        )
        .await;
    let ms: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(st, StatusCode::OK);
    assert!(ms["responses"][0]["aggregations"].get("sterms#by_cat").is_some(), "{ms}");

    // _async_search?typed_keys=true
    let (st, asr) = h
        .send(Method::POST, "/tk-idx/_async_search?typed_keys=true&wait_for_completion_timeout=2s", Some(agg_body))
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(asr["response"]["aggregations"].get("sterms#by_cat").is_some(), "{asr}");
}
