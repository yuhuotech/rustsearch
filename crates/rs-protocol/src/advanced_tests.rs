use super::*;
use crate::test_support::{TestHarness, basic_auth};
use axum::http::{Method, StatusCode};
use serde_json::json;

#[tokio::test]
async fn test_advanced_pit_scroll_templates_datastreams_scripts_and_pipelines() {
    let h = TestHarness::new().await;

    // Seed an index with 2 docs for PIT and Scroll
    for i in 1..=2 {
        assert_eq!(
            h.send(
                Method::PUT,
                &format!("/adv_docs/_doc/{i}?refresh=true"),
                Some(json!({ "title": format!("doc {i}"), "num": i })),
            )
            .await
            .0,
            StatusCode::CREATED
        );
    }

    // 1. PIT create & delete (valid, second delete -> num_freed: 0, missing id -> 400, bad JSON -> 400)
    let (st, pit_v) = h
        .send(Method::POST, "/adv_docs/_pit?keep_alive=1m", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let pit_id = pit_v["id"].as_str().unwrap().to_string();

    let (st, del_pit1) = h
        .send(Method::DELETE, "/_pit", Some(json!({ "id": pit_id })))
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del_pit1["succeeded"], true);
    assert_eq!(del_pit1["num_freed"], 1);

    let (st, del_pit2) = h
        .send(Method::DELETE, "/_pit", Some(json!({ "id": pit_id })))
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del_pit2["succeeded"], false);
    assert_eq!(del_pit2["num_freed"], 0);

    assert_eq!(
        h.send(Method::DELETE, "/_pit", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(Method::DELETE, "/_pit", "{bad", "application/json").await.0,
        StatusCode::BAD_REQUEST
    );

    // 2. Scroll next + clear via body (empty, single string, array, bad JSON) + clear via path
    let (st, sc1) = h
        .send(
            Method::POST,
            "/adv_docs/_search?scroll=1m",
            Some(json!({ "size": 1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let sid1 = sc1["_scroll_id"].as_str().unwrap().to_string();

    let (st, sc2) = h
        .send(
            Method::POST,
            "/adv_docs/_search?scroll=1m",
            Some(json!({ "size": 1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let sid2 = sc2["_scroll_id"].as_str().unwrap().to_string();

    let (st, sc3) = h
        .send(
            Method::POST,
            "/adv_docs/_search?scroll=1m",
            Some(json!({ "size": 1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let sid3 = sc3["_scroll_id"].as_str().unwrap().to_string();

    assert_eq!(
        h.send(Method::POST, "/_search/scroll", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    // Clear empty body -> 0 freed
    let (st, clr0) = h.send(Method::DELETE, "/_search/scroll", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(clr0["num_freed"], 0);
    // Clear single string
    let (st, clr1) = h
        .send(
            Method::DELETE,
            "/_search/scroll",
            Some(json!({ "scroll_id": sid1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(clr1["num_freed"], 1);
    // Clear array
    let (st, clr2) = h
        .send(
            Method::DELETE,
            "/_search/scroll",
            Some(json!({ "scroll_id": [sid2, "nonexistent"] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(clr2["num_freed"], 1);
    // Bad JSON
    assert_eq!(
        h.send_str(Method::DELETE, "/_search/scroll", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    // Clear by path (existing -> 1, missing -> 0)
    let (st, clrp1) = h
        .send(Method::DELETE, &format!("/_search/scroll/{sid3}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(clrp1["num_freed"], 1);
    let (st, clrp2) = h
        .send(Method::DELETE, "/_search/scroll/missing_sid", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(clrp2["num_freed"], 0);

    // 3. Component Templates (with & without mappings, GET all, GET single 200/404, DELETE 200/404)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_component_template/ct_settings",
            Some(json!({ "template": { "settings": { "number_of_shards": 1 } } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(
            Method::PUT,
            "/_component_template/ct_map",
            Some(json!({ "template": { "mappings": { "properties": { "k": { "type": "keyword" } } } } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let (st, cts_all) = h.send(Method::GET, "/_component_template", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cts_all["component_templates"].as_array().unwrap().len(), 2);
    let (st, ct_one) = h
        .send(Method::GET, "/_component_template/ct_settings", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ct_one["component_templates"][0]["name"], "ct_settings");
    assert_eq!(
        h.send(Method::GET, "/_component_template/missing", None).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send(Method::DELETE, "/_component_template/ct_map", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_component_template/ct_map", None).await.0,
        StatusCode::NOT_FOUND
    );

    // 4. Index Templates & Legacy /_template (PUT with mappings/settings/composed_of/data_stream, GET/DELETE)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_index_template/it_logs",
            Some(json!({
                "index_patterns": ["logs-*"],
                "priority": 50,
                "composed_of": ["ct_settings"],
                "data_stream": {},
                "template": {
                    "settings": { "number_of_shards": 1 },
                    "mappings": { "properties": { "msg": { "type": "text" } } }
                }
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::PUT, "/_index_template/bad", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    let (st, its_all) = h.send(Method::GET, "/_index_template", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(its_all["index_templates"].as_array().unwrap().len(), 1);
    let (st, it_one) = h.send(Method::GET, "/_index_template/it_logs", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(it_one["index_templates"][0]["name"], "it_logs");
    assert_eq!(
        h.send(Method::GET, "/_index_template/missing", None).await.0,
        StatusCode::NOT_FOUND
    );

    // Legacy /_template GET all & GET single (200 & 404)
    let (st, leg_all) = h.send(Method::GET, "/_template", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(leg_all.get("it_logs").is_some());
    let (st, leg_one) = h.send(Method::GET, "/_template/it_logs", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(leg_one["it_logs"]["order"], 50);
    assert_eq!(
        h.send(Method::GET, "/_template/missing", None).await.0,
        StatusCode::NOT_FOUND
    );

    // 5. Data Streams (PUT, GET all, GET single exact/wildcard/404, rollover, DELETE 200/404)
    assert_eq!(
        h.send(Method::PUT, "/_data_stream/logs-svc", None).await.0,
        StatusCode::OK
    );
    let (st, ds_all) = h.send(Method::GET, "/_data_stream", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ds_all["data_streams"][0]["name"], "logs-svc");
    let (st, ds_one) = h.send(Method::GET, "/_data_stream/logs-svc", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ds_one["data_streams"].as_array().unwrap().len(), 1);
    let (st, ds_wc) = h.send(Method::GET, "/_data_stream/none-*", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(ds_wc["data_streams"].as_array().unwrap().is_empty());
    assert_eq!(
        h.send(Method::GET, "/_data_stream/missing_ds", None).await.0,
        StatusCode::NOT_FOUND
    );
    let (st, ds_ro) = h
        .send(Method::POST, "/_data_stream/logs-svc/_rollover", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ds_ro["rolled_over"], true);
    assert_eq!(
        h.send(Method::DELETE, "/_data_stream/logs-svc", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_data_stream/logs-svc", None).await.0,
        StatusCode::NOT_FOUND
    );

    // Delete index template (200 & 404)
    assert_eq!(
        h.send(Method::DELETE, "/_index_template/it_logs", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_index_template/it_logs", None).await.0,
        StatusCode::NOT_FOUND
    );

    // 6. Stored Scripts (PUT, GET 200/404, DELETE 200/404, bad JSON / missing source)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_scripts/sc_inc",
            Some(json!({ "script": { "lang": "painless", "source": "ctx._source.num += 1" } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let (st, gsc) = h.send(Method::GET, "/_scripts/sc_inc", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gsc["found"], true);
    let (st, gsc_m) = h.send(Method::GET, "/_scripts/missing_sc", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    assert_eq!(gsc_m["found"], false);
    assert_eq!(
        h.send(Method::DELETE, "/_scripts/sc_inc", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_scripts/sc_inc", None).await.0,
        StatusCode::NOT_FOUND
    );

    // 7. Ingest Pipelines (PUT, GET all, GET single 200/404, _simulate keep/drop/nested, DELETE 200/404)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ingest/pipeline/child_pipe",
            Some(json!({ "processors": [{ "set": { "field": "nested", "value": true } }] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ingest/pipeline/parent_pipe",
            Some(json!({
                "processors": [
                    { "drop": { "if": "ctx.drop_me == true" } },
                    { "pipeline": { "name": "child_pipe" } }
                ]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let (st, pall) = h.send(Method::GET, "/_ingest/pipeline", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(pall.get("parent_pipe").is_some());
    let (st, pone) = h
        .send(Method::GET, "/_ingest/pipeline/parent_pipe", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(pone.get("parent_pipe").is_some());
    assert_eq!(
        h.send(Method::GET, "/_ingest/pipeline/missing_p", None).await.0,
        StatusCode::NOT_FOUND
    );

    let (st, sim) = h
        .send(
            Method::POST,
            "/_ingest/pipeline/parent_pipe/_simulate",
            Some(json!({
                "docs": [
                    { "_source": { "drop_me": false, "v": 1 } },
                    { "_source": { "drop_me": true, "v": 2 } }
                ]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sim["docs"][0]["doc"]["_source"]["nested"], true);
    assert!(sim["docs"][1]["doc"].is_null());

    assert_eq!(
        h.send(Method::POST, "/_ingest/pipeline/missing_p/_simulate", Some(json!({ "docs": [] })))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send_str(
            Method::POST,
            "/_ingest/pipeline/parent_pipe/_simulate",
            "{bad",
            "application/json"
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    assert_eq!(
        h.send(Method::DELETE, "/_ingest/pipeline/parent_pipe", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_ingest/pipeline/parent_pipe", None).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn test_advanced_update_by_query_reindex_tasks_and_async_search() {
    let h = TestHarness::new().await;

    // Seed source index with 3 docs + drop pipeline for reindex
    for i in 1..=3 {
        assert_eq!(
            h.send(
                Method::PUT,
                &format!("/src_idx/_doc/{i}?refresh=true"),
                Some(json!({ "val": i, "drop_it": i == 3 })),
            )
            .await
            .0,
            StatusCode::CREATED
        );
    }
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ingest/pipeline/reindex_pipe",
            Some(json!({
                "processors": [
                    { "drop": { "if": "ctx.drop_it == true" } },
                    { "set": { "field": "reindexed", "value": true } }
                ]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );

    // 1. _update_by_query: empty body (line 596), sync with script (lines 603, 699-712, 732),
    //    async with script AND async without script (lines 609-685)
    let (st, ubq_empty) = h
        .send(Method::POST, "/src_idx/_update_by_query?refresh=true", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ubq_empty["updated"], 3);

    let (st, ubq_sc) = h
        .send(
            Method::POST,
            "/src_idx/_update_by_query?refresh=true",
            Some(json!({
                "query": { "ids": { "values": ["1"] } },
                "script": { "source": "ctx._source.val += 10" }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ubq_sc["updated"], 1);
    let (st, d1) = h.send(Method::GET, "/src_idx/_doc/1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(d1["_source"]["val"], 11);

    let (st, ubq_async_sc) = h
        .send(
            Method::POST,
            "/src_idx/_update_by_query?wait_for_completion=false&refresh=true",
            Some(json!({
                "query": { "ids": { "values": ["2"] } },
                "script": { "source": "ctx._source.val += 20" }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let tid1 = ubq_async_sc["task"].as_str().unwrap().to_string();
    let t1_done = h.wait_task_completed(&tid1, None).await;
    assert_eq!(t1_done["response"]["updated"], 1);

    let (st, ubq_async_plain) = h
        .send(
            Method::POST,
            "/src_idx/_update_by_query?wait_for_completion=false&refresh=true",
            Some(json!({ "query": { "ids": { "values": ["1"] } } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let tid2 = ubq_async_plain["task"].as_str().unwrap().to_string();
    let t2_done = h.wait_task_completed(&tid2, None).await;
    assert_eq!(t2_done["response"]["updated"], 1);

    // Async update_by_query & reindex on missing index exercise background fail_task paths
    let (st, ubq_fail) = h
        .send(
            Method::POST,
            "/missing_ubq_idx/_update_by_query?wait_for_completion=false",
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let ubq_fail_done = h
        .wait_task_completed(ubq_fail["task"].as_str().unwrap(), None)
        .await;
    assert!(ubq_fail_done.get("error").is_some());

    let (st, ri_fail) = h
        .send(
            Method::POST,
            "/_reindex?wait_for_completion=false",
            Some(json!({ "source": { "index": "missing_ri_src" }, "dest": { "index": "dest_fail" } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let ri_fail_done = h
        .wait_task_completed(ri_fail["task"].as_str().unwrap(), None)
        .await;
    assert!(ri_fail_done.get("error").is_some());

    // 2. _reindex: sync (with query, max_docs, script, dest.pipeline with drop -> lines 770-920),
    //    async wait_for_completion=false (lines 795-867)
    let (st, ri_sync) = h
        .send(
            Method::POST,
            "/_reindex?refresh=true",
            Some(json!({
                "max_docs": 10,
                "source": { "index": "src_idx", "query": { "match_all": {} } },
                "dest": { "index": "dest_sync", "pipeline": "reindex_pipe" },
                "script": { "source": "ctx._source.val += 1" }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ri_sync["created"], 2); // doc 3 dropped by pipeline

    let (st, ri_async) = h
        .send(
            Method::POST,
            "/_reindex?wait_for_completion=false&refresh=true",
            Some(json!({
                "source": { "index": "src_idx", "query": { "match_all": {} } },
                "dest": { "index": "dest_async", "pipeline": "reindex_pipe" },
                "script": { "source": "ctx._source.val += 2" }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let ri_tid = ri_async["task"].as_str().unwrap().to_string();
    let ri_done = h.wait_task_completed(&ri_tid, None).await;
    assert_eq!(ri_done["response"]["created"], 2);

    assert_eq!(
        h.send(Method::POST, "/_reindex", Some(json!({ "dest": { "index": "d" } })))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send(Method::POST, "/_reindex", Some(json!({ "source": { "index": "s" } })))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // 3. Tasks API: list_tasks (with populated tasks -> lines 1751-1757), get_task (200 & 404),
    //    cancel_task (200 & 404)
    let manual_tid = h
        .state
        .coord
        .tasks
        .start_task("indices:test/manual", "cancellable task", true);
    let (st, tasks_list) = h.send(Method::GET, "/_tasks", None).await;
    assert_eq!(st, StatusCode::OK);
    let nodes_obj = tasks_list["nodes"].as_object().unwrap();
    assert!(!nodes_obj.is_empty());

    let (st, gt) = h
        .send(Method::GET, &format!("/_tasks/{manual_tid}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gt["completed"], false);
    assert_eq!(
        h.send(Method::GET, "/_tasks/no_such_task", None).await.0,
        StatusCode::NOT_FOUND
    );

    let (st, ct) = h
        .send(Method::POST, &format!("/_tasks/{manual_tid}/_cancel"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ct["cancelled"], true);
    assert_eq!(
        h.send(Method::POST, "/_tasks/no_such_task/_cancel", None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    // 4. Async Search: root (empty body -> lines 1815-1822, 1842), wait_for_completion_timeout=0ms,
    //    failing search hitting `fail_async_search` (line 1870), GET, status, DELETE (200 & 404)
    let (st, as_root) = h
        .send(
            Method::POST,
            "/_async_search?wait_for_completion_timeout=2s",
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let as_id = as_root["id"].as_str().unwrap().to_string();

    let (st, as_get) = h
        .send(Method::GET, &format!("/_async_search/{as_id}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(as_get["id"], as_id);

    let (st, as_st) = h
        .send(Method::GET, &format!("/_async_search/status/{as_id}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(as_st["id"], as_id);

    let (st, as_del) = h
        .send(Method::DELETE, &format!("/_async_search/{as_id}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(as_del["acknowledged"], true);

    // 404 after delete
    assert_eq!(
        h.send(Method::GET, &format!("/_async_search/{as_id}"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send(Method::GET, &format!("/_async_search/status/{as_id}"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send(Method::DELETE, &format!("/_async_search/{as_id}"), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    // Failing async search on missing explicit index -> triggers fail_async_search (line 1870)
    let (st, as_fail) = h
        .send(
            Method::POST,
            "/definitely_missing_index/_async_search?wait_for_completion_timeout=2s",
            Some(json!({})),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(as_fail.get("error").is_some() || as_fail["is_running"] == false);

    // Zero wait timeout
    let (st, _) = h
        .send(
            Method::POST,
            "/src_idx/_async_search?wait_for_completion_timeout=0ms",
            Some(json!({})),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn test_advanced_ilm_rollover_snapshots_and_cluster_ops() {
    let h = TestHarness::new().await;

    // 1. Cluster allocation explain BEFORE any index exists -> 400 (lines 1710-1715)
    assert_eq!(
        h.send(Method::GET, "/_cluster/allocation/explain", None).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(
            Method::POST,
            "/_cluster/allocation/explain",
            "{bad",
            "application/json"
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    // Create a numbered index + alias for ILM, Rollover, Snapshot, Allocation Explain & Reroute
    assert_eq!(
        h.send(
            Method::PUT,
            "/logs-000001",
            Some(json!({ "aliases": { "logs_write": {} } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(
            Method::PUT,
            "/logs-000001/_doc/1?refresh=true",
            Some(json!({ "msg": "entry one" })),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    // 2. ILM Policies & Operations (lines 925-1030)
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ilm/policy/hot_warm",
            Some(json!({
                "policy": {
                    "phases": {
                        "hot": { "min_age": "0ms", "actions": {} },
                        "warm": { "min_age": "1d", "actions": {} }
                    }
                }
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    // Top-level phases syntax + error paths
    assert_eq!(
        h.send(
            Method::PUT,
            "/_ilm/policy/direct_pol",
            Some(json!({ "phases": { "hot": { "actions": {} } } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::PUT, "/_ilm/policy/bad_pol", Some(json!({}))).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send_str(Method::PUT, "/_ilm/policy/bad_json", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    let (st, pols_all) = h.send(Method::GET, "/_ilm/policy", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(pols_all.get("hot_warm").is_some());
    let (st, pol_one) = h.send(Method::GET, "/_ilm/policy/hot_warm", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(pol_one.get("hot_warm").is_some());
    assert_eq!(
        h.send(Method::GET, "/_ilm/policy/missing_pol", None).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send(Method::DELETE, "/_ilm/policy/direct_pol", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_ilm/policy/direct_pol", None).await.0,
        StatusCode::NOT_FOUND
    );

    // ILM stop / status / start / explain / move / retry
    assert_eq!(h.send(Method::POST, "/_ilm/stop", None).await.0, StatusCode::OK);
    let (st, ilm_st) = h.send(Method::GET, "/_ilm/status", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ilm_st["operation_mode"], "STOPPED");
    assert_eq!(h.send(Method::POST, "/_ilm/start", None).await.0, StatusCode::OK);
    let (st, ilm_st2) = h.send(Method::GET, "/_ilm/status", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ilm_st2["operation_mode"], "RUNNING");

    assert_eq!(
        h.send(Method::GET, "/logs-000001/_ilm/explain", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(
            Method::POST,
            "/_ilm/move/logs-000001",
            Some(json!({ "next_step": { "phase": "warm" } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(
            Method::POST,
            "/_ilm/move/logs-000001",
            Some(json!({ "phase": "hot" })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::POST, "/_ilm/move/logs-000001", Some(json!({})))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send(Method::POST, "/logs-000001/_ilm/retry", None).await.0,
        StatusCode::OK
    );

    // 3. Alias Rollover (implicit, conditions JSON, explicit new_index, invalid JSON -> lines 1040-1073)
    let (st, ro1) = h
        .send(
            Method::POST,
            "/logs_write/_rollover",
            Some(json!({ "conditions": { "max_docs": 1 } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ro1["rolled_over"], true);

    let (st, ro2) = h
        .send(Method::POST, "/logs_write/_rollover/logs-explicit-000003", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ro2["new_index"], "logs-explicit-000003");
    assert_eq!(
        h.send_str(Method::POST, "/logs_write/_rollover", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    // 4. Snapshots & Restore (lines 1118-1220)
    let repo_dir = h.dir.path().join("snap_repo_adv");
    assert_eq!(
        h.send(
            Method::PUT,
            "/_snapshot/my_repo",
            Some(json!({ "type": "fs", "settings": { "location": repo_dir } })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::PUT, "/_snapshot/bad_repo", Some(json!({ "type": "fs" })))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (st, repos_all) = h.send(Method::GET, "/_snapshot", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(repos_all.get("my_repo").is_some());
    let (st, repos_star) = h.send(Method::GET, "/_snapshot/_all", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(repos_star.get("my_repo").is_some());

    // Create snapshot with empty body & with indices filter
    let (st, sn1) = h
        .send(Method::PUT, "/_snapshot/my_repo/snap1", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sn1["snapshot"]["snapshot"], "snap1");

    let (st, sn2) = h
        .send(
            Method::PUT,
            "/_snapshot/my_repo/snap2",
            Some(json!({ "indices": "logs-000001" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sn2["snapshot"]["snapshot"], "snap2");

    let (st, snaps_all) = h
        .send(Method::GET, "/_snapshot/my_repo/_all", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(snaps_all["snapshots"].as_array().unwrap().len(), 2);

    let (st, snaps_one) = h
        .send(Method::GET, "/_snapshot/my_repo/snap2", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(snaps_one["snapshots"].as_array().unwrap().len(), 1);

    // Restore snapshot with rename pattern & empty body (after deleting original)
    let (st, rst1) = h
        .send(
            Method::POST,
            "/_snapshot/my_repo/snap2/_restore",
            Some(json!({
                "rename_pattern": "logs-(.+)",
                "rename_replacement": "restored-$1"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(rst1["snapshot"]["indices"].as_array().unwrap().iter().any(|x| x == "restored-000001"));

    assert_eq!(
        h.send(Method::DELETE, "/logs-000001", None).await.0,
        StatusCode::OK
    );
    let (st, _) = h
        .send(Method::POST, "/_snapshot/my_repo/snap2/_restore", None)
        .await;
    assert_eq!(st, StatusCode::OK);

    assert_eq!(
        h.send(Method::DELETE, "/_snapshot/my_repo/snap1", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        h.send(Method::DELETE, "/_snapshot/my_repo", None).await.0,
        StatusCode::OK
    );

    // 5. Cluster Ops: settings PUT/GET, allocation/explain (auto index & explicit), reroute (empty & commands)
    let (st, cs_put) = h
        .send(
            Method::PUT,
            "/_cluster/settings",
            Some(json!({
                "persistent": { "cluster.routing.allocation.enable": "all" },
                "transient": { "search.max_buckets": 10000 }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cs_put["acknowledged"], true);
    assert_eq!(
        h.send_str(Method::PUT, "/_cluster/settings", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    let (st, ae_auto) = h
        .send(Method::GET, "/_cluster/allocation/explain", None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(ae_auto.get("index").is_some());

    let (st, ae_exp) = h
        .send(
            Method::POST,
            "/_cluster/allocation/explain",
            Some(json!({ "index": "logs-000001", "shard": 0, "primary": true })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ae_exp["index"], "logs-000001");

    let (st, rr_empty) = h.send(Method::POST, "/_cluster/reroute", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rr_empty["acknowledged"], true);

    let self_name = h.state.coord.self_desc.node_name.clone();
    let (st, rr_cmd) = h
        .send(
            Method::POST,
            "/_cluster/reroute",
            Some(json!({
                "commands": [{
                    "move": {
                        "index": "logs-000001",
                        "shard": 0,
                        "from_node": self_name,
                        "to_node": self_name
                    }
                }]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rr_cmd["acknowledged"], true);
    assert_eq!(
        h.send_str(Method::POST, "/_cluster/reroute", "{bad", "application/json")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn test_advanced_security_endpoints_and_owner_isolation() {
    // Part A: Security disabled -> anonymous API key creation & authenticate behavior (lines 1461-1529, 1225-1239)
    {
        let h_no_sec = TestHarness::new().await;
        let (st, auth_anon) = h_no_sec
            .send(Method::GET, "/_security/_authenticate", None)
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(auth_anon["enabled"], true);

        let (st, ak) = h_no_sec
            .send(
                Method::POST,
                "/_security/api_key",
                Some(json!({ "name": "dev_key", "expiration": "1h" })),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        let ak_id = ak["id"].as_str().unwrap().to_string();
        assert!(!ak["encoded"].as_str().unwrap().is_empty());

        let (st, ak_list) = h_no_sec.send(Method::GET, "/_security/api_key", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ak_list["api_keys"].as_array().unwrap().len(), 1);

        let (st, ak_del1) = h_no_sec
            .send(
                Method::DELETE,
                "/_security/api_key",
                Some(json!({ "id": ak_id })),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ak_del1["invalidated_api_keys"].as_array().unwrap().len(), 1);

        let (st, ak_del2) = h_no_sec
            .send(
                Method::DELETE,
                "/_security/api_key",
                Some(json!({ "id": "missing_key" })),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert!(ak_del2["invalidated_api_keys"].as_array().unwrap().is_empty());

        assert_eq!(
            h_no_sec
                .send(Method::DELETE, "/_security/api_key", Some(json!({})))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            h_no_sec
                .send_str(Method::DELETE, "/_security/api_key", "{bad", "application/json")
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    // Part B: Security enabled -> full CRUD, privilege escalation guards, ApiKey auth & owner isolation
    let h = TestHarness::new_with_security("adminpass").await;
    let admin = basic_auth("elastic", "adminpass");

    // 1. _authenticate valid & invalid (direct handler Err path line 1237 via invalid header)
    let (st, auth_ok) = h
        .send_auth(Method::GET, "/_security/_authenticate", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(auth_ok["username"], "elastic");
    let bad_auth = basic_auth("elastic", "wrongpw");
    assert_eq!(
        h.send_auth(Method::GET, "/_security/_authenticate", &bad_auth, None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    // Direct call to security_authenticate handler with bad auth header hits line 1237
    let mut bad_hdrs = HeaderMap::new();
    bad_hdrs.insert(header::AUTHORIZATION, bad_auth.parse().unwrap());
    let direct_unauth = security_authenticate(State(h.state.clone()), bad_hdrs).await;
    assert_eq!(direct_unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Users, Roles, Role Mappings list/delete/password-404 & escalation guards (lines 1287-1641)
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/sec_mgr",
            &admin,
            Some(json!({
                "cluster": ["manage"],
                "indices": [{ "names": ["pub-*"], "privileges": ["read"] }]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/alice",
            &admin,
            Some(json!({ "password": "pw", "roles": ["sec_mgr"], "full_name": "Alice", "email": "a@x.io" })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role_mapping/rm_alice",
            &admin,
            Some(json!({ "roles": ["sec_mgr"], "rules": { "field": { "username": "alice" } } })),
        )
        .await
        .0,
        StatusCode::OK
    );

    let alice = basic_auth("alice", "pw");

    // Escalation guards: non-superuser cluster:manage CANNOT define superuser/cluster:all role (1368-1374)
    // and CANNOT map superuser in role_mapping (1567-1571)
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/evil_all",
            &alice,
            Some(json!({ "cluster": ["all"] })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/superuser",
            &alice,
            Some(json!({ "cluster": ["monitor"] })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role_mapping/evil_map",
            &alice,
            Some(json!({ "roles": ["superuser"], "rules": {} })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    // List & delete users, roles, role_mappings (200 & 404) + password change missing user (1543)
    let (st, users_all) = h.send_auth(Method::GET, "/_security/user", &admin, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(users_all.get("alice").is_some());

    let (st, roles_all) = h.send_auth(Method::GET, "/_security/role", &admin, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(roles_all.get("sec_mgr").is_some());

    let (st, rms_all) = h
        .send_auth(Method::GET, "/_security/role_mapping", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(rms_all.get("rm_alice").is_some());

    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/ghost/_password",
            &admin,
            Some(json!({ "password": "newpw" })),
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    // API key creation by superuser & usage via `Authorization: ApiKey ...`
    let (st, ak_admin) = h
        .send_auth(
            Method::POST,
            "/_security/api_key",
            &admin,
            Some(json!({ "name": "admin_key", "roles": ["sec_mgr"], "expiration": "1h" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let ak_hdr = format!("ApiKey {}", ak_admin["encoded"].as_str().unwrap());
    let (st, ak_auth) = h
        .send_auth(Method::GET, "/_security/_authenticate", &ak_hdr, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ak_auth["username"], "elastic");

    // 3. Session / Task / AsyncSearch / Reindex / UpdateByQuery owner isolation & authorization
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/pub-1/_doc/1?refresh=true",
            &admin,
            Some(json!({ "msg": "hi" })),
        )
        .await
        .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/priv-1/_doc/1?refresh=true",
            &admin,
            Some(json!({ "msg": "secret" })),
        )
        .await
        .0,
        StatusCode::CREATED
    );

    // Admin creates PIT, Scroll, Task, AsyncSearch -> alice cannot delete/read/cancel admin's resources
    let (st, pit_v) = h
        .send_auth(Method::POST, "/pub-1/_pit?keep_alive=1m", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        h.send_auth(
            Method::DELETE,
            "/_pit",
            &alice,
            Some(json!({ "id": pit_v["id"] })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    let (st, sc_v) = h
        .send_auth(
            Method::POST,
            "/pub-1/_search?scroll=1m",
            &admin,
            Some(json!({ "size": 1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let sc_id = sc_v["_scroll_id"].as_str().unwrap().to_string();
    assert_eq!(
        h.send_auth(
            Method::DELETE,
            "/_search/scroll",
            &alice,
            Some(json!({ "scroll_id": sc_id })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(
            Method::DELETE,
            &format!("/_search/scroll/{sc_id}"),
            &alice,
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    let admin_tid = h.state.coord.tasks.start_task_with_owner(
        "indices:test",
        "admin task",
        true,
        Some("elastic".into()),
    );
    // alice calling GET /_tasks does NOT see admin's task; GET /_tasks/{id} -> 403; POST _cancel -> 403
    let (st, alice_tasks) = h.send_auth(Method::GET, "/_tasks", &alice, None).await;
    assert_eq!(st, StatusCode::OK);
    let node_tasks = alice_tasks["nodes"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()["tasks"]
        .as_object()
        .unwrap();
    assert!(node_tasks.get(&admin_tid).is_none());
    assert_eq!(
        h.send_auth(Method::GET, &format!("/_tasks/{admin_tid}"), &alice, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(
            Method::POST,
            &format!("/_tasks/{admin_tid}/_cancel"),
            &alice,
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    let (st, as_v) = h
        .send_auth(
            Method::POST,
            "/pub-1/_async_search?wait_for_completion_timeout=2s",
            &admin,
            Some(json!({})),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let as_id = as_v["id"].as_str().unwrap().to_string();
    assert_eq!(
        h.send_auth(
            Method::GET,
            &format!("/_async_search/status/{as_id}"),
            &alice,
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        h.send_auth(
            Method::DELETE,
            &format!("/_async_search/{as_id}"),
            &alice,
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    // Reindex: alice can read pub-1, CANNOT write priv-dest -> 403 (lines 770-774)
    assert_eq!(
        h.send_auth(
            Method::POST,
            "/_reindex",
            &alice,
            Some(json!({ "source": { "index": "pub-1" }, "dest": { "index": "priv-dest" } })),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // Update by query on pub-1 (alice only has read, not write) -> 403 (line 593)
    assert_eq!(
        h.send_auth(Method::POST, "/pub-1/_update_by_query", &alice, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );

    // Cleanup deletions (200 & 404)
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/role_mapping/rm_alice", &admin, None)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/role_mapping/rm_alice", &admin, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/user/alice", &admin, None)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/user/alice", &admin, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/role/sec_mgr", &admin, None)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(Method::DELETE, "/_security/role/sec_mgr", &admin, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn test_reindex_reports_failures_and_updated_counts() {
    let h = TestHarness::new().await;

    // Source index stores `num` as text: "10" coerces cleanly into dest `long`, while "not_a_number" fails
    assert_eq!(
        h.send(Method::PUT, "/ri-src/_doc/d1?refresh=true", Some(json!({"num": "10"}))).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.send(Method::PUT, "/ri-src/_doc/d2?refresh=true", Some(json!({"num": "not_a_number"}))).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.send(
            Method::PUT,
            "/ri-dst",
            Some(json!({"mappings": {"properties": {"num": {"type": "long"}}}})),
        )
        .await
        .0,
        StatusCode::OK
    );

    // First reindex: d1 created, d2 fails with mapper_parsing_exception reported in failures[]
    let (st, r1) = h
        .send(
            Method::POST,
            "/_reindex?refresh=true",
            Some(json!({"source": {"index": "ri-src"}, "dest": {"index": "ri-dst"}})),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(r1["total"], 2);
    assert_eq!(r1["created"], 1);
    assert_eq!(r1["updated"], 0);
    let failures = r1["failures"].as_array().expect("failures must be array");
    assert_eq!(failures.len(), 1, "unexpected failures: {r1}");
    assert_eq!(failures[0]["index"], "ri-dst");
    assert_eq!(failures[0]["id"], "d2");
    assert_eq!(failures[0]["status"], 400);
    assert_eq!(failures[0]["cause"]["type"], "mapper_parsing_exception");

    // Second reindex: d1 already exists -> counted in updated, d2 still fails (also verify source.index as array)
    let (st, r2) = h
        .send(
            Method::POST,
            "/_reindex?refresh=true",
            Some(json!({"source": {"index": ["ri-src"]}, "dest": {"index": "ri-dst"}})),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(r2["created"], 0);
    assert_eq!(r2["updated"], 1);
    assert_eq!(r2["failures"].as_array().unwrap().len(), 1);

    // Empty array or non-string source.index returns 400
    assert_eq!(
        h.send(
            Method::POST,
            "/_reindex",
            Some(json!({"source": {"index": []}, "dest": {"index": "ri-dst"}})),
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        h.send(
            Method::POST,
            "/_reindex",
            Some(json!({"source": {"index": 123}, "dest": {"index": "ri-dst"}})),
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
}
