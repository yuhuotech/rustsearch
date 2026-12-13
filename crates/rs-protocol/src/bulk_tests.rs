use crate::test_support::{TestHarness, basic_auth};
use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

#[tokio::test]
async fn test_bulk_all_actions_pipelines_occ_and_partial_errors() {
    let h = TestHarness::new().await;

    // Create a stored script, a drop pipeline, a fail pipeline, and a normal set pipeline
    let (st, _) = h
        .send(
            Method::PUT,
            "/_scripts/inc_cnt",
            Some(json!({ "script": { "lang": "painless", "source": "ctx._source.cnt += params.d" } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(
            Method::PUT,
            "/_ingest/pipeline/drop_skip",
            Some(json!({
                "processors": [
                    { "drop": { "if": "ctx.skip == true" } },
                    { "set": { "field": "tag", "value": "kept" } }
                ]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h
        .send(
            Method::PUT,
            "/_ingest/pipeline/always_fail",
            Some(json!({
                "processors": [
                    { "fail": { "message": "forced pipeline failure" } }
                ]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    // 1. Index-scoped /{index}/_bulk with blank lines, auto-id, create, duplicate create (409),
    //    drop pipeline, fail pipeline, routing, and query pipeline
    let ndjson = concat!(
        "\n",
        "{\"index\":{\"_id\":\"d1\",\"routing\":\"r1\"}}\n",
        "{\"name\":\"first\",\"cnt\":10}\n",
        "\n",
        "{\"index\":{}}\n",
        "{\"name\":\"auto_id\",\"cnt\":1}\n",
        "{\"create\":{\"_id\":\"c1\",\"_routing\":\"r2\"}}\n",
        "{\"name\":\"created_once\",\"cnt\":5}\n",
        "{\"create\":{\"_id\":\"c1\"}}\n",
        "{\"name\":\"duplicate_create\"}\n",
        "{\"index\":{\"_id\":\"d_drop\",\"pipeline\":\"drop_skip\"}}\n",
        "{\"name\":\"should_drop\",\"skip\":true}\n",
        "{\"index\":{\"_id\":\"d_keep\",\"pipeline\":\"drop_skip\"}}\n",
        "{\"name\":\"should_keep\",\"skip\":false}\n",
        "{\"index\":{\"_id\":\"d_fail\",\"pipeline\":\"always_fail\"}}\n",
        "{\"name\":\"should_fail\"}\n",
    );
    let (st, bv) = h
        .send_str(
            Method::POST,
            "/items/_bulk?refresh=true",
            ndjson,
            "application/x-ndjson",
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bv["errors"], true);
    let items = bv["items"].as_array().unwrap();
    assert_eq!(items.len(), 7);
    assert_eq!(items[0]["index"]["status"], 201);
    assert_eq!(items[0]["index"]["_id"], "d1");
    assert_eq!(items[1]["index"]["status"], 201);
    assert!(!items[1]["index"]["_id"].as_str().unwrap().is_empty());
    assert_eq!(items[2]["create"]["status"], 201);
    assert_eq!(items[3]["create"]["status"], 409);
    assert!(items[3]["create"]["error"]["type"].as_str().is_some());
    assert_eq!(items[4]["index"]["result"], "noop");
    assert_eq!(items[4]["index"]["status"], 200);
    assert_eq!(items[5]["index"]["status"], 201);
    assert!(items[6]["index"]["error"]["reason"].as_str().unwrap().contains("forced pipeline failure"));

    // Verify dropped doc was not indexed, kept doc has pipeline field
    let (st, _) = h.send(Method::GET, "/items/_doc/d_drop", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, kept) = h.send(Method::GET, "/items/_doc/d_keep", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(kept["_source"]["tag"], "kept");

    // Fetch d1 seq_no & primary_term for OCC tests
    let (st, d1) = h.send(Method::GET, "/items/_doc/d1", None).await;
    assert_eq!(st, StatusCode::OK);
    let seq_no = d1["_seq_no"].as_u64().unwrap();
    let pterm = d1["_primary_term"].as_u64().unwrap();

    // 2. Updates (doc, doc_as_upsert, script+upsert, stored script, missing script, missing doc/script)
    //    + Delete (existing 200 & missing 404) + OCC success & conflict
    let upd_ndjson = format!(
        concat!(
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"d1\",\"if_seq_no\":{seq},\"if_primary_term\":{pt}}}}}\n",
            "{{\"doc\":{{\"extra\":\"patched\"}}}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"d1\",\"if_seq_no\":99999,\"if_primary_term\":1}}}}\n",
            "{{\"doc\":{{\"extra\":\"stale\"}}}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"u_new\"}}}}\n",
            "{{\"doc\":{{\"name\":\"upserted\"}},\"doc_as_upsert\":true}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"u_missing\"}}}}\n",
            "{{\"doc\":{{\"name\":\"nope\"}},\"doc_as_upsert\":false}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"d1\"}}}}\n",
            "{{\"script\":{{\"id\":\"inc_cnt\",\"params\":{{\"d\":5}}}}}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"s_upsert\"}}}}\n",
            "{{\"script\":{{\"source\":\"ctx._source.cnt += 1\"}},\"upsert\":{{\"cnt\":100}}}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"s_bad\"}}}}\n",
            "{{\"script\":{{\"id\":\"nonexistent_script\"}}}}\n",
            "{{\"update\":{{\"_index\":\"items\",\"_id\":\"u_empty\"}}}}\n",
            "{{}}\n",
            "{{\"delete\":{{\"_index\":\"items\",\"_id\":\"c1\"}}}}\n",
            "{{\"delete\":{{\"_index\":\"items\",\"_id\":\"never_existed\"}}}}\n"
        ),
        seq = seq_no,
        pt = pterm
    );
    let (st, bv2) = h
        .send_str(
            Method::POST,
            "/_bulk?refresh=true",
            &upd_ndjson,
            "application/x-ndjson",
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bv2["errors"], true);
    let items2 = bv2["items"].as_array().unwrap();
    assert_eq!(items2.len(), 10);
    assert_eq!(items2[0]["update"]["status"], 200);
    assert_eq!(items2[1]["update"]["status"], 409);
    assert_eq!(items2[2]["update"]["status"], 201);
    assert_eq!(items2[3]["update"]["status"], 404);
    assert_eq!(items2[4]["update"]["status"], 200);
    assert_eq!(items2[5]["update"]["status"], 201);
    assert!(items2[6]["update"].get("error").is_some());
    assert_eq!(items2[7]["update"]["status"], 400);
    assert_eq!(items2[8]["delete"]["status"], 200);
    assert_eq!(items2[8]["delete"]["result"], "deleted");
    assert_eq!(items2[9]["delete"]["status"], 404);
    assert_eq!(items2[9]["delete"]["result"], "not_found");

    // Verify script & doc updates persisted
    let (st, d1_after) = h.send(Method::GET, "/items/_doc/d1", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(d1_after["_source"]["extra"], "patched");
    assert_eq!(d1_after["_source"]["cnt"], 15);

    let (st, su_after) = h.send(Method::GET, "/items/_doc/s_upsert", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(su_after["_source"]["cnt"], 100);

    // 3. Bulk with zero executable actions (empty or all dropped) hits `actions.is_empty()` branch
    let (st, empty_b) = h
        .send_str(Method::POST, "/_bulk", "\n\n", "application/x-ndjson")
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(empty_b["errors"], false);
    assert_eq!(empty_b["items"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn test_bulk_malformed_requests_and_security_rbac() {
    let h = TestHarness::new_with_security("adminpass").await;
    let admin = basic_auth("elastic", "adminpass");

    // Malformed payloads (as admin so RBAC passes and parser runs)
    let bad_cases: &[(&str, Vec<u8>)] = &[
        // Invalid UTF-8
        ("/_bulk", vec![0xff, 0xfe]),
        // Invalid JSON metadata line
        ("/_bulk", b"{not-json}\n".to_vec()),
        // Metadata not a JSON object
        ("/_bulk", b"[]\n".to_vec()),
        // Empty JSON object metadata
        ("/_bulk", b"{}\n".to_vec()),
        // Unsupported bulk action
        ("/_bulk", b"{\"merge\":{\"_index\":\"idx\",\"_id\":\"1\"}}\n{}\n".to_vec()),
        // Missing _index on root /_bulk
        ("/_bulk", b"{\"index\":{\"_id\":\"1\"}}\n{}\n".to_vec()),
        // Missing _id on delete
        ("/idx/_bulk", b"{\"delete\":{}}\n".to_vec()),
        // Missing _id on update
        ("/idx/_bulk", b"{\"update\":{}}\n{\"doc\":{\"a\":1}}\n".to_vec()),
        // Missing document body line for index
        ("/idx/_bulk", b"{\"index\":{\"_id\":\"1\"}}\n".to_vec()),
        // Missing document body line for create
        ("/idx/_bulk", b"{\"create\":{\"_id\":\"1\"}}\n".to_vec()),
        // Missing body line for update
        ("/idx/_bulk", b"{\"update\":{\"_id\":\"1\"}}\n".to_vec()),
    ];

    for (uri, body) in bad_cases {
        let (st, _, raw) = h
            .send_raw(
                Method::POST,
                uri,
                Some(&admin),
                body.clone(),
                "application/x-ndjson",
                &[],
            )
            .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for {uri} body {:?}, got {st} ({})",
            String::from_utf8_lossy(body),
            String::from_utf8_lossy(&raw)
        );
    }

    // Create a restricted writer role for `allowed-*` only
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/_security/role/allowed_writer",
            &admin,
            Some(json!({
                "cluster": [],
                "indices": [{ "names": ["allowed-*"], "privileges": ["write", "read"] }]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/_security/user/writer",
            &admin,
            Some(json!({ "password": "pw", "roles": ["allowed_writer"] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let writer = basic_auth("writer", "pw");

    // Authorized bulk succeeds
    let ok_bulk = b"{\"index\":{\"_id\":\"1\"}}\n{\"v\":1}\n".to_vec();
    let (st, _, raw) = h
        .send_raw(
            Method::POST,
            "/allowed-1/_bulk?refresh=true",
            Some(&writer),
            ok_bulk,
            "application/x-ndjson",
            &[],
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let v: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(v["errors"], false);

    // Unauthorized cross-index bulk fails with 403
    let bad_bulk = b"{\"index\":{\"_index\":\"forbidden-1\",\"_id\":\"1\"}}\n{\"v\":1}\n".to_vec();
    let (st, _, _) = h
        .send_raw(
            Method::POST,
            "/allowed-1/_bulk",
            Some(&writer),
            bad_bulk,
            "application/x-ndjson",
            &[],
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}
