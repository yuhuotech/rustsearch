use super::*;
use crate::filter_path::apply_filter_path;
use crate::test_support::{TestHarness, basic_auth};
use axum::body::Body;
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use serde_json::json;
use tower::ServiceExt;

#[test]
fn test_classify_request_privilege_all_branches() {
    // UI security & /_security
    assert_eq!(
        classify_request_privilege(&Method::GET, "/_ui/api/security"),
        (None, ActionPrivilege::ClusterAdmin, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/_ui/api/security/users"),
        (None, ActionPrivilege::ClusterAdmin, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::GET, "/_security/user"),
        (None, ActionPrivilege::ClusterAdmin, false)
    );

    // /_snapshot & /_ilm GET/HEAD -> Read, mutating -> ClusterAdmin (line 219)
    assert_eq!(
        classify_request_privilege(&Method::GET, "/_snapshot/repo1"),
        (None, ActionPrivilege::Read, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::HEAD, "/_ilm/status"),
        (None, ActionPrivilege::Read, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::PUT, "/_snapshot/repo1"),
        (None, ActionPrivilege::ClusterAdmin, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/_ilm/stop"),
        (None, ActionPrivilege::ClusterAdmin, false)
    );

    // Global deferred endpoints
    for (m, p) in [
        (Method::POST, "/_bulk"),
        (Method::POST, "/_mget"),
        (Method::POST, "/_msearch"),
        (Method::POST, "/_search"),
        (Method::GET, "/_count"),
        (Method::POST, "/_async_search"),
        (Method::GET, "/_async_search/abc"),
        (Method::DELETE, "/_async_search/abc"),
        (Method::POST, "/_reindex"),
        (Method::DELETE, "/_pit"),
        (Method::GET, "/_tasks"),
        (Method::GET, "/_tasks/t1"),
        (Method::POST, "/_search/scroll"),
        (Method::DELETE, "/_search/scroll/s1"),
    ] {
        assert_eq!(
            classify_request_privilege(&m, p),
            (None, ActionPrivilege::Read, true),
            "expected deferred for {m} {p}"
        );
    }

    // Cluster-wide admin endpoints (including /_forcemerge, /_refresh, /_flush, /_cache/clear, /_tasks/{id}/_cancel)
    for (m, p, expected) in [
        (Method::GET, "/_cluster/health", ActionPrivilege::Read),
        (Method::POST, "/_cluster/allocation/explain", ActionPrivilege::Read),
        (Method::PUT, "/_cluster/settings", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_aliases", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_data_stream/ds1", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_index_template/t1", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_component_template/c1", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_template/l1", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_ingest/pipeline/p1", ActionPrivilege::ClusterAdmin),
        (Method::PUT, "/_scripts/s1", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_tasks/t1/_cancel", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_forcemerge", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_refresh", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_flush", ActionPrivilege::ClusterAdmin),
        (Method::POST, "/_cache/clear", ActionPrivilege::ClusterAdmin),
        (Method::GET, "/_refresh", ActionPrivilege::Read),
    ] {
        assert_eq!(
            classify_request_privilege(&m, p),
            (None, expected, false),
            "mismatch for {m} {p}"
        );
    }

    // Index-level Read / Manage / Write + wildcard deferral
    assert_eq!(
        classify_request_privilege(&Method::POST, "/*/_search"),
        (Some("*".into()), ActionPrivilege::Read, true)
    );
    assert_eq!(
        classify_request_privilege(&Method::GET, "/_all/_count"),
        (Some("_all".into()), ActionPrivilege::Read, true)
    );
    assert_eq!(
        classify_request_privilege(&Method::GET, "/*/_mapping"),
        (Some("*".into()), ActionPrivilege::Read, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::PUT, "/idx1/_doc/1"),
        (Some("idx1".into()), ActionPrivilege::Write, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::DELETE, "/idx1/_doc/1"),
        (Some("idx1".into()), ActionPrivilege::Write, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::DELETE, "/idx1"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/idx1/_close"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/idx1/_open"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/idx1/_clone/idx2"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::PUT, "/idx1/_mapping"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::PUT, "/idx1/_settings"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::PUT, "/idx1/_alias/a1"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
    assert_eq!(
        classify_request_privilege(&Method::POST, "/idx1/_rollover"),
        (Some("idx1".into()), ActionPrivilege::Manage, false)
    );
}

#[test]
fn test_query_helpers_and_filter_path_edge_cases() {
    // percent_decode_query_value: valid hex, invalid hex (%ZZ), trailing %
    assert_eq!(percent_decode_query_value("%2Dtook"), "-took");
    assert_eq!(percent_decode_query_value("%ZZabc%2"), "%ZZabc%2");

    // extract_filter_path_query: absent or empty filter_path (line 119)
    assert_eq!(extract_filter_path_query("a=1&b=2"), None);
    assert_eq!(extract_filter_path_query("filter_path=&b=2"), None);
    assert_eq!(
        extract_filter_path_query("foo=1&filter_path=hits.%2A"),
        Some("hits.*".into())
    );

    // filter_path.rs uncovered edge lines (12, 27, 59, 72, 77, 134)
    let doc = json!({
        "took": 7,
        "empty_obj": { "a": 1 },
        "items": [
            { "name": "x", "nested": { "k": 1 } },
            { "other": 2 }
        ]
    });
    // Empty segments & all-empty filter_path returns unchanged (lines 12, 27)
    assert_eq!(apply_filter_path(doc.clone(), " , , "), doc);
    // Empty segment mixed with valid segment
    let res1 = apply_filter_path(doc.clone(), " , took , ");
    assert_eq!(res1, json!({ "took": 7 }));

    // Nested object with no matching leaf -> returns None and omits key (line 59)
    // Array with no matching elements -> returns None and omits key (line 72)
    // Scalar visited when pattern expects deeper child `took.deep` -> None (line 77)
    let res2 = apply_filter_path(
        doc.clone(),
        "empty_obj.missing,items.missing,took.deep",
    );
    assert_eq!(res2, json!({}));

    // Leading `**` include pattern triggers `pattern_could_match_prefix` `pat[0] == "**"` (line 134)
    let res3 = apply_filter_path(doc.clone(), "**.k");
    assert_eq!(res3, json!({ "items": [{ "nested": { "k": 1 } }] }));
}

#[tokio::test]
async fn test_es_headers_middleware_ui_invalid_json_and_auth_middleware_paths() {
    // 1. Standalone router to hit es_headers_middleware edge cases:
    //    - /_ui path skips ES headers (line 89)
    //    - JSON content-type with non-JSON body + ?filter_path= passes through unchanged (line 53)
    //    - Non-JSON content-type with ?filter_path= passes through
    let test_router = Router::new()
        .route("/_ui/index.html", get(|| async { "<html>ui</html>" }))
        .route(
            "/bad_json",
            get(|| async {
                let mut r = (StatusCode::OK, "not-valid-json").into_response();
                r.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                r
            }),
        )
        .route("/plain", get(|| async { "hello plain" }))
        .layer(middleware::from_fn(es_headers_middleware));

    // /_ui skips X-Elastic-Product header
    let resp = test_router
        .clone()
        .oneshot(Request::builder().uri("/_ui/index.html").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get("x-elastic-product").is_none());

    // Invalid JSON body with application/json + ?filter_path= keeps original bytes
    let resp = test_router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/bad_json?filter_path=foo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"not-valid-json");

    // Plain text with Accept vnd header does NOT rewrite non-JSON content-type
    let resp = test_router
        .oneshot(
            Request::builder()
                .uri("/plain?filter_path=foo&other=1")
                .header("accept", "application/vnd.elasticsearch+json; compatible-with=8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-elastic-product").unwrap(), "Elasticsearch");

    // 2. Security middleware: /_ping unauthenticated, /_security/_authenticate authenticated (lines 156-165),
    //    and unauthenticated request rejected with 401
    let h = TestHarness::new_with_security("adminpass").await;
    let admin = basic_auth("elastic", "adminpass");

    let (st, _, _) = h
        .send_raw(Method::GET, "/_ping", None, Vec::new(), "application/json", &[])
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = h.send(Method::GET, "/_cluster/health", None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, auth_v) = h
        .send_auth(Method::GET, "/_security/_authenticate", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(auth_v["username"], "elastic");
    assert_eq!(auth_v["enabled"], true);

    // 3. Regression test for `/_all` RBAC classification:
    //    - A monitor user with read only on `logs-*` MUST get 403 on `/_all/_mapping`, `/_all/_settings`, `/_all/_stats`
    //    - An index-only reader (no `cluster: monitor`) MUST be allowed to call `/_all/_count` & `/_all/_search`
    assert_eq!(
        h.send_auth(Method::PUT, "/logs-1/_doc/1?refresh=true", &admin, Some(json!({ "m": "ok" })))
            .await
            .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.send_auth(Method::PUT, "/secret-1/_doc/1?refresh=true", &admin, Some(json!({ "m": "no" })))
            .await
            .0,
        StatusCode::CREATED
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/monitor_logs",
            &admin,
            Some(json!({
                "cluster": ["monitor"],
                "indices": [{ "names": ["logs-*"], "privileges": ["read"] }]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/mon_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["monitor_logs"] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/role/idx_only_logs",
            &admin,
            Some(json!({
                "cluster": [],
                "indices": [{ "names": ["logs-*"], "privileges": ["read"] }]
            })),
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        h.send_auth(
            Method::PUT,
            "/_security/user/idx_u",
            &admin,
            Some(json!({ "password": "pw", "roles": ["idx_only_logs"] })),
        )
        .await
        .0,
        StatusCode::OK
    );
    let mon_auth = basic_auth("mon_u", "pw");
    let idx_auth = basic_auth("idx_u", "pw");

    for path in ["/_all/_mapping", "/_all/_settings", "/_all/_stats"] {
        assert_eq!(
            h.send_auth(Method::GET, path, &mon_auth, None).await.0,
            StatusCode::FORBIDDEN,
            "monitor user must not bypass index RBAC via {path}"
        );
    }

    let (st, cnt) = h.send_auth(Method::GET, "/_all/_count", &idx_auth, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cnt["count"], 1);

    let (st, srch) = h
        .send_auth(Method::POST, "/_all/_search", &idx_auth, Some(json!({})))
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(srch["hits"]["total"]["value"], 1);
}

#[tokio::test]
async fn test_search_url_source_params_and_stats_metrics_routes_with_rbac() {
    let h = TestHarness::new_with_security("changeme").await;
    let admin = basic_auth("elastic", "changeme");

    // Create index & doc with multiple fields
    let (st, _) = h
        .send_auth(Method::PUT, "/srcidx", &admin, Some(json!({})))
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/srcidx/_doc/1?refresh=true",
            &admin,
            Some(json!({ "a": 1, "b": 2, "c": 3 })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);

    // 1. ?_source=false omits `_source`
    let (st, r) = h
        .send_auth(Method::GET, "/srcidx/_search?_source=false", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(r["hits"]["hits"][0].get("_source").is_none());

    // 2. ?_source=a,b includes only a and b
    let (st, r) = h
        .send_auth(Method::GET, "/srcidx/_search?_source=a,b", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let src = &r["hits"]["hits"][0]["_source"];
    assert_eq!(src["a"], 1);
    assert_eq!(src["b"], 2);
    assert!(src.get("c").is_none());

    // 3. ?_source_includes=a,b&_source_excludes=b leaves only a
    let (st, r) = h
        .send_auth(
            Method::GET,
            "/srcidx/_search?_source_includes=a,b&_source_excludes=b",
            &admin,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let src = &r["hits"]["hits"][0]["_source"];
    assert_eq!(src["a"], 1);
    assert!(src.get("b").is_none());
    assert!(src.get("c").is_none());

    // 4. ?_source=true keeps all fields; ?_source_excludes combines with body includes
    let (st, r) = h
        .send_auth(
            Method::POST,
            "/srcidx/_search?_source_excludes=c",
            &admin,
            Some(json!({ "_source": { "includes": ["a", "c"] } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let src = &r["hits"]["hits"][0]["_source"];
    assert_eq!(src["a"], 1);
    assert!(src.get("c").is_none());

    // 5. /_stats/{metrics} and /{index}/_stats/{metrics} filter requested metrics
    let (st, st_all) = h
        .send_auth(Method::GET, "/_stats/store,docs", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(st_all["_all"]["primaries"].get("store").is_some());
    assert!(st_all["_all"]["primaries"].get("docs").is_some());
    assert!(st_all["_all"]["primaries"].get("segments").is_none());

    let (st, st_idx) = h
        .send_auth(Method::GET, "/srcidx/_stats/segments", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert!(st_idx["indices"]["srcidx"]["primaries"].get("segments").is_some());
    assert!(st_idx["indices"]["srcidx"]["primaries"].get("store").is_none());

    // 6. RBAC enforcement on /{index}/_stats/{metrics}: unauthorized user gets 403
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/_security/role/other_reader",
            &admin,
            Some(json!({
                "indices": [{ "names": ["other_*"], "privileges": ["read"] }]
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/_security/user/limited",
            &admin,
            Some(json!({ "password": "pw", "roles": ["other_reader"] })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let limited = basic_auth("limited", "pw");
    let (st, _) = h
        .send_auth(Method::GET, "/srcidx/_stats/store", &limited, None)
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}
