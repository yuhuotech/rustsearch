use super::*;
use crate::cache::SearchSessionManager;
use crate::dsl::{SearchRequest, parse_query};
use rs_common::{CircuitBreaker, NodeConfig};
use rs_schema::{AnalysisSettings, IndexMapping};
use rs_storage::{BulkAction, IndexSettings, ShardWriteRequest, StorageEngine, WriteOpType};
use serde_json::json;
use tempfile::tempdir;

fn put_action(index: &str, id: &str, doc: Value, routing: Option<&str>) -> BulkAction {
    BulkAction {
        index: index.into(),
        id: id.into(),
        routing: routing.map(|s| s.to_string()),
        request: ShardWriteRequest::Put {
            id: id.into(),
            source: serde_json::to_vec(&doc).unwrap(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        },
    }
}

fn delete_action(index: &str, id: &str) -> BulkAction {
    BulkAction {
        index: index.into(),
        id: id.into(),
        routing: None,
        request: ShardWriteRequest::Delete {
            id: id.into(),
            if_seq_no: None,
            if_primary_term: None,
        },
    }
}

#[test]
fn test_sort_key_response_json_fls_and_dls_json_evaluator() {
    // 1. SearchResponse::empty & to_es_json with every optional field populated
    let empty_resp = SearchResponse::empty();
    let empty_json = empty_resp.to_es_json();
    assert_eq!(empty_json["hits"]["total"]["value"], 0);

    let full_resp = SearchResponse {
        took_ms: 12,
        timed_out: false,
        total_shards: 2,
        successful_shards: 2,
        total_hits: 100,
        total_hits_is_gte: true,
        max_score: Some(2.5),
        hits: vec![SearchHit {
            index: "idx".into(),
            id: "1".into(),
            score: None,
            sort_values: vec![json!(10)],
            source: Some(json!({"title": "a"})),
            raw_source: None,
            highlight: Some(BTreeMap::from([("title".into(), vec!["<em>a</em>".into()])])),
            fields: Some(BTreeMap::from([("f".into(), vec![json!(1)])])),
            inner_hits: Some(BTreeMap::from([("ih".into(), json!({"hits": []}))])),
            explanation: Some(json!({"value": 2.5})),
            collapse_key: None,
        }],
        aggs: BTreeMap::from([("a".into(), json!({"value": 1}))]),
        suggest: BTreeMap::from([("s".into(), json!([]))]),
        profile: Some(SearchProfile::default()),
        scroll_id: Some("scroll_1".into()),
        pit_id: Some("pit_1".into()),
    };
    let full_j = full_resp.to_es_json();
    assert_eq!(full_j["_scroll_id"], "scroll_1");
    assert_eq!(full_j["pit_id"], "pit_1");
    assert_eq!(full_j["hits"]["total"]["relation"], "gte");
    assert!(full_j["hits"]["hits"][0].get("highlight").is_some());
    assert!(full_j["hits"]["hits"][0].get("fields").is_some());
    assert!(full_j["hits"]["hits"][0].get("inner_hits").is_some());
    assert!(full_j["hits"]["hits"][0].get("_explanation").is_some());
    assert!(full_j.get("suggest").is_some());
    assert!(full_j.get("profile").is_some());

    // 2. SortKey conversions & all cmp_with combinations
    assert_eq!(SortKey::Score(1.5).to_json(), json!(1.5f32));
    assert_eq!(SortKey::F64(2.5).to_json(), json!(2.5));
    assert_eq!(SortKey::Str("x".into()).to_json(), json!("x"));
    assert_eq!(SortKey::Missing.to_json(), Value::Null);

    assert!(matches!(SortKey::from_json(&Value::Null), SortKey::Missing));
    assert!(matches!(SortKey::from_json(&json!(10)), SortKey::I64(10)));
    assert!(matches!(SortKey::from_json(&json!(1.25)), SortKey::F64(_)));
    assert!(matches!(SortKey::from_json(&json!("ab")), SortKey::Str(_)));
    assert!(matches!(SortKey::from_json(&json!(true)), SortKey::Missing));

    let pairs = [
        (SortKey::Missing, SortKey::Missing, Ordering::Equal),
        (SortKey::Missing, SortKey::I64(1), Ordering::Greater),
        (SortKey::I64(1), SortKey::Missing, Ordering::Less),
        (SortKey::Score(1.0), SortKey::Score(2.0), Ordering::Less),
        (SortKey::Score(1.0), SortKey::F64(2.0), Ordering::Less),
        (SortKey::F64(2.0), SortKey::Score(1.0), Ordering::Greater),
        (SortKey::Score(1.0), SortKey::I64(2), Ordering::Less),
        (SortKey::I64(2), SortKey::Score(1.0), Ordering::Greater),
        (SortKey::F64(1.0), SortKey::F64(2.0), Ordering::Less),
        (SortKey::I64(1), SortKey::F64(2.5), Ordering::Less),
        (SortKey::F64(2.5), SortKey::I64(1), Ordering::Greater),
        (SortKey::Str("a".into()), SortKey::Str("b".into()), Ordering::Less),
        (SortKey::Str("a".into()), SortKey::I64(1), Ordering::Equal),
    ];
    for (a, b, exp_asc) in pairs {
        assert_eq!(a.cmp_with(&b, SortOrder::Asc), exp_asc);
    }
    assert_eq!(
        SortKey::Str("a".into()).cmp_with(&SortKey::Str("b".into()), SortOrder::Desc),
        Ordering::Greater
    );
    assert_eq!(
        SortKey::F64(1.0).cmp_with(&SortKey::F64(2.0), SortOrder::Desc),
        Ordering::Greater
    );
    assert_eq!(
        compare_sort_key_slices(
            &[SortKey::I64(5)],
            &[SortKey::I64(5)],
            &[SortSpec { field: "x".into(), order: SortOrder::Asc, geo_distance: None }]
        ),
        Ordering::Equal
    );

    // 3. filter_json_fields & fls_allows_field
    let doc = json!({
        "title": "hello",
        "user": { "name": "alice", "ssn": "123", "meta": { "age": 30, "secret": "x" } },
        "items": [{ "sku": "s1", "secret": "k" }, "plain"],
        "empty_obj": { "other": 1 }
    });
    // Empty includes & excludes -> unchanged
    assert_eq!(filter_json_fields(doc.clone(), &[], &[]), doc);
    // Nested include descendant + wildcard include + exclude
    let filtered = filter_json_fields(
        doc.clone(),
        &["title".into(), "user.name".into(), "us*.meta.age".into(), "items.sku".into()],
        &["*.secret".into(), "user.ssn".into()],
    );
    assert_eq!(filtered["title"], "hello");
    assert_eq!(filtered["user"]["name"], "alice");
    assert_eq!(filtered["user"]["meta"]["age"], 30);
    assert!(filtered["user"].get("ssn").is_none());
    assert!(filtered["user"]["meta"].get("secret").is_none());
    assert!(filtered.get("empty_obj").is_none());
    // Direct exclude on cur_path + non-object value
    assert!(filter_json_fields_at(json!("leaf"), "secret", &[], &["secret".into()]).is_none());
    assert_eq!(
        filter_json_fields_at(json!(42), "ok", &[], &[]).unwrap(),
        json!(42)
    );
    assert!(fls_allows_field("user.name", &["user.*".into()], &["user.ssn".into()]));
    assert!(!fls_allows_field("user.ssn", &["user.*".into()], &["user.ssn".into()]));
    assert!(!fls_allows_field("other", &["user.*".into()], &[]));

    // 4. eval_dls_query_on_json comprehensive coverage
    let dls_doc = json!({
        "tenant": "acme",
        "tags": ["eng", "prod"],
        "active": true,
        "count": 42,
        "ratio": 3.5,
        "ts": "2024-06-01T00:00:00Z",
        "num_str": "100.5",
        "nums_arr": [10, "20"],
        "null_field": null,
        "null_arr": [null, "ok"],
        "empty_null_arr": [null]
    });
    let now_ms = 1_720_000_000_000i64;
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "match_all": {} })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "match_none": {} })).unwrap(), &dls_doc, now_ms));
    // Term variants: string, array, bool (bool & str), number (i64, f64, str), missing, type mismatch
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "tenant.keyword": "acme" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "term": { "tenant": 123 } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "term": { "missing_f": "x" } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "tags": "prod" } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "active": true } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "active": "true" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "term": { "active": 1 } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "count": 42 } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "ratio": 3.5 } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "count": "42" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "term": { "count": false } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "term": { "null_field": null } })).unwrap(), &dls_doc, now_ms));
    // Terms
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "terms": { "tenant": ["foo", "acme"] } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "terms": { "nope": ["a"] } })).unwrap(), &dls_doc, now_ms));
    // Exists
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "exists": { "field": "tenant" } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "exists": { "field": "null_arr" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "exists": { "field": "empty_null_arr" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "exists": { "field": "null_field" } })).unwrap(), &dls_doc, now_ms));
    // Prefix / Wildcard / Regexp (valid + invalid + missing + non-string)
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "prefix": { "tenant": "ac" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "prefix": { "missing": "ac" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "prefix": { "count": "4" } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "wildcard": { "tags": "pr*d" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "wildcard": { "missing": "*" } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "regexp": { "tenant": "ac[a-z]+" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "regexp": { "tenant": "[invalid" } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "regexp": { "missing": ".*" } })).unwrap(), &dls_doc, now_ms));
    // Range (number, date string, numeric string, array, invalid bound, non-numeric, missing)
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "range": { "count": { "gte": 40, "lte": 50 } } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "range": { "ts": { "gt": "2024-01-01T00:00:00Z", "lt": "2025-01-01T00:00:00Z" } } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "range": { "num_str": { "gte": 100.0 } } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "range": { "nums_arr": { "gte": 15, "lte": 25 } } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "range": { "active": { "gte": 0 } } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "range": { "missing": { "gte": 0 } } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "range": { "count": { "gte": "bad_bound" } } })).unwrap(), &dls_doc, now_ms));
    // Bool (must, filter, must_not, should default & explicit msm) + ConstantScore + fail-closed unsupported
    assert!(eval_dls_query_on_json(&parse_query(&json!({
        "bool": {
            "must": [{ "term": { "tenant": "acme" } }],
            "filter": [{ "term": { "active": true } }],
            "must_not": [{ "term": { "tenant": "evil" } }],
            "should": [{ "term": { "tags": "eng" } }]
        }
    })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "bool": { "must": [{ "term": { "tenant": "no" } }] } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "bool": { "filter": [{ "term": { "tenant": "no" } }] } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "bool": { "must_not": [{ "term": { "tenant": "acme" } }] } })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "bool": { "should": [{ "term": { "tenant": "acme" } }] } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({
        "bool": {
            "should": [{ "term": { "tenant": "acme" } }, { "term": { "tenant": "other" } }],
            "minimum_should_match": 2
        }
    })).unwrap(), &dls_doc, now_ms));
    assert!(eval_dls_query_on_json(&parse_query(&json!({ "constant_score": { "filter": { "term": { "tenant": "acme" } } } })).unwrap(), &dls_doc, now_ms));
    assert!(!eval_dls_query_on_json(&parse_query(&json!({ "fuzzy": { "tenant": "acme" } })).unwrap(), &dls_doc, now_ms));
}

fn build_full_query_engine() -> (tempfile::TempDir, StorageEngine) {
    let dir = tempdir().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.data_dir = dir.path().to_path_buf();
    let engine = StorageEngine::open(cfg).unwrap();

    let mut settings = IndexSettings::default();
    settings.number_of_shards = 1;
    settings.analysis = AnalysisSettings::from_es_json(&json!({
        "normalizer": {
            "lc_norm": { "type": "custom", "filter": ["lowercase"] }
        }
    }))
    .unwrap();
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "title": { "type": "text" },
            "body": { "type": "text" },
            "cat": { "type": "keyword", "normalizer": "lc_norm" },
            "tags": { "type": "keyword" },
            "req_tags": { "type": "long" },
            "age": { "type": "long" },
            "price": { "type": "double" },
            "rank_val": { "type": "rank_feature" },
            "active": { "type": "boolean" },
            "ts": { "type": "date" },
            "ip": { "type": "ip" },
            "loc": { "type": "geo_point" },
            "vec": { "type": "dense_vector", "dims": 4, "similarity": "cosine" },
            "vec2": { "type": "dense_vector", "dims": 4, "similarity": "cosine" },
            "suggest_f": { "type": "completion" },
            "items": { "type": "nested" },
            "single_nest": { "type": "nested" },
            "rel": { "type": "join", "relations": { "question": "answer" } },
            "saved_q": { "type": "percolator" },
            "secret": { "type": "keyword" }
        }
    }))
    .unwrap();
    engine
        .create_index("qfull", Some(settings), Some(mapping), None)
        .unwrap();

    let seg1 = vec![
        put_action(
            "qfull",
            "q1",
            json!({
                "title": "RustSearch fast distributed search engine",
                "body": "quick xxx quick brown fox jumps over lazy dog rustsearch rust",
                "cat": "DB",
                "tags": ["rust", "search", "fast"],
                "req_tags": 2,
                "age": 10,
                "price": 25.5,
                "rank_val": 10.0,
                "active": true,
                "ts": 1_700_000_000_000i64,
                "ip": "10.0.1.5",
                "loc": { "lat": 31.23, "lon": 121.47 },
                "vec": [1.0, 0.0, 0.0, 0.0],
                "vec2": [0.9, 0.1, 0.0, 0.0],
                "suggest_f": { "input": ["rustsearch", "rust engine"], "weight": 10 },
                "items": [
                    { "sku": "alpha", "qty": 5, "ok": true, "note": "fast blue widget", "ts": "2024-01-10T00:00:00Z", "sub": [{ "k": "deep" }] },
                    { "sku": "beta", "qty": 1, "ok": false, "note": "slow red gadget", "ts": "2023-01-01T00:00:00Z" }
                ],
                "single_nest": { "sku": "solo", "qty": 3 },
                "rel": "question",
                "saved_q": { "term": { "kind": "alert" } },
                "secret": "top-secret-1"
            }),
            None,
        ),
        put_action(
            "qfull",
            "a1",
            json!({
                "title": "Answer about Rust memory safety",
                "body": "rust ownership borrow checker guarantees safety without gc",
                "cat": "AI",
                "tags": ["rust", "memory"],
                "req_tags": 1,
                "age": 20,
                "price": 50.0,
                "rank_val": 5.0,
                "active": false,
                "ts": 1_700_003_600_000i64,
                "ip": "192.168.1.20",
                "loc": { "lat": 39.90, "lon": 116.40 },
                "vec": [0.0, 1.0, 0.0, 0.0],
                "vec2": [0.1, 0.9, 0.0, 0.0],
                "suggest_f": { "input": ["rustacean"], "weight": 5 },
                "single_nest": "not-an-object",
                "rel": { "name": "answer", "parent": "q1" },
                "saved_q": { "term": { "kind": "other" } },
                "secret": "top-secret-2"
            }),
            None,
        ),
    ];
    engine.bulk(seg1, true).unwrap();

    // Segment 2 with distinct range/term values + a deleted doc
    let seg2 = vec![
        put_action(
            "qfull",
            "d3",
            json!({
                "title": "Vector database similarity search",
                "body": "hnsw graph nearest neighbor search in rust",
                "cat": "VECTOR",
                "tags": ["vector", "fast"],
                "age": 100,
                "price": 200.0,
                "rank_val": 20.0,
                "active": true,
                "ts": 1_700_100_000_000i64,
                "ip": "10.0.2.9",
                "loc": { "lat": 22.54, "lon": 114.05 },
                "vec": [0.95, 0.05, 0.0, 0.0],
                "vec2": [0.85, 0.15, 0.0, 0.0],
                "suggest_f": { "input": ["rust vector"], "weight": 8 },
                "secret": "top-secret-3"
            }),
            None,
        ),
        put_action(
            "qfull",
            "d_deleted",
            json!({
                "title": "deleted ghost rust document",
                "cat": "GHOST",
                "age": 999,
                "price": 999.0,
                "suggest_f": { "input": ["rust ghost"], "weight": 99 }
            }),
            None,
        ),
    ];
    engine.bulk(seg2, true).unwrap();
    engine.bulk(vec![delete_action("qfull", "d_deleted")], true).unwrap();

    (dir, engine)
}

#[test]
fn test_all_query_types_scored_filter_count_prune_and_explain() {
    let (_dir, engine) = build_full_query_engine();
    let indices = engine.resolve_indices("qfull").unwrap();
    let now_ms = 1_700_050_000_000i64;

    // 1. Pruning + execute_count + collect_matching_doc_ids + explain_document
    for (q_json, expected_cnt) in [
        (json!({ "match_none": {} }), 0),
        (json!({ "exists": { "field": "no_such_field" } }), 0),
        (json!({ "exists": { "field": "title" } }), 3),
        (json!({ "term": { "cat": "never_present_bloom" } }), 0),
        (json!({ "term": { "age": 55555 } }), 0), // i64 ZoneMap prune
        (json!({ "term": { "age": 10 } }), 1),
        (json!({ "term": { "age": "10" } }), 1), // string -> i64 fallback
        (json!({ "term": { "price": 25.5 } }), 1), // f64 term
        (json!({ "term": { "active": false } }), 1), // bool term
        (json!({ "term": { "ip": "10.0.0.0/16" } }), 2), // CIDR term
        (json!({ "term": { "cat": null } }), 0),
        (json!({ "range": { "price": { "gte": 500.0 } } }), 0), // f64 ZoneMap prune
        (json!({ "range": { "price": { "gte": "bad_float" } } }), 0), // invalid f64 bound
        (json!({ "range": { "age": { "gte": "bad_int" } } }), 0), // invalid i64 bound
        (json!({ "range": { "no_such": { "gte": 1 } } }), 0), // missing field prune
        (json!({ "range": { "price": { "gt": 20.0, "lt": 60.0 } } }), 2),
        (json!({ "bool": { "must": [{ "match_none": {} }] } }), 0),
        (json!({ "bool": { "should": [{ "match_none": {} }], "minimum_should_match": 1 } }), 0),
        (json!({ "bool": { "should": [{ "term": { "age": 10 } }], "minimum_should_match": 5 } }), 0),
        (json!({ "constant_score": { "filter": { "match_none": {} } } }), 0),
        (json!({ "knn": { "field": "no_vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 2 } }), 0),
        // Filter-path coverage for every remaining QueryNode
        (json!({ "prefix": { "title": "rust" } }), 2),
        (json!({ "wildcard": { "title": "rust*" } }), 2),
        (json!({ "regexp": { "title": "rust.*" } }), 2),
        (json!({ "regexp": { "title": "[bad_re" } }), 0),
        (json!({ "match": { "body": { "query": "quick fox", "operator": "and", "analyzer": "standard" } } }), 1),
        (json!({ "match": { "body": { "query": "nonexistent_tok fox", "operator": "and" } } }), 0),
        (json!({ "match": { "body": "" } }), 0),
        (json!({ "match_phrase": { "body": { "query": "quick brown fox", "slop": 0 } } }), 1),
        (json!({ "match_phrase": { "body": "quick" } }), 1), // single-token phrase
        (json!({ "match_phrase": { "body": { "query": "quick lazy", "slop": 0 } } }), 0), // slop mismatch
        (json!({ "match_phrase": { "body": "quick nonexistent" } }), 0),
        (json!({ "match_phrase": { "body": "" } }), 0),
        (json!({ "match_phrase_prefix": { "body": "quick bro" } }), 1),
        (json!({ "match_phrase_prefix": { "body": "qui" } }), 1), // single-token prefix
        (json!({ "match_phrase_prefix": { "body": "" } }), 0),
        (json!({ "match_bool_prefix": { "body": { "query": "quick bro", "operator": "and" } } }), 1),
        (json!({ "match_bool_prefix": { "body": { "query": "quick bro", "operator": "or" } } }), 1),
        (json!({ "match_bool_prefix": { "body": "" } }), 0),
        (json!({ "multi_match": { "query": "quick brown", "fields": ["title", "body"], "type": "phrase" } }), 1),
        (json!({ "multi_match": { "query": "quick bro", "fields": ["title", "body"], "type": "phrase_prefix" } }), 1),
        (json!({ "multi_match": { "query": "quick bro", "fields": ["title", "body"], "type": "bool_prefix" } }), 1),
        (json!({ "multi_match": { "query": "rust", "type": "most_fields" } }), 3), // empty fields -> expand_target_fields!
        (json!({ "query_string": { "query": "*" } }), 3),
        (json!({ "query_string": { "query": "title:rustsearch OR body:\"nearest neighbor\" -cat:AI" } }), 2),
        (json!({ "query_string": { "query": "+body:rust NOT title:ghost -cat:AI" } }), 2),
        (json!({ "query_string": { "query": "body:quick* AND age:10 AND cat:DB" } }), 1),
        (json!({ "query_string": { "query": "\"quick brown\"", "fields": ["body"] } }), 1),
        (json!({ "bool": { "should": [{ "term": { "tags": "rust" } }, { "term": { "tags": "fast" } }], "minimum_should_match": 2 } }), 1),
        (json!({ "bool": { "must": [{ "match_all": {} }], "must_not": [{ "term": { "cat": "ai" } }] } }), 2),
        (json!({ "bool": { "must": [{ "term": { "age": 10 } }, { "term": { "age": 20 } }] } }), 0),
        (json!({ "dis_max": { "queries": [{ "term": { "age": 10 } }, { "term": { "age": 20 } }] } }), 2),
        (json!({ "boosting": { "positive": { "match_all": {} }, "negative": { "term": { "cat": "ai" } }, "negative_boost": 0.2 } }), 3),
        (json!({ "function_score": { "query": { "term": { "cat": "db" } }, "weight": 2.0 } }), 1),
        (json!({ "script": { "script": { "source": "doc['age'].value >= 20" } } }), 2),
        (json!({ "terms_set": { "tags": { "terms": ["rust", "fast", "vector"], "minimum_should_match_field": "req_tags" } } }), 3),
        (json!({ "terms_set": { "tags": { "terms": ["rust", "fast"], "minimum_should_match_script": { "source": "2" } } } }), 1),
        (json!({ "terms_set": { "tags": { "terms": ["rust", "fast"] } } }), 3),
        (json!({ "geo_distance": { "distance": "50km", "loc": { "lat": 31.23, "lon": 121.47 } } }), 1),
        (json!({ "geo_bounding_box": { "loc": { "top_left": { "lat": 41.0, "lon": 115.0 }, "bottom_right": { "lat": 30.0, "lon": 122.0 } } } }), 2),
        (json!({ "geo_polygon": { "loc": { "points": [{ "lat": 30.0, "lon": 120.0 }, { "lat": 30.0, "lon": 123.0 }, { "lat": 33.0, "lon": 123.0 }, { "lat": 33.0, "lon": 120.0 }] } } }), 1),
        (json!({ "geo_shape": { "loc": { "shape": { "type": "envelope", "coordinates": [[120.0, 33.0], [123.0, 30.0]] }, "relation": "intersects" } } }), 1),
        (json!({ "geo_shape": { "loc": { "shape": { "type": "polygon", "coordinates": [[[120.0, 30.0], [123.0, 30.0], [123.0, 33.0], [120.0, 30.0]]] }, "relation": "disjoint" } } }), 2),
        (json!({ "geo_shape": { "loc": { "shape": { "type": "unknown" } } } }), 0),
        (json!({ "span_near": { "clauses": [{ "span_term": { "body": "quick" } }, { "span_term": { "body": "fox" } }], "slop": 2, "in_order": true } }), 1),
        (json!({ "span_near": { "clauses": [{ "span_term": { "body": "fox" } }, { "span_term": { "body": "quick" } }], "slop": 2, "in_order": false } }), 1),
        (json!({ "span_near": { "clauses": [], "slop": 1 } }), 0),
        (json!({ "span_near": { "clauses": [{ "span_term": { "body": "no_such_tok" } }], "slop": 1 } }), 0),
        (json!({ "span_near": { "clauses": [{ "span_term": { "body": "quick" } }, { "span_term": { "body": "ownership" } }], "slop": 1 } }), 0),
        (json!({ "more_like_this": { "fields": ["body"], "like": ["quick fox"] } }), 1),
        (json!({ "more_like_this": { "like": ["rust"] } }), 3),
        (json!({ "parent_id": { "type": "answer", "id": "q1" } }), 1),
        (json!({ "has_child": { "type": "answer", "query": { "match": { "body": "ownership" } } } }), 1),
        (json!({ "has_parent": { "parent_type": "question", "query": { "term": { "cat": "db" } } } }), 1),
        (json!({ "pinned": { "ids": ["d3"], "organic": { "term": { "cat": "db" } } } }), 2),
        (json!({ "percolate": { "field": "saved_q", "document": { "kind": "alert" } } }), 1),
        (json!({ "rank_feature": { "field": "rank_val" } }), 3),
        (json!({ "knn": { "field": "vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 2 } }), 3),
        (json!({ "knn": { "field": "vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 1 } }), 2),
    ] {
        let q = parse_query(&q_json).unwrap();
        let (cnt, _) = execute_count(&indices, &q, now_ms).unwrap();
        assert_eq!(cnt, expected_cnt, "execute_count mismatch for {q_json}");
    }

    // collect_matching_doc_ids (hits pruned + non-pruned + custom normalizer lc_norm!)
    let matched_ids = collect_matching_doc_ids(
        &indices,
        &parse_query(&json!({ "term": { "age": 100 } })).unwrap(),
        now_ms,
    );
    assert_eq!(matched_ids, vec![("qfull".into(), "d3".into())]);
    let norm_ids = collect_matching_doc_ids(
        &indices,
        &parse_query(&json!({ "term": { "cat": "DB" } })).unwrap(),
        now_ms,
    );
    assert_eq!(norm_ids, vec![("qfull".into(), "q1".into())]);

    // explain_document (matched & unmatched)
    let exp_ok = explain_document(&indices[0], "q1", &parse_query(&json!({ "term": { "cat": "db" } })).unwrap(), now_ms);
    assert_eq!(exp_ok["matched"], true);
    let exp_no = explain_document(&indices[0], "q1", &parse_query(&json!({ "term": { "cat": "ai" } })).unwrap(), now_ms);
    assert_eq!(exp_no["matched"], false);
}

#[test]
fn test_scored_queries_function_score_nested_bool_and_rank_feature() {
    let (_dir, engine) = build_full_query_engine();
    let indices = engine.resolve_indices("qfull").unwrap();

    // 1. FunctionScore covering ALL 9 FVF modifiers + ALL 3 decays + unknown decay + random_score
    // + script_score (with FLS) + ALL score_modes + ALL boost_modes + filter skip
    for (modifier, score_mode, boost_mode, decay_kind) in [
        ("log", "sum", "replace", "gauss"),
        ("log1p", "avg", "sum", "exp"),
        ("log2p", "first", "avg", "linear"),
        ("ln", "max", "max", "gauss"),
        ("ln1p", "min", "min", "exp"),
        ("sqrt", "multiply", "multiply", "linear"),
        ("square", "sum", "multiply", "gauss"),
        ("reciprocal", "avg", "sum", "exp"),
        ("none", "multiply", "replace", "linear"),
    ] {
        let mut req = SearchRequest::from_es_json(&json!({
            "query": {
                "function_score": {
                    "query": { "match_all": {} },
                    "weight": 1.5,
                    "field_value_factor": { "field": "age", "factor": 2.0, "modifier": modifier, "missing": 1.0 },
                    "script_score": { "script": { "source": "doc['price'].value + 1" } },
                    "functions": [
                        {
                            "filter": { "term": { "cat": "db" } },
                            "weight": 2.0,
                            "field_value_factor": { "field": "price", "modifier": modifier },
                            "script_score": { "script": { "source": "doc['age'].value + 1" } },
                            decay_kind: { "age": { "origin": 10.0, "scale": 20.0, "offset": 5.0, "decay": 0.5 } },
                            "random_score": { "seed": 7 }
                        },
                        {
                            decay_kind: { "missing_col": { "origin": 0.0, "scale": 10.0 } }
                        }
                    ],
                    "score_mode": score_mode,
                    "boost_mode": boost_mode
                }
            }
        }))
        .unwrap();
        req.fls_includes = vec!["price".into(), "age".into(), "cat".into()];
        let r = execute_search(&indices, &req).unwrap();
        assert_eq!(r.total_hits, 3);
    }

    // FunctionScore with empty functions (hits `func_scores.is_empty() => 1.0`)
    let fs_empty = SearchRequest::from_es_json(&json!({
        "query": {
            "function_score": {
                "query": { "match_all": {} },
                "functions": [{ "filter": { "term": { "cat": "no_match" } }, "weight": 5.0 }]
            }
        }
    }))
    .unwrap();
    assert_eq!(execute_search(&indices, &fs_empty).unwrap().total_hits, 3);

    // 2. Scored queries: MatchNone, MatchBoolPrefix (AND/OR/empty), MultiMatch (all types), MoreLikeThis,
    // DisMax, Boosting, RankFeature (pivot, log, default), QueryString boost, Knn as query,
    // Bool scored combinations (filter empty, must_not empty, must empty, should+must, filter+should min=0, boost!=1)
    for q_json in [
        json!({ "match_none": {} }),
        json!({ "match_bool_prefix": { "body": { "query": "quick bro", "operator": "and" } } }),
        json!({ "match_bool_prefix": { "body": { "query": "quick bro", "operator": "or" } } }),
        json!({ "match_bool_prefix": { "body": "" } }),
        json!({ "multi_match": { "query": "quick brown", "fields": ["title", "body"], "type": "phrase", "tie_breaker": 0.3 } }),
        json!({ "multi_match": { "query": "quick bro", "fields": ["title", "body"], "type": "phrase_prefix" } }),
        json!({ "multi_match": { "query": "quick bro", "fields": ["title", "body"], "type": "bool_prefix" } }),
        json!({ "multi_match": { "query": "rust search", "fields": ["title^2", "body"], "type": "most_fields" } }),
        json!({ "multi_match": { "query": "rust search", "fields": ["title", "body"], "type": "best_fields", "tie_breaker": 0.2 } }),
        json!({ "more_like_this": { "fields": ["body"], "like": ["quick fox"] } }),
        json!({ "more_like_this": { "like": ["rust"] } }),
        json!({ "dis_max": { "queries": [{ "match": { "title": "rust" } }, { "match": { "body": "rust" } }], "tie_breaker": 0.3, "boost": 1.5 } }),
        json!({ "boosting": { "positive": { "match": { "body": "rust" } }, "negative": { "term": { "cat": "ai" } }, "negative_boost": 0.2 } }),
        json!({ "rank_feature": { "field": "rank_val", "saturation": { "pivot": 5.0 }, "boost": 2.0 } }),
        json!({ "rank_feature": { "field": "rank_val", "log": { "scaling_factor": 2.0 } } }),
        json!({ "rank_feature": { "field": "rank_val" } }),
        json!({ "query_string": { "query": "rust", "boost": 2.5 } }),
        json!({ "knn": { "field": "vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 2 } }),
        json!({ "bool": { "must_not": [{ "match_all": {} }] } }),
        json!({ "bool": { "must": [{ "term": { "age": 10 } }, { "term": { "age": 20 } }] } }),
        json!({ "bool": { "must": [{ "match": { "body": "rust" } }], "should": [{ "term": { "cat": "db" } }], "minimum_should_match": 1, "boost": 2.0 } }),
        json!({ "bool": { "must": [{ "match": { "body": "rust" } }], "should": [{ "term": { "cat": "db" } }] } }),
        json!({ "bool": { "filter": [{ "match_all": {} }], "should": [{ "term": { "cat": "db" } }] } }),
        json!({ "bool": { "should": [{ "term": { "tags": "rust" } }, { "term": { "tags": "fast" } }], "minimum_should_match": 2 } }),
        json!({ "bool": { "should": [{ "term": { "tags": "rust" } }], "minimum_should_match": 5 } }),
        // Scored fallback boost arm for Terms/Ids/Range/Prefix/Wildcard/Regexp/Geo/Join
        json!({ "terms": { "tags": ["rust"], "boost": 1.2 } }),
        json!({ "ids": { "values": ["q1"], "boost": 1.3 } }),
        json!({ "prefix": { "title": "rust" } }),
        json!({ "wildcard": { "title": "rust*" } }),
        json!({ "regexp": { "title": "rust.*" } }),
        json!({ "geo_bounding_box": { "loc": { "top_left": { "lat": 41.0, "lon": 115.0 }, "bottom_right": { "lat": 30.0, "lon": 122.0 } } } }),
        json!({ "geo_polygon": { "loc": { "points": [{ "lat": 30.0, "lon": 120.0 }, { "lat": 30.0, "lon": 123.0 }, { "lat": 33.0, "lon": 123.0 }] } } }),
        json!({ "geo_shape": { "loc": { "shape": { "type": "envelope", "coordinates": [[120.0, 33.0], [123.0, 30.0]] } } } }),
        json!({ "parent_id": { "type": "answer", "id": "q1" } }),
        json!({ "has_parent": { "parent_type": "question", "query": { "term": { "cat": "db" } } } }),
        json!({ "script": { "script": { "source": "doc['age'].value == 10" } } }),
    ] {
        let mut req = SearchRequest::from_es_json(&json!({ "query": q_json })).unwrap();
        req.fls_excludes = vec!["secret".into()];
        let _ = execute_search(&indices, &req).unwrap();
    }

    // 3. Nested query covering EVERY eval_query_on_json_element arm + single object + inner_hits + nested-in-nested
    for nested_q in [
        json!({ "nested": { "path": "items", "inner_hits": { "name": "ih_items", "size": 5 }, "query": {
            "bool": {
                "must": [
                    { "match_all": {} },
                    { "exists": { "field": "items.sku" } },
                    { "term": { "items.qty": 5 } },
                    { "term": { "items.ok": true } },
                    { "terms": { "items.sku": ["alpha", "gamma"] } },
                    { "range": { "items.ts": { "gte": "2024-01-01T00:00:00Z" } } },
                    { "prefix": { "items.sku": "alp" } },
                    { "wildcard": { "items.sku": "a*a" } },
                    { "regexp": { "items.sku": "al.*" } },
                    { "match_phrase": { "items.note": "fast blue" } },
                    { "match": { "items.note": { "query": "fast blue", "operator": "and" } } },
                    { "multi_match": { "query": "blue", "fields": ["items.note"] } },
                    { "constant_score": { "filter": { "term": { "items.sku": "alpha" } } } },
                    { "dis_max": { "queries": [{ "term": { "items.sku": "alpha" } }] } },
                    { "boosting": { "positive": { "term": { "items.sku": "alpha" } }, "negative": { "match_none": {} } } },
                    { "function_score": { "query": { "term": { "items.sku": "alpha" } } } },
                    { "nested": { "path": "items.sub", "query": { "term": { "items.sub.k": "deep" } } } }
                ],
                "must_not": [{ "match_none": {} }],
                "should": [{ "term": { "items.sku": "alpha" } }],
                "minimum_should_match": 1
            }
        } } }),
        // Single nested object (Value::Object arm in match_nested_in_doc & collect_matched_nested_elements)
        json!({ "nested": { "path": "single_nest", "inner_hits": { "size": 2 }, "query": { "term": { "single_nest.sku": "solo" } } } }),
        // Single nested object NOT matching + invalid regex + invalid range bound + missing field + min_s > should.len() + unsupported
        json!({ "nested": { "path": "single_nest", "inner_hits": { "size": 2 }, "query": { "term": { "single_nest.missing": "x" } } } }),
        json!({ "nested": { "path": "items", "query": { "regexp": { "items.sku": "[bad" } } } }),
        json!({ "nested": { "path": "items", "query": { "range": { "items.qty": { "gte": "bad_num" } } } } }),
        json!({ "nested": { "path": "items", "query": { "range": { "items.missing": { "gte": 1 } } } } }),
        json!({ "nested": { "path": "items", "query": { "match_phrase": { "items.missing": "x" } } } }),
        json!({ "nested": { "path": "items", "query": { "match": { "items.missing": "x" } } } }),
        json!({ "nested": { "path": "items", "query": { "bool": { "should": [{ "term": { "items.sku": "alpha" } }], "minimum_should_match": 3 } } } }),
        json!({ "nested": { "path": "items", "query": { "bool": { "should": [{ "term": { "items.sku": "nope" } }] } } } }),
        json!({ "nested": { "path": "items", "query": { "bool": { "must_not": [{ "term": { "items.sku": "alpha" } }] } } } }),
        json!({ "nested": { "path": "items", "query": { "fuzzy": { "items.sku": "alpha" } } } }),
        json!({ "nested": { "path": "missing_path", "inner_hits": { "size": 2 }, "query": { "match_all": {} } } }),
    ] {
        let req = SearchRequest::from_es_json(&json!({ "query": nested_q })).unwrap();
        let _ = execute_search(&indices, &req).unwrap();
    }
}

#[test]
fn test_bmw_zonemap_block_skipping_terminate_after_post_filter_and_rescore() {
    let dir = tempdir().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.data_dir = dir.path().to_path_buf();
    let engine = StorageEngine::open(cfg).unwrap();

    let mut settings = IndexSettings::default();
    settings.number_of_shards = 1;
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "body": { "type": "text" },
            "seq": { "type": "long" },
            "val": { "type": "double" },
            "tag": { "type": "keyword" }
        }
    }))
    .unwrap();
    engine.create_index("bigblk", Some(settings), Some(mapping), None).unwrap();

    // 4,600 docs (> ZONEMAP_BLOCK_DOCS=4096 and > 35 128-doc posting blocks!)
    let mut actions = Vec::with_capacity(4600);
    for i in 0..4600usize {
        // First 128 docs have high TF ("rust rust rust rust rust") so BMW threshold gets high early,
        // allowing subsequent low-TF blocks ("rust filler filler ...") to be skipped!
        let body = if i < 128 {
            "rust rust rust rust rust"
        } else {
            "rust alpha beta gamma delta epsilon zeta eta theta iota kappa lambda"
        };
        let seq = if i < 4096 { i as i64 } else { 10_000 + i as i64 };
        let val = seq as f64 + 0.5;
        let tag = if i % 2 == 0 { "even" } else { "odd" };
        actions.push(put_action(
            "bigblk",
            &format!("doc_{i}"),
            json!({ "body": body, "seq": seq, "val": val, "tag": tag }),
            None,
        ));
    }
    engine.bulk(actions, true).unwrap();
    // Delete a couple docs inside block 0 and block 1 so `!live.contains(d)` branches trigger
    engine
        .bulk(
            vec![delete_action("bigblk", "doc_0"), delete_action("bigblk", "doc_4100")],
            true,
        )
        .unwrap();

    let indices = engine.resolve_indices("bigblk").unwrap();

    // 1. BMW block skipping: single-term match with track_total_hits=false, size=5, profile=true
    let bmw_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "track_total_hits": false,
        "profile": true,
        "query": { "match": { "body": "rust" } }
    }))
    .unwrap();
    let bmw_resp = execute_search(&indices, &bmw_req).unwrap();
    assert_eq!(bmw_resp.hits.len(), 5);
    assert!(bmw_resp.total_hits_is_gte, "expected total_hits_is_gte when BMW skips blocks");
    assert!(
        bmw_resp.profile.as_ref().unwrap().bmw_skipped_blocks > 0,
        "expected BMW to skip low-TF blocks"
    );

    // 2. ZoneMap 4096-doc block skipping on i64 and f64 ranges + i64 term block skip
    let zm_i64_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "profile": true,
        "query": { "range": { "seq": { "gte": 14100 } } }
    }))
    .unwrap();
    let zm_i64_resp = execute_search(&indices, &zm_i64_req).unwrap();
    assert!(zm_i64_resp.total_hits > 0);
    assert!(zm_i64_resp.profile.unwrap().zonemap_skipped_blocks >= 1);

    let zm_f64_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "profile": true,
        "query": { "range": { "val": { "gte": 14100.0 } } }
    }))
    .unwrap();
    let zm_f64_resp = execute_search(&indices, &zm_f64_req).unwrap();
    assert!(zm_f64_resp.total_hits > 0);
    assert!(zm_f64_resp.profile.unwrap().zonemap_skipped_blocks >= 1);

    // Term on i64 column hitting block 1 & skipping block 0
    let term_i64_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "query": { "term": { "seq": 14105 } }
    }))
    .unwrap();
    assert_eq!(execute_search(&indices, &term_i64_req).unwrap().total_hits, 1);

    // 3. terminate_after + post_filter (without scores via custom sort!) + rescore
    let ta_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "terminate_after": 20,
        "query": { "match": { "body": "rust" } }
    }))
    .unwrap();
    assert_eq!(execute_search(&indices, &ta_req).unwrap().total_hits, 20);

    let pf_noscore_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "sort": [{ "seq": "asc" }],
        "post_filter": { "term": { "tag": "even" } },
        "query": { "match_all": {} }
    }))
    .unwrap();
    let pf_resp = execute_search(&indices, &pf_noscore_req).unwrap();
    assert_eq!(pf_resp.hits.len(), 5);
    assert_eq!(pf_resp.hits[0].source.as_ref().unwrap()["tag"], "even");

    // Sort with scores (triggers local.select_nth_unstable_by with has_custom_sort=true & scores_opt=Some)
    let sort_scored_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "sort": [{ "_score": "desc" }, { "seq": "asc" }],
        "query": { "match": { "body": "rust" } }
    }))
    .unwrap();
    assert_eq!(execute_search(&indices, &sort_scored_req).unwrap().hits.len(), 5);

    // FilterCache hit verification (run same range filter twice with profile=true)
    let fc_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "profile": true,
        "query": { "bool": { "filter": [{ "range": { "seq": { "gte": 100, "lte": 200 } } }] } }
    }))
    .unwrap();
    let _ = execute_search(&indices, &fc_req).unwrap();
    let fc_second = execute_search(&indices, &fc_req).unwrap();
    assert!(fc_second.profile.unwrap().filter_cache_hits >= 1);

    // Rescore boosts matching docs within window
    let rescore_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "query": { "match": { "body": "rust" } },
        "rescore": {
            "window_size": 200,
            "query": {
                "rescore_query": { "term": { "tag": "even" } },
                "query_weight": 0.5,
                "rescore_query_weight": 10.0
            }
        }
    }))
    .unwrap();
    let rescore_resp = execute_search(&indices, &rescore_req).unwrap();
    assert_eq!(rescore_resp.hits.len(), 5);
    assert_eq!(rescore_resp.hits[0].source.as_ref().unwrap()["tag"], "even");

    // CircuitBreaker rejection when 16 MiB minimum budget is already saturated
    let tiny_cb = CircuitBreaker::new(16 * 1024 * 1024);
    let _held = tiny_cb.reserve(16 * 1024 * 1024, "test_fill").unwrap();
    let cb_err = execute_search_with_breaker(&indices, &rescore_req, Some(&tiny_cb));
    assert!(cb_err.is_err());

    // Phrase position backtracking (`alpha xxx alpha beta` matching `"alpha beta"` slop=0)
    // + tie-breaking compare_candidates/compare_search_hits + unknown decay kind + MultiMatch is_phrase
    let mut tie_req = SearchRequest::from_es_json(&json!({
        "size": 5,
        "sort": [{ "tag": "asc" }],
        "query": { "match_all": {} }
    }))
    .unwrap();
    let tie_resp = execute_search(&indices, &tie_req).unwrap();
    assert_eq!(tie_resp.hits.len(), 5);
    tie_req.query = QueryNode::MultiMatch {
        query: "rust alpha".into(),
        fields: vec![("body".into(), 1.0)],
        operator: MatchOperator::Or,
        is_phrase: true,
        match_type: "custom_phrase".into(),
        tie_breaker: 0.0,
        boost: 1.0,
    };
    assert!(execute_search(&indices, &tie_req).unwrap().total_hits > 0);
    assert!(execute_count(&indices, &tie_req.query, 0).unwrap().0 > 0);

    // Unknown decay kind fallback in eval_decay_score
    let unk_decay_req = SearchRequest {
        query: QueryNode::FunctionScore {
            query: Box::new(QueryNode::Term {
                field: "seq".into(),
                value: json!(14105),
                boost: 1.0,
            }),
            field_value_factor: None,
            script_score: None,
            weight: None,
            functions: vec![ScoreFunction {
                filter: None,
                weight: None,
                field_value_factor: None,
                script_score: None,
                decay: Some(DecaySpec {
                    kind: "unknown_decay".into(),
                    field: "seq".into(),
                    origin: 0.0,
                    scale: 10.0,
                    offset: 0.0,
                    decay: 0.5,
                }),
                random_seed: None,
            }],
            score_mode: "multiply".into(),
            boost_mode: "multiply".into(),
        },
        ..Default::default()
    };
    assert_eq!(execute_search(&indices, &unk_decay_req).unwrap().total_hits, 1);

    // ParentId on an index with NO join field falls back to default "join_field" gracefully
    let no_join_cnt = execute_count(
        &indices,
        &parse_query(&json!({ "parent_id": { "type": "child", "id": "p1" } })).unwrap(),
        0,
    )
    .unwrap();
    assert_eq!(no_join_cnt.0, 0);
}

#[test]
fn test_sort_search_after_highlight_fields_suggest_knn_routing_pit_and_distributed_merge() {
    let (_dir, engine) = build_full_query_engine();
    let indices = engine.resolve_indices("qfull").unwrap();

    // 1. Sort by every field type (_score, _doc, _id, i64, f64, keyword, bool, missing) + search_after
    let s1 = SearchRequest::from_es_json(&json!({
        "size": 1,
        "sort": [
            { "active": "desc" },
            { "price": "asc" },
            { "cat": "asc" },
            { "nonexistent": "asc" },
            { "_id": "asc" }
        ],
        "query": { "match_all": {} }
    }))
    .unwrap();
    let r1 = execute_search(&indices, &s1).unwrap();
    assert_eq!(r1.hits.len(), 1);
    let cursor = r1.hits[0].sort_values.clone();

    let s2 = SearchRequest::from_es_json(&json!({
        "size": 2,
        "sort": [
            { "active": "desc" },
            { "price": "asc" },
            { "cat": "asc" },
            { "nonexistent": "asc" },
            { "_id": "asc" }
        ],
        "search_after": cursor,
        "query": { "match_all": {} }
    }))
    .unwrap();
    let r2 = execute_search(&indices, &s2).unwrap();
    assert_eq!(r2.hits.len(), 2);
    assert_ne!(r2.hits[0].id, r1.hits[0].id);

    // search_after with `_score` sort (exercises scored custom-sort search_after branch!)
    let ss1 = SearchRequest::from_es_json(&json!({
        "size": 1,
        "sort": [{ "_score": "desc" }, { "_id": "asc" }],
        "query": { "match": { "body": "rust" } }
    }))
    .unwrap();
    let sr1 = execute_search(&indices, &ss1).unwrap();
    let ss2 = SearchRequest::from_es_json(&json!({
        "size": 5,
        "sort": [{ "_score": "desc" }, { "_id": "asc" }],
        "search_after": sr1.hits[0].sort_values,
        "query": { "match": { "body": "rust" } }
    }))
    .unwrap();
    let sr2 = execute_search(&indices, &ss2).unwrap();
    assert!(!sr2.hits.iter().any(|h| h.id == sr1.hits[0].id));

    // 2. _source=false (need_raw=false), _source patterns, fields=["*"], stored_fields, script_fields,
    // runtime_mappings, explain=true, highlight (overlapping spans, fragment truncation, no_match_size, missing field)
    let no_src_req = SearchRequest::from_es_json(&json!({
        "_source": false,
        "query": { "term": { "cat": "db" } }
    }))
    .unwrap();
    let no_src_resp = execute_search(&indices, &no_src_req).unwrap();
    assert!(no_src_resp.hits[0].source.is_none());

    let hl_fields_req = SearchRequest::from_es_json(&json!({
        "_source": { "includes": ["title", "cat"], "excludes": ["secret"] },
        "fields": ["*"],
        "stored_fields": ["_none_", "title"],
        "script_fields": {
            "sf_ok": { "script": { "source": "doc['age'].value * 2" } },
            "sf_null": { "script": { "source": "doc['nonexistent'].value" } }
        },
        "runtime_mappings": {
            "rt_ok": { "type": "double", "script": { "source": "doc['price'].value + 1" } }
        },
        "explain": true,
        "query": {
            "bool": {
                "must": [
                    { "dis_max": { "queries": [{ "match": { "body": "rust rustsearch" } }, { "fuzzy": { "title": "rustsearch" } }] } }
                ],
                "filter": [{ "constant_score": { "filter": { "term": { "cat": "db" } } } }],
                "should": [{ "function_score": { "query": { "match_phrase": { "body": "quick brown" } } } }]
            }
        },
        "highlight": {
            "fields": { "body": {}, "title": {}, "missing_hl_field": {}, "cat": {} },
            "pre_tags": ["<b>"],
            "post_tags": ["</b>"],
            "fragment_size": 10,
            "number_of_fragments": 2,
            "no_match_size": 5
        }
    }))
    .unwrap();
    let hl_resp = execute_search(&indices, &hl_fields_req).unwrap();
    assert_eq!(hl_resp.hits.len(), 1);
    let hit = &hl_resp.hits[0];
    assert!(hit.explanation.is_some());
    assert!(hit.fields.as_ref().unwrap().contains_key("sf_ok"));
    assert!(hit.fields.as_ref().unwrap().contains_key("rt_ok"));
    let hl_map = hit.highlight.as_ref().unwrap();
    assert!(hl_map.contains_key("body"));
    assert!(hl_map.contains_key("cat")); // fallback via no_match_size!

    // 3. Suggest (completion + term + phrase) with & without FLS/DLS
    let mut sug_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "suggest": {
            "comp_ok": { "prefix": "rust", "completion": { "field": "suggest_f", "size": 5 } },
            "comp_blocked": { "prefix": "rust", "completion": { "field": "secret", "size": 5 } },
            "term_ok": { "text": "rusx", "term": { "field": "body", "size": 5 } },
            "term_exact_skip": { "text": "rust", "term": { "field": "body", "size": 5 } },
            "term_blocked": { "text": "rusx", "term": { "field": "secret", "size": 5 } },
            "phrase_ok": { "text": "rust", "phrase": { "field": "title", "size": 5 } }
        }
    }))
    .unwrap();
    sug_req.dls_filter = Some(parse_query(&json!({ "term": { "active": true } })).unwrap());
    sug_req.fls_includes = vec!["suggest_f".into(), "body".into(), "title".into()];
    sug_req.fls_excludes = vec!["secret".into()];
    let sug_resp = execute_search(&indices, &sug_req).unwrap();
    assert!(sug_resp.suggest["comp_blocked"][0]["options"].as_array().unwrap().is_empty());
    assert!(sug_resp.suggest["term_blocked"][0]["options"].as_array().unwrap().is_empty());
    assert!(!sug_resp.suggest["comp_ok"][0]["options"].as_array().unwrap().is_empty());
    assert!(!sug_resp.suggest["term_ok"][0]["options"].as_array().unwrap().is_empty());

    // Suggest without DLS/FLS (exercises non-DLS doc_freq path & multi-segment term merge)
    let sug_plain = SearchRequest::from_es_json(&json!({
        "size": 0,
        "suggest": {
            "t": { "text": "rusx", "term": { "field": "body", "size": 5 } }
        }
    }))
    .unwrap();
    assert!(!execute_search(&indices, &sug_plain).unwrap().suggest["t"][0]["options"].as_array().unwrap().is_empty());

    // 4. Multi-kNN + single legacy `req.knn` + filter + DLS + wrong dimension error handling
    let mut knn_only = SearchRequest::default();
    knn_only.knn = Some(KnnRequest {
        field: "vec".into(),
        query_vector: vec![1.0, 0.0, 0.0, 0.0],
        k: 2,
        num_candidates: 10,
        filter: Some(Box::new(parse_query(&json!({ "term": { "active": true } })).unwrap())),
        boost: 1.5,
    });
    knn_only.dls_filter = Some(parse_query(&json!({ "term": { "cat": "db" } })).unwrap());
    let knn_r = execute_search(&indices, &knn_only).unwrap();
    assert_eq!(knn_r.total_hits, 1);

    // Wrong vector dimension returns empty gracefully (covers Err(_) => Vec::new())
    let bad_dim_req = SearchRequest::from_es_json(&json!({
        "knn": { "field": "vec", "query_vector": [1.0, 2.0], "k": 2 }
    }))
    .unwrap();
    assert_eq!(execute_search(&indices, &bad_dim_req).unwrap().total_hits, 0);

    // Multi-kNN + explicit query RRF fusion
    let multi_knn = SearchRequest::from_es_json(&json!({
        "query": { "match": { "body": "rust" } },
        "knn": [
            { "field": "vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 3 },
            { "field": "vec2", "query_vector": [0.9, 0.1, 0.0, 0.0], "k": 3 }
        ],
        "rank": { "rrf": { "window_size": 10, "rank_constant": 60 } }
    }))
    .unwrap();
    assert!(execute_search(&indices, &multi_knn).unwrap().total_hits >= 2);

    // 5. PIT search + CircuitBreaker
    let mgr = SearchSessionManager::new();
    let pit_id = mgr.create_pit(&indices, 60_000);
    let pit = mgr.get_pit(&pit_id).unwrap();
    let breaker = CircuitBreaker::new(128 * 1024 * 1024);
    let pit_resp = execute_search_on_pit(&pit, &SearchRequest::default(), Some(&breaker)).unwrap();
    assert_eq!(pit_resp.pit_id.as_deref(), Some(pit_id.as_str()));
    assert_eq!(pit_resp.total_hits, 3);

    // 6. Multi-shard routing skip (covers L406-408)
    let mut s2_cfg = IndexSettings::default();
    s2_cfg.number_of_shards = 2;
    engine.create_index("routed_idx", Some(s2_cfg), None, None).unwrap();
    engine
        .bulk(
            vec![
                put_action("routed_idx", "r1", json!({ "k": "a" }), Some("tenant_a")),
                put_action("routed_idx", "r2", json!({ "k": "b" }), Some("tenant_b")),
            ],
            true,
        )
        .unwrap();
    let r_indices = engine.resolve_indices("routed_idx").unwrap();
    let mut r_req = SearchRequest::default();
    r_req.routing = Some("tenant_a".into());
    let routed_resp = execute_search(&r_indices, &r_req).unwrap();
    assert_eq!(routed_resp.total_shards, 1);

    // 7. Distributed finalize_partial_results: replica dedup (higher score wins), search_after,
    // collapse with collapse_key=None falling back to _source dotted field + numeric value + inner_hits
    let p1 = DistributedPartialResult {
        total_shards: 1,
        successful_shards: 1,
        total_hits: 2,
        total_hits_is_gte: true,
        max_score: Some(1.0),
        hits: vec![
            SearchHit {
                index: "idx".into(),
                id: "dup".into(),
                score: Some(1.0),
                sort_values: vec![json!(10)],
                source: Some(json!({ "grp": 100 })),
                raw_source: None,
                highlight: None,
                fields: None,
                inner_hits: None,
                explanation: None,
                collapse_key: None,
            },
            SearchHit {
                index: "idx".into(),
                id: "h2".into(),
                score: Some(2.0),
                sort_values: vec![json!(20)],
                source: Some(json!({ "grp": "g2" })),
                raw_source: None,
                highlight: None,
                fields: None,
                inner_hits: None,
                explanation: None,
                collapse_key: None,
            },
        ],
        agg_states: BTreeMap::new(),
        suggest: BTreeMap::new(),
        timed_out: false,
        profile: SearchProfile::default(),
    };
    let p2 = DistributedPartialResult {
        total_shards: 1,
        successful_shards: 1,
        total_hits: 1,
        total_hits_is_gte: false,
        max_score: Some(5.0),
        hits: vec![
            // Same (idx, dup) with higher score -> replaces p1's hit!
            SearchHit {
                index: "idx".into(),
                id: "dup".into(),
                score: Some(5.0),
                sort_values: vec![json!(10)],
                source: Some(json!({ "grp": 100 })),
                raw_source: None,
                highlight: None,
                fields: None,
                inner_hits: None,
                explanation: None,
                collapse_key: None,
            },
            SearchHit {
                index: "idx".into(),
                id: "h3".into(),
                score: Some(3.0),
                sort_values: vec![json!(30)],
                source: Some(json!({ "grp": "g2" })),
                raw_source: None,
                highlight: None,
                fields: None,
                inner_hits: None,
                explanation: None,
                collapse_key: None,
            },
        ],
        agg_states: BTreeMap::new(),
        suggest: BTreeMap::new(),
        timed_out: false,
        profile: SearchProfile::default(),
    };

    let merge_req = SearchRequest::from_es_json(&json!({
        "size": 10,
        "sort": [{ "x": "asc" }],
        "search_after": [15],
        "collapse": {
            "field": "grp.keyword",
            "inner_hits": { "name": "grp_hits", "size": 2 }
        },
        "profile": true
    }))
    .unwrap();
    let merged = finalize_partial_results(vec![p1.clone(), p2.clone()], &merge_req, 5);
    assert!(merged.total_hits_is_gte);
    // search_after [15] filters out dup (sort=10), leaves h2 (20) & h3 (30), collapsed by grp="g2" -> 1 hit with 2 inner_hits
    assert_eq!(merged.hits.len(), 1);
    assert_eq!(merged.hits[0].id, "h2");
    assert_eq!(merged.hits[0].inner_hits.as_ref().unwrap()["grp_hits"]["hits"]["total"]["value"], 2);

    // Also verify replica dedup without search_after replaces lower score with 5.0 + numeric collapse key
    let merge_req2 = SearchRequest::from_es_json(&json!({
        "size": 10,
        "collapse": { "field": "grp" }
    }))
    .unwrap();
    let merged2 = finalize_partial_results(vec![p1, p2], &merge_req2, 3);
    assert_eq!(merged2.hits[0].id, "dup");
    assert_eq!(merged2.hits[0].score, Some(5.0));
}

#[test]
fn test_columnar_nested_multi_bmw_phrase_geo_sort_ranges_and_agg_cache() {
    let dir = tempdir().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.data_dir = dir.path().to_path_buf();
    let engine = StorageEngine::open(cfg).unwrap();

    let mut settings = IndexSettings::default();
    settings.number_of_shards = 2;
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "body": { "type": "text" },
            "cat": { "type": "keyword", "normalizer": "lowercase" },
            "flag": { "type": "boolean" },
            "price": { "type": "double" },
            "seq": { "type": "long" },
            "ip": { "type": "ip" },
            "loc": { "type": "geo_point" },
            "int_rng": { "type": "integer_range" },
            "date_rng": { "type": "date_range" },
            "ip_rng": { "type": "ip_range" },
            "vec": { "type": "dense_vector", "dims": 4, "similarity": "cosine" },
            "items": {
                "type": "nested",
                "properties": {
                    "sku": { "type": "keyword" },
                    "qty": { "type": "long" },
                    "cost": { "type": "double" },
                    "note": { "type": "text" }
                }
            }
        }
    }))
    .unwrap();
    engine
        .create_index("opt_idx", Some(settings), Some(mapping), None)
        .unwrap();

    let mut actions = Vec::new();
    // Create 600 docs spanning multiple 128-doc posting blocks so Multi-Term BMW, Two-Phase Phrase,
    // Single-Column Top-K Sort, and SegmentAggCache all execute their real hot paths.
    for i in 0..600u32 {
        let body = if i < 15 {
            "distributed vector search distributed vector search distributed"
        } else if i % 4 == 0 {
            "distributed vector search engine"
        } else if i % 3 == 0 {
            "distributed storage"
        } else {
            "vector index"
        };
        let mut items = vec![
            json!({ "sku": format!("SKU-{}", i % 10), "qty": (i % 7) as i64 + 1, "cost": (i % 5) as f64 * 10.5, "note": "fast item" }),
            json!({ "sku": "SKU-OTHER", "qty": 100, "cost": 1.0, "note": "cheap item" }),
        ];
        // Doc 599 has 70 nested elements to exercise the >64 Vec<bool> columnar nested path!
        if i == 599 {
            items = (0..70)
                .map(|j| json!({ "sku": format!("BIG-{j}"), "qty": j as i64, "cost": j as f64 + 0.5, "note": "big" }))
                .collect();
        }
        actions.push(put_action(
            "opt_idx",
            &format!("d_{i}"),
            json!({
                "body": body,
                "cat": if i % 2 == 0 { "Tech" } else { "tech" },
                "flag": i % 2 == 0,
                "price": (i as f64) * 1.5,
                "seq": i as i64,
                "ip": if i % 2 == 0 { "10.1.2.3" } else { "192.168.1.9" },
                "loc": { "lat": 31.23 + (i as f64) * 0.01, "lon": 121.47 },
                "int_rng": { "gte": (i as i64) * 10, "lte": (i as i64) * 10 + 5 },
                "date_rng": { "gte": "2024-01-01T00:00:00Z", "lte": "2024-06-01T00:00:00Z" },
                "ip_rng": { "gte": "10.0.0.1", "lte": "10.0.0.254" },
                "vec": [1.0, (i as f32) * 0.001, 0.0, 0.0],
                "items": items
            }),
            None,
        ));
    }
    engine.bulk(actions, true).unwrap();
    let indices = engine.resolve_indices("opt_idx").unwrap();

    // 1. Multi-term OR Block-Max WAND + Bool BMW forwarding (`track_total_hits: false`)
    let bmw_multi = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 5,
            "track_total_hits": false,
            "profile": true,
            "query": {
                "bool": {
                    "must": [{ "match": { "body": "distributed vector search" } }],
                    "filter": [{ "term": { "flag": true } }]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bmw_multi.hits.len(), 5);
    assert!(bmw_multi.profile.as_ref().unwrap().bmw_skipped_blocks > 0);
    assert!(bmw_multi.total_hits_is_gte);

    // MatchOperator::And conjunction fast path + track_total_hits: true exact count
    let and_resp = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 5,
            "track_total_hits": true,
            "query": { "match": { "body": { "query": "distributed vector search", "operator": "and" } } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(!and_resp.total_hits_is_gte);
    assert!(and_resp.total_hits > 100);

    // 2. Two-phase block-skipping phrase search (exact & early-stopped)
    let phr_exact = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 5,
            "track_total_hits": true,
            "query": { "match_phrase": { "body": "distributed vector search" } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(!phr_exact.total_hits_is_gte);
    assert!(phr_exact.total_hits > 100);

    let phr_fast = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 5,
            "track_total_hits": false,
            "query": { "match_phrase": { "body": "distributed vector search" } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(phr_fast.hits.len(), 5);

    // 3. Columnar Nested (<= 64 elements, must/must_not/should/range/prefix/wildcard/exists/terms,
    //    > 64 elements Vec<bool> path, and text fallback to _source)
    let nest_u64 = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 20,
            "query": {
                "nested": {
                    "path": "items",
                    "query": {
                        "bool": {
                            "must": [
                                { "terms": { "items.sku": ["SKU-0", "SKU-1"] } },
                                { "range": { "items.qty": { "gte": 1, "lte": 10 } } },
                                { "range": { "items.cost": { "gte": 0.0, "lte": 50.0 } } },
                                { "exists": { "field": "items.sku" } }
                            ],
                            "should": [
                                { "prefix": { "items.sku": "SKU-" } },
                                { "wildcard": { "items.sku": "SKU-?" } }
                            ],
                            "minimum_should_match": 2,
                            "must_not": [
                                { "term": { "items.sku": "SKU-OTHER" } }
                            ]
                        }
                    }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(nest_u64.total_hits > 0);
    // Element-level isolation: SKU-0 has qty <= 7, SKU-OTHER has qty 100 -> SKU-0 + qty >= 50 must match 0!
    let nest_isolated = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": {
                "nested": {
                    "path": "items",
                    "query": {
                        "bool": {
                            "must": [
                                { "term": { "items.sku": "SKU-0" } },
                                { "range": { "items.qty": { "gte": 50 } } }
                            ]
                        }
                    }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(nest_isolated.total_hits, 0);

    // > 64 elements Vec<bool> columnar nested path (d_599 has BIG-65 with qty 65, cost 65.5)
    let nest_big = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": {
                "nested": {
                    "path": "items",
                    "query": {
                        "bool": {
                            "must": [
                                { "term": { "items.sku": "BIG-65" } },
                                { "term": { "items.qty": 65 } },
                                { "term": { "items.cost": 65.5 } },
                                { "exists": { "field": "items.qty" } }
                            ],
                            "must_not": [{ "term": { "items.sku": "BIG-0" } }],
                            "should": [{ "prefix": { "items.sku": "BIG-" } }],
                            "minimum_should_match": 1
                        }
                    }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(nest_big.total_hits, 1);
    assert_eq!(nest_big.hits[0].id, "d_599");

    // Text predicate inside nested falls back cleanly to `_source` evaluation
    let nest_text = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": {
                "nested": {
                    "path": "items",
                    "query": { "match": { "items.note": "cheap" } }
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(nest_text.total_hits, 599);

    // 4. _geo_distance sort (asc + desc + units)
    let geo_asc = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 3,
            "query": { "match_all": {} },
            "sort": [{ "_geo_distance": { "loc": { "lat": 31.23, "lon": 121.47 }, "order": "asc", "unit": "km" } }]
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(geo_asc.hits[0].id, "d_0");
    assert!(geo_asc.hits[0].sort_values[0].as_f64().unwrap() < 0.01);
    assert!((meters_to_geo_unit(1000.0, "km") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(1609.344, "mi") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(1852.0, "nmi") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(0.9144, "yd") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(0.3048, "ft") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(0.0254, "in") - 1.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(1.0, "cm") - 100.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(1.0, "mm") - 1000.0).abs() < 1e-6);
    assert!((meters_to_geo_unit(5.0, "m") - 5.0).abs() < 1e-6);

    // 5. *_range field `term` queries (integer_range, date_range, ip_range)
    let ir_resp = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": { "term": { "int_rng": 23 } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ir_resp.total_hits, 1);
    assert_eq!(ir_resp.hits[0].id, "d_2");

    let dr_resp = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": { "term": { "date_rng": "2024-03-15T00:00:00Z" } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(dr_resp.total_hits, 600);

    let ipr_resp = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": { "term": { "ip_rng": "10.0.0.42" } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ipr_resp.total_hits, 600);

    // 6. query_string boolean + ip + numeric
    let qs_bool = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "query": { "query_string": { "query": "flag:true AND ip:10.1.2.3 AND seq:0" } }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(qs_bool.total_hits, 1);
    assert_eq!(qs_bool.hits[0].id, "d_0");

    // 7. Normalized collapse ("Tech" & "tech" both normalize to "tech" -> collapses to 1 hit!)
    let col_norm = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 10,
            "query": { "match_all": {} },
            "collapse": { "field": "cat" }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(col_norm.hits.len(), 1);

    // 8. Multi-shard pure kNN caps `hits.total.value` at `k` (2 shards * k=5 -> total MUST be 5, NOT 10!)
    let knn_pure = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "knn": { "field": "vec", "query_vector": [1.0, 0.0, 0.0, 0.0], "k": 5, "num_candidates": 20 }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(knn_pure.total_hits, 5);
    assert_eq!(knn_pure.hits.len(), 5);

    // 9. Zero-allocation single-column i64 & f64 Top-K sort on constant-score filter query (Q7 path)
    let sort_i64 = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 3,
            "query": { "bool": { "filter": [{ "term": { "ip": "10.0.0.0/8" } }] } },
            "sort": [{ "seq": "desc" }]
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(sort_i64.hits[0].id, "d_598");

    let sort_f64 = execute_search(
        &indices,
        &SearchRequest::from_es_json(&json!({
            "size": 3,
            "query": { "bool": { "filter": [{ "term": { "flag": true } }] } },
            "sort": [{ "price": "asc" }]
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(sort_f64.hits[0].id, "d_0");

    // 10. SegmentAggCache hit + automatic invalidation on delete!
    let agg_q = SearchRequest::from_es_json(&json!({
        "size": 0,
        "profile": true,
        "query": { "match_all": {} },
        "aggs": { "avg_p": { "avg": { "field": "price" } } }
    }))
    .unwrap();
    let r_miss = execute_search(&indices, &agg_q).unwrap();
    assert_eq!(r_miss.total_hits, 600);
    let r_hit = execute_search(&indices, &agg_q).unwrap();
    assert_eq!(r_hit.total_hits, 600);
    assert!(r_hit.profile.as_ref().unwrap().filter_cache_hits >= 1);

    // Delete 1 doc -> deletes_version bumps -> cache automatically misses and returns 599!
    engine.bulk(vec![delete_action("opt_idx", "d_0")], true).unwrap();
    let r_after_del = execute_search(&indices, &agg_q).unwrap();
    assert_eq!(r_after_del.total_hits, 599);

    // 11. Zero-parse raw_source_passthrough + SearchResponse::to_es_json_bytes parity with to_es_json
    let mut raw_req = SearchRequest::from_es_json(&json!({
        "size": 6,
        "query": { "match_all": {} },
        "sort": [{ "seq": "asc" }]
    }))
    .unwrap();
    raw_req.raw_source_passthrough = true;
    let raw_resp = execute_search(&indices, &raw_req).unwrap();
    assert_eq!(raw_resp.hits.len(), 6);
    assert!(raw_resp.hits[0].source.is_none());
    assert!(raw_resp.hits[0].raw_source.is_some());
    let as_bytes: Value = serde_json::from_slice(&raw_resp.to_es_json_bytes()).unwrap();
    let as_val = raw_resp.to_es_json();
    assert_eq!(as_bytes, as_val);
    assert_eq!(as_bytes["hits"]["hits"][0]["_source"]["seq"], 1);
}

#[test]
fn test_maxscore_window_and_conjunction_bmw_match_exact_scores_across_windows() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        memtable_flush_docs: 10_000,
        memtable_flush_bytes: 64 * 1024 * 1024,
        ..NodeConfig::default()
    };
    let engine = StorageEngine::open(cfg).unwrap();
    let mut settings = IndexSettings::default();
    settings.number_of_shards = 1;
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "body": { "type": "text" },
            "region": { "type": "keyword" },
            "vip": { "type": "boolean" }
        }
    }))
    .unwrap();
    engine
        .create_index("bmw_win", Some(settings), Some(mapping), None)
        .unwrap();

    // 2600 docs spans multiple 2048-doc MaxScore windows and ~20 posting blocks per term,
    // exercising straddling blocks, sparse live masks, essential/non-essential promotion,
    // and both OR (MaxScoreBulkScorer) and AND (score_conjunction_bmw) early termination.
    let mut actions = Vec::with_capacity(2600);
    for i in 0..2600u32 {
        let mut parts = Vec::new();
        if i % 2 == 0 {
            parts.push("common");
        }
        if i % 3 == 0 {
            parts.push("medium");
        }
        if i % 7 == 0 {
            parts.push("rare");
        }
        if i % 41 == 0 {
            parts.push("superrare");
            parts.push("superrare");
            parts.push("rare");
        }
        if parts.is_empty() {
            parts.push("filler");
        }
        let body = parts.join(" ");
        actions.push(put_action(
            "bmw_win",
            &format!("doc_{i:04}"),
            json!({
                "body": body,
                "region": if i % 4 == 0 { "east" } else { "west" },
                "vip": i % 5 == 0
            }),
            None,
        ));
    }
    engine.bulk(actions, true).unwrap();
    let indices = engine.resolve_indices("bmw_win").unwrap();

    // 1. Multi-term OR with filter: Top-10 from early-terminated MaxScore (track_total_hits=50)
    //    must match exact Top-10 scores from full exact scan (`track_total_hits: true`).
    let exact_or_req = SearchRequest::from_es_json(&json!({
        "size": 10,
        "track_total_hits": true,
        "query": {
            "bool": {
                "must": [{ "match": { "body": "common medium rare superrare" } }],
                "filter": [{ "term": { "region": "east" } }]
            }
        }
    }))
    .unwrap();
    let mut bmw_or_req = exact_or_req.clone();
    bmw_or_req.track_total_hits = false;
    bmw_or_req.track_total_hits_limit = Some(50);

    let exact_or = execute_search(&indices, &exact_or_req).unwrap();
    let bmw_or = execute_search(&indices, &bmw_or_req).unwrap();
    assert_eq!(exact_or.hits.len(), 10);
    assert_eq!(bmw_or.hits.len(), 10);
    assert!(bmw_or.total_hits_is_gte);
    for i in 0..10 {
        let s_exact = exact_or.hits[i].score.unwrap();
        let s_bmw = bmw_or.hits[i].score.unwrap();
        assert!(
            (s_exact - s_bmw).abs() < 1e-4,
            "OR Top-10 score mismatch at rank {i}: exact={s_exact} bmw={s_bmw}"
        );
    }

    // 2. Unfiltered dense live window (`live_card == w_len` fast path) for OR MaxScore.
    let exact_dense_req = SearchRequest::from_es_json(&json!({
        "size": 10,
        "track_total_hits": true,
        "query": { "match": { "body": "common medium rare superrare" } }
    }))
    .unwrap();
    let mut bmw_dense_req = exact_dense_req.clone();
    bmw_dense_req.track_total_hits = false;
    bmw_dense_req.track_total_hits_limit = Some(50);
    let exact_dense = execute_search(&indices, &exact_dense_req).unwrap();
    let bmw_dense = execute_search(&indices, &bmw_dense_req).unwrap();
    assert_eq!(bmw_dense.hits.len(), 10);
    for i in 0..10 {
        assert!(
            (exact_dense.hits[i].score.unwrap() - bmw_dense.hits[i].score.unwrap()).abs() < 1e-4
        );
    }

    // 3. Multi-term AND (`score_conjunction_bmw`): exact vs early-terminated Top-10 parity.
    let exact_and_req = SearchRequest::from_es_json(&json!({
        "size": 10,
        "track_total_hits": true,
        "query": {
            "match": {
                "body": { "query": "common medium rare", "operator": "and" }
            }
        }
    }))
    .unwrap();
    let mut bmw_and_req = exact_and_req.clone();
    bmw_and_req.track_total_hits = false;
    bmw_and_req.track_total_hits_limit = Some(20);
    let exact_and = execute_search(&indices, &exact_and_req).unwrap();
    let bmw_and = execute_search(&indices, &bmw_and_req).unwrap();
    assert_eq!(exact_and.hits.len(), 10);
    assert_eq!(bmw_and.hits.len(), 10);
    for i in 0..10 {
        assert!(
            (exact_and.hits[i].score.unwrap() - bmw_and.hits[i].score.unwrap()).abs() < 1e-4,
            "AND Top-10 score mismatch at rank {i}: exact={:?} bmw={:?}",
            exact_and.hits[i].score,
            bmw_and.hits[i].score
        );
    }
}
