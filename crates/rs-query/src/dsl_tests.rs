use super::*;
use serde_json::json;

#[test]
fn test_range_bound_conversions_and_highlight_serde_default() {
    let now_ms = 1_700_000_000_000i64;
    assert_eq!(RangeBound::Int(42).as_i64(now_ms, false), Some(42));
    assert_eq!(RangeBound::Number(42.9).as_i64(now_ms, false), Some(42));
    assert_eq!(
        RangeBound::RawString(" 123 ".into()).as_i64(now_ms, false),
        Some(123)
    );
    assert!(
        RangeBound::RawString("2024-01-01T00:00:00Z".into())
            .as_i64(now_ms, false)
            .is_some()
    );
    assert!(
        RangeBound::RawString("now-1d/d".into())
            .as_i64(now_ms, true)
            .is_some()
    );
    assert_eq!(
        RangeBound::RawString("not-a-date".into()).as_i64(now_ms, false),
        None
    );

    assert_eq!(RangeBound::Number(3.5).as_f64(now_ms, false), Some(3.5));
    assert_eq!(RangeBound::Int(7).as_f64(now_ms, false), Some(7.0));
    assert_eq!(
        RangeBound::RawString(" 9.25 ".into()).as_f64(now_ms, false),
        Some(9.25)
    );
    assert!(
        RangeBound::RawString("now-1h".into())
            .as_f64(now_ms, false)
            .is_some()
    );
    assert_eq!(
        RangeBound::RawString("invalid".into()).as_f64(now_ms, false),
        None
    );

    // Trigger serde default_num_frags() on HighlightSpec deserialization
    let hl: HighlightSpec = serde_json::from_value(json!({
        "fields": ["body"],
        "pre_tag": "<b>",
        "post_tag": "</b>",
        "fragment_size": 100
    }))
    .unwrap();
    assert_eq!(hl.number_of_fragments, 5);
    assert_eq!(hl.no_match_size, 0);
    assert!(hl.highlight_query.is_none());
}

#[test]
fn test_search_request_top_level_options_and_errors() {
    // Null body yields default SearchRequest
    let def_req = SearchRequest::from_es_json(&Value::Null).unwrap();
    assert!(!def_req.has_explicit_query);
    assert_eq!(def_req.size, 10);

    // Non-object body fails
    assert!(SearchRequest::from_es_json(&json!([1, 2, 3])).is_err());

    // Multi-knn array + collapse (array inner_hits + sort) + rescore array + suggest (term/phrase/completion)
    // + runtime_mappings + fields + stored_fields + min_score + explain + terminate_after + timeout
    // + rank.rrf + sort (string/object/nested) + search_after + pit + _source + highlight + script_fields
    // + track_total_hits + profile
    let req = SearchRequest::from_es_json(&json!({
        "query": { "match_all": { "boost": 1.5 } },
        "knn": [
            {
                "field": "vec1",
                "query_vector": [0.1, 0.2],
                "k": 5,
                "num_candidates": 20,
                "filter": { "term": { "status": "ok" } },
                "boost": 2.0
            },
            {
                "field": "vec2",
                "query_vector": [0.3, 0.4],
                "filter": null
            }
        ],
        "post_filter": { "term": { "tag": "hot" } },
        "collapse": {
            "field": "group_id",
            "inner_hits": [
                { "name": "top_group", "size": 2, "sort": [{ "price": "desc" }] },
                { "size": 4 }
            ]
        },
        "rescore": [
            {
                "window_size": 25,
                "query": {
                    "rescore_query": { "match_phrase": { "title": "fast engine" } },
                    "query_weight": 0.7,
                    "rescore_query_weight": 1.2
                }
            }
        ],
        "suggest": {
            "text": "global text",
            "comp": { "prefix": "rus", "completion": { "field": "suggest_f", "size": 3 } },
            "t_sug": { "term": { "field": "title", "size": 4 } },
            "p_sug": { "text": "rust serch", "phrase": { "field": "title", "size": 2 } },
            "ignored_non_obj": 42
        },
        "runtime_mappings": {
            "day_of_week": {
                "type": "keyword",
                "script": { "source": "doc['ts'].value" }
            },
            "default_type_rt": {
                "script": "doc['x'].value * 2"
            },
            "no_script_ignored": { "type": "long" }
        },
        "fields": ["title", { "field": "created_at", "format": "strict_date" }],
        "stored_fields": "_none_",
        "min_score": 0.25,
        "explain": true,
        "terminate_after": 100,
        "timeout": "5s",
        "rank": { "rrf": { "window_size": 50, "rank_constant": 30 } },
        "from": 5,
        "size": 20,
        "sort": [
            "_score",
            "title",
            { "price": "desc" },
            { "rating": { "order": "asc" } },
            { "views": {} },
            { "raw_num": 123 },
            999
        ],
        "search_after": [10, "doc_1"],
        "pit": { "id": "pit_abc" },
        "_source": { "includes": ["title", "price"], "excludes": "secret*" },
        "highlight": {
            "fields": { "title": {}, "body": {} },
            "pre_tags": ["<b>"],
            "post_tags": ["</b>"],
            "fragment_size": 80,
            "number_of_fragments": 2,
            "no_match_size": 20,
            "highlight_query": { "term": { "title": "rust" } }
        },
        "script_fields": {
            "double_price": { "script": { "source": "doc['price'].value * 2" } },
            "inline_sf": "doc['price'].value + 1"
        },
        "track_total_hits": 500,
        "profile": true
    }))
    .unwrap();

    assert!(req.has_explicit_query);
    assert_eq!(req.knns.len(), 2);
    assert!(req.knn.is_some());
    assert!(req.knns[0].filter.is_some());
    assert!(req.knns[1].filter.is_none());
    assert_eq!(req.knns[1].k, 10);
    assert_eq!(req.knns[1].num_candidates, 50);
    assert!(req.post_filter.is_some());
    assert_eq!(req.collapse.as_ref().unwrap().inner_hits.len(), 2);
    assert_eq!(req.rescore.len(), 1);
    assert_eq!(req.rescore[0].window_size, 25);
    assert_eq!(req.suggest.len(), 3);
    assert_eq!(req.runtime_mappings.len(), 2);
    assert_eq!(req.fields, vec!["title", "created_at"]);
    assert_eq!(req.stored_fields, vec!["_none_"]);
    assert_eq!(req.min_score, Some(0.25));
    assert!(req.explain);
    assert_eq!(req.terminate_after, Some(100));
    assert_eq!(req.timeout_ms, Some(5000));
    assert_eq!(req.rank_rrf.as_ref().unwrap().window_size, 50);
    assert_eq!(req.from, 5);
    assert_eq!(req.size, 20);
    assert_eq!(req.sort.len(), 6);
    assert_eq!(req.sort[0].order, SortOrder::Desc);
    assert_eq!(req.sort[1].order, SortOrder::Asc);
    assert_eq!(req.sort[2].order, SortOrder::Desc);
    assert!(req.search_after.is_some());
    assert_eq!(req.pit_id.as_deref(), Some("pit_abc"));
    assert!(matches!(req.source_filter, SourceFilter::Patterns { .. }));
    assert_eq!(req.highlight.as_ref().unwrap().pre_tag, "<b>");
    assert_eq!(req.script_fields.len(), 2);
    assert!(req.track_total_hits);
    assert!(req.profile);

    // Alternative shapes for _source, collapse.inner_hits, rescore, track_total_hits, sort, stored_fields
    let r2 = SearchRequest::from_es_json(&json!({
        "collapse": { "field": "k", "inner_hits": { "name": "one" } },
        "rescore": { "query": { "rescore_query": { "match_all": {} } } },
        "_source": false,
        "track_total_hits": false,
        "sort": "created_at",
        "stored_fields": ["a", "b"],
        "highlight": "invalid_ignored"
    }))
    .unwrap();
    assert_eq!(r2.collapse.unwrap().inner_hits.len(), 1);
    assert_eq!(r2.rescore.len(), 1);
    assert!(matches!(r2.source_filter, SourceFilter::None));
    assert!(!r2.track_total_hits);
    assert!(r2.highlight.is_none());
    assert_eq!(r2.stored_fields, vec!["a", "b"]);

    let r3 = SearchRequest::from_es_json(&json!({
        "collapse": { "field": "k", "inner_hits": 123 },
        "_source": true,
        "track_total_hits": 0
    }))
    .unwrap();
    assert!(r3.collapse.unwrap().inner_hits.is_empty());
    assert!(matches!(r3.source_filter, SourceFilter::All));
    assert!(!r3.track_total_hits);

    let r4 = SearchRequest::from_es_json(&json!({
        "_source": "title*",
        "track_total_hits": "fallback_true",
        "stored_fields": 123
    }))
    .unwrap();
    assert!(matches!(r4.source_filter, SourceFilter::Patterns { .. }));
    assert!(r4.track_total_hits);
    assert!(r4.stored_fields.is_empty());

    let r5 = SearchRequest::from_es_json(&json!({ "_source": ["a", "b"] })).unwrap();
    assert!(matches!(r5.source_filter, SourceFilter::Patterns { .. }));
    let r6 = SearchRequest::from_es_json(&json!({ "_source": 123 })).unwrap();
    assert!(matches!(r6.source_filter, SourceFilter::All));

    // Error paths: from > max, from + size > max, knn bounds & missing fields, rescore missing fields
    assert!(SearchRequest::from_es_json(&json!({ "from": 100_001 })).is_err());
    assert!(SearchRequest::from_es_json(&json!({ "size": 100_001 })).is_err());
    assert!(SearchRequest::from_es_json(&json!({ "from": 60_000, "size": 50_000 })).is_err());
    assert!(SearchRequest::from_es_json(&json!({ "rescore": {} })).is_err());
    assert!(SearchRequest::from_es_json(&json!({ "rescore": { "query": {} } })).is_err());
    assert!(
        SearchRequest::from_es_json(&json!({
            "knn": { "field": "v", "query_vector": [1.0], "k": 10_001 }
        }))
        .is_err()
    );
    assert!(
        SearchRequest::from_es_json(&json!({
            "knn": { "field": "v", "query_vector": [1.0], "k": 5, "num_candidates": 100_001 }
        }))
        .is_err()
    );
    assert!(
        SearchRequest::from_es_json(&json!({
            "knn": { "field": "v", "query_vector": ["bad"] }
        }))
        .is_err()
    );
    assert!(
        SearchRequest::from_es_json(&json!({
            "knn": { "field": "v" }
        }))
        .is_err()
    );
}

#[test]
fn test_parse_all_query_nodes_variants_and_errors() {
    // Non-object, empty object, unknown query
    assert!(parse_query(&json!("bad")).is_err());
    assert!(matches!(parse_query(&json!({})).unwrap(), QueryNode::MatchAll { .. }));
    assert!(parse_query(&json!({ "totally_unknown_query": {} })).is_err());

    // match_all, match_none
    assert!(matches!(parse_query(&json!({ "match_none": {} })).unwrap(), QueryNode::MatchNone));

    // term: shorthand, object with boost, missing value error, empty error
    match parse_query(&json!({ "term": { "status": { "value": "active", "boost": 2.5 } } })).unwrap() {
        QueryNode::Term { field, value, boost } => {
            assert_eq!(field, "status");
            assert_eq!(value, json!("active"));
            assert_eq!(boost, 2.5);
        }
        _ => panic!("expected Term"),
    }
    assert!(parse_query(&json!({ "term": { "status": {} } })).is_err());
    assert!(parse_query(&json!({ "term": {} })).is_err());

    // terms: valid + errors
    assert!(parse_query(&json!({ "terms": { "tag": ["a", "b"], "boost": 1.2 } })).is_ok());
    assert!(parse_query(&json!({ "terms": { "boost": 1.0 } })).is_err());
    assert!(parse_query(&json!({ "terms": { "tag": "not_array" } })).is_err());

    // ids: string + numeric values, missing values error
    match parse_query(&json!({ "ids": { "values": ["1", 2, true], "boost": 3.0 } })).unwrap() {
        QueryNode::Ids { values, boost } => {
            assert_eq!(values, vec!["1", "2", "true"]);
            assert_eq!(boost, 3.0);
        }
        _ => panic!("expected Ids"),
    }
    assert!(parse_query(&json!({ "ids": {} })).is_err());

    // exists
    assert!(parse_query(&json!({ "exists": { "field": "email" } })).is_ok());
    assert!(parse_query(&json!({ "exists": {} })).is_err());

    // range: float, int, string, from/to aliases, null/bool ignored
    match parse_query(&json!({
        "range": { "price": { "from": 10.5, "to": 99, "gt": null, "lt": true, "boost": 1.5 } }
    }))
    .unwrap()
    {
        QueryNode::Range { gte, lte, gt, lt, boost, .. } => {
            assert!(matches!(gte, Some(RangeBound::Number(x)) if (x - 10.5).abs() < 1e-6));
            assert!(matches!(lte, Some(RangeBound::Int(99))));
            assert!(gt.is_none());
            assert!(lt.is_none());
            assert_eq!(boost, 1.5);
        }
        _ => panic!("expected Range"),
    }

    // prefix, wildcard, regexp (shorthand + object + wildcard key + error)
    assert!(parse_query(&json!({ "prefix": { "name": "ru" } })).is_ok());
    assert!(parse_query(&json!({ "prefix": { "name": { "value": "ru", "boost": 2.0 } } })).is_ok());
    assert!(parse_query(&json!({ "wildcard": { "name": { "wildcard": "r*t", "boost": 1.5 } } })).is_ok());
    assert!(parse_query(&json!({ "wildcard": { "name": {} } })).is_err());
    assert!(parse_query(&json!({ "regexp": { "name": "r.*t" } })).is_ok());
    assert!(parse_query(&json!({ "regexp": { "name": 123 } })).is_ok());
    assert!(parse_query(&json!({ "regexp": { "name": true } })).is_ok());
    assert!(parse_query(&json!({ "regexp": { "name": [1] } })).is_ok());

    // fuzzy: shorthand short & long, object with number / AUTO short & long / string / default / missing value
    match parse_query(&json!({ "fuzzy": { "title": "abc" } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 1),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": "elasticsearch" } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 2),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": { "value": "rust", "fuzziness": "AUTO", "boost": 1.3 } } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 1),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": { "value": "rustsearch", "fuzziness": "AUTO" } } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 2),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": { "value": "rust", "fuzziness": "2" } } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 2),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": { "value": "rust", "fuzziness": 5 } } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 2),
        _ => panic!("expected Fuzzy"),
    }
    match parse_query(&json!({ "fuzzy": { "title": { "value": "rust" } } })).unwrap() {
        QueryNode::Fuzzy { fuzziness, .. } => assert_eq!(fuzziness, 1),
        _ => panic!("expected Fuzzy"),
    }
    assert!(parse_query(&json!({ "fuzzy": { "title": {} } })).is_err());

    // match, match_phrase, match_phrase_prefix, match_bool_prefix (shorthand + object + missing query)
    assert!(parse_query(&json!({ "match": { "body": { "query": "rust fast", "operator": "AND", "analyzer": "standard", "boost": 2.0 } } })).is_ok());
    assert!(parse_query(&json!({ "match": { "body": {} } })).is_err());
    assert!(parse_query(&json!({ "match_phrase": { "body": { "query": "fast rust", "slop": 2, "analyzer": "standard", "boost": 1.5 } } })).is_ok());
    assert!(parse_query(&json!({ "match_phrase": { "body": {} } })).is_err());
    assert!(parse_query(&json!({ "match_phrase_prefix": { "body": { "query": "fast ru", "slop": 1, "max_expansions": 10, "analyzer": "standard", "boost": 1.2 } } })).is_ok());
    assert!(parse_query(&json!({ "match_phrase_prefix": { "body": "fast ru" } })).is_ok());
    assert!(parse_query(&json!({ "match_phrase_prefix": { "body": {} } })).is_err());
    assert!(parse_query(&json!({ "match_bool_prefix": { "body": { "query": "fast ru", "operator": "and", "analyzer": "standard", "boost": 1.4 } } })).is_ok());
    assert!(parse_query(&json!({ "match_bool_prefix": { "body": "fast ru" } })).is_ok());
    assert!(parse_query(&json!({ "match_bool_prefix": { "body": {} } })).is_err());

    // multi_match
    match parse_query(&json!({
        "multi_match": {
            "query": "rust",
            "fields": ["title^3", "body"],
            "type": "phrase_prefix",
            "operator": "and",
            "tie_breaker": 0.3,
            "boost": 2.0
        }
    }))
    .unwrap()
    {
        QueryNode::MultiMatch { fields, is_phrase, tie_breaker, .. } => {
            assert_eq!(fields[0], ("title".into(), 3.0));
            assert_eq!(fields[1], ("body".into(), 1.0));
            assert!(is_phrase);
            assert!((tie_breaker - 0.3).abs() < 1e-6);
        }
        _ => panic!("expected MultiMatch"),
    }
    assert!(parse_query(&json!({ "multi_match": {} })).is_err());

    // query_string & simple_query_string
    assert!(parse_query(&json!({
        "query_string": {
            "query": "title:rust AND body:fast",
            "default_field": "body",
            "fields": ["title^2", "body"],
            "default_operator": "AND",
            "boost": 1.5
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "simple_query_string": { "query": "rust +fast" } })).is_ok());
    assert!(parse_query(&json!({ "query_string": {} })).is_err());

    // bool (single clause, array, null, minimum_should_match int & string)
    assert!(parse_query(&json!({
        "bool": {
            "must": { "term": { "a": 1 } },
            "filter": null,
            "should": [{ "term": { "b": 2 } }],
            "must_not": { "term": { "c": 3 } },
            "minimum_should_match": "1",
            "boost": 1.5
        }
    }))
    .is_ok());

    // constant_score, dis_max, boosting
    assert!(parse_query(&json!({ "constant_score": { "filter": { "term": { "a": 1 } }, "boost": 2.0 } })).is_ok());
    assert!(parse_query(&json!({ "constant_score": {} })).is_err());
    assert!(parse_query(&json!({
        "dis_max": {
            "queries": [{ "term": { "a": 1 } }, { "term": { "b": 2 } }],
            "tie_breaker": 0.4,
            "boost": 1.2
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({
        "boosting": {
            "positive": { "term": { "a": 1 } },
            "negative": { "term": { "b": 2 } },
            "negative_boost": 0.2
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "boosting": { "positive": { "match_all": {} } } })).is_err());
    assert!(parse_query(&json!({ "boosting": { "negative": { "match_all": {} } } })).is_err());
}

#[test]
fn test_parse_advanced_queries_function_score_geo_span_join_mlt_knn() {
    // function_score: top-level decay (gauss/exp/linear with number/string/date/duration),
    // random_score, script_score, field_value_factor, weight, functions array
    let fs = parse_query(&json!({
        "function_score": {
            "field_value_factor": { "field": "likes", "factor": 1.2, "modifier": "log1p", "missing": 1.0 },
            "script_score": { "script": { "source": "doc['likes'].value + 1" } },
            "weight": 2.0,
            "gauss": {
                "ts": {
                    "origin": "2024-01-01T00:00:00Z",
                    "scale": "10d",
                    "offset": "1d",
                    "decay": 0.5
                }
            },
            "random_score": { "seed": 99 },
            "functions": [
                {
                    "filter": { "term": { "featured": true } },
                    "weight": 3.0,
                    "field_value_factor": { "field": "rating" },
                    "script_score": "doc['rating'].value",
                    "exp": { "price": { "origin": "100", "scale": 50, "offset": 5, "decay": 0.4 } },
                    "random_score": {}
                },
                {
                    "linear": { "score": { "origin": 10.0, "scale": 5.0 } }
                }
            ],
            "score_mode": "sum",
            "boost_mode": "replace"
        }
    }))
    .unwrap();
    match fs {
        QueryNode::FunctionScore { functions, score_mode, boost_mode, .. } => {
            assert_eq!(functions.len(), 4); // 2 in array + top gauss + top random_score
            assert_eq!(score_mode, "sum");
            assert_eq!(boost_mode, "replace");
        }
        _ => panic!("expected FunctionScore"),
    }
    // function_score with explicit query & without decay/random
    assert!(parse_query(&json!({
        "function_score": { "query": { "term": { "a": 1 } } }
    }))
    .is_ok());

    // nested (with inner_hits, null inner_hits, errors)
    assert!(parse_query(&json!({
        "nested": {
            "path": "items",
            "query": { "term": { "items.sku": "x" } },
            "inner_hits": { "name": "ih", "size": 5, "sort": ["items.price"] },
            "boost": 1.1
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "nested": { "path": "items" } })).is_err());

    // script query
    assert!(parse_query(&json!({ "script": { "script": { "source": "doc['a'].value > 0" } } })).is_ok());

    // terms_set with minimum_should_match_field & minimum_should_match_script + error
    assert!(parse_query(&json!({
        "terms_set": {
            "tags": {
                "terms": ["a", "b"],
                "minimum_should_match_field": "req_count",
                "minimum_should_match_script": { "source": "1" },
                "boost": 1.2
            }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "terms_set": { "tags": {} } })).is_err());

    // geo_distance
    assert!(parse_query(&json!({
        "geo_distance": { "distance": "10km", "loc": { "lat": 31.2, "lon": 121.5 }, "boost": 1.5 }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "geo_distance": { "distance": "10km" } })).is_err());

    // geo_bounding_box: top_left/bottom_right, top/left/bottom/right, missing bounds, missing field
    assert!(parse_query(&json!({
        "geo_bounding_box": {
            "loc": {
                "top_left": { "lat": 40.0, "lon": -80.0 },
                "bottom_right": { "lat": 30.0, "lon": -70.0 }
            }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({
        "geo_bounding_box": {
            "loc": { "top": 40.0, "left": -80.0, "bottom": 30.0, "right": -70.0 }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "geo_bounding_box": { "loc": {} } })).is_err());
    assert!(parse_query(&json!({ "geo_bounding_box": { "boost": 1.0 } })).is_err());

    // geo_polygon
    assert!(parse_query(&json!({
        "geo_polygon": {
            "loc": { "points": [{ "lat": 0.0, "lon": 0.0 }, { "lat": 0.0, "lon": 10.0 }, { "lat": 10.0, "lon": 0.0 }] }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "geo_polygon": { "loc": {} } })).is_err());
    assert!(parse_query(&json!({ "geo_polygon": { "boost": 1.0 } })).is_err());

    // geo_shape: envelope + polygon + errors
    assert!(parse_query(&json!({
        "geo_shape": {
            "loc": {
                "shape": {
                    "type": "envelope",
                    "coordinates": [[-80.0, 40.0], [-70.0, 30.0]]
                },
                "relation": "within"
            }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({
        "geo_shape": {
            "loc": {
                "shape": {
                    "type": "polygon",
                    "coordinates": [[[0.0, 0.0], [10.0, 0.0], [10.0, 10.0], [0.0, 0.0]]],
                    "relation": "intersects"
                }
            }
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "geo_shape": { "loc": {} } })).is_err());
    assert!(parse_query(&json!({ "geo_shape": { "boost": 1.0 } })).is_err());

    // span_term & span_near
    assert!(parse_query(&json!({ "span_term": { "body": "rust" } })).is_ok());
    assert!(parse_query(&json!({ "span_term": { "body": { "value": "rust", "boost": 2.0 } } })).is_ok());
    assert!(parse_query(&json!({
        "span_near": {
            "clauses": [
                { "span_term": { "body": "rust" } },
                { "span_term": { "body": { "value": "fast" } } }
            ],
            "slop": 2,
            "in_order": false,
            "boost": 1.5
        }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "span_near": {} })).is_err());

    // more_like_this (string, array of strings & doc objects, non-string ignored)
    match parse_query(&json!({
        "more_like_this": {
            "fields": ["title", "body"],
            "like": ["hello world", { "doc": { "title": "rust search", "num": 1 } }],
            "min_term_freq": 2,
            "boost": 1.5
        }
    }))
    .unwrap()
    {
        QueryNode::MoreLikeThis { fields, like_texts, min_term_freq, .. } => {
            assert_eq!(fields.len(), 2);
            assert_eq!(like_texts, vec!["hello world", "rust search"]);
            assert_eq!(min_term_freq, 2);
        }
        _ => panic!("expected MoreLikeThis"),
    }
    assert!(parse_query(&json!({ "more_like_this": { "fields": "title", "like": "single" } })).is_ok());
    assert!(parse_query(&json!({ "more_like_this": { "like": 123 } })).is_ok());

    // has_child, has_parent, parent_id
    assert!(parse_query(&json!({ "has_child": { "type": "answer", "query": { "match_all": {} } } })).is_ok());
    assert!(parse_query(&json!({ "has_child": { "type": "answer" } })).is_err());
    assert!(parse_query(&json!({ "has_parent": { "parent_type": "question", "query": { "match_all": {} } } })).is_ok());
    assert!(parse_query(&json!({ "has_parent": { "parent_type": "question" } })).is_err());
    assert!(parse_query(&json!({ "parent_id": { "type": "answer", "id": "q1", "boost": 1.2 } })).is_ok());

    // pinned (with organic and without organic)
    assert!(parse_query(&json!({ "pinned": { "ids": ["1", "2"] } })).is_ok());
    assert!(parse_query(&json!({ "pinned": { "ids": ["1"], "organic": { "term": { "a": 1 } } } })).is_ok());

    // percolate, rank_feature, knn as query
    assert!(parse_query(&json!({ "percolate": { "field": "q", "document": { "title": "hi" } } })).is_ok());
    assert!(parse_query(&json!({ "percolate": { "field": "q" } })).is_err());
    assert!(parse_query(&json!({
        "rank_feature": { "field": "pagerank", "saturation": { "pivot": 8.0 }, "log": { "scaling_factor": 2.0 }, "boost": 1.5 }
    }))
    .is_ok());
    assert!(parse_query(&json!({ "knn": { "field": "vec", "query_vector": [1.0, 0.0], "k": 3 } })).is_ok());
}

#[test]
fn test_parse_all_aggregations_and_error_branches() {
    let req = SearchRequest::from_es_json(&json!({
        "aggregations": {
            "by_cat": {
                "terms": {
                    "field": "cat",
                    "size": 5,
                    "order": { "_count": "desc" },
                    "include": "a.*",
                    "exclude": "bad.*",
                    "missing": "N/A"
                },
                "aggs": {
                    "avg_p": { "avg": { "field": "price" } },
                    "sum_p": { "sum": { "field": "price" } },
                    "min_p": { "min": { "field": "price" } },
                    "max_p": { "max": { "field": "price" } },
                    "cnt_p": { "value_count": { "field": "price" } },
                    "st_p": { "stats": { "field": "price" } },
                    "est_p": { "extended_stats": { "field": "price" } },
                    "card_p": { "cardinality": { "field": "user_id" } },
                    "pct_p": { "percentiles": { "field": "price", "percents": [50.0, 95.0] } },
                    "pct_def": { "percentiles": { "field": "price" } },
                    "prank_p": { "percentile_ranks": { "field": "price", "values": [10.0, 50.0] } },
                    "wavg_p": { "weighted_avg": { "value": { "field": "price" }, "weight": { "field": "qty" } } },
                    "mad_p": { "median_absolute_deviation": { "field": "price" } },
                    "ss_p": { "string_stats": { "field": "cat" } },
                    "gb": { "geo_bounds": { "field": "loc" } },
                    "gc": { "geo_centroid": { "field": "loc" } },
                    "th_sorted": { "top_hits": { "size": 2, "sort": [{ "price": "desc" }] } },
                    "th_unsorted": { "top_hits": { "size": 2 } },
                    "tm_arr": { "top_metrics": { "size": 2, "sort": [{ "ts": "desc" }], "metrics": [{ "field": "price" }] } },
                    "tm_obj": { "top_metrics": { "metrics": { "field": "price" } } },
                    "tm_none": { "top_metrics": {} },
                    "sm": {
                        "scripted_metric": {
                            "init_script": "0",
                            "map_script": "doc['price'].value",
                            "combine_script": "1",
                            "reduce_script": "2"
                        }
                    },
                    "bs_script": { "bucket_script": { "buckets_path": { "a": "avg_p" }, "script": "params.a * 2" } },
                    "bs_sort": { "bucket_sort": { "sort": [{ "avg_p": "desc" }], "from": 1, "size": 3 } },
                    "bs_sort_def": { "bucket_sort": {} },
                    "bs_sel": { "bucket_selector": { "buckets_path": { "a": "avg_p" }, "script": "params.a > 0" } },
                    "csum": { "cumulative_sum": { "buckets_path": "sum_p" } },
                    "deriv": { "derivative": { "buckets_path": "sum_p" } },
                    "sdiff": { "serial_diff": { "buckets_path": "sum_p", "lag": 2 } },
                    "mfn": { "moving_fn": { "buckets_path": "sum_p", "window": 3, "script": "MovingFunctions.unweightedAvg(values)" } },
                    "mavg": { "moving_avg": { "buckets_path": "sum_p" } }
                }
            },
            "mt": { "multi_terms": { "terms": [{ "field": "a" }, { "field": "b" }], "size": 5 } },
            "dh": { "date_histogram": { "field": "ts", "calendar_interval": "1h", "min_doc_count": 1 } },
            "dh_iv": { "date_histogram": { "field": "ts", "interval": "30m" } },
            "dh_def": { "date_histogram": { "field": "ts" } },
            "t_asc": { "terms": { "field": "cat", "order": { "_key": "asc" } } },
            "adh": { "auto_date_histogram": { "field": "ts", "buckets": 8 } },
            "h": { "histogram": { "field": "price", "interval": 10.0, "min_doc_count": 1 } },
            "r": { "range": { "field": "price", "ranges": [{ "key": "low", "to": 50 }, { "from": 50 }] } },
            "dr": { "date_range": { "field": "ts", "ranges": [{ "from": "now-1d/d", "to": "now" }] } },
            "ipr": { "ip_range": { "field": "ip", "ranges": [{ "mask": "10.0.0.0/8" }, { "key": "k", "from": "1.1.1.1", "to": "1.1.1.9" }] } },
            "gd": { "geo_distance": { "field": "loc", "origin": { "lat": 0.0, "lon": 0.0 }, "unit": "km", "ranges": [{ "to": 100.0 }] } },
            "gh": { "geohash_grid": { "field": "loc", "precision": 4, "size": 100 } },
            "gt": { "geotile_grid": { "field": "loc" } },
            "gl": { "global": {} },
            "ns": { "nested": { "path": "items" }, "aggs": { "rn": { "reverse_nested": {} } } },
            "sig": { "significant_terms": { "field": "tag", "size": 5 } },
            "sigt": { "significant_text": { "field": "body" } },
            "smp": { "sampler": { "shard_size": 50 } },
            "dsmp": { "diversified_sampler": {} },
            "flt": { "filter": { "term": { "ok": true } } },
            "flts": { "filters": { "filters": { "a": { "term": { "x": 1 } }, "b": { "term": { "x": 2 } } } } },
            "miss": { "missing": { "field": "opt" } },
            "comp": {
                "composite": {
                    "size": 5,
                    "after": { "k": "a" },
                    "sources": [
                        { "k": { "terms": { "field": "cat" } } },
                        { "d": { "date_histogram": { "field": "ts", "fixed_interval": "1d" } } }
                    ]
                }
            },
            "sum_b": { "sum_bucket": { "buckets_path": "by_cat>sum_p" } },
            "avg_b": { "avg_bucket": { "buckets_path": "by_cat>avg_p" } },
            "min_b": { "min_bucket": { "buckets_path": "by_cat>min_p" } },
            "max_b": { "max_bucket": { "buckets_path": "by_cat>max_p" } },
            "stats_b": { "stats_bucket": { "buckets_path": "by_cat>sum_p" } },
            "estats_b": { "extended_stats_bucket": { "buckets_path": "by_cat>sum_p" } },
            "pct_b": { "percentiles_bucket": { "buckets_path": "by_cat>sum_p", "percents": [50.0] } },
            "pct_b_def": { "percentiles_bucket": { "buckets_path": "by_cat>sum_p" } }
        }
    }))
    .unwrap();
    assert_eq!(req.aggs.len(), 32);

    // Aggregation error branches
    for bad in [
        json!({ "aggs": { "empty": { "meta": {} } } }),
        json!({ "aggs": { "bad_type": { "unknown_agg": {} } } }),
        json!({ "aggs": { "mt": { "multi_terms": {} } } }),
        json!({ "aggs": { "dh": { "date_histogram": { "field": "ts", "fixed_interval": "bad_iv" } } } }),
        json!({ "aggs": { "dh": { "date_histogram": { "field": "ts", "fixed_interval": "0ms" } } } }),
        json!({ "aggs": { "h": { "histogram": { "field": "p" } } } }),
        json!({ "aggs": { "h": { "histogram": { "field": "p", "interval": -5.0 } } } }),
        json!({ "aggs": { "r": { "range": { "field": "p" } } } }),
        json!({ "aggs": { "f": { "filters": {} } } }),
        json!({ "aggs": { "c": { "composite": {} } } }),
        json!({ "aggs": { "c": { "composite": { "sources": [{ "d": { "date_histogram": { "field": "ts", "fixed_interval": "bad" } } }] } } } }),
        json!({ "aggs": { "c": { "composite": { "sources": [{ "d": { "date_histogram": { "field": "ts", "fixed_interval": "0s" } } }] } } } }),
        json!({ "aggs": { "w": { "weighted_avg": {} } } }),
        json!({ "aggs": { "w": { "weighted_avg": { "value": { "field": "a" } } } } }),
        json!({ "aggs": { "ip": { "ip_range": { "field": "ip" } } } }),
        json!({ "aggs": { "gd": { "geo_distance": { "field": "loc" } } } }),
        json!({ "aggs": { "gd": { "geo_distance": { "field": "loc", "origin": { "lat": 0.0, "lon": 0.0 } } } } }),
        json!({ "aggs": { "sm": { "scripted_metric": {} } } }),
        json!({ "aggs": { "bs": { "bucket_script": {} } } }),
        json!({ "aggs": { "bs": { "bucket_script": { "buckets_path": {} } } } }),
        json!({ "aggs": { "sel": { "bucket_selector": {} } } }),
        json!({ "aggs": { "sel": { "bucket_selector": { "buckets_path": {} } } } }),
    ] {
        assert!(
            SearchRequest::from_es_json(&bad).is_err(),
            "expected error for invalid agg DSL: {bad}"
        );
    }
}
