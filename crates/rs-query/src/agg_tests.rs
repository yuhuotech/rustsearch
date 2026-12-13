use super::*;
use crate::dsl::{SearchRequest, parse_query};
use crate::executor::execute_search;
use rs_common::NodeConfig;
use rs_schema::IndexMapping;
use rs_storage::{BulkAction, IndexSettings, ShardWriteRequest, StorageEngine, WriteOpType};
use tempfile::tempdir;

fn build_rich_agg_engine() -> (tempfile::TempDir, StorageEngine) {
    let dir = tempdir().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.data_dir = dir.path().to_path_buf();
    let engine = StorageEngine::open(cfg).unwrap();

    let mut settings = IndexSettings::default();
    settings.number_of_shards = 1;
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "cat": { "type": "keyword" },
            "tags": { "type": "keyword" },
            "opt_kw": { "type": "keyword" },
            "age": { "type": "long" },
            "price": { "type": "double" },
            "qty": { "type": "double" },
            "active": { "type": "boolean" },
            "ts": { "type": "date" },
            "ip": { "type": "ip" },
            "loc": { "type": "geo_point" },
            "secret": { "type": "double" },
            "items": { "type": "nested" },
            "price_alias": { "type": "alias", "path": "price" }
        }
    }))
    .unwrap();
    engine
        .create_index("agg_idx", Some(settings), Some(mapping), None)
        .unwrap();

    // Segment 1 (flushed via refresh=true)
    let seg1_docs = vec![
        (
            "d1",
            json!({
                "cat": "books",
                "tags": ["rust", "db", "rust", "common"],
                "opt_kw": "present",
                "age": 10,
                "price": 20.0,
                "qty": 2.0,
                "active": true,
                "ts": 1_700_000_000_000i64,
                "ip": "10.0.0.1",
                "loc": { "lat": 31.23, "lon": 121.47 },
                "secret": 999.0,
                "items": [{"sku": "a", "cost": 5}, {"sku": "b", "cost": 15}]
            }),
        ),
        (
            "d2",
            json!({
                "cat": "books",
                "tags": ["rust", "search", "common"],
                "age": 20,
                "price": 40.0,
                "qty": 3.0,
                "active": true,
                "ts": 1_700_003_600_000i64, // +1h
                "ip": "10.0.0.5",
                "loc": { "lat": 31.30, "lon": 121.50 },
                "secret": 888.0,
                "items": []
            }),
        ),
        (
            "d3",
            json!({
                "cat": "games",
                "tags": ["action", "indie", "common"],
                "opt_kw": "present",
                "age": 30,
                "price": 60.0,
                "qty": 1.0,
                "active": false,
                "ts": 1_700_010_800_000i64, // +3h (leaves gap at +2h!)
                "ip": "192.168.1.10",
                "loc": { "lat": 39.90, "lon": 116.40 },
                "secret": 777.0
            }),
        ),
    ];
    let acts1: Vec<BulkAction> = seg1_docs
        .into_iter()
        .map(|(id, doc)| BulkAction {
            index: "agg_idx".into(),
            id: id.into(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: id.into(),
                source: serde_json::to_vec(&doc).unwrap(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        })
        .collect();
    engine.bulk(acts1, true).unwrap();

    // Segment 2 (separate segment to exercise cross-segment merge_from on every agg!)
    let seg2_docs = vec![
        (
            "d4",
            json!({
                "cat": "books",
                "tags": ["rust", "systems", "common"],
                "age": 10,
                "price": 80.0,
                "qty": 4.0,
                "active": true,
                "ts": 1_700_000_060_000i64, // +1m
                "ip": "10.0.0.9",
                "loc": { "lat": 31.25, "lon": 121.48 },
                "secret": 666.0,
                "items": [{"sku": "c", "cost": 80}]
            }),
        ),
        (
            "d5",
            json!({
                "cat": "music",
                "tags": ["jazz", "common"],
                "price": 100.0,
                "qty": 5.0,
                "active": false,
                "ts": 1_700_014_400_000i64, // +4h
                "ip": "172.16.0.1",
                "loc": { "lat": 22.54, "lon": 114.05 },
                "secret": 555.0
            }),
        ),
        // Doc with missing cat/age/price/ip/loc to test missing buckets & null handling
        (
            "d6",
            json!({
                "tags": ["misc", "common"],
                "ip": "not-an-ip",
                "active": true,
                "ts": 1_700_014_400_000i64
            }),
        ),
        // Doc to be deleted to test deleted bitmap handling in Global & SignificantTerms
        (
            "d_del",
            json!({
                "cat": "deleted_cat",
                "tags": ["ghost"],
                "price": 9999.0,
                "ts": 1_700_000_000_000i64
            }),
        ),
    ];
    let acts2: Vec<BulkAction> = seg2_docs
        .into_iter()
        .map(|(id, doc)| BulkAction {
            index: "agg_idx".into(),
            id: id.into(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: id.into(),
                source: serde_json::to_vec(&doc).unwrap(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        })
        .collect();
    engine.bulk(acts2, true).unwrap();

    // Delete d_del
    engine
        .bulk(
            vec![BulkAction {
                index: "agg_idx".into(),
                id: "d_del".into(),
                routing: None,
                request: ShardWriteRequest::Delete {
                    id: "d_del".into(),
                    if_seq_no: None,
                    if_primary_term: None,
                },
            }],
            true,
        )
        .unwrap();

    (dir, engine)
}

#[test]
fn test_empty_agg_states_and_json_outputs() {
    // Build every AggSpec variant via DSL and verify empty_from_spec + to_es_json
    let req = SearchRequest::from_es_json(
        &serde_json::from_str::<Value>(
            r#"{
        "aggs": {
            "t": { "terms": { "field": "cat" } },
            "mt": { "multi_terms": { "terms": [{ "field": "cat" }, { "field": "age" }] } },
            "dh": { "date_histogram": { "field": "ts", "fixed_interval": "1h" } },
            "adh": { "auto_date_histogram": { "field": "ts", "buckets": 5 } },
            "h": { "histogram": { "field": "price", "interval": 10.0 } },
            "r": { "range": { "field": "price", "ranges": [{ "to": 50 }, { "from": 50 }] } },
            "dr": { "date_range": { "field": "ts", "ranges": [{ "from": 1700000000000, "to": 1700010000000 }] } },
            "f": { "filter": { "term": { "cat": "books" } } },
            "fs": { "filters": { "filters": { "b": { "term": { "cat": "books" } } } } },
            "m": { "missing": { "field": "opt_kw" } },
            "c": { "composite": { "sources": [{ "k": { "terms": { "field": "cat" } } }] } },
            "avg": { "avg": { "field": "price" } },
            "sum": { "sum": { "field": "price" } },
            "min": { "min": { "field": "price" } },
            "max": { "max": { "field": "price" } },
            "vc": { "value_count": { "field": "price" } },
            "st": { "stats": { "field": "price" } },
            "est": { "extended_stats": { "field": "price" } },
            "wavg": { "weighted_avg": { "value": { "field": "price" }, "weight": { "field": "qty" } } },
            "card": { "cardinality": { "field": "cat" } },
            "pct": { "percentiles": { "field": "price", "percents": [50.0] } },
            "pr": { "percentile_ranks": { "field": "price", "values": [50.0] } },
            "ipr": { "ip_range": { "field": "ip", "ranges": [{ "from": "10.0.0.0", "to": "10.0.0.255" }] } },
            "gd": { "geo_distance": { "field": "loc", "origin": { "lat": 0.0, "lon": 0.0 }, "ranges": [{ "to": 100.0 }] } },
            "gh": { "geohash_grid": { "field": "loc", "precision": 4 } },
            "gl": { "global": {} },
            "ns": { "nested": { "path": "items" } },
            "rn": { "reverse_nested": {} },
            "sterm": { "significant_terms": { "field": "tags" } },
            "smp": { "sampler": { "shard_size": 10 } },
            "gb": { "geo_bounds": { "field": "loc" } },
            "gc": { "geo_centroid": { "field": "loc" } },
            "mad": { "median_absolute_deviation": { "field": "price" } },
            "ss": { "string_stats": { "field": "cat" } },
            "tm": { "top_metrics": { "metrics": [{ "field": "price" }] } },
            "sm": { "scripted_metric": { "map_script": "doc['price'].value" } },
            "th": { "top_hits": { "size": 2 } },
            "sb": { "sum_bucket": { "buckets_path": "t>sum" } },
            "ab": { "avg_bucket": { "buckets_path": "t>sum" } },
            "minb": { "min_bucket": { "buckets_path": "t>sum" } },
            "maxb": { "max_bucket": { "buckets_path": "t>sum" } },
            "stb": { "stats_bucket": { "buckets_path": "t>sum" } },
            "estb": { "extended_stats_bucket": { "buckets_path": "t>sum" } },
            "pctb": { "percentiles_bucket": { "buckets_path": "t>sum", "percents": [50.0] } },
            "bad_no_arrow": { "sum_bucket": { "buckets_path": "invalid_path" } },
            "bad_missing_parent": { "sum_bucket": { "buckets_path": "nope>sum" } },
            "bad_non_bucket_parent": { "sum_bucket": { "buckets_path": "avg>value" } },
            "parent_only_pipe": { "cumulative_sum": { "buckets_path": "x" } }
        }
    }"#,
        )
        .unwrap(),
    )
    .unwrap();

    let empty_states = empty_agg_map(&req.aggs);
    // Pipeline to_es_json directly returns {}
    assert_eq!(empty_states["sb"].to_es_json(), json!({}));

    let out = finalize_aggs_with_pipelines(&empty_states);
    assert_eq!(out["adh"]["interval"], "1m");
    assert_eq!(out["avg"]["value"], Value::Null);
    assert_eq!(out["min"]["value"], Value::Null);
    assert_eq!(out["max"]["value"], Value::Null);
    assert_eq!(out["st"]["count"], 0);
    assert_eq!(out["est"]["variance"], Value::Null);
    assert_eq!(out["wavg"]["value"], Value::Null);
    assert_eq!(out["pct"]["values"]["50.0"], Value::Null);
    assert_eq!(out["pr"]["values"]["50.0"], Value::Null);
    assert_eq!(out["gb"], json!({}));
    assert_eq!(out["gc"], json!({ "count": 0 }));
    assert_eq!(out["mad"]["value"], Value::Null);
    assert_eq!(out["ss"]["count"], 0);
    assert_eq!(out["ss"]["entropy"], 0.0);
    assert_eq!(out["sb"]["value"], Value::Null);
    assert_eq!(out["stb"]["count"], 0);
    assert_eq!(out["estb"]["count"], 0);
    assert_eq!(out["pctb"]["values"]["50.0"], Value::Null);
    assert_eq!(out["bad_no_arrow"]["value"], Value::Null);
    assert_eq!(out["bad_missing_parent"]["value"], Value::Null);
    assert_eq!(out["bad_non_bucket_parent"]["value"], Value::Null);

    // median_sorted empty & odd/even coverage
    assert_eq!(median_sorted(&[]), 0.0);
    assert_eq!(median_sorted(&[10.0, 20.0, 30.0]), 20.0);
    assert_eq!(median_sorted(&[10.0, 20.0, 30.0, 40.0]), 25.0);
}

#[test]
fn test_all_bucket_metric_and_pipeline_aggs_across_multi_segments() {
    let (_dir, engine) = build_rich_agg_engine();
    let indices = engine.resolve_indices("agg_idx").unwrap();

    // 1. Massive end-to-end aggregation query over 2 segments (forces cross-segment merge_from on EVERY agg!)
    let req = SearchRequest::from_es_json(
        &serde_json::from_str::<Value>(
            r#"{
        "size": 0,
        "aggs": {
            "terms_kw_fast": { "terms": { "field": "tags", "include": ".*", "exclude": "misc" } },
            "terms_kw_sub_missing": {
                "terms": {
                    "field": "cat",
                    "order": { "avg_p": "desc" },
                    "include": ".*",
                    "exclude": "music",
                    "missing": "__NONE__"
                },
                "aggs": {
                    "avg_p": { "avg": { "field": "price" } },
                    "sum_p": { "sum": { "field": "price" } },
                    "bs_calc": {
                        "bucket_script": {
                            "buckets_path": { "a": "avg_p", "s": "sum_p" },
                            "script": "params.s - params.a"
                        }
                    },
                    "bs_missing_var": {
                        "bucket_script": {
                            "buckets_path": { "x": "nonexistent_metric" },
                            "script": "params.x + 1"
                        }
                    },
                    "bs_sort": {
                        "bucket_sort": {
                            "sort": [{ "avg_p": "desc" }, { "_count": "asc" }],
                            "from": 0,
                            "size": 10
                        }
                    }
                }
            },
            "terms_count_order": { "terms": { "field": "cat", "order": { "_count": "asc" } } },
            "terms_key_order": { "terms": { "field": "cat", "order": { "_key": "desc" } } },
            "terms_i64": {
                "terms": { "field": "age", "exclude": "30", "missing": "-1" },
                "aggs": { "min_p": { "min": { "field": "price" } } }
            },
            "terms_bool": { "terms": { "field": "active" } },
            "terms_missing_col": { "terms": { "field": "does_not_exist", "missing": "FALLBACK" } },
            "multi_t": {
                "multi_terms": {
                    "terms": [{ "field": "cat" }, { "field": "age" }, { "field": "price" }, { "field": "active" }],
                    "size": 10
                },
                "aggs": {
                    "s": { "sum": { "field": "price" } }
                }
            },
            "dh_fast_fill": { "date_histogram": { "field": "ts", "fixed_interval": "1h", "min_doc_count": 0 } },
            "dh_sub_pipes": {
                "date_histogram": { "field": "ts", "fixed_interval": "1h", "min_doc_count": 1 },
                "aggs": {
                    "sum_p": { "sum": { "field": "price" } },
                    "csum": { "cumulative_sum": { "buckets_path": "sum_p" } },
                    "deriv": { "derivative": { "buckets_path": "sum_p" } },
                    "sdiff": { "serial_diff": { "buckets_path": "sum_p", "lag": 1 } },
                    "mfn": { "moving_fn": { "buckets_path": "sum_p", "window": 2 } }
                }
            },
            "auto_dh": {
                "auto_date_histogram": { "field": "ts", "buckets": 3 },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            },
            "hist_p": {
                "histogram": { "field": "price", "interval": 30.0, "min_doc_count": 1 },
                "aggs": {
                    "cnt": { "value_count": { "field": "price" } },
                    "cs": { "cumulative_sum": { "buckets_path": "cnt" } }
                }
            },
            "hist_high_min": {
                "histogram": { "field": "price", "interval": 30.0, "min_doc_count": 100 }
            },
            "range_p": {
                "range": {
                    "field": "price",
                    "ranges": [
                        { "key": "cheap", "to": 50.0 },
                        { "from": 50.0, "to": 90.0 },
                        { "from": 500.0 }
                    ]
                },
                "aggs": { "max_p": { "max": { "field": "price" } } }
            },
            "drange_ts": {
                "date_range": {
                    "field": "ts",
                    "ranges": [
                        { "from": 1700000000000, "to": 1700005000000 },
                        { "from": 1700005000000 }
                    ]
                },
                "aggs": { "avg_age": { "avg": { "field": "age" } } }
            },
            "flt_books": {
                "filter": { "term": { "cat": "books" } },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            },
            "flt_empty": {
                "filter": { "term": { "cat": "nonexistent" } },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            },
            "flts": {
                "filters": {
                    "filters": {
                        "books": { "term": { "cat": "books" } },
                        "empty": { "term": { "cat": "none" } }
                    }
                },
                "aggs": { "sum_p": { "sum": { "field": "price" } } }
            },
            "miss_opt": {
                "missing": { "field": "opt_kw" },
                "aggs": { "c": { "value_count": { "field": "cat" } } }
            },
            "miss_none": {
                "missing": { "field": "ts" },
                "aggs": { "c": { "value_count": { "field": "cat" } } }
            },
            "ip_r": {
                "ip_range": {
                    "field": "ip",
                    "ranges": [
                        { "mask": "10.0.0.0/24" },
                        { "from": "192.168.0.0", "to": "192.168.255.255" },
                        { "from": "1.0.0.0", "to": "1.0.0.10" }
                    ]
                },
                "aggs": { "s": { "sum": { "field": "price" } } }
            },
            "geo_d_km": {
                "geo_distance": {
                    "field": "loc",
                    "origin": { "lat": 31.23, "lon": 121.47 },
                    "unit": "km",
                    "ranges": [{ "to": 50.0 }, { "from": 50.0, "to": 100.0 }, { "from": 100.0 }]
                },
                "aggs": { "c": { "value_count": { "field": "price" } } }
            },
            "geo_d_mi": {
                "geo_distance": {
                    "field": "loc",
                    "origin": { "lat": 31.23, "lon": 121.47 },
                    "unit": "mi",
                    "ranges": [{ "to": 50.0 }]
                }
            },
            "geo_d_m": {
                "geo_distance": {
                    "field": "loc",
                    "origin": { "lat": 31.23, "lon": 121.47 },
                    "unit": "m",
                    "ranges": [{ "to": 50000.0 }]
                }
            },
            "gh": {
                "geohash_grid": { "field": "loc", "precision": 3, "size": 5 },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            },
            "gl": {
                "global": {},
                "aggs": { "st": { "stats": { "field": "price" } } }
            },
            "ns": {
                "nested": { "path": "items" },
                "aggs": {
                    "rn": { "reverse_nested": {}, "aggs": { "avg_p": { "avg": { "field": "price" } } } }
                }
            },
            "ns_empty": {
                "nested": { "path": "no_such_nested" },
                "aggs": { "c": { "value_count": { "field": "price" } } }
            },
            "smp": {
                "sampler": { "shard_size": 2 },
                "aggs": { "sum_p": { "sum": { "field": "price" } } }
            },
            "min_age": { "min": { "field": "age" } },
            "max_age": { "max": { "field": "age" } },
            "stats_age": { "stats": { "field": "age" } },
            "estats_price": { "extended_stats": { "field": "price" } },
            "vc_kw": { "value_count": { "field": "tags" } },
            "vc_f64": { "value_count": { "field": "price" } },
            "wavg": { "weighted_avg": { "value": { "field": "price" }, "weight": { "field": "qty" } } },
            "card_kw": { "cardinality": { "field": "tags" } },
            "card_i64": { "cardinality": { "field": "age" } },
            "card_f64": { "cardinality": { "field": "price" } },
            "pct_p": { "percentiles": { "field": "price", "percents": [50.0, 90.0] } },
            "prank_p": { "percentile_ranks": { "field": "price", "values": [20.0, 60.0, 100.0] } },
            "gb": { "geo_bounds": { "field": "loc" } },
            "gc": { "geo_centroid": { "field": "loc" } },
            "mad": { "median_absolute_deviation": { "field": "price" } },
            "ss": { "string_stats": { "field": "cat" } },
            "tm_desc": {
                "top_metrics": {
                    "size": 2,
                    "sort": [{ "price": "desc" }],
                    "metrics": [{ "field": "price" }, { "field": "cat" }, { "field": "nonexistent" }]
                }
            },
            "tm_asc": {
                "top_metrics": {
                    "size": 2,
                    "sort": [{ "price": "asc" }],
                    "metrics": [{ "field": "age" }]
                }
            },
            "tm_doc": {
                "top_metrics": { "size": 1, "metrics": [{ "field": "cat" }] }
            },
            "th_asc": {
                "top_hits": { "size": 2, "sort": [{ "price": "asc" }] }
            },
            "th_desc": {
                "top_hits": { "size": 2, "sort": [{ "price": "desc" }] }
            },
            "th_nosort": {
                "top_hits": { "size": 2 }
            },
            "sm_multi": {
                "scripted_metric": { "map_script": "doc['price'].value" }
            },
            "sib_sum": { "sum_bucket": { "buckets_path": "terms_kw_sub_missing>sum_p" } },
            "sib_avg": { "avg_bucket": { "buckets_path": "terms_kw_sub_missing>avg_p" } },
            "sib_min": { "min_bucket": { "buckets_path": "terms_kw_sub_missing>avg_p" } },
            "sib_max": { "max_bucket": { "buckets_path": "terms_kw_sub_missing>avg_p" } },
            "sib_stats": { "stats_bucket": { "buckets_path": "terms_kw_sub_missing>_count" } },
            "sib_estats": { "extended_stats_bucket": { "buckets_path": "terms_kw_sub_missing>sum_p" } },
            "sib_pct": { "percentiles_bucket": { "buckets_path": "terms_kw_sub_missing>sum_p", "percents": [50.0, 95.0] } }
        }
    }"#,
        )
        .unwrap(),
    )
    .unwrap();

    let resp = execute_search(&indices, &req).unwrap();
    let aggs = resp.aggs;
    assert_eq!(resp.total_hits, 6); // d_del deleted!

    // Verify key results
    assert!(
        !aggs["terms_kw_fast"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["key"] == "misc")
    );
    let sub_buckets = aggs["terms_kw_sub_missing"]["buckets"].as_array().unwrap();
    assert!(sub_buckets.iter().any(|b| b["key"] == "__NONE__"));
    assert!(!sub_buckets.iter().any(|b| b["key"] == "music"));

    // DateHistogram gap fill (0h, 1h, 2h[0], 3h, 4h -> 5 buckets)
    assert_eq!(aggs["dh_fast_fill"]["buckets"].as_array().unwrap().len(), 5);
    // DateHistogram with min_doc_count=1 skips empty 2h bucket -> 4 buckets, with pipeline metrics
    let dh_pipes = aggs["dh_sub_pipes"]["buckets"].as_array().unwrap();
    assert_eq!(dh_pipes.len(), 4);
    assert!(dh_pipes[0].get("csum").is_some());
    assert!(dh_pipes[1].get("deriv").is_some());
    assert!(dh_pipes[1].get("sdiff").is_some());
    assert!(dh_pipes[2].get("mfn").is_some());

    // AutoDateHistogram
    assert!(!aggs["auto_dh"]["buckets"].as_array().unwrap().is_empty());
    assert!(aggs["auto_dh"]["interval"].as_str().is_some());

    // Histogram high min_doc_count filters everything out
    assert!(aggs["hist_high_min"]["buckets"].as_array().unwrap().is_empty());

    // Terms i64 & bool & missing_col
    assert!(aggs["terms_i64"]["buckets"].as_array().unwrap().iter().any(|b| b["key"] == "-1"));
    assert_eq!(aggs["terms_bool"]["buckets"].as_array().unwrap().len(), 2);
    assert_eq!(aggs["terms_missing_col"]["buckets"][0]["key"], "FALLBACK");

    // MultiTerms
    assert!(!aggs["multi_t"]["buckets"].as_array().unwrap().is_empty());

    // WeightedAvg = (20*2 + 40*3 + 60*1 + 80*4 + 100*5) / (2+3+1+4+5) = 1040 / 15
    let wavg = aggs["wavg"]["value"].as_f64().unwrap();
    assert!((wavg - 1040.0 / 15.0).abs() < 1e-6);

    // Cardinality on kw/i64/f64
    assert!(aggs["card_kw"]["value"].as_u64().unwrap() >= 6);
    assert_eq!(aggs["card_i64"]["value"].as_u64().unwrap(), 3);
    assert_eq!(aggs["card_f64"]["value"].as_u64().unwrap(), 5);

    // PercentileRanks
    assert!(aggs["prank_p"]["values"]["60.0"].as_f64().unwrap() >= 50.0);

    // ValueCount on keyword column (tags)
    assert!(aggs["vc_kw"]["value"].as_u64().unwrap() >= 10);

    // ExtendedStats on price
    assert_eq!(aggs["estats_price"]["count"], 5);
    assert!(aggs["estats_price"]["std_deviation_bounds"]["upper"].as_f64().is_some());

    // IpRange
    assert_eq!(aggs["ip_r"]["buckets"][0]["doc_count"], 3); // 10.0.0.1, .5, .9
    assert_eq!(aggs["ip_r"]["buckets"][1]["doc_count"], 1); // 192.168.1.10
    assert_eq!(aggs["ip_r"]["buckets"][2]["doc_count"], 0);

    // Nested & ReverseNested (d1 has 2 items, d4 has 1 item -> 3)
    assert_eq!(aggs["ns"]["doc_count"], 3);
    assert_eq!(aggs["ns_empty"]["doc_count"], 0);

    // TopMetrics & TopHits & ScriptedMetric
    assert_eq!(aggs["tm_desc"]["top"].as_array().unwrap().len(), 2);
    assert_eq!(aggs["tm_desc"]["top"][0]["metrics"]["nonexistent"], Value::Null);
    assert_eq!(aggs["th_asc"]["hits"]["hits"].as_array().unwrap().len(), 2);
    assert!(aggs["sm_multi"]["value"].is_array());

    // Sibling pipelines
    assert!(aggs["sib_sum"]["value"].as_f64().unwrap() > 0.0);
    assert!(aggs["sib_avg"]["value"].as_f64().unwrap() > 0.0);
    assert!(aggs["sib_min"]["value"].as_f64().unwrap() > 0.0);
    assert!(aggs["sib_max"]["value"].as_f64().unwrap() > 0.0);
    assert!(aggs["sib_stats"]["count"].as_u64().unwrap() >= 2);
    assert!(aggs["sib_estats"]["variance"].as_f64().is_some());
    assert!(aggs["sib_pct"]["values"]["50.0"].as_f64().is_some());
}

#[test]
fn test_composite_pagination_significant_terms_bucket_sort_and_scripted_single() {
    let (_dir, engine) = build_rich_agg_engine();
    let indices = engine.resolve_indices("agg_idx").unwrap();

    // Composite pagination (page 1 -> page 2 via after_key)
    let page1_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "aggs": {
            "comp": {
                "composite": {
                    "size": 2,
                    "sources": [
                        { "c": { "terms": { "field": "cat" } } },
                        { "d": { "date_histogram": { "field": "ts", "fixed_interval": "1h" } } }
                    ]
                },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            }
        }
    }))
    .unwrap();
    let r1 = execute_search(&indices, &page1_req).unwrap();
    let comp1 = &r1.aggs["comp"];
    assert_eq!(comp1["buckets"].as_array().unwrap().len(), 2);
    let after_key = comp1["after_key"].clone();
    assert!(after_key.is_object());

    let page2_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "aggs": {
            "comp": {
                "composite": {
                    "size": 2,
                    "after": after_key,
                    "sources": [
                        { "c": { "terms": { "field": "cat" } } },
                        { "d": { "date_histogram": { "field": "ts", "fixed_interval": "1h" } } }
                    ]
                }
            }
        }
    }))
    .unwrap();
    let r2 = execute_search(&indices, &page2_req).unwrap();
    let comp2 = &r2.aggs["comp"];
    assert!(!comp2["buckets"].as_array().unwrap().is_empty());

    // SignificantTerms on foreground subset (cat=books where tag=rust is strongly enriched)
    // + ScriptedMetric returning single value -> scalar unwrap branch
    let sig_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "query": { "term": { "cat": "books" } },
        "aggs": {
            "sig_tags": {
                "significant_terms": { "field": "tags", "size": 5 },
                "aggs": { "avg_p": { "avg": { "field": "price" } } }
            }
        }
    }))
    .unwrap();
    let sig_resp = execute_search(&indices, &sig_req).unwrap();
    let sig_agg = &sig_resp.aggs["sig_tags"];
    assert_eq!(sig_agg["doc_count"], 3);
    assert_eq!(sig_agg["bg_count"], 6);
    assert!(sig_agg["buckets"].as_array().unwrap().iter().any(|b| b["key"] == "rust"));

    // ScriptedMetric with exactly 1 matching doc -> scalar value branch
    let single_sm_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "query": { "term": { "cat": "music" } },
        "aggs": {
            "sm1": { "scripted_metric": { "map_script": "doc['price'].value" } }
        }
    }))
    .unwrap();
    let sm1_resp = execute_search(&indices, &single_sm_req).unwrap();
    assert_eq!(sm1_resp.aggs["sm1"]["value"], json!(100.0));

    // BucketSort with `from` >= bucket_len (clears buckets) & `from` inside range (drains prefix)
    let bs_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "aggs": {
            "t_drain": {
                "terms": { "field": "cat" },
                "aggs": {
                    "s": { "sum": { "field": "price" } },
                    "bs": { "bucket_sort": { "sort": [{ "s": "asc" }], "from": 1, "size": 1 } }
                }
            },
            "t_clear": {
                "terms": { "field": "cat" },
                "aggs": {
                    "bs": { "bucket_sort": { "from": 50 } }
                }
            }
        }
    }))
    .unwrap();
    let bs_resp = execute_search(&indices, &bs_req).unwrap();
    let bs_aggs = bs_resp.aggs;
    assert_eq!(bs_aggs["t_drain"]["buckets"].as_array().unwrap().len(), 1);
    assert!(bs_aggs["t_clear"]["buckets"].as_array().unwrap().is_empty());
}

#[test]
fn test_agg_security_fls_dls_empty_matched_and_direct_merges() {
    let (_dir, engine) = build_rich_agg_engine();
    let indices = engine.resolve_indices("agg_idx").unwrap();
    let idx = &indices[0];
    let mapping = idx.mapping.read().clone();
    let segs = idx.shards[0].segments_snapshot();
    assert!(segs.len() >= 2, "expected at least 2 segments");

    // 1. Query matching 0 docs WITH a global agg + non-global agg (hits L1803-1805!)
    let zero_with_global = SearchRequest::from_es_json(&json!({
        "size": 0,
        "query": { "term": { "cat": "no_such_cat" } },
        "aggs": {
            "gl": { "global": {}, "aggs": { "c": { "value_count": { "field": "price" } } } },
            "local_sum": { "sum": { "field": "price" } }
        }
    }))
    .unwrap();
    let r_zg = execute_search(&indices, &zero_with_global).unwrap();
    let aggs_zg = r_zg.aggs;
    assert_eq!(aggs_zg["gl"]["doc_count"], 6);
    assert_eq!(aggs_zg["local_sum"]["value"], 0.0);

    // 2. Query matching 0 docs WITHOUT global agg (hits L1799-1801!)
    let zero_no_global = SearchRequest::from_es_json(&json!({
        "size": 0,
        "query": { "term": { "cat": "no_such_cat" } },
        "aggs": {
            "local_avg": { "avg": { "field": "price" } }
        }
    }))
    .unwrap();
    let r_zng = execute_search(&indices, &zero_no_global).unwrap();
    assert_eq!(r_zng.aggs["local_avg"]["value"], Value::Null);

    // 3. FLS + DLS enforcement across all AggSpec variants
    let mut fls_req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "aggs": {
            "blocked_avg": { "avg": { "field": "secret" } },
            "blocked_wavg": { "weighted_avg": { "value": { "field": "price" }, "weight": { "field": "secret" } } },
            "blocked_mt": { "multi_terms": { "terms": [{ "field": "cat" }, { "field": "secret" }] } },
            "blocked_comp": { "composite": { "sources": [{ "s": { "terms": { "field": "secret" } } }] } },
            "blocked_tm": { "top_metrics": { "sort": [{ "secret": "desc" }], "metrics": [{ "field": "price" }] } },
            "blocked_nested": { "nested": { "path": "secret" } },
            "blocked_th": { "top_hits": { "size": 2, "sort": [{ "secret": "desc" }] } },
            "allowed_th": { "top_hits": { "size": 2, "sort": [{ "price": "desc" }] } },
            "allowed_sm": { "scripted_metric": { "map_script": "doc['secret'].value" } },
            "allowed_sig": { "significant_terms": { "field": "tags" } },
            "allowed_gl": { "global": {}, "aggs": { "c": { "value_count": { "field": "price" } } } }
        }
    }))
    .unwrap();
    fls_req.dls_filter = Some(parse_query(&json!({ "term": { "cat": "books" } })).unwrap());
    fls_req.fls_includes = vec!["cat".into(), "price".into(), "tags".into()];
    fls_req.fls_excludes = vec!["secret".into()];

    let r_sec = execute_search(&indices, &fls_req).unwrap();
    let sec_aggs = r_sec.aggs;
    assert_eq!(sec_aggs["blocked_avg"]["value"], Value::Null);
    assert_eq!(sec_aggs["blocked_wavg"]["value"], Value::Null);
    assert!(sec_aggs["blocked_mt"]["buckets"].as_array().unwrap().is_empty());
    assert!(sec_aggs["blocked_comp"]["buckets"].as_array().unwrap().is_empty());
    assert!(sec_aggs["blocked_tm"]["top"].as_array().unwrap().is_empty());
    assert_eq!(sec_aggs["blocked_nested"]["doc_count"], 0);
    assert_eq!(sec_aggs["blocked_th"]["hits"]["total"]["value"], 0);
    // Allowed top_hits must NOT leak `secret` in _source
    for h in sec_aggs["allowed_th"]["hits"]["hits"].as_array().unwrap() {
        assert!(h["_source"].get("secret").is_none());
    }
    // Global under DLS only sees books (3 docs)
    assert_eq!(sec_aggs["allowed_gl"]["doc_count"], 3);
    // SignificantTerms under DLS uses dls_bm for bg_total (3 docs)
    assert_eq!(sec_aggs["allowed_sig"]["bg_count"], 3);

    // 4. Direct merge_agg_maps with disjoint keys & AggState::merge_from edge branches
    let seg = &segs[0];
    let all_docs: Vec<DocId> = (0..seg.doc_count).collect();
    let sec_none = AggSecurityCtx::default();
    assert!(sec_none.field_allowed("secret", &mapping));

    let spec_a = SearchRequest::from_es_json(&json!({
        "aggs": {
            "a": { "sum": { "field": "price" } },
            "mt": { "multi_terms": { "terms": [{ "field": "cat" }, { "field": "age" }] } },
            "comp": { "composite": { "sources": [{ "k": { "terms": { "field": "cat" } } }] } },
            "adh": { "auto_date_histogram": { "field": "ts", "buckets": 2 } },
            "flts": { "filters": { "filters": { "x": { "term": { "cat": "books" } } } } },
            "sig": { "significant_terms": { "field": "tags" } }
        }
    }))
    .unwrap();
    let mut map1 = execute_segment_aggs(
        "agg_idx",
        &spec_a.aggs,
        seg,
        &all_docs,
        &mapping,
        0,
        &|_, _, _, _| RoaringBitmap::from_iter(0..seg.doc_count),
        &sec_none,
    );
    let mut map2 = map1.clone();
    // Insert extra unique key in map2 to cover `None => target.insert(k, v)`
    map2.insert("extra_only_in_b".into(), AggState::ScriptedMetric { values: vec![json!(1)] });
    merge_agg_maps(&mut map1, map2);
    assert!(map1.contains_key("extra_only_in_b"));

    // Explicit merge_from on GeoBounds/StringStats with cb==0 and cb>0, and mismatched variants
    let mut gb_a = AggState::GeoBounds {
        top: 10.0,
        bottom: 5.0,
        left: 10.0,
        right: 20.0,
        count: 1,
    };
    gb_a.merge_from(AggState::GeoBounds {
        top: 99.0,
        bottom: -99.0,
        left: -99.0,
        right: 99.0,
        count: 0,
    });
    assert_eq!(gb_a.to_es_json()["bounds"]["top_left"]["lat"], 10.0);

    let mut ss_a = AggState::StringStats {
        count: 1,
        min_len: 3,
        max_len: 5,
        sum_len: 4,
        char_counts: BTreeMap::from([('a', 2)]),
        total_chars: 2,
    };
    ss_a.merge_from(AggState::StringStats {
        count: 0,
        min_len: 1,
        max_len: 100,
        sum_len: 100,
        char_counts: BTreeMap::new(),
        total_chars: 0,
    });
    assert_eq!(ss_a.to_es_json()["count"], 1);
    // Mismatched variants no-op
    ss_a.merge_from(gb_a);
    assert_eq!(ss_a.to_es_json()["count"], 1);

    // Composite numeric-string comparison and non-numeric fallback
    let mut comp_buckets = BTreeMap::new();
    comp_buckets.insert(vec!["2".into(), "not_a_ts".into()], (1, BTreeMap::new()));
    comp_buckets.insert(vec!["10".into(), "1000".into()], (2, BTreeMap::new()));
    let comp_state = AggState::Composite {
        sources: vec![
            CompositeSource { name: "n".into(), field: "n".into(), date_interval_ms: None },
            CompositeSource { name: "d".into(), field: "d".into(), date_interval_ms: Some(1000) },
        ],
        size: 10,
        after: Some(BTreeMap::from([("n".into(), json!(1)), ("d".into(), json!("0"))])),
        buckets: comp_buckets,
    };
    let comp_json = comp_state.to_es_json();
    assert_eq!(comp_json["buckets"][0]["key"]["n"], "2");
    assert_eq!(comp_json["buckets"][1]["key"]["n"], "10");
}

#[test]
fn test_apply_typed_keys_covers_all_agg_categories_and_nested_buckets() {
    use crate::dsl::{AggRangeDef, CompositeSource, IpRangeDef, PipelineAggSpec, QueryNode};
    use rs_schema::{GeoPoint, ScriptSpec};

    // 1. Verify prefix mapping for every AggSpec & PipelineAggSpec variant
    let dummy_script = ScriptSpec {
        source: "1".into(),
        id: None,
        lang: None,
        params: serde_json::Map::new(),
    };
    let all_cases: Vec<(AggSpec, Option<&str>)> = vec![
        (AggSpec::Terms { field: "f".into(), size: 5, order: None, include: None, exclude: None, missing: None, sub_aggs: BTreeMap::new() }, Some("sterms")),
        (AggSpec::MultiTerms { fields: vec!["f".into()], size: 5, sub_aggs: BTreeMap::new() }, Some("multi_terms")),
        (AggSpec::DateHistogram { field: "d".into(), interval_ms: 1000, calendar_interval: None, min_doc_count: 0, sub_aggs: BTreeMap::new() }, Some("date_histogram")),
        (AggSpec::AutoDateHistogram { field: "d".into(), target_buckets: 5, sub_aggs: BTreeMap::new() }, Some("auto_date_histogram")),
        (AggSpec::Histogram { field: "n".into(), interval: 10.0, min_doc_count: 0, sub_aggs: BTreeMap::new() }, Some("histogram")),
        (AggSpec::Range { field: "n".into(), ranges: vec![AggRangeDef { key: None, from: None, to: None }], sub_aggs: BTreeMap::new() }, Some("range")),
        (AggSpec::DateRange { field: "d".into(), ranges: vec![], sub_aggs: BTreeMap::new() }, Some("date_range")),
        (AggSpec::IpRange { field: "ip".into(), ranges: vec![IpRangeDef { key: None, mask: Some("10.0.0.0/8".into()), from: None, to: None }], sub_aggs: BTreeMap::new() }, Some("ip_range")),
        (AggSpec::GeoDistance { field: "loc".into(), origin: GeoPoint { lat: 0.0, lon: 0.0 }, unit: "km".into(), ranges: vec![], sub_aggs: BTreeMap::new() }, Some("geo_distance")),
        (AggSpec::GeohashGrid { field: "loc".into(), precision: 5, size: 10, sub_aggs: BTreeMap::new() }, Some("geohash_grid")),
        (AggSpec::Global { sub_aggs: BTreeMap::new() }, Some("global")),
        (AggSpec::Nested { path: "items".into(), sub_aggs: BTreeMap::new() }, Some("nested")),
        (AggSpec::ReverseNested { sub_aggs: BTreeMap::new() }, Some("reverse_nested")),
        (AggSpec::SignificantTerms { field: "f".into(), size: 5, sub_aggs: BTreeMap::new() }, Some("sigsterms")),
        (AggSpec::Sampler { shard_size: 10, sub_aggs: BTreeMap::new() }, Some("sampler")),
        (AggSpec::Filter { filter: Box::new(QueryNode::MatchAll { boost: 1.0 }), sub_aggs: BTreeMap::new() }, Some("filter")),
        (AggSpec::Filters { filters: BTreeMap::new(), sub_aggs: BTreeMap::new() }, Some("filters")),
        (AggSpec::Missing { field: "f".into(), sub_aggs: BTreeMap::new() }, Some("missing")),
        (AggSpec::Composite { sources: vec![CompositeSource { name: "a".into(), field: "a".into(), date_interval_ms: None }], size: 5, after: None, sub_aggs: BTreeMap::new() }, Some("composite")),
        (AggSpec::Avg { field: "n".into() }, Some("avg")),
        (AggSpec::Sum { field: "n".into() }, Some("sum")),
        (AggSpec::Min { field: "n".into() }, Some("min")),
        (AggSpec::Max { field: "n".into() }, Some("max")),
        (AggSpec::ValueCount { field: "n".into() }, Some("value_count")),
        (AggSpec::Stats { field: "n".into() }, Some("stats")),
        (AggSpec::ExtendedStats { field: "n".into() }, Some("extended_stats")),
        (AggSpec::Cardinality { field: "f".into() }, Some("cardinality")),
        (AggSpec::Percentiles { field: "n".into(), percents: vec![50.0] }, Some("tdigest_percentiles")),
        (AggSpec::PercentileRanks { field: "n".into(), values: vec![10.0] }, Some("tdigest_percentile_ranks")),
        (AggSpec::WeightedAvg { value_field: "v".into(), weight_field: "w".into() }, Some("weighted_avg")),
        (AggSpec::MedianAbsoluteDeviation { field: "n".into() }, Some("median_absolute_deviation")),
        (AggSpec::StringStats { field: "f".into() }, Some("string_stats")),
        (AggSpec::GeoBounds { field: "loc".into() }, Some("geo_bounds")),
        (AggSpec::GeoCentroid { field: "loc".into() }, Some("geo_centroid")),
        (AggSpec::TopHits { size: 1, sort: vec![] }, Some("top_hits")),
        (AggSpec::TopMetrics { size: 1, sort: vec![], metrics: vec!["n".into()] }, Some("top_metrics")),
        (AggSpec::ScriptedMetric { init_script: None, map_script: dummy_script.clone(), combine_script: None, reduce_script: None }, Some("scripted_metric")),
        (AggSpec::Pipeline(PipelineAggSpec::SumBucket { buckets_path: "a>b".into() }), Some("simple_value")),
        (AggSpec::Pipeline(PipelineAggSpec::AvgBucket { buckets_path: "a>b".into() }), Some("simple_value")),
        (AggSpec::Pipeline(PipelineAggSpec::MinBucket { buckets_path: "a>b".into() }), Some("bucket_metric_value")),
        (AggSpec::Pipeline(PipelineAggSpec::MaxBucket { buckets_path: "a>b".into() }), Some("bucket_metric_value")),
        (AggSpec::Pipeline(PipelineAggSpec::StatsBucket { buckets_path: "a>b".into() }), Some("stats_bucket")),
        (AggSpec::Pipeline(PipelineAggSpec::ExtendedStatsBucket { buckets_path: "a>b".into() }), Some("extended_stats_bucket")),
        (AggSpec::Pipeline(PipelineAggSpec::PercentilesBucket { buckets_path: "a>b".into(), percents: vec![50.0] }), Some("percentiles_bucket")),
        (AggSpec::Pipeline(PipelineAggSpec::Derivative { buckets_path: "a>b".into() }), Some("derivative")),
        (AggSpec::Pipeline(PipelineAggSpec::BucketSort { sort: vec![], from: 0, size: None }), None),
    ];
    for (spec, expected) in &all_cases {
        assert_eq!(agg_spec_typed_key_prefix(spec), *expected);
    }

    // 2. Verify recursive rewriting on multi-bucket array, filters map, single-bucket, unknown key, and None prefix
    let mut sub = BTreeMap::new();
    sub.insert("avg_p".into(), AggSpec::Avg { field: "price".into() });
    sub.insert("bsort".into(), AggSpec::Pipeline(PipelineAggSpec::BucketSort { sort: vec![], from: 0, size: None }));

    let mut specs = BTreeMap::new();
    specs.insert("by_cat".into(), AggSpec::Terms { field: "cat".into(), size: 5, order: None, include: None, exclude: None, missing: None, sub_aggs: sub.clone() });
    specs.insert("f_map".into(), AggSpec::Filters { filters: BTreeMap::new(), sub_aggs: sub.clone() });
    specs.insert("only_one".into(), AggSpec::Filter { filter: Box::new(QueryNode::MatchAll { boost: 1.0 }), sub_aggs: sub });
    specs.insert("bsort_top".into(), AggSpec::Pipeline(PipelineAggSpec::BucketSort { sort: vec![], from: 0, size: None }));

    let mut aggs = BTreeMap::new();
    aggs.insert("by_cat".into(), json!({ "buckets": [{ "key": "a", "doc_count": 2, "avg_p": { "value": 10.0 }, "bsort": {} }] }));
    aggs.insert("f_map".into(), json!({ "buckets": { "k1": { "doc_count": 1, "avg_p": { "value": 5.0 } } } }));
    aggs.insert("only_one".into(), json!({ "doc_count": 1, "avg_p": { "value": 7.0 } }));
    aggs.insert("bsort_top".into(), json!({}));
    aggs.insert("unknown_extra".into(), json!({ "value": 42 }));

    apply_typed_keys(&mut aggs, &specs);
    assert!(aggs.contains_key("sterms#by_cat"));
    assert_eq!(aggs["sterms#by_cat"]["buckets"][0]["avg#avg_p"]["value"], 10.0);
    assert!(aggs["sterms#by_cat"]["buckets"][0].get("bsort").is_some());
    assert_eq!(aggs["filters#f_map"]["buckets"]["k1"]["avg#avg_p"]["value"], 5.0);
    assert_eq!(aggs["filter#only_one"]["avg#avg_p"]["value"], 7.0);
    assert!(aggs.contains_key("bsort_top"));
    assert_eq!(aggs["unknown_extra"]["value"], 42);
}

#[test]
fn test_calendar_date_histogram_and_element_scoped_nested_aggs() {
    use crate::dsl::SearchRequest;
    use crate::executor::execute_search;
    use rs_common::NodeConfig;
    use rs_schema::IndexMapping;
    use rs_storage::{BulkAction, IndexSettings, ShardWriteRequest, StorageEngine, WriteOpType};
    use tempfile::tempdir;

    // 1. Direct calendar floor & next checks across month, quarter, year, week, day + leap Feb.
    let feb29 = chrono::DateTime::parse_from_rfc3339("2024-02-29T15:30:00Z")
        .unwrap()
        .timestamp_millis();
    let feb1 = chrono::DateTime::parse_from_rfc3339("2024-02-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let mar1 = chrono::DateTime::parse_from_rfc3339("2024-03-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    assert_eq!(date_bucket_floor(feb29, 86_400_000, Some("month")), feb1);
    assert_eq!(date_bucket_next(feb1, 86_400_000, Some("month")), mar1);

    let dec15 = chrono::DateTime::parse_from_rfc3339("2024-12-15T10:00:00Z")
        .unwrap()
        .timestamp_millis();
    let dec1 = chrono::DateTime::parse_from_rfc3339("2024-12-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let jan1_25 = chrono::DateTime::parse_from_rfc3339("2025-01-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    assert_eq!(date_bucket_floor(dec15, 86_400_000, Some("1M")), dec1);
    assert_eq!(date_bucket_next(dec1, 86_400_000, Some("1M")), jan1_25);

    let oct1 = chrono::DateTime::parse_from_rfc3339("2024-10-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    assert_eq!(date_bucket_floor(dec15, 86_400_000, Some("quarter")), oct1);
    assert_eq!(date_bucket_next(oct1, 86_400_000, Some("quarter")), jan1_25);
    assert_eq!(
        date_bucket_next(
            chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
                .unwrap()
                .timestamp_millis(),
            86_400_000,
            Some("quarter")
        ),
        chrono::DateTime::parse_from_rfc3339("2024-04-01T00:00:00Z")
            .unwrap()
            .timestamp_millis()
    );
    assert_eq!(
        date_bucket_next(
            date_bucket_floor(dec15, 86_400_000, Some("year")),
            86_400_000,
            Some("year")
        ),
        jan1_25
    );
    let wk = date_bucket_floor(feb29, 86_400_000, Some("week"));
    assert_eq!(date_bucket_next(wk, 86_400_000, Some("week")) - wk, 7 * 86_400_000);
    let dy = date_bucket_floor(feb29, 86_400_000, Some("day"));
    assert_eq!(date_bucket_next(dy, 86_400_000, Some("day")) - dy, 86_400_000);

    // 2. End-to-end calendar_interval: "month" (with gap month Feb) & element-scoped nested sub-aggs.
    let dir = tempdir().unwrap();
    let mut cfg = NodeConfig::default();
    cfg.data_dir = dir.path().to_path_buf();
    let engine = StorageEngine::open(cfg).unwrap();
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "ts": { "type": "date" },
            "region": { "type": "keyword" },
            "items": {
                "type": "nested",
                "properties": {
                    "sku": { "type": "keyword" },
                    "qty": { "type": "long" },
                    "price": { "type": "double" }
                }
            }
        }
    }))
    .unwrap();
    let mut settings = IndexSettings::default();
    settings.number_of_shards = 1;
    engine
        .create_index("orders", Some(settings), Some(mapping), None)
        .unwrap();

    let docs = vec![
        (
            "o1",
            json!({
                "ts": "2024-01-15T12:00:00Z",
                "region": "east",
                "items": [
                    { "sku": "A", "qty": 2, "price": 10.0 },
                    { "sku": "B", "qty": 5, "price": 20.0 }
                ]
            }),
        ),
        (
            "o2",
            json!({
                "ts": "2024-03-10T08:00:00Z",
                "region": "west",
                "items": [
                    { "sku": "A", "qty": 3, "price": 30.0 },
                    { "qty": 1, "price": 5.0 }
                ]
            }),
        ),
    ];
    let actions: Vec<BulkAction> = docs
        .into_iter()
        .map(|(id, d)| BulkAction {
            index: "orders".into(),
            id: id.into(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: id.into(),
                source: serde_json::to_vec(&d).unwrap(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        })
        .collect();
    engine.bulk(actions, true).unwrap();
    let indices = engine.resolve_indices("orders").unwrap();

    let req = SearchRequest::from_es_json(&json!({
        "size": 0,
        "aggs": {
            "by_month": {
                "date_histogram": { "field": "ts", "calendar_interval": "month", "min_doc_count": 0 }
            },
            "nested_items": {
                "nested": { "path": "items" },
                "aggs": {
                    "by_sku": {
                        "terms": { "field": "items.sku", "missing": "_none_" },
                        "aggs": {
                            "sum_qty": { "sum": { "field": "items.qty" } },
                            "avg_price": { "avg": { "field": "items.price" } },
                            "min_qty": { "min": { "field": "items.qty" } },
                            "max_qty": { "max": { "field": "items.qty" } },
                            "stats_qty": { "stats": { "field": "items.qty" } },
                            "ext_qty": { "extended_stats": { "field": "items.qty" } },
                            "cnt_qty": { "value_count": { "field": "items.qty" } },
                            "card_sku": { "cardinality": { "field": "items.sku" } },
                            "card_qty": { "cardinality": { "field": "items.qty" } },
                            "pct_price": { "percentiles": { "field": "items.price", "percents": [50.0] } },
                            "prank_price": { "percentile_ranks": { "field": "items.price", "values": [15.0] } },
                            "back_to_parent": {
                                "reverse_nested": {},
                                "aggs": {
                                    "parent_regions": { "terms": { "field": "region" } }
                                }
                            }
                        }
                    }
                }
            }
        }
    }))
    .unwrap();
    let resp = execute_search(&indices, &req).unwrap();

    // Calendar month buckets: 2024-01 (1), 2024-02 (0 gap!), 2024-03 (1)
    let mb = resp.aggs["by_month"]["buckets"].as_array().unwrap();
    assert_eq!(mb.len(), 3);
    assert_eq!(mb[0]["key_as_string"], "2024-01-01T00:00:00+00:00");
    assert_eq!(mb[0]["doc_count"], 1);
    assert_eq!(mb[1]["key_as_string"], "2024-02-01T00:00:00+00:00");
    assert_eq!(mb[1]["doc_count"], 0);
    assert_eq!(mb[2]["key_as_string"], "2024-03-01T00:00:00+00:00");
    assert_eq!(mb[2]["doc_count"], 1);

    // Element-scoped nested sum: sku "A" MUST sum ONLY A's qty (2 + 3 = 5), NOT B's qty (+5)!
    assert_eq!(resp.aggs["nested_items"]["doc_count"], 4);
    let sku_buckets = resp.aggs["nested_items"]["by_sku"]["buckets"].as_array().unwrap();
    let bucket_a = sku_buckets.iter().find(|b| b["key"] == "A").unwrap();
    assert_eq!(bucket_a["doc_count"], 2);
    assert_eq!(bucket_a["sum_qty"]["value"], 5.0);
    assert_eq!(bucket_a["avg_price"]["value"], 20.0);
    assert_eq!(bucket_a["min_qty"]["value"], 2.0);
    assert_eq!(bucket_a["max_qty"]["value"], 3.0);
    assert_eq!(bucket_a["cnt_qty"]["value"], 2);
    assert_eq!(bucket_a["back_to_parent"]["doc_count"], 2);

    let bucket_b = sku_buckets.iter().find(|b| b["key"] == "B").unwrap();
    assert_eq!(bucket_b["doc_count"], 1);
    assert_eq!(bucket_b["sum_qty"]["value"], 5.0);
    assert_eq!(bucket_b["back_to_parent"]["doc_count"], 1);
}
