use super::*;
use serde_json::json;

#[test]
fn test_telemetry_search_slow_query_threshold_and_eviction() {
    let tel = Telemetry::new(50);

    // Below threshold: counted in totals, not recorded as slow query
    tel.record_search("logs", 49_999, 10, 4, 1, &json!({"match_all": {}}));
    assert!(tel.slow_queries().is_empty());
    assert_eq!(tel.snapshot().total_searches, 1);

    // At and above threshold: captured in reverse chronological order
    tel.record_search("orders", 50_000, 3, 5, 2, &json!({"term": {"id": 1}}));
    tel.record_search("orders", 125_400, 9, 5, 0, &json!({"term": {"id": 2}}));

    let sq = tel.slow_queries();
    assert_eq!(sq.len(), 2);
    assert_eq!(sq[0].index, "orders");
    assert_eq!(sq[0].took_ms, 125);
    assert_eq!(sq[0].total_hits, 9);
    assert_eq!(sq[0].total_segments, 5);
    assert_eq!(sq[0].pruned_segments, 0);
    assert_eq!(sq[0].query_json, json!({"term": {"id": 2}}));
    assert!(sq[0].timestamp_ms > 0);
    assert_eq!(sq[1].took_ms, 50);

    // Overflow MAX_SLOW_QUERIES (200) -> oldest entries evicted via pop_front
    for i in 0..(MAX_SLOW_QUERIES + 15) {
        tel.record_search(
            &format!("idx-{i}"),
            60_000 + (i as u64) * 1000,
            i as u64,
            2,
            1,
            &json!({"seq": i}),
        );
    }
    let capped = tel.slow_queries();
    assert_eq!(capped.len(), MAX_SLOW_QUERIES);
    assert_eq!(capped[0].index, format!("idx-{}", MAX_SLOW_QUERIES + 14));
    assert_eq!(capped[MAX_SLOW_QUERIES - 1].index, "idx-15");
}

#[test]
fn test_telemetry_sample_tick_window_reset_and_history_cap() {
    let tel = Telemetry::new(100);

    // Tick with zero searches exercises the searches == 0 branch and interval clamp (< 0.1)
    tel.sample_tick(0.0, 100, 4096);
    let snap0 = tel.snapshot();
    assert_eq!(snap0.history.len(), 1);
    assert_eq!(snap0.history[0].search_qps, 0.0);
    assert_eq!(snap0.history[0].index_docs_per_sec, 0.0);
    assert_eq!(snap0.history[0].avg_search_ms, 0.0);
    assert_eq!(snap0.history[0].max_search_ms, 0.0);
    assert_eq!(snap0.history[0].total_docs, 100);
    assert_eq!(snap0.history[0].disk_bytes, 4096);

    // Record searches and indexing within window
    tel.record_search("products", 10_000, 5, 2, 0, &json!({}));
    tel.record_search("products", 30_000, 8, 2, 0, &json!({}));
    tel.record_indexed(50, false);
    tel.record_indexed(150, true);
    tel.record_error();

    tel.sample_tick(2.0, 300, 8192);
    let snap1 = tel.snapshot();
    assert_eq!(snap1.total_searches, 2);
    assert_eq!(snap1.total_indexed_docs, 200);
    assert_eq!(snap1.total_bulk_requests, 1);
    assert_eq!(snap1.total_errors, 1);
    assert_eq!(snap1.history.len(), 2);

    let pt = &snap1.history[1];
    assert!((pt.search_qps - 1.0).abs() < 1e-9);
    assert!((pt.index_docs_per_sec - 100.0).abs() < 1e-9);
    assert!((pt.avg_search_ms - 20.0).abs() < 1e-9);
    assert!((pt.max_search_ms - 30.0).abs() < 1e-9);
    assert_eq!(pt.total_docs, 300);
    assert_eq!(pt.disk_bytes, 8192);

    // Window counters were swapped to 0 on previous tick
    tel.sample_tick(5.0, 300, 8192);
    let snap2 = tel.snapshot();
    assert_eq!(snap2.history[2].search_qps, 0.0);
    assert_eq!(snap2.history[2].index_docs_per_sec, 0.0);

    // Exceed MAX_METRIC_POINTS (360) -> oldest metric points evicted
    for i in 0..(MAX_METRIC_POINTS + 10) {
        tel.sample_tick(5.0, 1000 + i as u64, 16384);
    }
    let snap_capped = tel.snapshot();
    assert_eq!(snap_capped.history.len(), MAX_METRIC_POINTS);
    assert_eq!(
        snap_capped.history.last().unwrap().total_docs,
        1000 + (MAX_METRIC_POINTS + 9) as u64
    );
}

#[test]
fn test_telemetry_render_prometheus_contains_all_metrics() {
    let tel = Telemetry::new(100);
    tel.record_search("idx", 12_500, 1, 1, 0, &json!({}));
    tel.record_search("idx", 7_500, 2, 1, 0, &json!({}));
    tel.record_indexed(42, true);
    tel.record_indexed(8, false);
    tel.record_error();
    tel.record_error();

    let out = tel.render_prometheus(50, 3, 65_536);
    assert!(out.contains("# TYPE rustsearch_uptime_seconds gauge\n"));
    assert!(out.contains("rustsearch_searches_total 2\n"));
    assert!(out.contains("rustsearch_search_duration_microseconds_total 20000\n"));
    assert!(out.contains("rustsearch_indexed_docs_total 50\n"));
    assert!(out.contains("rustsearch_bulk_requests_total 1\n"));
    assert!(out.contains("rustsearch_errors_total 2\n"));
    assert!(out.contains("rustsearch_live_docs 50\n"));
    assert!(out.contains("rustsearch_indices_count 3\n"));
    assert!(out.contains("rustsearch_store_size_bytes 65536\n"));
}
