use super::*;

#[test]
fn test_hll_default_corrupted_resize_and_large_cardinality() {
    let mut h = HllSketch::default();
    assert_eq!(h.estimate(), 0);

    // Corrupted/short register vec auto-resizes on add_bytes
    let mut bad_add: HllSketch = serde_json::from_str(r#"{"registers":[]}"#).unwrap();
    assert_eq!(bad_add.estimate(), 0);
    bad_add.add_bytes(b"hello");
    bad_add.add_bytes(b"world");
    assert_eq!(bad_add.estimate(), 2);

    // Corrupted target auto-resizes on merge_from valid source
    let mut bad_target: HllSketch = serde_json::from_str(r#"{"registers":[]}"#).unwrap();
    bad_target.merge_from(&bad_add);
    assert_eq!(bad_target.estimate(), 2);

    // Large cardinality (> 2.5 * 4096 = 10240) hits raw HLL estimate branch (no LinearCounting)
    for i in 0..30_000i64 {
        h.add_i64(i);
    }
    let est = h.estimate();
    assert!(
        (27_000..=33_000).contains(&est),
        "large cardinality estimate out of range: {est}"
    );

    // JSON round-trip preserves estimate
    let serialized = serde_json::to_string(&h).unwrap();
    let restored: HllSketch = serde_json::from_str(&serialized).unwrap();
    assert_eq!(restored.estimate(), est);
}

#[test]
fn test_quantile_digest_edge_cases_and_percentile_ranks() {
    // Empty digest
    let mut empty = QuantileDigest::new();
    assert_eq!(empty.percentile(50.0), None);
    assert_eq!(empty.percentile_rank(10.0), None);

    // Non-finite inputs are ignored
    empty.add(f64::NAN);
    empty.add(f64::INFINITY);
    empty.add(f64::NEG_INFINITY);
    assert_eq!(empty.percentile(50.0), None);
    assert_eq!(empty.percentile_rank(0.0), None);

    // Merging empty into non-empty is a no-op
    let mut single = QuantileDigest::new();
    single.add(42.0);
    single.merge_from(&empty);
    // Single element hits `i == 0 && mid >= target` branch for p50
    assert_eq!(single.percentile(0.0), Some(42.0));
    assert_eq!(single.percentile(50.0), Some(42.0));
    assert_eq!(single.percentile(100.0), Some(42.0));
    assert_eq!(single.percentile_rank(41.9), Some(0.0));
    assert_eq!(single.percentile_rank(42.0), Some(100.0));
    assert_eq!(single.percentile_rank(100.0), Some(100.0));

    // Multi-element percentile_rank and low-percentile i==0 branch
    let mut d = QuantileDigest::new();
    for i in 1..=100 {
        d.add(i as f64);
    }
    // Very small percentile (e.g. p0.1 -> target=0.1 <= 0.5) hits i == 0 branch
    assert_eq!(d.percentile(0.1), Some(1.0));
    // Very high percentile (e.g. p99.9 -> target=99.9 > 99.5) hits fallback Some(self.max)
    assert_eq!(d.percentile(99.9), Some(100.0));
    assert_eq!(d.percentile_rank(0.0), Some(0.0));
    assert_eq!(d.percentile_rank(100.0), Some(100.0));
    assert_eq!(d.percentile_rank(150.0), Some(100.0));

    let r25 = d.percentile_rank(25.0).unwrap();
    let r50 = d.percentile_rank(50.0).unwrap();
    let r75 = d.percentile_rank(75.0).unwrap();
    assert!((r25 - 25.0).abs() < 1e-6, "r25={r25}");
    assert!((r50 - 50.0).abs() < 1e-6, "r50={r50}");
    assert!((r75 - 75.0).abs() < 1e-6, "r75={r75}");

    // Compressed large digest percentile_rank + JSON round-trip
    let mut big = QuantileDigest::new();
    for i in 1..=4000 {
        big.add(i as f64);
    }
    let big_r50 = big.percentile_rank(2000.0).unwrap();
    assert!((big_r50 - 50.0).abs() < 2.0, "big_r50={big_r50}");

    let json = serde_json::to_string(&big).unwrap();
    let mut decoded: QuantileDigest = serde_json::from_str(&json).unwrap();
    let dec_p50 = decoded.percentile(50.0).unwrap();
    assert!((dec_p50 - 2000.0).abs() < 50.0, "dec_p50={dec_p50}");
}
