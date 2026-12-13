use super::*;

#[test]
fn test_similarity_metric_parsing_distance_and_es_scores() {
    assert_eq!(SimilarityMetric::from_es_str("l2_norm"), SimilarityMetric::L2Norm);
    assert_eq!(SimilarityMetric::from_es_str("L2"), SimilarityMetric::L2Norm);
    assert_eq!(SimilarityMetric::from_es_str("euclidean"), SimilarityMetric::L2Norm);
    assert_eq!(SimilarityMetric::from_es_str("dot_product"), SimilarityMetric::DotProduct);
    assert_eq!(SimilarityMetric::from_es_str("DOT"), SimilarityMetric::DotProduct);
    assert_eq!(SimilarityMetric::from_es_str("cosine"), SimilarityMetric::Cosine);
    assert_eq!(SimilarityMetric::from_es_str("unknown"), SimilarityMetric::Cosine);

    // Distance calculations across all three metrics
    let a = [1.0_f32, 2.0, 3.0, 4.0];
    let b = [2.0_f32, 0.0, 1.0, 2.0];
    let dot_dist = SimilarityMetric::DotProduct.distance(&a, &b);
    assert!((dot_dist - (-13.0)).abs() < 1e-5);
    assert!(SimilarityMetric::Cosine.distance(&a, &a).abs() < 1e-5);
    assert!((SimilarityMetric::L2Norm.distance(&a, &b) - 13.0).abs() < 1e-5);

    // distance_to_es_score edge cases: NaN, Infinity, positive/negative DotProduct
    assert_eq!(SimilarityMetric::Cosine.distance_to_es_score(f32::NAN), 0.0);
    assert_eq!(SimilarityMetric::L2Norm.distance_to_es_score(f32::NAN), 0.0);
    assert_eq!(SimilarityMetric::DotProduct.distance_to_es_score(f32::NAN), 0.0);

    assert_eq!(SimilarityMetric::Cosine.distance_to_es_score(3.0), 0.0);
    assert_eq!(SimilarityMetric::L2Norm.distance_to_es_score(f32::INFINITY), 0.0);
    assert!((SimilarityMetric::L2Norm.distance_to_es_score(3.0) - 0.25).abs() < 1e-6);

    // DotProduct: dot = -dist
    assert!((SimilarityMetric::DotProduct.distance_to_es_score(-2.5) - 3.5).abs() < 1e-6);
    assert!((SimilarityMetric::DotProduct.distance_to_es_score(0.0) - 1.0).abs() < 1e-6);
    assert!((SimilarityMetric::DotProduct.distance_to_es_score(3.0) - 0.25).abs() < 1e-6);
    assert_eq!(
        SimilarityMetric::DotProduct.distance_to_es_score(f32::NEG_INFINITY),
        f32::MAX
    );
    assert_eq!(
        SimilarityMetric::DotProduct.distance_to_es_score(f32::INFINITY),
        0.0
    );
}

#[test]
fn test_sq8_quantizer_fit_handles_short_non_finite_and_empty_dims() {
    // 1. Empty vector set -> all dimensions fall back to default (min=0, scale=1, inv_scale=0)
    let empty_q = Sq8Quantizer::fit(3, &[]);
    assert_eq!(empty_q.mins, vec![0.0, 0.0, 0.0]);
    assert_eq!(empty_q.scales, vec![1.0, 1.0, 1.0]);
    assert_eq!(empty_q.inv_scales, vec![0.0, 0.0, 0.0]);

    // 2. Mix of short vector (< dims), NaN/Inf elements, and valid values
    let short: &[f32] = &[1.0];
    let with_nan: &[f32] = &[f32::NAN, 10.0, f32::INFINITY];
    let valid: &[f32] = &[2.0, 20.0, f32::NEG_INFINITY];
    let q = Sq8Quantizer::fit(3, &[short, with_nan, valid]);
    // dim 0: only 2.0 is finite; dim 1: [10.0, 20.0]; dim 2: no finite values -> fallback
    assert_eq!(q.mins[0], 2.0);
    assert_eq!(q.mins[1], 10.0);
    assert_eq!(q.mins[2], 0.0);
    assert_eq!(q.scales[2], 1.0);
    assert_eq!(q.inv_scales[2], 0.0);

    let encoded = q.quantize(&[2.0, 15.0, 5.0]);
    let mut decoded = Vec::new();
    q.dequantize_into(&encoded, &mut decoded);
    assert_eq!(decoded.len(), 3);
    assert!((decoded[1] - 15.0).abs() < 0.1);
}

#[test]
fn test_heap_item_and_min_heap_item_equality_and_ordering() {
    let a = HeapItem {
        dist: 1.5,
        node_idx: 3,
    };
    let b = HeapItem {
        dist: 1.5,
        node_idx: 3,
    };
    let c = HeapItem {
        dist: 1.5,
        node_idx: 4,
    };
    let d = HeapItem {
        dist: 2.0,
        node_idx: 1,
    };

    assert!(a == b);
    assert!(a != c);
    assert!(a != d);
    assert_eq!(a.cmp(&c), Ordering::Less);
    assert_eq!(d.cmp(&a), Ordering::Greater);

    let ma = MinHeapItem(a);
    let mb = MinHeapItem(b);
    let md = MinHeapItem(d);
    assert!(ma == mb);
    assert!(ma != md);
    // MinHeapItem reverses ordering so smaller distance compares Greater (pops first from BinaryHeap)
    assert_eq!(ma.cmp(&md), Ordering::Greater);
}

#[test]
fn test_hnsw_build_search_edges_dot_product_exact_fallback_and_expansion_cap() {
    // dims == 0 rejected
    let zero_err = HnswIndex::build(0, SimilarityMetric::Cosine, &[]).unwrap_err();
    assert_eq!(zero_err.status_code(), 400);

    // Empty index build, len/is_empty, search returns empty
    let empty_idx = HnswIndex::build(4, SimilarityMetric::DotProduct, &[]).unwrap();
    assert_eq!(empty_idx.len(), 0);
    assert!(empty_idx.is_empty());
    let mut allowed = RoaringBitmap::new();
    allowed.insert(0);
    assert!(empty_idx.search(&[1.0, 0.0, 0.0, 0.0], 5, 16, &allowed).unwrap().is_empty());

    // Query dims mismatch returns IllegalArgument
    let mismatch_err = empty_idx.search(&[1.0, 2.0], 5, 16, &allowed).unwrap_err();
    assert_eq!(mismatch_err.status_code(), 400);
    assert!(mismatch_err.to_string().contains("dims mismatch"));

    // Build DotProduct HNSW with 650 nodes to exercise both exact fallback heap replacement
    // and graph search max_expansions break + best.len() > ef pop.
    let mut items = Vec::with_capacity(650);
    for i in 0..650u32 {
        let f = i as f32;
        items.push((
            i,
            vec![
                (f * 0.07).cos(),
                (f * 0.07).sin(),
                ((i % 17) as f32) * 0.1,
                ((i % 11) as f32) * 0.1,
            ],
        ));
    }
    let idx = HnswIndex::build(4, SimilarityMetric::DotProduct, &items).unwrap();
    assert_eq!(idx.len(), 650);
    assert!(!idx.is_empty());

    // k == 0 and empty allowed_docs return empty
    let mut all = RoaringBitmap::new();
    all.insert_range(0..650);
    assert!(idx.search(&items[0].1, 0, 32, &all).unwrap().is_empty());
    assert!(idx.search(&items[0].1, 5, 32, &RoaringBitmap::new()).unwrap().is_empty());

    // Exact scan fallback with allowed_len = 40 > k = 5 triggers heap replacement branch (L493-497)
    let mut exact_allowed = RoaringBitmap::new();
    exact_allowed.insert_range(0..40);
    let exact_hits = idx.search(&items[25].1, 5, 32, &exact_allowed).unwrap();
    assert_eq!(exact_hits.len(), 5);
    assert!(exact_hits.iter().all(|(d, s)| *d < 40 && *s > 0.0));

    // Full graph search (650 allowed docs, ef = 32) exercises best.len() > ef pop (L581)
    let full_hits = idx.search(&items[123].1, 5, 32, &all).unwrap();
    assert_eq!(full_hits.len(), 5);
    assert!(full_hits.windows(2).all(|w| w[0].1 >= w[1].1));

    // Trigger max_expansions break (L560):
    // allowed_len = 100 (> 64 and 100*20 > 650 => takes HNSW graph path),
    // only 8 real doc_ids in [0..650) match so best.len() reaches >= k (5) while staying < ef (32),
    // forcing graph expansion past max_expansions (512).
    let mut sparse_allowed = RoaringBitmap::new();
    sparse_allowed.insert_range(0..8);
    sparse_allowed.insert_range(10_000..10_092);
    let cap_hits = idx.search(&items[0].1, 5, 32, &sparse_allowed).unwrap();
    assert!(!cap_hits.is_empty());
    assert!(cap_hits.len() <= 5);
    assert!(cap_hits.iter().all(|(d, _)| *d < 8));
}

#[test]
fn test_hnsw_from_bytes_validate_invariants_all_corruption_cases() {
    // 0. Completely invalid bincode stream
    assert!(matches!(
        HnswIndex::from_bytes(&[0xff, 0xff, 0xff]),
        Err(RsError::CorruptData(_))
    ));

    let items = vec![
        (0u32, vec![1.0_f32, 0.0]),
        (1u32, vec![0.0_f32, 1.0]),
        (2u32, vec![0.7_f32, 0.7]),
    ];
    let base = HnswIndex::build(2, SimilarityMetric::Cosine, &items).unwrap();

    // 1. dims == 0
    let mut c = base.clone();
    c.dims = 0;
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("hnsw dims is zero"));

    // 2. quantizer dimension mismatch
    let mut c = base.clone();
    c.quantizer.mins.pop();
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("quantizer dimension mismatch"));

    // 3. quantizer non-finite parameters
    let mut c = base.clone();
    c.quantizer.scales[0] = f32::INFINITY;
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("non-finite parameters"));

    // 4. sq8_vectors length mismatch
    let mut c = base.clone();
    c.sq8_vectors.pop();
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("sq8 vector buffer length mismatch"));

    // 5. entry_point out of bounds
    let mut c = base.clone();
    c.entry_point = Some(99);
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("entry_point 99 out of bounds"));

    // 6. max_level exceeds entry_point layers
    let mut c = base.clone();
    c.max_level = 99;
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("max_level 99 exceeds entry_point layers"));

    // 7. nodes non-empty but entry_point is None
    let mut c = base.clone();
    c.entry_point = None;
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(err.to_string().contains("has nodes but missing entry_point"));

    // 8. node has empty layers (set entry_point = 1 and clear node 0's layers so i == 0 triggers first)
    let mut c = base.clone();
    c.entry_point = Some(1);
    c.max_level = 0;
    c.nodes[0].layers.clear();
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(
        err.to_string().contains("hnsw node 0 has empty layers"),
        "unexpected err: {err}"
    );

    // 9. neighbor layer out of bounds (node 0 points to node 1 at layer 0, but node 1 has no layer 0)
    let mut c = base.clone();
    c.entry_point = Some(0);
    c.max_level = 0;
    c.nodes[0].layers[0] = vec![1];
    c.nodes[1].layers.clear();
    let err = HnswIndex::from_bytes(&c.to_bytes().unwrap()).unwrap_err();
    assert!(
        err.to_string().contains("has invalid neighbor 1"),
        "unexpected err: {err}"
    );
}

#[test]
fn test_hnsw_iter_dequantized_vectors_roundtrip() {
    let items = vec![
        (10u32, vec![1.0_f32, 0.0, 0.5]),
        (20u32, vec![0.0_f32, 1.0, -0.5]),
    ];
    let idx = HnswIndex::build(3, SimilarityMetric::Cosine, &items).unwrap();
    let exported = idx.iter_dequantized_vectors();
    assert_eq!(exported.len(), 2);
    assert_eq!(exported[0].0, 10);
    assert_eq!(exported[1].0, 20);
    assert!((exported[0].1[0] - 1.0).abs() < 0.05);
    assert!((exported[1].1[1] - 1.0).abs() < 0.05);
}

#[test]
fn test_hnsw_heuristic_preserves_cross_cluster_reachability() {
    // Cluster A: 140 tightly packed vectors near [1, 0..1.4, 0, 0]
    // Cluster B: 20 vectors near [0, 1, 0..0.1, 0] inserted after Cluster A fills M_max=32 neighbors.
    // Without Algorithm 4 diversity heuristic, Cluster B becomes unreachable whenever entry_point is in Cluster A.
    let mut items = Vec::with_capacity(160);
    for i in 0..140u32 {
        items.push((i, vec![1.0_f32, (i as f32) * 0.01, 0.0, 0.0]));
    }
    for i in 0..20u32 {
        items.push((140 + i, vec![0.0_f32, 1.0, (i as f32) * 0.005, 0.0]));
    }
    let mut all = RoaringBitmap::new();
    all.insert_range(0..160);
    // Run multiple builds so random HNSW levels hit Cluster A entry points repeatedly.
    for _ in 0..5 {
        let idx = HnswIndex::build(4, SimilarityMetric::Cosine, &items).unwrap();
        let hits = idx.search(&[0.0, 1.0, 0.0, 0.0], 5, 32, &all).unwrap();
        assert!(!hits.is_empty());
        assert!(
            hits[0].0 >= 140,
            "expected Cluster B doc (>=140), got {hits:?}"
        );
    }
}
