use super::*;
use serde_json::json;

#[test]
fn test_segment_filter_cache_default_len_and_eviction() {
    let cache = SegmentFilterCache::default();
    assert_eq!(cache.len(), 0);
    assert!(cache.get(1, 100).is_none());

    let bm = Arc::new(RoaringBitmap::from_iter([1u32, 3, 5]));
    cache.insert(1, 100, bm.clone());
    assert_eq!(cache.len(), 1);
    let got = cache.get(1, 100).expect("inserted entry must be found");
    assert_eq!(got.len(), 3);

    // Fill beyond MAX_FILTER_CACHE_ENTRIES (4096) to trigger bounded eviction
    for i in 0..(MAX_FILTER_CACHE_ENTRIES as u64 + 32) {
        cache.insert(2, i, bm.clone());
    }
    assert!(
        cache.len() <= MAX_FILTER_CACHE_ENTRIES,
        "cache len {} exceeded cap {}",
        cache.len(),
        MAX_FILTER_CACHE_ENTRIES
    );
}

#[test]
fn test_pit_lifecycle_missing_expired_delete_and_gc() {
    let mgr = SearchSessionManager::default();
    assert_eq!(mgr.active_pit_count(), 0);
    assert_eq!(mgr.active_scroll_count(), 0);

    // Missing PIT returns IllegalArgument
    let err = mgr.get_pit("pit_nonexistent").err().unwrap();
    assert!(err.to_string().contains("no search context found"));
    assert!(!mgr.delete_pit("pit_nonexistent"));

    // Create PIT over empty index list & delete it
    let pit_id = mgr.create_pit(&[], 1_000); // clamped to MIN_KEEP_ALIVE_MS
    assert_eq!(mgr.active_pit_count(), 1);
    let snap = mgr.get_pit(&pit_id).unwrap();
    assert_eq!(snap.id, pit_id);
    assert!(snap.owner.is_none());
    assert!(mgr.delete_pit(&pit_id));
    assert!(!mgr.delete_pit(&pit_id));
    assert_eq!(mgr.active_pit_count(), 0);

    // Insert an already-expired PIT directly to verify get_pit expiry path without sleeping
    let expired_id = "pit_expired_direct".to_string();
    mgr.pits.insert(
        expired_id.clone(),
        Arc::new(PitSession {
            id: expired_id.clone(),
            owner: Some("alice".into()),
            index_snapshots: Vec::new(),
            expires_at: Instant::now() - Duration::from_secs(1),
        }),
    );
    assert_eq!(mgr.active_pit_count(), 1);
    let exp_err = mgr.get_pit(&expired_id).err().unwrap();
    assert!(exp_err.to_string().contains("has expired"));
    assert_eq!(mgr.active_pit_count(), 0);

    // Also test gc_expired cleans expired PITs
    mgr.pits.insert(
        "pit_gc".into(),
        Arc::new(PitSession {
            id: "pit_gc".into(),
            owner: None,
            index_snapshots: Vec::new(),
            expires_at: Instant::now() - Duration::from_secs(5),
        }),
    );
    mgr.gc_expired();
    assert_eq!(mgr.active_pit_count(), 0);
}

#[test]
fn test_scroll_lifecycle_pagination_expiry_delete_and_capacity_eviction() {
    let mgr = SearchSessionManager::new();

    // Missing scroll returns error
    let err = mgr.next_scroll("scroll_missing", 10_000).unwrap_err();
    assert!(err.to_string().contains("no search context found"));
    assert!(!mgr.delete_scroll("scroll_missing"));
    assert_eq!(mgr.scroll_owner("scroll_missing"), None);

    // Normal scroll pagination + owner check + batch_size=0 clamping to 1
    let hits = vec![json!({"_id": "1"}), json!({"_id": "2"}), json!({"_id": "3"})];
    let sid = mgr.create_scroll_with_owner(3, 1, 0, hits, 0, 60_000, Some("bob".into()));
    assert_eq!(mgr.active_scroll_count(), 1);
    assert_eq!(mgr.scroll_owner(&sid), Some(Some("bob".into())));

    let (id1, total1, shards1, page1) = mgr.next_scroll(&sid, 60_000).unwrap();
    assert_eq!(id1, sid);
    assert_eq!(total1, 3);
    assert_eq!(shards1, 1);
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0]["_id"], "1");

    let (_, _, _, page2) = mgr.next_scroll(&sid, 60_000).unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0]["_id"], "2");

    let (_, _, _, page3) = mgr.next_scroll(&sid, 60_000).unwrap();
    assert_eq!(page3.len(), 1);
    assert_eq!(page3[0]["_id"], "3");

    // Exhausted scroll returns empty page
    let (_, _, _, page4) = mgr.next_scroll(&sid, 60_000).unwrap();
    assert!(page4.is_empty());

    assert!(mgr.delete_scroll(&sid));
    assert!(!mgr.delete_scroll(&sid));
    assert_eq!(mgr.active_scroll_count(), 0);

    // Expired scroll returns error and removes session
    let exp_sid = mgr.create_scroll(1, 1, 10, vec![json!({"_id": "x"})], 0, 60_000);
    if let Some(entry) = mgr.scrolls.get(&exp_sid) {
        entry.value().lock().expires_at = Instant::now() - Duration::from_secs(2);
    }
    let exp_err = mgr.next_scroll(&exp_sid, 60_000).unwrap_err();
    assert!(exp_err.to_string().contains("expired"));
    assert_eq!(mgr.active_scroll_count(), 0);

    // Capacity eviction beyond MAX_ACTIVE_SCROLLS (256)
    let mut first_id = String::new();
    for i in 0..(MAX_ACTIVE_SCROLLS + 5) {
        let id = mgr.create_scroll(0, 1, 10, vec![], 0, 10_000 + (i as u64) * 100);
        if i == 0 {
            first_id = id;
        }
    }
    assert_eq!(mgr.active_scroll_count(), MAX_ACTIVE_SCROLLS);
    assert!(
        mgr.scroll_owner(&first_id).is_none(),
        "oldest scroll should be evicted when capacity exceeded"
    );

    // Very large keep_alive_ms is safely clamped without overflow
    let clamped_id = mgr.create_scroll(0, 1, 10, vec![], 0, u64::MAX);
    assert!(mgr.next_scroll(&clamped_id, u64::MAX).is_ok());
}

#[test]
fn test_segment_agg_cache_default_versioning_and_eviction() {
    use crate::agg::AggStateMapCacheEntry;
    use std::collections::BTreeMap;

    let cache = SegmentAggCache::default();
    assert_eq!(cache.len(), 0);
    assert!(cache.get(1, 0, 42).is_none());

    let entry = Arc::new(AggStateMapCacheEntry {
        total_hits: 99,
        aggs: BTreeMap::new(),
    });
    cache.insert(1, 0, 42, entry.clone());
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(1, 0, 42).unwrap().total_hits, 99);
    // Different deletes_version invalidates stale entry cleanly.
    assert!(cache.get(1, 1, 42).is_none());

    // Fill past MAX_AGG_CACHE_ENTRIES (4096) to verify bounded eviction branch.
    for i in 0..4105u64 {
        cache.insert(2, 0, i, entry.clone());
    }
    assert!(cache.len() <= 4096);
    assert!(global_agg_cache().len() <= 4096);

    let snap = SnapshotAggCache::default();
    assert_eq!(snap.len(), 0);
    assert!(snap.get(77).is_none());
    snap.insert(77, entry.clone());
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.get(77).unwrap().total_hits, 99);
    for i in 0..2060u64 {
        snap.insert(1000 + i, entry.clone());
    }
    assert!(snap.len() <= 2048);
}
