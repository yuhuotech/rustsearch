use dashmap::DashMap;
use roaring::RoaringBitmap;
use rs_common::{Result, RsError, SegmentId};
use rs_schema::IndexMapping;
use rs_storage::{IndexHandle, SegmentReader};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_FILTER_CACHE_ENTRIES: usize = 4096;

/// Bounded, lock-free segment-level Filter Cache.
/// Immutable `.rseg` segments never mutate their postings, so cached bitmaps never go stale!
pub struct SegmentFilterCache {
    entries: DashMap<(SegmentId, u64), Arc<RoaringBitmap>>,
}

impl Default for SegmentFilterCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentFilterCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::with_capacity(512),
        }
    }

    pub fn get(&self, seg_id: SegmentId, key_hash: u64) -> Option<Arc<RoaringBitmap>> {
        self.entries.get(&(seg_id, key_hash)).map(|e| e.value().clone())
    }

    pub fn insert(&self, seg_id: SegmentId, key_hash: u64, bm: Arc<RoaringBitmap>) {
        if self.entries.len() >= MAX_FILTER_CACHE_ENTRIES {
            // Simple bounded eviction to keep memory footprint predictable.
            if let Some(first_key) = self.entries.iter().next().map(|e| *e.key()) {
                self.entries.remove(&first_key);
            }
        }
        self.entries.insert((seg_id, key_hash), bm);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Global shared filter cache instance used by segment query execution.
pub fn global_filter_cache() -> &'static SegmentFilterCache {
    static CACHE: std::sync::OnceLock<SegmentFilterCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(SegmentFilterCache::new)
}

/// Frozen snapshot of segments pinned by a Point-in-Time (`_pit`) handle.
pub struct PitSession {
    pub id: String,
    pub owner: Option<String>,
    pub index_snapshots: Vec<(String, Arc<IndexMapping>, Vec<Arc<SegmentReader>>)>,
    pub expires_at: Instant,
}

/// Stateful Scroll session holding remaining ordered hit pages.
pub struct ScrollSession {
    pub id: String,
    pub owner: Option<String>,
    pub total_hits: u64,
    pub total_shards: usize,
    pub batch_size: usize,
    pub hits: Vec<Value>,
    pub cursor: usize,
    pub expires_at: Instant,
}

/// Manages active `_pit` and `_search/scroll` lifecycles with automatic TTL expiry.
pub struct SearchSessionManager {
    pits: DashMap<String, Arc<PitSession>>,
    scrolls: DashMap<String, parking_lot::Mutex<ScrollSession>>,
}

impl Default for SearchSessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SearchSessionManager {
    pub fn new() -> Self {
        Self {
            pits: DashMap::new(),
            scrolls: DashMap::new(),
        }
    }

    pub fn create_pit(&self, indices: &[Arc<IndexHandle>], keep_alive_ms: u64) -> String {
        self.create_pit_with_owner(indices, keep_alive_ms, None)
    }

    pub fn create_pit_with_owner(
        &self,
        indices: &[Arc<IndexHandle>],
        keep_alive_ms: u64,
        owner: Option<String>,
    ) -> String {
        self.gc_expired();
        let id = format!("pit_{}", Uuid::now_v7().simple());
        let mut snaps = Vec::with_capacity(indices.len());
        for idx in indices {
            let mapping = Arc::new(idx.mapping.read().clone());
            let mut segs = Vec::new();
            for s in &idx.shards {
                for seg in s.segments_snapshot().iter() {
                    segs.push(seg.clone());
                }
            }
            snaps.push((idx.name.clone(), mapping, segs));
        }
        let session = Arc::new(PitSession {
            id: id.clone(),
            owner,
            index_snapshots: snaps,
            expires_at: Instant::now() + Duration::from_millis(keep_alive_ms.max(5_000)),
        });
        self.pits.insert(id.clone(), session);
        id
    }

    pub fn get_pit(&self, id: &str) -> Result<Arc<PitSession>> {
        let Some(entry) = self.pits.get(id) else {
            return Err(RsError::IllegalArgument(format!(
                "no search context found for pit id [{id}]"
            )));
        };
        if Instant::now() > entry.expires_at {
            drop(entry);
            self.pits.remove(id);
            return Err(RsError::IllegalArgument(format!(
                "point in time [{id}] has expired"
            )));
        }
        Ok(entry.value().clone())
    }

    pub fn delete_pit(&self, id: &str) -> bool {
        self.pits.remove(id).is_some()
    }

    pub fn create_scroll(
        &self,
        total_hits: u64,
        total_shards: usize,
        batch_size: usize,
        hits: Vec<Value>,
        initial_cursor: usize,
        keep_alive_ms: u64,
    ) -> String {
        self.create_scroll_with_owner(
            total_hits,
            total_shards,
            batch_size,
            hits,
            initial_cursor,
            keep_alive_ms,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_scroll_with_owner(
        &self,
        total_hits: u64,
        total_shards: usize,
        batch_size: usize,
        hits: Vec<Value>,
        initial_cursor: usize,
        keep_alive_ms: u64,
        owner: Option<String>,
    ) -> String {
        self.gc_expired();
        let id = format!("scroll_{}", Uuid::now_v7().simple());
        self.scrolls.insert(
            id.clone(),
            parking_lot::Mutex::new(ScrollSession {
                id: id.clone(),
                owner,
                total_hits,
                total_shards,
                batch_size: batch_size.max(1),
                hits,
                cursor: initial_cursor,
                expires_at: Instant::now() + Duration::from_millis(keep_alive_ms.max(5_000)),
            }),
        );
        id
    }

    pub fn scroll_owner(&self, scroll_id: &str) -> Option<Option<String>> {
        self.scrolls.get(scroll_id).map(|e| e.value().lock().owner.clone())
    }

    pub fn next_scroll(
        &self,
        scroll_id: &str,
        keep_alive_ms: u64,
    ) -> Result<(String, u64, usize, Vec<Value>)> {
        let Some(entry) = self.scrolls.get(scroll_id) else {
            return Err(RsError::IllegalArgument(format!(
                "no search context found for scroll id [{scroll_id}]"
            )));
        };
        let mut guard = entry.value().lock();
        if Instant::now() > guard.expires_at {
            drop(guard);
            drop(entry);
            self.scrolls.remove(scroll_id);
            return Err(RsError::IllegalArgument(format!(
                "scroll context [{scroll_id}] expired"
            )));
        }
        guard.expires_at = Instant::now() + Duration::from_millis(keep_alive_ms.max(5_000));
        let start = guard.cursor.min(guard.hits.len());
        let end = (start + guard.batch_size).min(guard.hits.len());
        let page = guard.hits[start..end].to_vec();
        guard.cursor = end;
        Ok((
            guard.id.clone(),
            guard.total_hits,
            guard.total_shards,
            page,
        ))
    }

    pub fn delete_scroll(&self, scroll_id: &str) -> bool {
        self.scrolls.remove(scroll_id).is_some()
    }

    pub fn gc_expired(&self) {
        let now = Instant::now();
        self.pits.retain(|_, v| now <= v.expires_at);
        self.scrolls.retain(|_, v| now <= v.lock().expires_at);
    }
}
