use dashmap::DashMap;
use hashbrown::HashMap;
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use rs_common::{Result, RsError};
use rs_schema::{AnalysisSettings, IndexMapping};
use rs_storage::{IndexHandle, SegmentReader};
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_FILTER_CACHE_ENTRIES: usize = 65_536;
const MAX_FILTER_CACHE_BYTES: usize = 256 * 1024 * 1024;
const MAX_AGG_CACHE_ENTRIES: usize = 4096;
const MIN_KEEP_ALIVE_MS: u64 = 5_000;
const MAX_KEEP_ALIVE_MS: u64 = 86_400_000; // 24h cap prevents Instant + Duration overflow panics
const MAX_ACTIVE_PITS: usize = 512;
const MAX_ACTIVE_SCROLLS: usize = 256;

fn deadline_from_keep_alive(keep_alive_ms: u64) -> Instant {
    let clamped = keep_alive_ms.clamp(MIN_KEEP_ALIVE_MS, MAX_KEEP_ALIVE_MS);
    let now = Instant::now();
    now.checked_add(Duration::from_millis(clamped))
        .unwrap_or(now + Duration::from_millis(MIN_KEEP_ALIVE_MS))
}

const FILTER_CACHE_SHARDS: usize = 64;

struct CachedFilterEntry {
    bm: Arc<RoaringBitmap>,
    est_bytes: usize,
    last_used: AtomicU64,
}

/// Bounded, sharded segment-level Filter Cache keyed by process-unique `SegmentReader::cache_id`.
/// Uses O(1) atomic entry/byte accounting and single-shard sampled-LRU eviction (never locks all
/// shards on insert and preserves hot filters under high-cardinality workloads).
pub struct SegmentFilterCache {
    shards: [RwLock<HashMap<(u64, u64), CachedFilterEntry>>; FILTER_CACHE_SHARDS],
    count: AtomicUsize,
    approx_bytes: AtomicUsize,
    clock: AtomicU64,
    evict_cursor: AtomicUsize,
}

impl Default for SegmentFilterCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentFilterCache {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(HashMap::with_capacity(64))),
            count: AtomicUsize::new(0),
            approx_bytes: AtomicUsize::new(0),
            clock: AtomicU64::new(1),
            evict_cursor: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn shard_index(seg_cache_id: u64, key_hash: u64) -> usize {
        let mixed = seg_cache_id
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(key_hash);
        ((mixed ^ (mixed >> 32)) as usize) & (FILTER_CACHE_SHARDS - 1)
    }

    pub fn get(&self, seg_cache_id: u64, key_hash: u64) -> Option<Arc<RoaringBitmap>> {
        let idx = Self::shard_index(seg_cache_id, key_hash);
        let guard = self.shards[idx].read();
        guard.get(&(seg_cache_id, key_hash)).map(|e| {
            let tick = self.clock.fetch_add(1, Ordering::Relaxed);
            e.last_used.store(tick, Ordering::Relaxed);
            e.bm.clone()
        })
    }

    fn evict_one_sampled_lru(&self) -> bool {
        let start = self.evict_cursor.fetch_add(1, Ordering::Relaxed);
        for step in 0..FILTER_CACHE_SHARDS {
            let shard_idx = (start + step) & (FILTER_CACHE_SHARDS - 1);
            let mut guard = self.shards[shard_idx].write();
            if guard.is_empty() {
                continue;
            }
            let mut victim: Option<(u64, u64)> = None;
            let mut oldest_tick = u64::MAX;
            for (checked, (k, v)) in guard.iter().enumerate() {
                let tick = v.last_used.load(Ordering::Relaxed);
                if tick < oldest_tick {
                    oldest_tick = tick;
                    victim = Some(*k);
                }
                if checked >= 15 {
                    break;
                }
            }
            if let Some(k) = victim {
                if let Some(removed) = guard.remove(&k) {
                    self.count.fetch_sub(1, Ordering::Relaxed);
                    self.approx_bytes
                        .fetch_sub(removed.est_bytes, Ordering::Relaxed);
                    return true;
                }
            }
        }
        false
    }

    pub fn insert(&self, seg_cache_id: u64, key_hash: u64, bm: Arc<RoaringBitmap>) {
        let est_bytes = bm.serialized_size().saturating_add(96);
        let mut evicted = 0usize;
        while (self.count.load(Ordering::Relaxed) >= MAX_FILTER_CACHE_ENTRIES
            || self
                .approx_bytes
                .load(Ordering::Relaxed)
                .saturating_add(est_bytes)
                > MAX_FILTER_CACHE_BYTES)
            && evicted < 8
        {
            if !self.evict_one_sampled_lru() {
                break;
            }
            evicted += 1;
        }
        let tick = self.clock.fetch_add(1, Ordering::Relaxed);
        let entry = CachedFilterEntry {
            bm,
            est_bytes,
            last_used: AtomicU64::new(tick),
        };
        let idx = Self::shard_index(seg_cache_id, key_hash);
        let mut guard = self.shards[idx].write();
        if let Some(prev) = guard.insert((seg_cache_id, key_hash), entry) {
            if est_bytes >= prev.est_bytes {
                self.approx_bytes
                    .fetch_add(est_bytes - prev.est_bytes, Ordering::Relaxed);
            } else {
                self.approx_bytes
                    .fetch_sub(prev.est_bytes - est_bytes, Ordering::Relaxed);
            }
        } else {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.approx_bytes.fetch_add(est_bytes, Ordering::Relaxed);
        }
    }

    pub fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }
}

/// Global shared filter cache instance used by segment query execution.
pub fn global_filter_cache() -> &'static SegmentFilterCache {
    static CACHE: std::sync::OnceLock<SegmentFilterCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(SegmentFilterCache::new)
}

/// Bounded segment-level Aggregation Request Cache keyed by `(seg.cache_id, seg.deletes_version, req_hash)`.
/// Mirrors Elasticsearch's Shard Request Cache for `size == 0` analytical queries while staying
/// 100% consistent across concurrent deletes (via `deletes_version`) and merges (via `cache_id`).
pub struct SegmentAggCache {
    entries: DashMap<(u64, u64, u64), Arc<crate::agg::AggStateMapCacheEntry>>,
}

impl Default for SegmentAggCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentAggCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::with_capacity(256),
        }
    }

    pub fn get(
        &self,
        seg_cache_id: u64,
        deletes_version: u64,
        key_hash: u64,
    ) -> Option<Arc<crate::agg::AggStateMapCacheEntry>> {
        self.entries
            .get(&(seg_cache_id, deletes_version, key_hash))
            .map(|e| e.value().clone())
    }

    pub fn insert(
        &self,
        seg_cache_id: u64,
        deletes_version: u64,
        key_hash: u64,
        entry: Arc<crate::agg::AggStateMapCacheEntry>,
    ) {
        if self.entries.len() >= MAX_AGG_CACHE_ENTRIES {
            let first_key = self.entries.iter().next().map(|e| *e.key());
            if let Some(first_key) = first_key {
                self.entries.remove(&first_key);
            }
        }
        self.entries
            .insert((seg_cache_id, deletes_version, key_hash), entry);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

pub fn global_agg_cache() -> &'static SegmentAggCache {
    static CACHE: std::sync::OnceLock<SegmentAggCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(SegmentAggCache::new)
}

const MAX_SNAPSHOT_AGG_CACHE_ENTRIES: usize = 2048;

/// Index/snapshot-level merged Aggregation Request Cache (mirrors ES Shard Request Cache).
/// Keyed by a 64-bit hash over `(index_names, [(seg.cache_id, seg.deletes_version)], req_hash)`.
/// Automatically invalidated on ANY insert, update, delete, flush, or merge with zero stale reads.
pub struct SnapshotAggCache {
    entries: DashMap<u64, Arc<crate::agg::AggStateMapCacheEntry>>,
}

impl Default for SnapshotAggCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SnapshotAggCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::with_capacity(256),
        }
    }

    pub fn get(&self, snapshot_key: u64) -> Option<Arc<crate::agg::AggStateMapCacheEntry>> {
        self.entries.get(&snapshot_key).map(|e| e.value().clone())
    }

    pub fn insert(&self, snapshot_key: u64, entry: Arc<crate::agg::AggStateMapCacheEntry>) {
        if self.entries.len() >= MAX_SNAPSHOT_AGG_CACHE_ENTRIES {
            let first_key = self.entries.iter().next().map(|e| *e.key());
            if let Some(first_key) = first_key {
                self.entries.remove(&first_key);
            }
        }
        self.entries.insert(snapshot_key, entry);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

pub fn global_snapshot_agg_cache() -> &'static SnapshotAggCache {
    static CACHE: std::sync::OnceLock<SnapshotAggCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(SnapshotAggCache::new)
}

/// Per-index frozen snapshot stored inside a `PitSession`.
#[derive(Clone)]
pub struct PitIndexSnapshot {
    pub index_name: String,
    pub mapping: Arc<IndexMapping>,
    pub analysis: Arc<AnalysisSettings>,
    pub segments: Vec<Arc<SegmentReader>>,
}

/// Frozen snapshot of segments pinned by a Point-in-Time (`_pit`) handle.
pub struct PitSession {
    pub id: String,
    pub owner: Option<String>,
    pub index_snapshots: Vec<PitIndexSnapshot>,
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
        while self.pits.len() >= MAX_ACTIVE_PITS {
            let oldest = self
                .pits
                .iter()
                .min_by_key(|e| e.value().expires_at)
                .map(|e| e.key().clone());
            match oldest {
                Some(k) => {
                    self.pits.remove(&k);
                }
                None => break,
            }
        }
        let id = format!("pit_{}", Uuid::now_v7().simple());
        let mut snaps = Vec::with_capacity(indices.len());
        for idx in indices {
            let mapping = Arc::new(idx.mapping.read().clone());
            let analysis = Arc::new(idx.analysis.read().clone());
            let mut segs = Vec::new();
            for s in &idx.shards {
                for seg in s.segments_snapshot().iter() {
                    segs.push(seg.clone());
                }
            }
            snaps.push(PitIndexSnapshot {
                index_name: idx.name.clone(),
                mapping,
                analysis,
                segments: segs,
            });
        }
        let session = Arc::new(PitSession {
            id: id.clone(),
            owner,
            index_snapshots: snaps,
            expires_at: deadline_from_keep_alive(keep_alive_ms),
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
        while self.scrolls.len() >= MAX_ACTIVE_SCROLLS {
            let oldest = self
                .scrolls
                .iter()
                .min_by_key(|e| e.value().lock().expires_at)
                .map(|e| e.key().clone());
            match oldest {
                Some(k) => {
                    self.scrolls.remove(&k);
                }
                None => break,
            }
        }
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
                expires_at: deadline_from_keep_alive(keep_alive_ms),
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
        guard.expires_at = deadline_from_keep_alive(keep_alive_ms);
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

    pub fn active_pit_count(&self) -> usize {
        self.pits.len()
    }

    pub fn active_scroll_count(&self) -> usize {
        self.scrolls.len()
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod cache_tests;
