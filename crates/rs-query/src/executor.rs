use crate::agg::{
    AggState, empty_agg_map, execute_segment_aggs, finalize_aggs_with_pipelines, merge_agg_maps,
};
use crate::cache::{PitSession, global_filter_cache};
use crate::dsl::{
    FieldValueFactor, HighlightSpec, KnnRequest, MatchOperator, QueryNode, SearchProfile,
    SearchRequest, SortOrder, SortSpec, SourceFilter,
};
use hashbrown::HashMap;
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use rs_common::{CircuitBreaker, DocId, Result, ShardId};
use rs_schema::{AnalyzerRegistry, FieldType, IndexMapping, eval_numeric_expr};
use rs_storage::{IndexHandle, SegmentReader, ZONEMAP_BLOCK_DOCS, wildcard_match};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrd};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

const BM25_K1: f32 = 1.2;
const BM25_B: f32 = 0.75;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    pub index: String,
    pub id: String,
    pub score: Option<f32>,
    pub sort_values: Vec<Value>,
    pub source: Option<Value>,
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<BTreeMap<String, Vec<Value>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    pub took_ms: u64,
    pub total_shards: usize,
    pub successful_shards: usize,
    pub total_hits: u64,
    pub max_score: Option<f32>,
    pub hits: Vec<SearchHit>,
    pub aggs: BTreeMap<String, Value>,
    pub profile: Option<SearchProfile>,
    #[serde(default)]
    pub scroll_id: Option<String>,
    #[serde(default)]
    pub pit_id: Option<String>,
}

/// Serializable node-local partial result for distributed Scatter-Gather two-phase merging.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistributedPartialResult {
    pub total_shards: usize,
    pub successful_shards: usize,
    pub total_hits: u64,
    pub max_score: Option<f32>,
    pub hits: Vec<SearchHit>,
    pub agg_states: BTreeMap<String, AggState>,
    pub profile: SearchProfile,
}

impl SearchResponse {
    pub fn to_es_json(&self) -> Value {
        let hits_arr: Vec<Value> = self
            .hits
            .iter()
            .map(|h| {
                let mut m = Map::new();
                m.insert("_index".into(), json!(h.index));
                m.insert("_id".into(), json!(h.id));
                match h.score {
                    Some(s) => {
                        m.insert("_score".into(), json!(s));
                    }
                    None => {
                        m.insert("_score".into(), Value::Null);
                    }
                }
                if let Some(src) = &h.source {
                    m.insert("_source".into(), src.clone());
                }
                if !h.sort_values.is_empty() {
                    m.insert("sort".into(), json!(h.sort_values));
                }
                if let Some(hl) = &h.highlight {
                    m.insert("highlight".into(), json!(hl));
                }
                if let Some(sf) = &h.fields {
                    m.insert("fields".into(), json!(sf));
                }
                Value::Object(m)
            })
            .collect();

        let mut root = Map::new();
        if let Some(sid) = &self.scroll_id {
            root.insert("_scroll_id".into(), json!(sid));
        }
        if let Some(pid) = &self.pit_id {
            root.insert("pit_id".into(), json!(pid));
        }
        root.insert("took".into(), json!(self.took_ms));
        root.insert("timed_out".into(), json!(false));
        root.insert(
            "_shards".into(),
            json!({
                "total": self.total_shards,
                "successful": self.successful_shards,
                "skipped": 0,
                "failed": 0
            }),
        );
        root.insert(
            "hits".into(),
            json!({
                "total": {
                    "value": self.total_hits,
                    "relation": "eq"
                },
                "max_score": self.max_score,
                "hits": hits_arr
            }),
        );
        if !self.aggs.is_empty() {
            root.insert("aggregations".into(), json!(self.aggs));
        }
        if let Some(prof) = &self.profile {
            root.insert("profile".into(), json!(prof));
        }
        Value::Object(root)
    }
}

#[derive(Debug, Clone)]
enum SortKey {
    Score(f32),
    I64(i64),
    F64(f64),
    Str(String),
    Missing,
}

impl SortKey {
    fn to_json(&self) -> Value {
        match self {
            SortKey::Score(s) => json!(s),
            SortKey::I64(i) => json!(i),
            SortKey::F64(f) => json!(f),
            SortKey::Str(s) => json!(s),
            SortKey::Missing => Value::Null,
        }
    }

    fn from_json(v: &Value) -> Self {
        match v {
            Value::Null => SortKey::Missing,
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    SortKey::I64(i)
                } else {
                    SortKey::F64(n.as_f64().unwrap_or(0.0))
                }
            }
            Value::String(s) => SortKey::Str(s.clone()),
            _ => SortKey::Missing,
        }
    }

    fn cmp_with(&self, other: &Self, order: SortOrder) -> Ordering {
        match (self, other) {
            (SortKey::Missing, SortKey::Missing) => Ordering::Equal,
            (SortKey::Missing, _) => Ordering::Greater,
            (_, SortKey::Missing) => Ordering::Less,
            (SortKey::Score(a), SortKey::Score(b)) => cmp_f64(*a as f64, *b as f64, order),
            (SortKey::I64(a), SortKey::I64(b)) => match order {
                SortOrder::Asc => a.cmp(b),
                SortOrder::Desc => b.cmp(a),
            },
            (SortKey::F64(a), SortKey::F64(b)) => cmp_f64(*a, *b, order),
            (SortKey::I64(a), SortKey::F64(b)) => cmp_f64(*a as f64, *b, order),
            (SortKey::F64(a), SortKey::I64(b)) => cmp_f64(*a, *b as f64, order),
            (SortKey::Str(a), SortKey::Str(b)) => match order {
                SortOrder::Asc => a.cmp(b),
                SortOrder::Desc => b.cmp(a),
            },
            _ => Ordering::Equal,
        }
    }
}

fn cmp_f64(a: f64, b: f64, order: SortOrder) -> Ordering {
    let ord = a.partial_cmp(&b).unwrap_or(Ordering::Equal);
    match order {
        SortOrder::Asc => ord,
        SortOrder::Desc => ord.reverse(),
    }
}

struct CandidateHit {
    index: String,
    seg: Arc<SegmentReader>,
    doc_id: DocId,
    score: f32,
    sort_keys: Vec<SortKey>,
}

struct SegmentWork {
    index_name: String,
    _shard_id: ShardId,
    mapping: Arc<IndexMapping>,
    seg: Arc<SegmentReader>,
}

struct ExecCounters {
    zm_skipped_blocks: AtomicUsize,
    bmw_skipped_blocks: AtomicUsize,
    filter_cache_hits: AtomicUsize,
}

impl Default for ExecCounters {
    fn default() -> Self {
        Self {
            zm_skipped_blocks: AtomicUsize::new(0),
            bmw_skipped_blocks: AtomicUsize::new(0),
            filter_cache_hits: AtomicUsize::new(0),
        }
    }
}

struct SegmentExecOutput {
    pruned: bool,
    zm_skipped_blocks: usize,
    bmw_skipped_blocks: usize,
    filter_cache_hits: usize,
    scanned_docs: u64,
    total_hits: u64,
    max_score: Option<f32>,
    candidates: Vec<CandidateHit>,
    aggs: BTreeMap<String, AggState>,
    query_us: u64,
    agg_us: u64,
}

/// Executes a search request across one or more target indices (supports Hybrid BM25 + Vector RRF).
pub fn execute_search(indices: &[Arc<IndexHandle>], req: &SearchRequest) -> Result<SearchResponse> {
    execute_search_with_breaker(indices, req, None)
}

pub fn execute_search_with_breaker(
    indices: &[Arc<IndexHandle>],
    req: &SearchRequest,
    breaker: Option<&Arc<CircuitBreaker>>,
) -> Result<SearchResponse> {
    let start = Instant::now();
    let partial = execute_search_partial(indices, req, breaker)?;
    Ok(finalize_partial_results(vec![partial], req, start.elapsed().as_millis() as u64))
}

/// Executes a search against a frozen Point-in-Time (`_pit`) snapshot.
pub fn execute_search_on_pit(
    pit: &PitSession,
    req: &SearchRequest,
    breaker: Option<&Arc<CircuitBreaker>>,
) -> Result<SearchResponse> {
    let start = Instant::now();
    let mut work = Vec::new();
    for (idx_name, mapping, segs) in &pit.index_snapshots {
        for seg in segs {
            work.push(SegmentWork {
                index_name: idx_name.clone(),
                _shard_id: 0,
                mapping: mapping.clone(),
                seg: seg.clone(),
            });
        }
    }
    let partial = execute_segment_work(work, pit.index_snapshots.len().max(1), req, breaker)?;
    let mut resp =
        finalize_partial_results(vec![partial], req, start.elapsed().as_millis() as u64);
    resp.pit_id = Some(pit.id.clone());
    Ok(resp)
}

/// Executes search locally on the provided indices and returns a serializable `DistributedPartialResult`
/// ready for cross-node Coordinator merging.
pub fn execute_search_partial(
    indices: &[Arc<IndexHandle>],
    req: &SearchRequest,
    breaker: Option<&Arc<CircuitBreaker>>,
) -> Result<DistributedPartialResult> {
    let total_shards: usize = indices.iter().map(|i| i.shards.len()).sum();
    let mut work: Vec<SegmentWork> = Vec::new();
    for idx in indices {
        let mapping = Arc::new(idx.mapping.read().clone());
        for shard in &idx.shards {
            let snap = shard.segments_snapshot();
            for seg in snap.iter() {
                work.push(SegmentWork {
                    index_name: idx.name.clone(),
                    _shard_id: shard.shard_id,
                    mapping: mapping.clone(),
                    seg: seg.clone(),
                });
            }
        }
    }
    execute_segment_work(work, total_shards, req, breaker)
}

/// Merges partial results from multiple cluster nodes into the final ES `SearchResponse`.
pub fn finalize_partial_results(
    partials: Vec<DistributedPartialResult>,
    req: &SearchRequest,
    took_ms: u64,
) -> SearchResponse {
    let mut total_shards = 0usize;
    let mut successful_shards = 0usize;
    let mut total_hits = 0u64;
    let mut max_score: Option<f32> = None;
    let mut all_hits: Vec<SearchHit> = Vec::new();
    let mut merged_aggs = empty_agg_map(&req.aggs);
    let mut prof = SearchProfile::default();

    for p in partials {
        total_shards += p.total_shards;
        successful_shards += p.successful_shards;
        total_hits += p.total_hits;
        if let Some(ms) = p.max_score {
            max_score = Some(max_score.map(|prev| prev.max(ms)).unwrap_or(ms));
        }
        all_hits.extend(p.hits);
        merge_agg_maps(&mut merged_aggs, p.agg_states);

        prof.total_segments += p.profile.total_segments;
        prof.pruned_segments += p.profile.pruned_segments;
        prof.zonemap_skipped_blocks += p.profile.zonemap_skipped_blocks;
        prof.bmw_skipped_blocks += p.profile.bmw_skipped_blocks;
        prof.filter_cache_hits += p.profile.filter_cache_hits;
        prof.scanned_docs += p.profile.scanned_docs;
        prof.query_time_us += p.profile.query_time_us;
        prof.agg_time_us += p.profile.agg_time_us;
        prof.fetch_time_us += p.profile.fetch_time_us;
    }

    // Deduplicate hits by (index, id) in case replicas overlap, keeping highest score.
    let mut seen: HashMap<(String, String), usize> = HashMap::with_capacity(all_hits.len());
    let mut deduped: Vec<SearchHit> = Vec::with_capacity(all_hits.len());
    for h in all_hits {
        let key = (h.index.clone(), h.id.clone());
        if let Some(&idx) = seen.get(&key) {
            if h.score.unwrap_or(0.0) > deduped[idx].score.unwrap_or(0.0) {
                deduped[idx] = h;
            }
        } else {
            seen.insert(key, deduped.len());
            deduped.push(h);
        }
    }

    // Global sort across all nodes.
    let has_custom_sort = !req.sort.is_empty();
    deduped.sort_by(|a, b| compare_search_hits(a, b, &req.sort));

    // Apply `search_after` cursor filter if specified.
    if let Some(after_vals) = &req.search_after {
        let after_keys: Vec<SortKey> = after_vals.iter().map(SortKey::from_json).collect();
        deduped.retain(|h| {
            let h_keys: Vec<SortKey> = h.sort_values.iter().map(SortKey::from_json).collect();
            compare_sort_key_slices(&h_keys, &after_keys, &req.sort) == Ordering::Greater
        });
    }

    let final_hits: Vec<SearchHit> = deduped
        .into_iter()
        .skip(if req.search_after.is_some() { 0 } else { req.from })
        .take(req.size)
        .collect();

    let aggs_json = finalize_aggs_with_pipelines(&merged_aggs);

    SearchResponse {
        took_ms,
        total_shards,
        successful_shards,
        total_hits,
        max_score: if has_custom_sort { None } else { max_score },
        hits: final_hits,
        aggs: aggs_json,
        profile: if req.profile { Some(prof) } else { None },
        scroll_id: None,
        pit_id: None,
    }
}

fn execute_segment_work(
    work: Vec<SegmentWork>,
    total_shards: usize,
    req: &SearchRequest,
    breaker: Option<&Arc<CircuitBreaker>>,
) -> Result<DistributedPartialResult> {
    // Circuit breaker check for memory reservation proportional to requested window + aggs.
    let est_bytes = (req.from.saturating_add(req.size).min(100_000)) * 256
        + req.aggs.len() * 64 * 1024;
    let _guard = if let Some(cb) = breaker {
        Some(cb.reserve(est_bytes, "search_execution")?)
    } else {
        None
    };

    let total_segments = work.len();
    let needed_top = if req.search_after.is_some() {
        (req.size * 4).max(200)
    } else {
        req.from.saturating_add(req.size)
    };
    let highlight_terms = if req.highlight.is_some() {
        collect_query_highlight_terms(&req.query)
    } else {
        Vec::new()
    };

    // Execute every segment concurrently via Rayon.
    let seg_outputs: Vec<SegmentExecOutput> = work
        .into_par_iter()
        .map(|w| execute_on_segment(w, req, needed_top))
        .collect();

    let mut prof = SearchProfile {
        total_segments,
        ..Default::default()
    };
    let mut total_hits = 0u64;
    let mut max_score: Option<f32> = None;
    let mut all_candidates: Vec<CandidateHit> = Vec::new();
    let mut merged_aggs = empty_agg_map(&req.aggs);

    for out in seg_outputs {
        if out.pruned {
            prof.pruned_segments += 1;
        }
        prof.zonemap_skipped_blocks += out.zm_skipped_blocks;
        prof.bmw_skipped_blocks += out.bmw_skipped_blocks;
        prof.filter_cache_hits += out.filter_cache_hits;
        prof.scanned_docs += out.scanned_docs;
        prof.query_time_us += out.query_us;
        prof.agg_time_us += out.agg_us;

        total_hits += out.total_hits;
        if let Some(ms) = out.max_score {
            max_score = Some(max_score.map(|prev| prev.max(ms)).unwrap_or(ms));
        }
        all_candidates.extend(out.candidates);
        merge_agg_maps(&mut merged_aggs, out.aggs);
    }

    all_candidates.sort_by(|a, b| compare_candidates(a, b, &req.sort));
    if let Some(after_vals) = &req.search_after {
        let after_keys: Vec<SortKey> = after_vals.iter().map(SortKey::from_json).collect();
        all_candidates.retain(|c| {
            compare_sort_key_slices(&c.sort_keys, &after_keys, &req.sort) == Ordering::Greater
        });
    }

    // Late Materialization (Fetch phase): decompress `_source` ONLY for top candidates.
    let fetch_start = Instant::now();
    let fetch_limit = if req.search_after.is_some() {
        req.size
    } else {
        req.from.saturating_add(req.size)
    };
    let mut hits = Vec::with_capacity(fetch_limit.min(all_candidates.len()));
    let has_custom_sort = !req.sort.is_empty();

    for cand in all_candidates.into_iter().take(fetch_limit) {
        let id = cand
            .seg
            .doc_id_str(cand.doc_id)
            .unwrap_or_default()
            .to_string();

        let need_raw = !matches!(req.source_filter, SourceFilter::None)
            || req.highlight.is_some()
            || !req.script_fields.is_empty();
        let raw_val = if need_raw {
            cand.seg
                .doc_source_bytes(cand.doc_id)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        } else {
            None
        };

        let highlight = match (&req.highlight, &raw_val) {
            (Some(hl_spec), Some(val)) => build_highlights(val, hl_spec, &highlight_terms),
            _ => None,
        };

        let fields = if !req.script_fields.is_empty() {
            if let Some(val) = &raw_val {
                let mut f_map = BTreeMap::new();
                for (fname, spec) in &req.script_fields {
                    if let Ok(num) = eval_numeric_expr(&spec.source, val, &spec.params) {
                        f_map.insert(fname.clone(), vec![json!(num)]);
                    }
                }
                if f_map.is_empty() { None } else { Some(f_map) }
            } else {
                None
            }
        } else {
            None
        };

        let source = match (&req.source_filter, raw_val) {
            (SourceFilter::None, _) => None,
            (SourceFilter::All, v) => v,
            (SourceFilter::Patterns { includes, excludes }, Some(v)) => {
                Some(apply_source_filter(v, includes, excludes))
            }
            _ => None,
        };

        let sort_values = if has_custom_sort {
            cand.sort_keys.iter().map(|k| k.to_json()).collect()
        } else {
            Vec::new()
        };

        hits.push(SearchHit {
            index: cand.index,
            id,
            score: if has_custom_sort {
                None
            } else {
                Some(cand.score)
            },
            sort_values,
            source,
            highlight,
            fields,
        });
    }
    prof.fetch_time_us = fetch_start.elapsed().as_micros() as u64;

    Ok(DistributedPartialResult {
        total_shards,
        successful_shards: total_shards,
        total_hits,
        max_score: if has_custom_sort { None } else { max_score },
        hits,
        agg_states: merged_aggs,
        profile: prof,
    })
}

pub fn execute_count(
    indices: &[Arc<IndexHandle>],
    query: &QueryNode,
    now_ms: i64,
) -> Result<(u64, usize)> {
    let total_shards: usize = indices.iter().map(|i| i.shards.len()).sum();
    let mut work = Vec::new();
    for idx in indices {
        let mapping = Arc::new(idx.mapping.read().clone());
        for shard in &idx.shards {
            for seg in shard.segments_snapshot().iter() {
                work.push((mapping.clone(), seg.clone()));
            }
        }
    }
    let count: u64 = work
        .into_par_iter()
        .map(|(mapping, seg)| {
            if can_prune_segment(query, &seg, &mapping, now_ms) {
                return 0u64;
            }
            let counters = ExecCounters::default();
            let bm = eval_filter_bitmap(query, &seg, &mapping, now_ms, &counters);
            bm.len()
        })
        .sum();
    Ok((count, total_shards))
}

pub fn collect_matching_doc_ids(
    indices: &[Arc<IndexHandle>],
    query: &QueryNode,
    now_ms: i64,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let counters = ExecCounters::default();
    for idx in indices {
        let mapping = idx.mapping.read().clone();
        for shard in &idx.shards {
            for seg in shard.segments_snapshot().iter() {
                if can_prune_segment(query, seg, &mapping, now_ms) {
                    continue;
                }
                let bm = eval_filter_bitmap(query, seg, &mapping, now_ms, &counters);
                for doc_id in bm.iter() {
                    if let Some(id) = seg.doc_id_str(doc_id) {
                        out.push((idx.name.clone(), id.to_string()));
                    }
                }
            }
        }
    }
    out
}

fn execute_on_segment(w: SegmentWork, req: &SearchRequest, needed_top: usize) -> SegmentExecOutput {
    let q_start = Instant::now();
    let counters = ExecCounters::default();

    // 1. Segment-level ZoneMap & Bloom Filter pruning (skip when top-level knn is present without query pruning)
    let can_prune = req.knn.is_none()
        && (w.seg.live_docs_count() == 0
            || can_prune_segment(&req.query, &w.seg, &w.mapping, req.now_ms));

    if can_prune || w.seg.live_docs_count() == 0 {
        return SegmentExecOutput {
            pruned: true,
            zm_skipped_blocks: 0,
            bmw_skipped_blocks: 0,
            filter_cache_hits: 0,
            scanned_docs: 0,
            total_hits: 0,
            max_score: None,
            candidates: Vec::new(),
            aggs: empty_agg_map(&req.aggs),
            query_us: q_start.elapsed().as_micros() as u64,
            agg_us: 0,
        };
    }

    // 2. Hybrid BM25 + Vector kNN RRF path or standard path
    let (matched_docs, scores_opt): (Vec<DocId>, Option<Vec<f32>>) = if let Some(knn_req) = &req.knn
    {
        let knn_scored = eval_knn_scored(knn_req, &w.seg, &w.mapping, req.now_ms, &counters);
        let fused = if req.has_explicit_query {
            let bm25_scored = eval_scored(&req.query, &w.seg, &w.mapping, req.now_ms, &counters, None);
            let rank_k = req
                .rank_rrf
                .as_ref()
                .map(|r| r.rank_constant)
                .unwrap_or(60) as f32;
            fuse_rrf(bm25_scored, knn_scored, rank_k)
        } else {
            knn_scored
        };
        let mut docs = Vec::with_capacity(fused.len());
        let mut sc = Vec::with_capacity(fused.len());
        for (d, s) in fused {
            docs.push(d);
            sc.push(s);
        }
        (docs, Some(sc))
    } else {
        let need_scores = req.sort.is_empty() && needed_top > 0;
        if need_scores {
            // Enable Block-Max WAND early block skipping when no aggs & track_total_hits is false
            // OR on single-term/multi-term fast top-k path!
            let bmw_top_k = if req.aggs.is_empty() && !req.track_total_hits {
                Some(needed_top)
            } else {
                None
            };
            let scored = eval_scored(
                &req.query,
                &w.seg,
                &w.mapping,
                req.now_ms,
                &counters,
                bmw_top_k,
            );
            let mut docs = Vec::with_capacity(scored.len());
            let mut scores = Vec::with_capacity(scored.len());
            for (d, s) in scored {
                docs.push(d);
                scores.push(s);
            }
            (docs, Some(scores))
        } else {
            let bm = eval_filter_bitmap(&req.query, &w.seg, &w.mapping, req.now_ms, &counters);
            let docs: Vec<DocId> = bm.iter().collect();
            (docs, None)
        }
    };

    let query_us = q_start.elapsed().as_micros() as u64;
    let total_hits = matched_docs.len() as u64;

    // 3. Columnar Batch Aggregations over matched docs.
    let agg_start = Instant::now();
    let aggs = if !req.aggs.is_empty() && !matched_docs.is_empty() {
        let eval_fn = |q: &QueryNode, s: &SegmentReader, m: &IndexMapping, now: i64| {
            eval_filter_bitmap(q, s, m, now, &counters)
        };
        execute_segment_aggs(
            &w.index_name,
            &req.aggs,
            &w.seg,
            &matched_docs,
            &w.mapping,
            req.now_ms,
            &eval_fn,
        )
    } else {
        empty_agg_map(&req.aggs)
    };
    let agg_us = agg_start.elapsed().as_micros() as u64;

    // 4. Local Top-K candidate selection without touching `_source`.
    let mut max_score: Option<f32> = None;
    let mut candidates = Vec::new();
    if needed_top > 0 && !matched_docs.is_empty() {
        if let Some(scores) = scores_opt {
            let mut pairs: Vec<(DocId, f32)> = matched_docs
                .iter()
                .copied()
                .zip(scores.into_iter())
                .collect();
            for &(_, s) in &pairs {
                max_score = Some(max_score.map(|m| m.max(s)).unwrap_or(s));
            }
            if pairs.len() > needed_top {
                pairs.select_nth_unstable_by(needed_top, |a, b| {
                    b.1.partial_cmp(&a.1)
                        .unwrap_or(Ordering::Equal)
                        .then_with(|| a.0.cmp(&b.0))
                });
                pairs.truncate(needed_top);
            }
            candidates.reserve(pairs.len());
            for (doc_id, score) in pairs {
                candidates.push(CandidateHit {
                    index: w.index_name.clone(),
                    seg: w.seg.clone(),
                    doc_id,
                    score,
                    sort_keys: Vec::new(),
                });
            }
        } else {
            let mut local: Vec<CandidateHit> = matched_docs
                .iter()
                .map(|&doc_id| {
                    let sort_keys = extract_sort_keys(&w.seg, doc_id, 1.0, &req.sort);
                    CandidateHit {
                        index: w.index_name.clone(),
                        seg: w.seg.clone(),
                        doc_id,
                        score: 1.0,
                        sort_keys,
                    }
                })
                .collect();
            if local.len() > needed_top {
                local.select_nth_unstable_by(needed_top, |a, b| {
                    compare_candidates(a, b, &req.sort)
                });
                local.truncate(needed_top);
            }
            candidates = local;
        }
    }

    SegmentExecOutput {
        pruned: false,
        zm_skipped_blocks: counters.zm_skipped_blocks.load(AtomicOrd::Relaxed),
        bmw_skipped_blocks: counters.bmw_skipped_blocks.load(AtomicOrd::Relaxed),
        filter_cache_hits: counters.filter_cache_hits.load(AtomicOrd::Relaxed),
        scanned_docs: w.seg.doc_count as u64,
        total_hits,
        max_score,
        candidates,
        aggs,
        query_us,
        agg_us,
    }
}

/// Reciprocal Rank Fusion (RRF): combines BM25 lexical ranking and HNSW vector ranking seamlessly.
fn fuse_rrf(
    mut lexical: Vec<(DocId, f32)>,
    mut vector: Vec<(DocId, f32)>,
    rank_constant: f32,
) -> Vec<(DocId, f32)> {
    lexical.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal));
    vector.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal));

    let mut fused: HashMap<DocId, f32> = HashMap::with_capacity(lexical.len() + vector.len());
    for (rank, (doc_id, _)) in lexical.into_iter().enumerate() {
        *fused.entry(doc_id).or_insert(0.0) += 1.0 / (rank_constant + (rank as f32 + 1.0));
    }
    for (rank, (doc_id, _)) in vector.into_iter().enumerate() {
        *fused.entry(doc_id).or_insert(0.0) += 1.0 / (rank_constant + (rank as f32 + 1.0));
    }
    fused.into_iter().collect()
}

fn eval_knn_scored(
    knn: &KnnRequest,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    counters: &ExecCounters,
) -> Vec<(DocId, f32)> {
    let Some(hnsw) = seg.vector_index(&knn.field) else {
        return Vec::new();
    };
    let allowed = if let Some(filter_q) = &knn.filter {
        eval_filter_bitmap(filter_q, seg, mapping, now_ms, counters)
    } else {
        live_docs_bitmap(seg)
    };
    match hnsw.search(&knn.query_vector, knn.k, knn.num_candidates, &allowed) {
        Ok(res) => res
            .into_iter()
            .map(|(d, sc)| (d, sc * knn.boost))
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn can_prune_segment(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
) -> bool {
    match query {
        QueryNode::MatchNone => true,
        QueryNode::MatchAll { .. } => false,
        QueryNode::Exists { field } => !seg.has_field(field),
        QueryNode::Term { field, value, .. } => {
            if let Some(s) = value.as_str() {
                let ft = mapping.resolve_field(field).and_then(|f| f.field_type);
                if matches!(ft, Some(FieldType::Keyword) | Some(FieldType::Ip) | None) {
                    if seg.zonemap.keyword_blooms.contains_key(field)
                        && !seg.may_match_keyword(field, s)
                    {
                        return true;
                    }
                }
            }
            if let Some(i) = value.as_i64() {
                if seg.zonemap.i64_zones.contains_key(field)
                    && !seg.may_match_i64_range(field, Some(i), Some(i))
                {
                    return true;
                }
            }
            false
        }
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => {
            if seg.zonemap.i64_zones.contains_key(field) {
                let lo = gte
                    .as_ref()
                    .and_then(|b| b.as_i64(now_ms, false))
                    .or_else(|| gt.as_ref().and_then(|b| b.as_i64(now_ms, true)).map(|v| v + 1));
                let hi = lte
                    .as_ref()
                    .and_then(|b| b.as_i64(now_ms, true))
                    .or_else(|| lt.as_ref().and_then(|b| b.as_i64(now_ms, false)).map(|v| v - 1));
                return !seg.may_match_i64_range(field, lo, hi);
            }
            if seg.zonemap.f64_zones.contains_key(field) {
                let lo = gte
                    .as_ref()
                    .or(gt.as_ref())
                    .and_then(|b| b.as_f64(now_ms, false));
                let hi = lte
                    .as_ref()
                    .or(lt.as_ref())
                    .and_then(|b| b.as_f64(now_ms, true));
                return !seg.may_match_f64_range(field, lo, hi);
            }
            !seg.has_field(field)
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            minimum_should_match,
            ..
        } => {
            if must
                .iter()
                .chain(filter.iter())
                .any(|c| can_prune_segment(c, seg, mapping, now_ms))
            {
                return true;
            }
            let min_should = minimum_should_match.unwrap_or(
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                },
            );
            if min_should > 0 && !should.is_empty() {
                let possible = should
                    .iter()
                    .filter(|c| !can_prune_segment(c, seg, mapping, now_ms))
                    .count();
                if possible < min_should {
                    return true;
                }
            }
            false
        }
        QueryNode::ConstantScore { filter, .. } => can_prune_segment(filter, seg, mapping, now_ms),
        QueryNode::Knn(knn) => seg.vector_index(&knn.field).is_none(),
        _ => false,
    }
}

fn live_docs_bitmap(seg: &SegmentReader) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    bm.insert_range(0..seg.doc_count);
    let del = seg.deleted_bitmap_clone();
    bm -= &del;
    bm
}

fn filter_cache_key(query: &QueryNode) -> Option<u64> {
    match query {
        QueryNode::Term { .. } | QueryNode::Exists { .. } | QueryNode::Range { .. } => {
            serde_json::to_vec(query).ok().map(|b| xxh3_64(&b))
        }
        _ => None,
    }
}

fn eval_filter_bitmap(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    counters: &ExecCounters,
) -> RoaringBitmap {
    let live = live_docs_bitmap(seg);
    let mut bm = eval_filter_raw(query, seg, mapping, now_ms, &live, counters);
    bm &= &live;
    bm
}

fn eval_filter_raw(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    live: &RoaringBitmap,
    counters: &ExecCounters,
) -> RoaringBitmap {
    // Check immutable segment-level Filter Cache for repeated Term / Range / Exists filters.
    if let Some(key) = filter_cache_key(query) {
        let cache = global_filter_cache();
        if let Some(cached) = cache.get(seg.segment_id, key) {
            counters.filter_cache_hits.fetch_add(1, AtomicOrd::Relaxed);
            return (*cached).clone();
        }
        let computed = eval_filter_uncached(query, seg, mapping, now_ms, live, counters);
        cache.insert(seg.segment_id, key, Arc::new(computed.clone()));
        return computed;
    }
    eval_filter_uncached(query, seg, mapping, now_ms, live, counters)
}

fn eval_filter_uncached(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    live: &RoaringBitmap,
    counters: &ExecCounters,
) -> RoaringBitmap {
    match query {
        QueryNode::MatchAll { .. } => live.clone(),
        QueryNode::MatchNone => RoaringBitmap::new(),
        QueryNode::Exists { field } => posting_to_bitmap(seg.term_postings("_field_names", field)),
        QueryNode::Ids { values, .. } => {
            let set: hashbrown::HashSet<&str> = values.iter().map(|s| s.as_str()).collect();
            let mut bm = RoaringBitmap::new();
            for d in live.iter() {
                if let Some(id) = seg.doc_id_str(d) {
                    if set.contains(id) {
                        bm.insert(d);
                    }
                }
            }
            bm
        }
        QueryNode::Term { field, value, .. } => eval_term_bitmap(field, value, seg, live, now_ms),
        QueryNode::Terms { field, values, .. } => {
            let mut bm = RoaringBitmap::new();
            for v in values {
                bm |= eval_term_bitmap(field, v, seg, live, now_ms);
            }
            bm
        }
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => eval_range_bitmap(field, gte, gt, lte, lt, seg, live, now_ms, counters),
        QueryNode::Prefix { field, value, .. } => {
            let mut bm = RoaringBitmap::new();
            for (_, off) in seg.terms_with_prefix(field, value) {
                bm |= posting_to_bitmap(seg.postings_at_offset(field, off));
            }
            bm
        }
        QueryNode::Wildcard { field, value, .. } => {
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(field) {
                if wildcard_match(value, &term) {
                    bm |= posting_to_bitmap(seg.postings_at_offset(field, off));
                }
            }
            bm
        }
        QueryNode::Regexp { field, value, .. } => {
            let Ok(re) = Regex::new(&format!("^(?:{value})$")) else {
                return RoaringBitmap::new();
            };
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(field) {
                if re.is_match(&term) {
                    bm |= posting_to_bitmap(seg.postings_at_offset(field, off));
                }
            }
            bm
        }
        QueryNode::Fuzzy {
            field,
            value,
            fuzziness,
            ..
        } => {
            let target = value.to_lowercase();
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(field) {
                if levenshtein_bounded(&target, &term, *fuzziness) <= *fuzziness {
                    bm |= posting_to_bitmap(seg.postings_at_offset(field, off));
                }
            }
            bm
        }
        QueryNode::Match {
            field,
            query,
            operator,
            analyzer,
            ..
        } => {
            let an = resolve_search_analyzer(field, analyzer.as_deref(), mapping);
            let tokens = AnalyzerRegistry::analyze(&an, query);
            if tokens.is_empty() {
                return RoaringBitmap::new();
            }
            match operator {
                MatchOperator::Or => {
                    let mut bm = RoaringBitmap::new();
                    for t in tokens {
                        bm |= posting_to_bitmap(seg.term_postings(field, &t.text));
                    }
                    bm
                }
                MatchOperator::And => {
                    let mut iter = tokens.into_iter();
                    let first = iter.next().unwrap();
                    let mut bm = posting_to_bitmap(seg.term_postings(field, &first.text));
                    for t in iter {
                        if bm.is_empty() {
                            break;
                        }
                        bm &= posting_to_bitmap(seg.term_postings(field, &t.text));
                    }
                    bm
                }
            }
        }
        QueryNode::MatchPhrase {
            field,
            query,
            slop,
            analyzer,
            ..
        } => eval_phrase_docs(field, query, *slop, analyzer.as_deref(), seg, mapping)
            .into_iter()
            .map(|(d, _)| d)
            .collect(),
        QueryNode::MultiMatch {
            query,
            fields,
            operator,
            is_phrase,
            ..
        } => {
            let target_fields = expand_target_fields(fields, mapping);
            let mut bm = RoaringBitmap::new();
            for (f, _) in target_fields {
                let sub = if *is_phrase {
                    QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: 1.0,
                    }
                } else {
                    QueryNode::Match {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: 1.0,
                    }
                };
                bm |= eval_filter_raw(&sub, seg, mapping, now_ms, live, counters);
            }
            bm
        }
        QueryNode::QueryString {
            query,
            default_field,
            fields,
            default_operator,
            ..
        } => {
            let parsed = parse_query_string_to_node(
                query,
                default_field.as_deref(),
                fields,
                *default_operator,
                mapping,
            );
            eval_filter_raw(&parsed, seg, mapping, now_ms, live, counters)
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            must_not,
            minimum_should_match,
            ..
        } => {
            let mut bm: Option<RoaringBitmap> = None;
            for clause in must.iter().chain(filter.iter()) {
                let c_bm = eval_filter_raw(clause, seg, mapping, now_ms, live, counters);
                bm = Some(match bm {
                    Some(prev) => prev & c_bm,
                    None => c_bm,
                });
                if bm.as_ref().unwrap().is_empty() {
                    return RoaringBitmap::new();
                }
            }

            let min_should = minimum_should_match.unwrap_or(
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                },
            );
            if !should.is_empty() && min_should > 0 {
                if min_should == 1 {
                    let mut union = RoaringBitmap::new();
                    for s in should {
                        union |= eval_filter_raw(s, seg, mapping, now_ms, live, counters);
                    }
                    bm = Some(match bm {
                        Some(prev) => prev & union,
                        None => union,
                    });
                } else {
                    let mut counts: HashMap<DocId, usize> = HashMap::new();
                    for s in should {
                        let s_bm = eval_filter_raw(s, seg, mapping, now_ms, live, counters);
                        for d in s_bm.iter() {
                            *counts.entry(d).or_insert(0) += 1;
                        }
                    }
                    let met: RoaringBitmap = counts
                        .into_iter()
                        .filter_map(|(d, c)| if c >= min_should { Some(d) } else { None })
                        .collect();
                    bm = Some(match bm {
                        Some(prev) => prev & met,
                        None => met,
                    });
                }
            }

            let mut final_bm = bm.unwrap_or_else(|| live.clone());
            for mn in must_not {
                let mn_bm = eval_filter_raw(mn, seg, mapping, now_ms, live, counters);
                final_bm -= mn_bm;
            }
            final_bm
        }
        QueryNode::ConstantScore { filter, .. } => {
            eval_filter_raw(filter, seg, mapping, now_ms, live, counters)
        }
        QueryNode::DisMax { queries, .. } => {
            let mut bm = RoaringBitmap::new();
            for q in queries {
                bm |= eval_filter_raw(q, seg, mapping, now_ms, live, counters);
            }
            bm
        }
        QueryNode::Boosting { positive, .. } => {
            eval_filter_raw(positive, seg, mapping, now_ms, live, counters)
        }
        QueryNode::FunctionScore { query, .. } => {
            eval_filter_raw(query, seg, mapping, now_ms, live, counters)
        }
        QueryNode::Nested { path, query, .. } => {
            // Coarse candidate filtering via flattened fields, then exact per-element nested verification!
            let coarse = eval_filter_raw(query, seg, mapping, now_ms, live, counters);
            let mut exact = RoaringBitmap::new();
            for d in coarse.iter() {
                if let Ok(raw) = seg.doc_source_bytes(d) {
                    if let Ok(doc_val) = serde_json::from_slice::<Value>(&raw) {
                        if match_nested_in_doc(&doc_val, path, query, now_ms) {
                            exact.insert(d);
                        }
                    }
                }
            }
            exact
        }
        QueryNode::Knn(knn) => eval_knn_scored(knn, seg, mapping, now_ms, counters)
            .into_iter()
            .map(|(d, _)| d)
            .collect(),
    }
}

/// Evaluates nested query against each isolated element in `doc[path]` array so fields from
/// different elements never falsely match each other!
fn match_nested_in_doc(doc: &Value, path: &str, query: &QueryNode, now_ms: i64) -> bool {
    let mut cur = doc;
    for part in path.split('.') {
        match cur.get(part) {
            Some(v) => cur = v,
            None => return false,
        }
    }
    let elements: Vec<&Value> = match cur {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(_) => vec![cur],
        _ => return false,
    };
    elements
        .into_iter()
        .any(|elem| eval_query_on_json_element(elem, path, query, now_ms))
}

fn eval_query_on_json_element(elem: &Value, prefix: &str, query: &QueryNode, now_ms: i64) -> bool {
    let get_field = |field: &str| -> Option<&Value> {
        let rel = field
            .strip_prefix(prefix)
            .and_then(|s| s.strip_prefix('.'))
            .unwrap_or(field);
        let rel_no_kw = rel.strip_suffix(".keyword").unwrap_or(rel);
        rs_schema::get_dotted(elem, rel_no_kw)
    };

    match query {
        QueryNode::MatchAll { .. } => true,
        QueryNode::MatchNone => false,
        QueryNode::Exists { field } => get_field(field).is_some_and(|v| !v.is_null()),
        QueryNode::Term { field, value, .. } => {
            let Some(v) = get_field(field) else {
                return false;
            };
            match (v, value) {
                (Value::String(a), Value::String(b)) => a == b || a.eq_ignore_ascii_case(b),
                (Value::Number(a), Value::Number(b)) => {
                    (a.as_f64().unwrap_or(0.0) - b.as_f64().unwrap_or(1.0)).abs() < 1e-9
                }
                (Value::Bool(a), Value::Bool(b)) => a == b,
                _ => v == value,
            }
        }
        QueryNode::Terms { field, values, .. } => values.iter().any(|val| {
            eval_query_on_json_element(
                elem,
                prefix,
                &QueryNode::Term {
                    field: field.clone(),
                    value: val.clone(),
                    boost: 1.0,
                },
                now_ms,
            )
        }),
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => {
            let Some(v) = get_field(field).and_then(|x| {
                x.as_f64().or_else(|| {
                    x.as_str()
                        .and_then(|s| rs_schema::parse_date_to_millis(s).map(|m| m as f64))
                })
            }) else {
                return false;
            };
            let lo_ok = gte
                .as_ref()
                .and_then(|b| b.as_f64(now_ms, false))
                .map(|x| v >= x)
                .unwrap_or(true)
                && gt
                    .as_ref()
                    .and_then(|b| b.as_f64(now_ms, true))
                    .map(|x| v > x)
                    .unwrap_or(true);
            let hi_ok = lte
                .as_ref()
                .and_then(|b| b.as_f64(now_ms, true))
                .map(|x| v <= x)
                .unwrap_or(true)
                && lt
                    .as_ref()
                    .and_then(|b| b.as_f64(now_ms, false))
                    .map(|x| v < x)
                    .unwrap_or(true);
            lo_ok && hi_ok
        }
        QueryNode::Match { field, query, operator, .. } => {
            let Some(text) = get_field(field).and_then(|v| v.as_str()) else {
                return false;
            };
            let lower = text.to_lowercase();
            let toks = AnalyzerRegistry::analyze("standard", query);
            match operator {
                MatchOperator::And => toks.iter().all(|t| lower.contains(&t.text)),
                MatchOperator::Or => toks.iter().any(|t| lower.contains(&t.text)),
            }
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            must_not,
            minimum_should_match,
            ..
        } => {
            if !must
                .iter()
                .chain(filter.iter())
                .all(|c| eval_query_on_json_element(elem, prefix, c, now_ms))
            {
                return false;
            }
            if must_not
                .iter()
                .any(|c| eval_query_on_json_element(elem, prefix, c, now_ms))
            {
                return false;
            }
            let min_s = minimum_should_match.unwrap_or(
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                },
            );
            if min_s > 0 {
                let hits = should
                    .iter()
                    .filter(|c| eval_query_on_json_element(elem, prefix, c, now_ms))
                    .count();
                if hits < min_s {
                    return false;
                }
            }
            true
        }
        _ => true,
    }
}

fn eval_scored(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    counters: &ExecCounters,
    bmw_top_k: Option<usize>,
) -> Vec<(DocId, f32)> {
    let live = live_docs_bitmap(seg);
    let mut scores = eval_scored_map(query, seg, mapping, now_ms, &live, counters, bmw_top_k);
    scores.retain(|d, _| live.contains(*d));
    scores.into_iter().collect()
}

fn eval_scored_map(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    live: &RoaringBitmap,
    counters: &ExecCounters,
    bmw_top_k: Option<usize>,
) -> HashMap<DocId, f32> {
    match query {
        QueryNode::MatchAll { boost } => live.iter().map(|d| (d, *boost)).collect(),
        QueryNode::MatchNone => HashMap::new(),
        QueryNode::ConstantScore { filter, boost } => {
            let bm = eval_filter_raw(filter, seg, mapping, now_ms, live, counters);
            bm.iter().map(|d| (d, *boost)).collect()
        }
        QueryNode::Knn(knn) => eval_knn_scored(knn, seg, mapping, now_ms, counters)
            .into_iter()
            .collect(),
        QueryNode::Term {
            field,
            value,
            boost,
        } => {
            if let Some(s) = value.as_str() {
                if let Some(cursor) = seg.term_postings(field, s) {
                    return score_posting_bm25_bmw(seg, field, cursor, *boost, bmw_top_k, counters);
                }
            }
            let bm = eval_term_bitmap(field, value, seg, live, now_ms);
            bm.iter().map(|d| (d, *boost)).collect()
        }
        QueryNode::Match {
            field,
            query,
            operator,
            analyzer,
            boost,
        } => {
            let an = resolve_search_analyzer(field, analyzer.as_deref(), mapping);
            let tokens = AnalyzerRegistry::analyze(&an, query);
            if tokens.is_empty() {
                return HashMap::new();
            }
            let unique_terms: Vec<String> = {
                let mut seen = hashbrown::HashSet::new();
                tokens
                    .into_iter()
                    .filter(|t| seen.insert(t.text.clone()))
                    .map(|t| t.text)
                    .collect()
            };
            // Single-term BMW fast path!
            if unique_terms.len() == 1 {
                return seg
                    .term_postings(field, &unique_terms[0])
                    .map(|c| score_posting_bm25_bmw(seg, field, c, *boost, bmw_top_k, counters))
                    .unwrap_or_default();
            }

            let mut acc: HashMap<DocId, (f32, usize)> = HashMap::new();
            let req_terms = unique_terms.len();
            for term in &unique_terms {
                if let Some(cursor) = seg.term_postings(field, term) {
                    let term_scores = score_posting_bm25_bmw(seg, field, cursor, *boost, None, counters);
                    for (d, s) in term_scores {
                        acc.entry(d)
                            .and_modify(|(sc, cnt)| {
                                *sc += s;
                                *cnt += 1;
                            })
                            .or_insert((s, 1));
                    }
                }
            }
            acc.into_iter()
                .filter_map(|(d, (sc, cnt))| {
                    if *operator == MatchOperator::And && cnt < req_terms {
                        None
                    } else {
                        Some((d, sc))
                    }
                })
                .collect()
        }
        QueryNode::MatchPhrase {
            field,
            query,
            slop,
            analyzer,
            boost,
        } => eval_phrase_docs(field, query, *slop, analyzer.as_deref(), seg, mapping)
            .into_iter()
            .map(|(d, sc)| (d, sc * *boost))
            .collect(),
        QueryNode::MultiMatch {
            query,
            fields,
            operator,
            is_phrase,
            boost,
        } => {
            let target_fields = expand_target_fields(fields, mapping);
            let mut best: HashMap<DocId, f32> = HashMap::new();
            for (f, f_boost) in target_fields {
                let sub = if *is_phrase {
                    QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: f_boost * *boost,
                    }
                } else {
                    QueryNode::Match {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: f_boost * *boost,
                    }
                };
                for (d, sc) in eval_scored_map(&sub, seg, mapping, now_ms, live, counters, None) {
                    best.entry(d)
                        .and_modify(|prev| {
                            if sc > *prev {
                                *prev = sc;
                            }
                        })
                        .or_insert(sc);
                }
            }
            best
        }
        QueryNode::QueryString {
            query,
            default_field,
            fields,
            default_operator,
            boost,
        } => {
            let parsed = parse_query_string_to_node(
                query,
                default_field.as_deref(),
                fields,
                *default_operator,
                mapping,
            );
            let mut m = eval_scored_map(&parsed, seg, mapping, now_ms, live, counters, bmw_top_k);
            if (*boost - 1.0).abs() > 1e-6 {
                for v in m.values_mut() {
                    *v *= *boost;
                }
            }
            m
        }
        QueryNode::DisMax {
            queries,
            tie_breaker,
            boost,
        } => {
            let mut max_sum: HashMap<DocId, (f32, f32)> = HashMap::new();
            for q in queries {
                for (d, sc) in eval_scored_map(q, seg, mapping, now_ms, live, counters, None) {
                    max_sum
                        .entry(d)
                        .and_modify(|(mx, tot)| {
                            if sc > *mx {
                                *tot += *mx;
                                *mx = sc;
                            } else {
                                *tot += sc;
                            }
                        })
                        .or_insert((sc, 0.0));
                }
            }
            max_sum
                .into_iter()
                .map(|(d, (mx, others))| (d, (mx + *tie_breaker * others) * *boost))
                .collect()
        }
        QueryNode::Boosting {
            positive,
            negative,
            negative_boost,
        } => {
            let mut pos = eval_scored_map(positive, seg, mapping, now_ms, live, counters, None);
            let neg_bm = eval_filter_raw(negative, seg, mapping, now_ms, live, counters);
            for (d, sc) in pos.iter_mut() {
                if neg_bm.contains(*d) {
                    *sc *= *negative_boost;
                }
            }
            pos
        }
        QueryNode::FunctionScore {
            query,
            field_value_factor,
            script_score,
            weight,
            boost_mode,
        } => {
            let mut base = eval_scored_map(query, seg, mapping, now_ms, live, counters, None);
            for (&d, sc) in base.iter_mut() {
                let mut func_val = weight.unwrap_or(1.0) as f64;
                if let Some(fvf) = field_value_factor {
                    func_val *= eval_field_value_factor(seg, d, fvf);
                }
                if let Some(script) = script_score {
                    if let Ok(raw) = seg.doc_source_bytes(d) {
                        if let Ok(doc_v) = serde_json::from_slice::<Value>(&raw) {
                            if let Ok(sv) = eval_numeric_expr(&script.source, &doc_v, &script.params)
                            {
                                func_val *= sv;
                            }
                        }
                    }
                }
                let fv = func_val as f32;
                *sc = match boost_mode.as_str() {
                    "replace" => fv,
                    "sum" => *sc + fv,
                    "avg" => (*sc + fv) * 0.5,
                    "max" => sc.max(fv),
                    "min" => sc.min(fv),
                    _ => *sc * fv,
                };
            }
            base
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            must_not,
            minimum_should_match,
            boost,
        } => {
            let mut allowed = live.clone();
            for f in filter {
                allowed &= eval_filter_raw(f, seg, mapping, now_ms, &allowed, counters);
                if allowed.is_empty() {
                    return HashMap::new();
                }
            }
            for mn in must_not {
                allowed -= eval_filter_raw(mn, seg, mapping, now_ms, &allowed, counters);
                if allowed.is_empty() {
                    return HashMap::new();
                }
            }

            let mut scores: Option<HashMap<DocId, f32>> = None;
            for m in must {
                let m_scores = eval_scored_map(m, seg, mapping, now_ms, &allowed, counters, None);
                scores = Some(match scores {
                    None => m_scores
                        .into_iter()
                        .filter(|(d, _)| allowed.contains(*d))
                        .collect(),
                    Some(mut prev) => {
                        prev.retain(|d, sc| {
                            if let Some(&add) = m_scores.get(d) {
                                *sc += add;
                                true
                            } else {
                                false
                            }
                        });
                        prev
                    }
                });
                if scores.as_ref().unwrap().is_empty() {
                    return HashMap::new();
                }
            }

            let min_should = minimum_should_match.unwrap_or(
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                },
            );
            if !should.is_empty() {
                let mut should_acc: HashMap<DocId, (f32, usize)> = HashMap::new();
                for s in should {
                    for (d, sc) in eval_scored_map(s, seg, mapping, now_ms, &allowed, counters, None)
                    {
                        if !allowed.contains(d) {
                            continue;
                        }
                        should_acc
                            .entry(d)
                            .and_modify(|(tot, cnt)| {
                                *tot += sc;
                                *cnt += 1;
                            })
                            .or_insert((sc, 1));
                    }
                }
                if let Some(mut base) = scores {
                    if min_should > 0 {
                        base.retain(|d, sc| {
                            if let Some(&(add, cnt)) = should_acc.get(d) {
                                if cnt >= min_should {
                                    *sc += add;
                                    return true;
                                }
                            }
                            false
                        });
                    } else {
                        for (d, sc) in base.iter_mut() {
                            if let Some(&(add, _)) = should_acc.get(d) {
                                *sc += add;
                            }
                        }
                    }
                    scores = Some(base);
                } else if min_should > 0 {
                    let filtered: HashMap<DocId, f32> = should_acc
                        .into_iter()
                        .filter_map(|(d, (sc, cnt))| if cnt >= min_should { Some((d, sc)) } else { None })
                        .collect();
                    scores = Some(filtered);
                } else {
                    let mut base: HashMap<DocId, f32> = allowed.iter().map(|d| (d, 1.0)).collect();
                    for (d, (sc, _)) in should_acc {
                        if let Some(v) = base.get_mut(&d) {
                            *v += sc;
                        }
                    }
                    scores = Some(base);
                }
            }

            let mut final_scores =
                scores.unwrap_or_else(|| allowed.iter().map(|d| (d, 1.0)).collect());
            if (*boost - 1.0).abs() > 1e-6 {
                for s in final_scores.values_mut() {
                    *s *= *boost;
                }
            }
            final_scores
        }
        other => {
            let boost = match other {
                QueryNode::Terms { boost, .. }
                | QueryNode::Ids { boost, .. }
                | QueryNode::Range { boost, .. }
                | QueryNode::Prefix { boost, .. }
                | QueryNode::Wildcard { boost, .. }
                | QueryNode::Regexp { boost, .. }
                | QueryNode::Fuzzy { boost, .. }
                | QueryNode::Nested { boost, .. } => *boost,
                _ => 1.0,
            };
            let bm = eval_filter_raw(other, seg, mapping, now_ms, live, counters);
            bm.iter().map(|d| (d, boost)).collect()
        }
    }
}

fn eval_field_value_factor(seg: &SegmentReader, doc_id: DocId, fvf: &FieldValueFactor) -> f64 {
    let raw = seg
        .f64_column(&fvf.field)
        .and_then(|c| c.get_first(doc_id))
        .or_else(|| {
            seg.i64_column(&fvf.field)
                .and_then(|c| c.get_first(doc_id).map(|v| v as f64))
        })
        .unwrap_or(fvf.missing);
    let scaled = raw * fvf.factor;
    match fvf.modifier.as_str() {
        "log" => scaled.max(1e-9).log10(),
        "log1p" => (scaled + 1.0).max(1e-9).log10(),
        "log2p" => (scaled + 2.0).max(1e-9).log10(),
        "ln" => scaled.max(1e-9).ln(),
        "ln1p" => (scaled + 1.0).max(1e-9).ln(),
        "sqrt" => scaled.max(0.0).sqrt(),
        "square" => scaled * scaled,
        "reciprocal" => 1.0 / scaled.max(1e-9),
        _ => scaled,
    }
}

#[derive(Clone, Copy)]
struct MinScoreDoc {
    score: f32,
    doc_id: DocId,
}
impl PartialEq for MinScoreDoc {
    fn eq(&self, other: &Self) -> bool {
        self.doc_id == other.doc_id && self.score == other.score
    }
}
impl Eq for MinScoreDoc {}
impl PartialOrd for MinScoreDoc {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MinScoreDoc {
    fn cmp(&self, other: &Self) -> Ordering {
        // Min-heap by score (smallest score on top so we can compare threshold in O(1))
        other
            .score
            .partial_cmp(&self.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| other.doc_id.cmp(&self.doc_id))
    }
}

/// BM25 scoring with **Block-Max WAND (BMW)** upper-bound block skipping!
/// When `top_k_limit` is active, any 128-doc block whose theoretical max BM25 score <= current heap
/// threshold is skipped completely WITHOUT decoding its doc_ids or term frequencies.
fn score_posting_bm25_bmw(
    seg: &SegmentReader,
    field: &str,
    mut cursor: rs_storage::PostingCursor<'_>,
    boost: f32,
    top_k_limit: Option<usize>,
    counters: &ExecCounters,
) -> HashMap<DocId, f32> {
    let n = seg.doc_count.max(1) as f32;
    let df = cursor.doc_freq as f32;
    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln().max(0.0);
    let avg_dl = seg.field_avg_len(field);

    let mut doc_buf = Vec::with_capacity(128);
    let mut tf_buf = Vec::with_capacity(128);

    if let Some(k) = top_k_limit.filter(|&k| k > 0) {
        let mut heap: BinaryHeap<MinScoreDoc> = BinaryHeap::with_capacity(k + 1);
        let mut threshold = 0.0f32;
        let mut skipped = 0usize;

        while let Some(hdr) = cursor.next_block() {
            // Compute tight BM25 upper bound for this 128-doc block from header metadata ONLY.
            let max_tf = hdr.max_tf as f32;
            let min_dl = hdr.min_norm.max(1) as f32;
            let ub_denom = max_tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (min_dl / avg_dl));
            let block_max_score = idf * ((max_tf * (BM25_K1 + 1.0)) / ub_denom) * boost;

            if heap.len() >= k && block_max_score <= threshold {
                skipped += 1;
                continue;
            }

            cursor.decode_docs(&mut doc_buf);
            cursor.decode_tfs(&mut tf_buf);
            for (&d, &tf_u32) in doc_buf.iter().zip(tf_buf.iter()) {
                let tf = tf_u32 as f32;
                let dl = seg.field_norm(field, d) as f32;
                let denom = tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avg_dl));
                let score = idf * ((tf * (BM25_K1 + 1.0)) / denom) * boost;
                if heap.len() < k {
                    heap.push(MinScoreDoc { score, doc_id: d });
                    if heap.len() == k {
                        threshold = heap.peek().unwrap().score;
                    }
                } else if score > threshold {
                    heap.pop();
                    heap.push(MinScoreDoc { score, doc_id: d });
                    threshold = heap.peek().unwrap().score;
                }
            }
        }
        if skipped > 0 {
            counters
                .bmw_skipped_blocks
                .fetch_add(skipped, AtomicOrd::Relaxed);
        }
        return heap.into_iter().map(|x| (x.doc_id, x.score)).collect();
    }

    let mut out = HashMap::with_capacity(cursor.doc_freq as usize);
    while cursor.next_block().is_some() {
        cursor.decode_docs(&mut doc_buf);
        cursor.decode_tfs(&mut tf_buf);
        for (&d, &tf_u32) in doc_buf.iter().zip(tf_buf.iter()) {
            let tf = tf_u32 as f32;
            let dl = seg.field_norm(field, d) as f32;
            let denom = tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avg_dl));
            let score = idf * ((tf * (BM25_K1 + 1.0)) / denom) * boost;
            out.insert(d, score);
        }
    }
    out
}

fn eval_phrase_docs(
    field: &str,
    query: &str,
    slop: u32,
    analyzer: Option<&str>,
    seg: &SegmentReader,
    mapping: &IndexMapping,
) -> Vec<(DocId, f32)> {
    let an = resolve_search_analyzer(field, analyzer, mapping);
    let tokens = AnalyzerRegistry::analyze(&an, query);
    if tokens.is_empty() {
        return Vec::new();
    }
    let dummy_cnt = ExecCounters::default();
    if tokens.len() == 1 {
        return seg
            .term_postings(field, &tokens[0].text)
            .map(|c| {
                score_posting_bm25_bmw(seg, field, c, 1.0, None, &dummy_cnt)
                    .into_iter()
                    .collect()
            })
            .unwrap_or_default();
    }

    let mut term_pos_maps: Vec<HashMap<DocId, Vec<u32>>> = Vec::with_capacity(tokens.len());
    let mut candidate_bm: Option<RoaringBitmap> = None;

    for tok in &tokens {
        let Some(mut cursor) = seg.term_postings(field, &tok.text) else {
            return Vec::new();
        };
        let mut pmap = HashMap::with_capacity(cursor.doc_freq as usize);
        let mut bm = RoaringBitmap::new();
        let mut dbuf = Vec::with_capacity(128);
        while cursor.next_block().is_some() {
            cursor.decode_docs(&mut dbuf);
            let plist = cursor.decode_positions();
            for (&d, pos) in dbuf.iter().zip(plist.into_iter()) {
                bm.insert(d);
                pmap.insert(d, pos);
            }
        }
        candidate_bm = Some(match candidate_bm {
            None => bm,
            Some(prev) => prev & bm,
        });
        if candidate_bm.as_ref().unwrap().is_empty() {
            return Vec::new();
        }
        term_pos_maps.push(pmap);
    }

    let mut matched = Vec::new();
    for d in candidate_bm.unwrap().iter() {
        if phrase_positions_match(&term_pos_maps, d, slop) {
            matched.push((d, 2.0));
        }
    }
    matched
}

fn phrase_positions_match(maps: &[HashMap<DocId, Vec<u32>>], doc_id: DocId, slop: u32) -> bool {
    let Some(first_positions) = maps[0].get(&doc_id) else {
        return false;
    };
    'outer: for &start_pos in first_positions {
        let mut cur_pos = start_pos;
        for next_map in &maps[1..] {
            let Some(next_list) = next_map.get(&doc_id) else {
                return false;
            };
            let min_p = cur_pos + 1;
            let max_p = cur_pos + 1 + slop;
            if let Some(&found) = next_list.iter().find(|&&p| p >= min_p && p <= max_p) {
                cur_pos = found;
            } else {
                continue 'outer;
            }
        }
        return true;
    }
    false
}

fn eval_term_bitmap(
    field: &str,
    value: &Value,
    seg: &SegmentReader,
    live: &RoaringBitmap,
    now_ms: i64,
) -> RoaringBitmap {
    match value {
        Value::String(s) => {
            let bm = posting_to_bitmap(seg.term_postings(field, s));
            if !bm.is_empty() {
                return bm;
            }
            if let Some(icol) = seg.i64_column(field) {
                if let Some(target) = s
                    .parse::<i64>()
                    .ok()
                    .or_else(|| rs_schema::parse_date_math(s, now_ms, false))
                {
                    let mut out = RoaringBitmap::new();
                    for d in live.iter() {
                        let mut hit = false;
                        icol.for_each_value(d, |v| {
                            if v == target {
                                hit = true;
                            }
                        });
                        if hit {
                            out.insert(d);
                        }
                    }
                    return out;
                }
            }
            RoaringBitmap::new()
        }
        Value::Number(n) => {
            let mut out = RoaringBitmap::new();
            if let Some(icol) = seg.i64_column(field) {
                if let Some(target) = n.as_i64() {
                    if !seg.may_match_i64_range(field, Some(target), Some(target)) {
                        return out;
                    }
                    let num_blocks = (seg.doc_count as usize).div_ceil(ZONEMAP_BLOCK_DOCS);
                    for blk in 0..num_blocks {
                        if !seg.may_match_i64_block(field, blk, Some(target), None, Some(target), None) {
                            continue;
                        }
                        let start = (blk * ZONEMAP_BLOCK_DOCS) as u32;
                        let end = ((blk + 1) * ZONEMAP_BLOCK_DOCS).min(seg.doc_count as usize) as u32;
                        for d in start..end {
                            if !live.contains(d) {
                                continue;
                            }
                            let mut hit = false;
                            icol.for_each_value(d, |v| {
                                if v == target {
                                    hit = true;
                                }
                            });
                            if hit {
                                out.insert(d);
                            }
                        }
                    }
                    return out;
                }
            }
            if let Some(fcol) = seg.f64_column(field) {
                if let Some(target) = n.as_f64() {
                    for d in live.iter() {
                        let mut hit = false;
                        fcol.for_each_value(d, |v| {
                            if (v - target).abs() < 1e-9 {
                                hit = true;
                            }
                        });
                        if hit {
                            out.insert(d);
                        }
                    }
                }
            }
            out
        }
        Value::Bool(b) => {
            let mut out = RoaringBitmap::new();
            if let Some(bcol) = seg.bool_column(field) {
                for d in live.iter() {
                    if bcol.get(d) == Some(*b) {
                        out.insert(d);
                    }
                }
            }
            out
        }
        _ => RoaringBitmap::new(),
    }
}

/// Range query with **4096-doc Block-Level Mini-ZoneMap Skipping**!
fn eval_range_bitmap(
    field: &str,
    gte: &Option<crate::dsl::RangeBound>,
    gt: &Option<crate::dsl::RangeBound>,
    lte: &Option<crate::dsl::RangeBound>,
    lt: &Option<crate::dsl::RangeBound>,
    seg: &SegmentReader,
    live: &RoaringBitmap,
    now_ms: i64,
    counters: &ExecCounters,
) -> RoaringBitmap {
    let mut out = RoaringBitmap::new();
    let num_blocks = (seg.doc_count as usize).div_ceil(ZONEMAP_BLOCK_DOCS);

    if let Some(icol) = seg.i64_column(field) {
        let lo_inc = gte.as_ref().and_then(|b| b.as_i64(now_ms, false));
        let lo_exc = gt.as_ref().and_then(|b| b.as_i64(now_ms, true));
        let hi_inc = lte.as_ref().and_then(|b| b.as_i64(now_ms, true));
        let hi_exc = lt.as_ref().and_then(|b| b.as_i64(now_ms, false));

        let mut skipped = 0usize;
        for blk in 0..num_blocks {
            if !seg.may_match_i64_block(field, blk, lo_inc, lo_exc, hi_inc, hi_exc) {
                skipped += 1;
                continue;
            }
            let start = (blk * ZONEMAP_BLOCK_DOCS) as u32;
            let end = ((blk + 1) * ZONEMAP_BLOCK_DOCS).min(seg.doc_count as usize) as u32;
            for d in start..end {
                if !live.contains(d) {
                    continue;
                }
                let mut hit = false;
                icol.for_each_value(d, |v| {
                    let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                        && lo_exc.map(|x| v > x).unwrap_or(true);
                    let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                        && hi_exc.map(|x| v < x).unwrap_or(true);
                    if ok_lo && ok_hi {
                        hit = true;
                    }
                });
                if hit {
                    out.insert(d);
                }
            }
        }
        if skipped > 0 {
            counters
                .zm_skipped_blocks
                .fetch_add(skipped, AtomicOrd::Relaxed);
        }
        return out;
    }

    if let Some(fcol) = seg.f64_column(field) {
        let lo_inc = gte.as_ref().and_then(|b| b.as_f64(now_ms, false));
        let lo_exc = gt.as_ref().and_then(|b| b.as_f64(now_ms, true));
        let hi_inc = lte.as_ref().and_then(|b| b.as_f64(now_ms, true));
        let hi_exc = lt.as_ref().and_then(|b| b.as_f64(now_ms, false));

        let mut skipped = 0usize;
        for blk in 0..num_blocks {
            if !seg.may_match_f64_block(field, blk, lo_inc, lo_exc, hi_inc, hi_exc) {
                skipped += 1;
                continue;
            }
            let start = (blk * ZONEMAP_BLOCK_DOCS) as u32;
            let end = ((blk + 1) * ZONEMAP_BLOCK_DOCS).min(seg.doc_count as usize) as u32;
            for d in start..end {
                if !live.contains(d) {
                    continue;
                }
                let mut hit = false;
                fcol.for_each_value(d, |v| {
                    let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                        && lo_exc.map(|x| v > x).unwrap_or(true);
                    let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                        && hi_exc.map(|x| v < x).unwrap_or(true);
                    if ok_lo && ok_hi {
                        hit = true;
                    }
                });
                if hit {
                    out.insert(d);
                }
            }
        }
        if skipped > 0 {
            counters
                .zm_skipped_blocks
                .fetch_add(skipped, AtomicOrd::Relaxed);
        }
    }
    out
}

/// Fast bounded Levenshtein edit distance for `fuzzy` queries (early exits when > max_dist).
fn levenshtein_bounded(a: &str, b: &str, max_dist: usize) -> usize {
    let ac: Vec<char> = a.chars().collect();
    let bc: Vec<char> = b.chars().collect();
    if ac.len().abs_diff(bc.len()) > max_dist {
        return max_dist + 1;
    }
    let mut prev: Vec<usize> = (0..=bc.len()).collect();
    let mut cur = vec![0usize; bc.len() + 1];
    for (i, &ca) in ac.iter().enumerate() {
        cur[0] = i + 1;
        let mut row_min = cur[0];
        for (j, &cb) in bc.iter().enumerate() {
            let cost = if ca == cb { 0 } else { 1 };
            cur[j + 1] = (prev[j + 1] + 1).min(cur[j] + 1).min(prev[j] + cost);
            if cur[j + 1] < row_min {
                row_min = cur[j + 1];
            }
        }
        if row_min > max_dist {
            return max_dist + 1;
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[bc.len()]
}

fn posting_to_bitmap(cursor_opt: Option<rs_storage::PostingCursor<'_>>) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    let Some(mut cursor) = cursor_opt else {
        return bm;
    };
    let mut buf = Vec::with_capacity(128);
    while cursor.next_block().is_some() {
        cursor.decode_docs(&mut buf);
        bm.extend(buf.iter().copied());
    }
    bm
}

fn resolve_search_analyzer(field: &str, override_an: Option<&str>, mapping: &IndexMapping) -> String {
    if let Some(an) = override_an {
        return an.to_string();
    }
    mapping
        .resolve_field(field)
        .map(|fm| fm.effective_search_analyzer().to_string())
        .unwrap_or_else(|| "standard".to_string())
}

fn expand_target_fields(fields: &[(String, f32)], mapping: &IndexMapping) -> Vec<(String, f32)> {
    if !fields.is_empty() {
        return fields.to_vec();
    }
    mapping
        .flattened_field_types()
        .into_iter()
        .filter(|(_, ft)| matches!(ft, FieldType::Text | FieldType::Keyword))
        .map(|(f, _)| (f, 1.0))
        .collect()
}

fn parse_query_string_to_node(
    raw: &str,
    default_field: Option<&str>,
    fields: &[(String, f32)],
    default_op: MatchOperator,
    mapping: &IndexMapping,
) -> QueryNode {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "*:*" {
        return QueryNode::MatchAll { boost: 1.0 };
    }

    let default_targets: Vec<(String, f32)> = if let Some(df) = default_field {
        vec![(df.to_string(), 1.0)]
    } else {
        expand_target_fields(fields, mapping)
    };

    let parts = tokenize_query_string(trimmed);
    let mut must = Vec::new();
    let mut should = Vec::new();
    let mut must_not = Vec::new();

    let mut next_neg = false;
    let mut next_must = default_op == MatchOperator::And;

    for token in parts {
        match token.as_str() {
            "AND" | "&&" => {
                next_must = true;
                continue;
            }
            "OR" | "||" => {
                next_must = false;
                continue;
            }
            "NOT" | "!" => {
                next_neg = true;
                continue;
            }
            _ => {}
        }

        let (is_neg, body) = if let Some(rest) = token.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = token.strip_prefix('+') {
            next_must = true;
            (false, rest)
        } else {
            (next_neg, token.as_str())
        };
        next_neg = false;

        let clause = if let Some((field, val)) = body.split_once(':') {
            let clean_val = val.trim_matches('"');
            if val.starts_with('"') && val.ends_with('"') && val.len() >= 2 {
                QueryNode::MatchPhrase {
                    field: field.to_string(),
                    query: clean_val.to_string(),
                    slop: 0,
                    analyzer: None,
                    boost: 1.0,
                }
            } else if clean_val.contains('*') || clean_val.contains('?') {
                QueryNode::Wildcard {
                    field: field.to_string(),
                    value: clean_val.to_lowercase(),
                    boost: 1.0,
                }
            } else {
                let is_num = clean_val.parse::<i64>().is_ok() || clean_val.parse::<f64>().is_ok();
                let ft = mapping.resolve_field(field).and_then(|f| f.field_type);
                if matches!(
                    ft,
                    Some(FieldType::Long | FieldType::Integer | FieldType::Double | FieldType::Float)
                ) && is_num
                {
                    let num_val = clean_val
                        .parse::<i64>()
                        .map(Value::from)
                        .unwrap_or_else(|_| Value::from(clean_val.parse::<f64>().unwrap_or(0.0)));
                    QueryNode::Term {
                        field: field.to_string(),
                        value: num_val,
                        boost: 1.0,
                    }
                } else if matches!(ft, Some(FieldType::Keyword)) {
                    QueryNode::Term {
                        field: field.to_string(),
                        value: Value::String(clean_val.to_string()),
                        boost: 1.0,
                    }
                } else {
                    QueryNode::Match {
                        field: field.to_string(),
                        query: clean_val.to_string(),
                        operator: MatchOperator::And,
                        analyzer: None,
                        boost: 1.0,
                    }
                }
            }
        } else {
            let is_phrase = body.starts_with('"') && body.ends_with('"') && body.len() >= 2;
            let clean = body.trim_matches('"').to_string();
            QueryNode::MultiMatch {
                query: clean,
                fields: default_targets.clone(),
                operator: MatchOperator::Or,
                is_phrase,
                boost: 1.0,
            }
        };

        if is_neg {
            must_not.push(clause);
        } else if next_must {
            must.push(clause);
        } else {
            should.push(clause);
        }
        next_must = default_op == MatchOperator::And;
    }

    QueryNode::Bool {
        must,
        filter: Vec::new(),
        should,
        must_not,
        minimum_should_match: None,
        boost: 1.0,
    }
}

fn tokenize_query_string(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    for ch in s.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                cur.push(ch);
            }
            c if c.is_whitespace() && !in_quotes => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn extract_sort_keys(
    seg: &SegmentReader,
    doc_id: DocId,
    score: f32,
    sorts: &[SortSpec],
) -> Vec<SortKey> {
    sorts
        .iter()
        .map(|s| match s.field.as_str() {
            "_score" => SortKey::Score(score),
            "_doc" => SortKey::I64(doc_id as i64),
            "_id" => seg
                .doc_id_str(doc_id)
                .map(|id| SortKey::Str(id.to_string()))
                .unwrap_or(SortKey::Missing),
            field => {
                if let Some(icol) = seg.i64_column(field) {
                    icol.get_first(doc_id).map(SortKey::I64).unwrap_or(SortKey::Missing)
                } else if let Some(fcol) = seg.f64_column(field) {
                    fcol.get_first(doc_id).map(SortKey::F64).unwrap_or(SortKey::Missing)
                } else if let Some(kw) = seg.keyword_column(field) {
                    kw.get_first_ord(doc_id)
                        .map(|o| SortKey::Str(kw.dict_str(o).to_string()))
                        .unwrap_or(SortKey::Missing)
                } else if let Some(bcol) = seg.bool_column(field) {
                    bcol.get(doc_id)
                        .map(|b| SortKey::I64(if b { 1 } else { 0 }))
                        .unwrap_or(SortKey::Missing)
                } else {
                    SortKey::Missing
                }
            }
        })
        .collect()
}

fn compare_sort_key_slices(a: &[SortKey], b: &[SortKey], sorts: &[SortSpec]) -> Ordering {
    for (i, spec) in sorts.iter().enumerate() {
        let ka = a.get(i).unwrap_or(&SortKey::Missing);
        let kb = b.get(i).unwrap_or(&SortKey::Missing);
        let ord = ka.cmp_with(kb, spec.order);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

fn compare_candidates(a: &CandidateHit, b: &CandidateHit, sorts: &[SortSpec]) -> Ordering {
    if sorts.is_empty() {
        return b
            .score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.doc_id.cmp(&b.doc_id));
    }
    let ord = compare_sort_key_slices(&a.sort_keys, &b.sort_keys, sorts);
    if ord != Ordering::Equal {
        return ord;
    }
    a.doc_id.cmp(&b.doc_id)
}

fn compare_search_hits(a: &SearchHit, b: &SearchHit, sorts: &[SortSpec]) -> Ordering {
    if sorts.is_empty() {
        return b
            .score
            .unwrap_or(0.0)
            .partial_cmp(&a.score.unwrap_or(0.0))
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.id.cmp(&b.id));
    }
    let ka: Vec<SortKey> = a.sort_values.iter().map(SortKey::from_json).collect();
    let kb: Vec<SortKey> = b.sort_values.iter().map(SortKey::from_json).collect();
    let ord = compare_sort_key_slices(&ka, &kb, sorts);
    if ord != Ordering::Equal {
        return ord;
    }
    a.id.cmp(&b.id)
}

fn apply_source_filter(val: Value, includes: &[String], excludes: &[String]) -> Value {
    let Value::Object(map) = val else { return val };
    let mut out = Map::new();
    for (k, v) in map {
        let inc = includes.is_empty() || includes.iter().any(|p| wildcard_match(p, &k));
        let exc = excludes.iter().any(|p| wildcard_match(p, &k));
        if inc && !exc {
            out.insert(k, v);
        }
    }
    Value::Object(out)
}

fn collect_query_highlight_terms(q: &QueryNode) -> Vec<String> {
    let mut terms = Vec::new();
    fn walk(q: &QueryNode, out: &mut Vec<String>) {
        match q {
            QueryNode::Term { value: Value::String(s), .. } => out.push(s.to_lowercase()),
            QueryNode::Fuzzy { value, .. } => out.push(value.to_lowercase()),
            QueryNode::Match { query, .. }
            | QueryNode::MatchPhrase { query, .. }
            | QueryNode::MultiMatch { query, .. }
            | QueryNode::QueryString { query, .. } => {
                for tok in AnalyzerRegistry::analyze("standard", query) {
                    out.push(tok.text);
                }
            }
            QueryNode::Bool { must, should, filter, .. } => {
                for c in must.iter().chain(should.iter()).chain(filter.iter()) {
                    walk(c, out);
                }
            }
            QueryNode::ConstantScore { filter, .. }
            | QueryNode::FunctionScore { query: filter, .. } => walk(filter, out),
            QueryNode::DisMax { queries, .. } => {
                for c in queries {
                    walk(c, out);
                }
            }
            _ => {}
        }
    }
    walk(q, &mut terms);
    terms.sort();
    terms.dedup();
    terms
}

fn build_highlights(
    doc: &Value,
    spec: &HighlightSpec,
    terms: &[String],
) -> Option<BTreeMap<String, Vec<String>>> {
    if terms.is_empty() {
        return None;
    }
    let mut out = BTreeMap::new();
    for field in &spec.fields {
        let Some(text) = get_dotted_str(doc, field) else {
            continue;
        };
        let lower = text.to_lowercase();
        let mut highlighted = text.to_string();
        let mut matched = false;
        for term in terms {
            if term.is_empty() || !lower.contains(term.as_str()) {
                continue;
            }
            let mut rebuilt = String::with_capacity(highlighted.len() + 16);
            let hl_lower = highlighted.to_lowercase();
            let mut last = 0usize;
            for (idx, part) in hl_lower.match_indices(term.as_str()) {
                if idx >= last
                    && idx + part.len() <= highlighted.len()
                    && highlighted.is_char_boundary(idx)
                    && highlighted.is_char_boundary(idx + part.len())
                {
                    rebuilt.push_str(&highlighted[last..idx]);
                    rebuilt.push_str(&spec.pre_tag);
                    rebuilt.push_str(&highlighted[idx..idx + part.len()]);
                    rebuilt.push_str(&spec.post_tag);
                    last = idx + part.len();
                    matched = true;
                }
            }
            rebuilt.push_str(&highlighted[last..]);
            highlighted = rebuilt;
        }
        if matched {
            out.insert(field.clone(), vec![highlighted]);
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn get_dotted_str<'a>(val: &'a Value, path: &str) -> Option<&'a str> {
    let mut cur = val;
    for p in path.split('.') {
        cur = cur.get(p)?;
    }
    cur.as_str()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_common::NodeConfig;
    use rs_storage::{BulkAction, ShardWriteRequest, StorageEngine, WriteOpType};
    use tempfile::tempdir;

    #[test]
    fn test_phase2_and_phase4_advanced_queries_rrf_nested_and_pipelines() {
        let dir = tempdir().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(cfg).unwrap();

        let mapping = IndexMapping::from_es_json(json!({
            "properties": {
                "title": { "type": "text", "analyzer": "ik_max_word" },
                "category": { "type": "keyword" },
                "price": { "type": "double" },
                "rating": { "type": "double" },
                "embedding": { "type": "dense_vector", "dims": 4, "similarity": "cosine" },
                "comments": { "type": "nested" }
            }
        }))
        .unwrap();
        engine.create_index("catalog", None, Some(mapping), None).unwrap();

        let docs = vec![
            json!({
                "title": "RustSearch 分布式搜索引擎",
                "category": "db",
                "price": 100.0,
                "rating": 5.0,
                "embedding": [1.0, 0.0, 0.0, 0.0],
                "comments": [
                    {"author": "alice", "score": 10},
                    {"author": "bob", "score": 2}
                ]
            }),
            json!({
                "title": "Elasticsearch Legacy JVM",
                "category": "db",
                "price": 300.0,
                "rating": 3.0,
                "embedding": [0.0, 1.0, 0.0, 0.0],
                "comments": [
                    {"author": "alice", "score": 1},
                    {"author": "bob", "score": 9}
                ]
            }),
            json!({
                "title": "高速向量检索系统",
                "category": "ai",
                "price": 200.0,
                "rating": 4.5,
                "embedding": [0.95, 0.1, 0.0, 0.0],
                "comments": [{"author": "charlie", "score": 8}]
            }),
        ];

        let actions: Vec<BulkAction> = docs
            .into_iter()
            .enumerate()
            .map(|(i, d)| BulkAction {
                index: "catalog".into(),
                id: format!("c{i}"),
                routing: None,
                request: ShardWriteRequest::Put {
                    id: format!("c{i}"),
                    source: serde_json::to_vec(&d).unwrap(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            })
            .collect();
        engine.bulk(actions, true).unwrap();
        let indices = engine.resolve_indices("catalog").unwrap();

        // 1. Nested isolation: alice + score >= 8 must match ONLY c0 (NOT c1 where alice has 1 & bob has 9!)
        let nested_req = SearchRequest::from_es_json(&json!({
            "query": {
                "nested": {
                    "path": "comments",
                    "query": {
                        "bool": {
                            "must": [
                                { "term": { "comments.author": "alice" } },
                                { "range": { "comments.score": { "gte": 8 } } }
                            ]
                        }
                    }
                }
            }
        }))
        .unwrap();
        let nested_resp = execute_search(&indices, &nested_req).unwrap();
        assert_eq!(nested_resp.total_hits, 1);
        assert_eq!(nested_resp.hits[0].id, "c0");

        // 2. Hybrid BM25 + Vector kNN RRF search
        let hybrid_req = SearchRequest::from_es_json(&json!({
            "query": { "match": { "title": "搜索引擎" } },
            "knn": {
                "field": "embedding",
                "query_vector": [0.98, 0.05, 0.0, 0.0],
                "k": 3,
                "num_candidates": 10
            },
            "rank": { "rrf": { "window_size": 10, "rank_constant": 60 } }
        }))
        .unwrap();
        let hybrid_resp = execute_search(&indices, &hybrid_req).unwrap();
        assert_eq!(hybrid_resp.hits[0].id, "c0");

        // 3. Fuzzy search ("elastcsearch" typo with fuzziness 1 matches "elasticsearch")
        let fuzzy_req = SearchRequest::from_es_json(&json!({
            "query": { "fuzzy": { "title": { "value": "elastcsearch", "fuzziness": 1 } } }
        }))
        .unwrap();
        let fuzzy_resp = execute_search(&indices, &fuzzy_req).unwrap();
        assert_eq!(fuzzy_resp.total_hits, 1);
        assert_eq!(fuzzy_resp.hits[0].id, "c1");

        // 4. Percentiles + Pipeline Aggs (bucket_selector + avg_bucket) + script_fields
        let agg_req = SearchRequest::from_es_json(&json!({
            "size": 3,
            "script_fields": {
                "discounted": { "script": { "source": "doc['price'].value * params.rate", "params": { "rate": 0.9 } } }
            },
            "aggs": {
                "price_pcts": { "percentiles": { "field": "price", "percents": [50.0, 99.0] } },
                "by_cat": {
                    "terms": { "field": "category" },
                    "aggs": {
                        "avg_price": { "avg": { "field": "price" } },
                        "only_expensive": {
                            "bucket_selector": {
                                "buckets_path": { "p": "avg_price" },
                                "script": "params.p >= 150"
                            }
                        }
                    }
                },
                "overall_cat_avg": {
                    "avg_bucket": { "buckets_path": "by_cat>avg_price" }
                }
            }
        }))
        .unwrap();
        let agg_resp = execute_search(&indices, &agg_req).unwrap();
        assert!(agg_resp.hits[0].fields.is_some());
        assert_eq!(agg_resp.aggs["by_cat"]["buckets"].as_array().unwrap().len(), 2);
        assert!((agg_resp.aggs["overall_cat_avg"]["value"].as_f64().unwrap() - 200.0).abs() < 1e-6);
    }
}
