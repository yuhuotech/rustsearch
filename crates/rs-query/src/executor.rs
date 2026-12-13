use crate::agg::{
    AggSecurityCtx, AggState, AggStateMapCacheEntry, empty_agg_map, execute_segment_aggs,
    finalize_aggs_with_pipelines, merge_agg_maps,
};
use crate::cache::{
    PitSession, global_agg_cache, global_filter_cache, global_snapshot_agg_cache,
};
use crate::dsl::{
    AggSpec, DecaySpec, FieldValueFactor, HighlightSpec, InnerHitsSpec, KnnRequest, MatchOperator,
    QueryNode, ScoreFunction, SearchProfile, SearchRequest, SortOrder, SortSpec, SourceFilter,
    SuggestKind,
};
use hashbrown::HashMap;
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use rs_common::{CircuitBreaker, DocId, Result, ShardId, shard_for_routing};
use rs_schema::{
    AnalysisSettings, AnalyzerRegistry, FieldType, GeoPoint, IndexMapping, eval_bool_expr,
    eval_numeric_expr, eval_script_value, ip_in_cidr, point_in_polygon,
};
use rs_storage::{IndexHandle, SegmentReader, ZONEMAP_BLOCK_DOCS, wildcard_match};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering as AtomicOrd};
use std::time::Instant;
use xxhash_rust::xxh3::xxh3_64;

thread_local! {
    static ACTIVE_ANALYSIS: RefCell<Option<Arc<AnalysisSettings>>> = const { RefCell::new(None) };
}

fn analyze_active(analyzer_name: &str, text: &str) -> Vec<rs_schema::Token> {
    ACTIVE_ANALYSIS.with(|cell| {
        let borrow = cell.borrow();
        AnalyzerRegistry::analyze_with_settings(analyzer_name, text, borrow.as_deref())
    })
}

fn normalize_term_for_field(field: &str, raw: &str, mapping: &IndexMapping) -> String {
    if let Some(norm) = mapping.resolve_field(field).and_then(|f| f.normalizer.as_deref()) {
        ACTIVE_ANALYSIS.with(|cell| {
            let borrow = cell.borrow();
            AnalyzerRegistry::normalize(norm, raw, borrow.as_deref())
        })
    } else {
        raw.to_string()
    }
}

const BM25_K1: f32 = 1.2;
const BM25_B: f32 = 0.75;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    pub index: String,
    pub id: String,
    pub score: Option<f32>,
    pub sort_values: Vec<Value>,
    pub source: Option<Value>,
    /// Raw UTF-8 JSON bytes for zero-parse HTTP `_source` pass-through when no transform/FLS applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_source: Option<String>,
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<BTreeMap<String, Vec<Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inner_hits: Option<BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explanation: Option<Value>,
    /// Pre-source-filter collapse key so `collapse` still works when `_source` excludes the collapse field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collapse_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    pub took_ms: u64,
    #[serde(default)]
    pub timed_out: bool,
    pub total_shards: usize,
    pub successful_shards: usize,
    pub total_hits: u64,
    #[serde(default)]
    pub total_hits_is_gte: bool,
    pub max_score: Option<f32>,
    pub hits: Vec<SearchHit>,
    pub aggs: BTreeMap<String, Value>,
    #[serde(default)]
    pub suggest: BTreeMap<String, Value>,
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
    #[serde(default)]
    pub total_hits_is_gte: bool,
    pub max_score: Option<f32>,
    pub hits: Vec<SearchHit>,
    pub agg_states: BTreeMap<String, AggState>,
    #[serde(default)]
    pub suggest: BTreeMap<String, Value>,
    #[serde(default)]
    pub timed_out: bool,
    pub profile: SearchProfile,
}

impl SearchResponse {
    pub fn empty() -> Self {
        Self {
            took_ms: 0,
            timed_out: false,
            total_shards: 0,
            successful_shards: 0,
            total_hits: 0,
            total_hits_is_gte: false,
            max_score: None,
            hits: Vec::new(),
            aggs: BTreeMap::new(),
            suggest: BTreeMap::new(),
            profile: None,
            scroll_id: None,
            pit_id: None,
        }
    }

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
                } else if let Some(raw) = &h.raw_source {
                    if let Ok(v) = serde_json::from_str::<Value>(raw) {
                        m.insert("_source".into(), v);
                    }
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
                if let Some(ih) = &h.inner_hits {
                    m.insert("inner_hits".into(), json!(ih));
                }
                if let Some(ex) = &h.explanation {
                    m.insert("_explanation".into(), ex.clone());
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
        root.insert("timed_out".into(), json!(self.timed_out));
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
                    "relation": if self.total_hits_is_gte { "gte" } else { "eq" }
                },
                "max_score": self.max_score,
                "hits": hits_arr
            }),
        );
        if !self.aggs.is_empty() {
            root.insert("aggregations".into(), json!(self.aggs));
        }
        if !self.suggest.is_empty() {
            root.insert("suggest".into(), json!(self.suggest));
        }
        if let Some(prof) = &self.profile {
            root.insert("profile".into(), json!(prof));
        }
        Value::Object(root)
    }

    /// Serializes the ES 8.x search response directly to JSON bytes, splicing `hit.raw_source`
    /// verbatim without parsing or re-serializing `_source` JSON trees.
    pub fn to_es_json_bytes(&self) -> Vec<u8> {
        let est_cap = 512
            + self
                .hits
                .iter()
                .map(|h| h.raw_source.as_ref().map(|s| s.len() + 128).unwrap_or(256))
                .sum::<usize>();
        let mut out = Vec::with_capacity(est_cap);
        out.push(b'{');
        let mut first_top = true;
        let mut push_key = |buf: &mut Vec<u8>, k: &str| {
            if !first_top {
                buf.push(b',');
            }
            first_top = false;
            let _ = serde_json::to_writer(&mut *buf, k);
            buf.push(b':');
        };
        if let Some(sid) = &self.scroll_id {
            push_key(&mut out, "_scroll_id");
            let _ = serde_json::to_writer(&mut out, sid);
        }
        if let Some(pid) = &self.pit_id {
            push_key(&mut out, "pit_id");
            let _ = serde_json::to_writer(&mut out, pid);
        }
        push_key(&mut out, "took");
        let _ = serde_json::to_writer(&mut out, &self.took_ms);
        push_key(&mut out, "timed_out");
        out.extend_from_slice(if self.timed_out { b"true" } else { b"false" });
        push_key(&mut out, "_shards");
        let _ = serde_json::to_writer(
            &mut out,
            &json!({
                "total": self.total_shards,
                "successful": self.successful_shards,
                "skipped": 0,
                "failed": 0
            }),
        );
        push_key(&mut out, "hits");
        out.extend_from_slice(b"{\"total\":{\"value\":");
        let _ = serde_json::to_writer(&mut out, &self.total_hits);
        out.extend_from_slice(b",\"relation\":\"");
        out.extend_from_slice(if self.total_hits_is_gte { b"gte" } else { b"eq" });
        out.extend_from_slice(b"\"},\"max_score\":");
        match self.max_score {
            Some(ms) => {
                let _ = serde_json::to_writer(&mut out, &ms);
            }
            None => out.extend_from_slice(b"null"),
        }
        out.extend_from_slice(b",\"hits\":[");
        for (idx, h) in self.hits.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            out.extend_from_slice(b"{\"_index\":");
            let _ = serde_json::to_writer(&mut out, &h.index);
            out.extend_from_slice(b",\"_id\":");
            let _ = serde_json::to_writer(&mut out, &h.id);
            out.extend_from_slice(b",\"_score\":");
            match h.score {
                Some(s) => {
                    let _ = serde_json::to_writer(&mut out, &s);
                }
                None => out.extend_from_slice(b"null"),
            }
            if let Some(raw) = &h.raw_source {
                out.extend_from_slice(b",\"_source\":");
                out.extend_from_slice(raw.as_bytes());
            } else if let Some(src) = &h.source {
                out.extend_from_slice(b",\"_source\":");
                let _ = serde_json::to_writer(&mut out, src);
            }
            if !h.sort_values.is_empty() {
                out.extend_from_slice(b",\"sort\":");
                let _ = serde_json::to_writer(&mut out, &h.sort_values);
            }
            if let Some(hl) = &h.highlight {
                out.extend_from_slice(b",\"highlight\":");
                let _ = serde_json::to_writer(&mut out, hl);
            }
            if let Some(sf) = &h.fields {
                out.extend_from_slice(b",\"fields\":");
                let _ = serde_json::to_writer(&mut out, sf);
            }
            if let Some(ih) = &h.inner_hits {
                out.extend_from_slice(b",\"inner_hits\":");
                let _ = serde_json::to_writer(&mut out, ih);
            }
            if let Some(ex) = &h.explanation {
                out.extend_from_slice(b",\"_explanation\":");
                let _ = serde_json::to_writer(&mut out, ex);
            }
            out.push(b'}');
        }
        out.extend_from_slice(b"]}");
        if !self.aggs.is_empty() {
            push_key(&mut out, "aggregations");
            let _ = serde_json::to_writer(&mut out, &self.aggs);
        }
        if !self.suggest.is_empty() {
            push_key(&mut out, "suggest");
            let _ = serde_json::to_writer(&mut out, &self.suggest);
        }
        if let Some(prof) = &self.profile {
            push_key(&mut out, "profile");
            let _ = serde_json::to_writer(&mut out, prof);
        }
        out.push(b'}');
        out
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
            (SortKey::Score(a), SortKey::F64(b)) => cmp_f64(*a as f64, *b, order),
            (SortKey::F64(a), SortKey::Score(b)) => cmp_f64(*a, *b as f64, order),
            (SortKey::Score(a), SortKey::I64(b)) => cmp_f64(*a as f64, *b as f64, order),
            (SortKey::I64(a), SortKey::Score(b)) => cmp_f64(*a as f64, *b as f64, order),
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
    let ord = a.total_cmp(&b);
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
    analysis: Arc<AnalysisSettings>,
    seg: Arc<SegmentReader>,
}

struct ExecCounters {
    zm_skipped_blocks: AtomicUsize,
    bmw_skipped_blocks: AtomicUsize,
    bmw_matched_docs: AtomicU64,
    filter_cache_hits: AtomicUsize,
    track_limit: Option<u64>,
    shared_hits: Option<Arc<AtomicU64>>,
    /// Cross-segment MaxScoreAccumulator (mirrors ES 8.x `MaxScoreAccumulator`): stores the highest
    /// observed Top-K floor score as positive IEEE-754 `f32::to_bits()`, letting all sibling segments
    /// prune low-scoring blocks immediately from Window 0.
    shared_min_score: Option<Arc<AtomicU32>>,
    fls_includes: Vec<String>,
    fls_excludes: Vec<String>,
}

impl Default for ExecCounters {
    fn default() -> Self {
        Self {
            zm_skipped_blocks: AtomicUsize::new(0),
            bmw_skipped_blocks: AtomicUsize::new(0),
            bmw_matched_docs: AtomicU64::new(0),
            filter_cache_hits: AtomicUsize::new(0),
            track_limit: None,
            shared_hits: None,
            shared_min_score: None,
            fls_includes: Vec::new(),
            fls_excludes: Vec::new(),
        }
    }
}

impl ExecCounters {
    fn with_fls(includes: &[String], excludes: &[String]) -> Self {
        Self {
            fls_includes: includes.to_vec(),
            fls_excludes: excludes.to_vec(),
            ..Default::default()
        }
    }

    fn with_context(
        includes: &[String],
        excludes: &[String],
        track_limit: Option<u64>,
        shared_hits: Option<Arc<AtomicU64>>,
        shared_min_score: Option<Arc<AtomicU32>>,
    ) -> Self {
        Self {
            track_limit,
            shared_hits,
            shared_min_score,
            fls_includes: includes.to_vec(),
            fls_excludes: excludes.to_vec(),
            ..Default::default()
        }
    }

    #[inline]
    fn load_shared_min_score(&self) -> f32 {
        self.shared_min_score
            .as_ref()
            .map(|a| f32::from_bits(a.load(AtomicOrd::Relaxed)))
            .unwrap_or(0.0)
    }

    #[inline]
    fn raise_shared_min_score(&self, score: f32) {
        if score > 0.0 && score.is_finite() {
            if let Some(ref shared) = self.shared_min_score {
                // Non-negative IEEE-754 f32 values preserve exact ordering under unsigned `u32` max.
                shared.fetch_max(score.to_bits(), AtomicOrd::Relaxed);
            }
        }
    }

    #[inline]
    fn can_early_terminate(&self) -> bool {
        match self.track_limit {
            None => false,
            Some(0) => true,
            Some(lim) => self
                .shared_hits
                .as_ref()
                .map(|a| a.load(AtomicOrd::Relaxed) >= lim)
                .unwrap_or_else(|| self.bmw_matched_docs.load(AtomicOrd::Relaxed) >= lim),
        }
    }

    #[inline]
    fn record_bmw_matches(&self, count: u64) {
        if count == 0 {
            return;
        }
        self.bmw_matched_docs.fetch_add(count, AtomicOrd::Relaxed);
        if let Some(ref shared) = self.shared_hits {
            shared.fetch_add(count, AtomicOrd::Relaxed);
        }
    }

    fn has_fls(&self) -> bool {
        !self.fls_includes.is_empty() || !self.fls_excludes.is_empty()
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
    for snap in &pit.index_snapshots {
        for seg in &snap.segments {
            work.push(SegmentWork {
                index_name: snap.index_name.clone(),
                _shard_id: 0,
                mapping: snap.mapping.clone(),
                analysis: snap.analysis.clone(),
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
    let mut total_shards = 0usize;
    let mut work: Vec<SegmentWork> = Vec::new();
    for idx in indices {
        let mapping = Arc::new(idx.mapping.read().clone());
        let analysis = Arc::new(idx.analysis.read().clone());
        let routed_shard = req
            .routing
            .as_deref()
            .map(|r| shard_for_routing(r, idx.shards.len() as u32));
        for shard in &idx.shards {
            if let Some(target_sid) = routed_shard {
                if shard.shard_id != target_sid {
                    continue;
                }
            }
            total_shards += 1;
            let snap = shard.segments_snapshot();
            for seg in snap.iter() {
                work.push(SegmentWork {
                    index_name: idx.name.clone(),
                    _shard_id: shard.shard_id,
                    mapping: mapping.clone(),
                    analysis: analysis.clone(),
                    seg: seg.clone(),
                });
            }
        }
    }
    execute_segment_work(work, total_shards, req, breaker)
}

/// Explains why a specific document matches (or does not match) a query (`/{index}/_explain/{id}`).
pub fn explain_document(
    index: &Arc<IndexHandle>,
    doc_id_str: &str,
    query: &QueryNode,
    now_ms: i64,
) -> Value {
    let mapping = index.mapping.read().clone();
    let analysis = Arc::new(index.analysis.read().clone());
    ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = Some(analysis));
    let counters = ExecCounters::default();
    let mut matched = false;
    let mut score = 0.0f32;
    for shard in &index.shards {
        for seg in shard.segments_snapshot().iter() {
            let live = live_docs_bitmap(seg);
            for d in live.iter() {
                if seg.doc_id_str(d) == Some(doc_id_str) {
                    let scored = eval_scored(query, seg, &mapping, now_ms, &counters, None);
                    if let Some((_, sc)) = scored.into_iter().find(|(did, _)| *did == d) {
                        matched = true;
                        score = sc;
                    }
                    break;
                }
            }
        }
    }
    ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = None);
    json!({
        "_index": index.name,
        "_id": doc_id_str,
        "matched": matched,
        "explanation": {
            "value": if matched { score } else { 0.0 },
            "description": if matched {
                format!("matched query {:?} with BM25/relevance score", query)
            } else {
                "document did not match query".to_string()
            },
            "details": []
        }
    })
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
    let mut total_hits_is_gte = false;
    let mut max_score: Option<f32> = None;
    let mut all_hits: Vec<SearchHit> = Vec::new();
    let mut merged_aggs = empty_agg_map(&req.aggs);
    let mut merged_suggest: BTreeMap<String, Value> = BTreeMap::new();
    let mut any_timed_out = false;
    let mut prof = SearchProfile::default();

    for p in partials {
        total_shards += p.total_shards;
        successful_shards += p.successful_shards;
        total_hits += p.total_hits;
        if p.total_hits_is_gte || p.profile.bmw_skipped_blocks > 0 {
            total_hits_is_gte = true;
        }
        any_timed_out |= p.timed_out;
        if let Some(ms) = p.max_score {
            max_score = Some(max_score.map(|prev| prev.max(ms)).unwrap_or(ms));
        }
        all_hits.extend(p.hits);
        merge_agg_maps(&mut merged_aggs, p.agg_states);
        for (k, v) in p.suggest {
            merged_suggest.entry(k).or_insert(v);
        }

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

    // ES 8.x pure kNN contract: across multiple shards, global hits and `hits.total.value`
    // are capped at `k` (each shard proposes up to `k` neighbors, coordinator keeps global top-k).
    let has_knns = req.knn.is_some() || !req.knns.is_empty();
    if has_knns && !req.has_explicit_query && req.rank_rrf.is_none() {
        let max_k = if !req.knns.is_empty() {
            req.knns.iter().map(|k| k.k).max().unwrap_or(0)
        } else {
            req.knn.as_ref().map(|k| k.k).unwrap_or(0)
        };
        if max_k > 0 && deduped.len() > max_k {
            deduped.truncate(max_k);
        }
        total_hits = deduped.len() as u64;
        max_score = deduped.first().and_then(|h| h.score);
    }

    // Apply `search_after` cursor filter if specified.
    if let Some(after_vals) = &req.search_after {
        let after_keys: Vec<SortKey> = after_vals.iter().map(SortKey::from_json).collect();
        deduped.retain(|h| {
            let h_keys: Vec<SortKey> = h.sort_values.iter().map(SortKey::from_json).collect();
            compare_sort_key_slices(&h_keys, &after_keys, &req.sort) == Ordering::Greater
        });
    }

    // Apply `collapse` (field-based deduplication + optional `inner_hits`)
    if let Some(col) = &req.collapse {
        let mut groups: Vec<(String, SearchHit, Vec<SearchHit>)> = Vec::new();
        let mut key_pos: HashMap<String, usize> = HashMap::new();
        for hit in deduped {
            let key = hit
                .collapse_key
                .clone()
                .or_else(|| {
                    hit.source
                        .as_ref()
                        .and_then(|s| {
                            rs_schema::get_dotted(
                                s,
                                col.field.strip_suffix(".keyword").unwrap_or(&col.field),
                            )
                        })
                        .map(|v| match v {
                            Value::String(st) => st.clone(),
                            other => other.to_string(),
                        })
                })
                .unwrap_or_else(|| hit.id.clone());
            if let Some(&idx) = key_pos.get(&key) {
                groups[idx].2.push(hit);
            } else {
                key_pos.insert(key.clone(), groups.len());
                groups.push((key, hit, Vec::new()));
            }
        }
        deduped = groups
            .into_iter()
            .map(|(_, mut primary, mut others)| {
                if !col.inner_hits.is_empty() {
                    let mut ih_map = primary.inner_hits.take().unwrap_or_default();
                    let mut all_group = vec![primary.clone()];
                    all_group.append(&mut others);
                    for ih in &col.inner_hits {
                        let ih_name = ih.name.clone().unwrap_or_else(|| col.field.clone());
                        let total = all_group.len();
                        let sub_hits: Vec<Value> = all_group
                            .iter()
                            .take(ih.size)
                            .map(|h| {
                                json!({
                                    "_index": h.index,
                                    "_id": h.id,
                                    "_score": h.score,
                                    "_source": h.source
                                })
                            })
                            .collect();
                        ih_map.insert(
                            ih_name,
                            json!({
                                "hits": {
                                    "total": { "value": total, "relation": "eq" },
                                    "max_score": primary.score,
                                    "hits": sub_hits
                                }
                            }),
                        );
                    }
                    primary.inner_hits = Some(ih_map);
                }
                primary
            })
            .collect();
    }

    let final_hits: Vec<SearchHit> = deduped
        .into_iter()
        .skip(if req.search_after.is_some() { 0 } else { req.from })
        .take(req.size)
        .collect();

    let aggs_json = finalize_aggs_with_pipelines(&merged_aggs);

    SearchResponse {
        took_ms,
        timed_out: any_timed_out,
        total_shards,
        successful_shards,
        total_hits,
        total_hits_is_gte,
        max_score: if has_custom_sort { None } else { max_score },
        hits: final_hits,
        aggs: aggs_json,
        suggest: merged_suggest,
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

    let exec_start = Instant::now();
    let total_segments = work.len();

    // Snapshot-level Merged Aggregation Request Cache (mirrors ES Shard Request Cache):
    // hashes `(req.query, req.aggs)` + exact `(index_name, seg.cache_id, seg.deletes_version)`
    // across all segments in the snapshot. Any insert/update/delete/merge immediately changes
    // `cache_id` or `deletes_version`, guaranteeing 100% real-time consistency with ~20us cache hits.
    let has_knns = req.knn.is_some() || !req.knns.is_empty();
    let snap_agg_eligible = req.size == 0
        && req.from == 0
        && !req.aggs.is_empty()
        && req.dls_filter.is_none()
        && req.fls_includes.is_empty()
        && req.fls_excludes.is_empty()
        && req.post_filter.is_none()
        && req.min_score.is_none()
        && req.terminate_after.is_none()
        && !has_knns
        && req.suggest.is_empty()
        && !query_contains_date_math(&req.query)
        && !aggs_contain_date_math(&req.aggs);

    let (snap_cache_key, snap_versions): (Option<u64>, Vec<(Arc<SegmentReader>, u64)>) =
        if snap_agg_eligible {
            let mut key_buf = serde_json::to_vec(&(&req.query, &req.aggs)).unwrap_or_default();
            let mut vers = Vec::with_capacity(work.len());
            for w in &work {
                let dv = w.seg.deletes_version();
                key_buf.extend_from_slice(w.index_name.as_bytes());
                key_buf.push(0);
                key_buf.extend_from_slice(&w.seg.cache_id.to_le_bytes());
                key_buf.extend_from_slice(&dv.to_le_bytes());
                vers.push((w.seg.clone(), dv));
            }
            let sk = xxh3_64(&key_buf);
            if let Some(cached) = global_snapshot_agg_cache().get(sk) {
                let prof = SearchProfile {
                    total_segments,
                    filter_cache_hits: total_segments.max(1),
                    query_time_us: exec_start.elapsed().as_micros() as u64,
                    ..Default::default()
                };
                return Ok(DistributedPartialResult {
                    total_shards,
                    successful_shards: total_shards,
                    total_hits: cached.total_hits,
                    total_hits_is_gte: false,
                    max_score: None,
                    hits: Vec::new(),
                    agg_states: cached.aggs.clone(),
                    suggest: BTreeMap::new(),
                    timed_out: false,
                    profile: prof,
                });
            }
            (Some(sk), vers)
        } else {
            (None, Vec::new())
        };
    let needed_top = if req.collapse.is_some() {
        req.from.saturating_add(req.size).saturating_mul(6).max(200).min(100_000)
    } else if req.search_after.is_some() {
        req.size.saturating_mul(4).max(200).min(100_000)
    } else {
        req.from.saturating_add(req.size).min(100_000)
    };
    let highlight_terms = if let Some(hl) = &req.highlight {
        let q_for_hl = hl.highlight_query.as_deref().unwrap_or(&req.query);
        collect_query_highlight_terms(q_for_hl)
    } else {
        Vec::new()
    };

    // Execute `suggest` across segments if requested
    let suggest_out = if !req.suggest.is_empty() {
        execute_suggest(&work, req)
    } else {
        BTreeMap::new()
    };

    // Collect nested inner_hits paths from query AST
    let mut nested_ih_specs: Vec<(String, QueryNode, InnerHitsSpec)> = Vec::new();
    collect_nested_inner_hits(&req.query, &mut nested_ih_specs);

    // Execute every segment concurrently via Rayon with shared hit counter & MaxScoreAccumulator.
    let shared_hits = Arc::new(AtomicU64::new(0));
    let shared_min_score = Arc::new(AtomicU32::new(0));
    let seg_outputs: Vec<SegmentExecOutput> = work
        .into_par_iter()
        .map(|w| {
            execute_on_segment(
                w,
                req,
                needed_top,
                shared_hits.clone(),
                shared_min_score.clone(),
            )
        })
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

    if let Some(sk) = snap_cache_key {
        let unchanged = snap_versions
            .iter()
            .all(|(seg, dv)| seg.deletes_version() == *dv);
        if unchanged {
            global_snapshot_agg_cache().insert(
                sk,
                Arc::new(AggStateMapCacheEntry {
                    total_hits,
                    aggs: merged_aggs.clone(),
                }),
            );
        }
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
    let fetch_limit = if req.collapse.is_some() {
        needed_top
    } else if req.search_after.is_some() {
        req.size
    } else {
        req.from.saturating_add(req.size)
    };
    let has_custom_sort = !req.sort.is_empty();
    let has_fls = !req.fls_includes.is_empty() || !req.fls_excludes.is_empty();

    let raw_passthrough = req.raw_source_passthrough
        && matches!(req.source_filter, SourceFilter::All)
        && !has_fls
        && req.highlight.is_none()
        && req.script_fields.is_empty()
        && req.runtime_mappings.is_empty()
        && req.fields.is_empty()
        && req.stored_fields.is_empty()
        && req.collapse.is_none()
        && nested_ih_specs.is_empty();

    let top_cands: Vec<CandidateHit> = all_candidates.into_iter().take(fetch_limit).collect();

    let hits: Vec<SearchHit> = if raw_passthrough {
        let build_raw_hit = |cand: CandidateHit| -> SearchHit {
            let id = cand
                .seg
                .doc_id_str(cand.doc_id)
                .unwrap_or_default()
                .to_string();
            let raw_source = cand
                .seg
                .doc_source_bytes(cand.doc_id)
                .ok()
                .and_then(|b| String::from_utf8(b).ok());
            let explanation = if req.explain {
                Some(json!({
                    "value": cand.score,
                    "description": format!("relevance score from query {:?} on segment {}", req.query, cand.seg.segment_id),
                    "details": []
                }))
            } else {
                None
            };
            let sort_values = if has_custom_sort {
                cand.sort_keys.iter().map(|k| k.to_json()).collect()
            } else {
                Vec::new()
            };
            SearchHit {
                index: cand.index,
                id,
                score: if has_custom_sort {
                    None
                } else {
                    Some(cand.score)
                },
                sort_values,
                source: None,
                raw_source,
                highlight: None,
                fields: None,
                inner_hits: None,
                explanation,
                collapse_key: None,
            }
        };
        if top_cands.len() >= 4 {
            top_cands.into_par_iter().map(build_raw_hit).collect()
        } else {
            top_cands.into_iter().map(build_raw_hit).collect()
        }
    } else {
        let mut hits = Vec::with_capacity(top_cands.len());
        for cand in top_cands {
            let id = cand
                .seg
                .doc_id_str(cand.doc_id)
                .unwrap_or_default()
                .to_string();

            let need_raw = !matches!(req.source_filter, SourceFilter::None)
                || req.highlight.is_some()
                || !req.script_fields.is_empty()
                || !req.runtime_mappings.is_empty()
                || !req.fields.is_empty()
                || !req.stored_fields.is_empty()
                || req.collapse.is_some()
                || !nested_ih_specs.is_empty();
            let raw_val = if need_raw {
                cand.seg
                    .doc_source_bytes(cand.doc_id)
                    .ok()
                    .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            } else {
                None
            };
            // Enforce Field-Level Security BEFORE highlight, script_fields, runtime_mappings,
            // stored_fields, and nested inner_hits so forbidden fields can never leak through any side channel.
            let fls_val = if has_fls {
                raw_val.map(|v| filter_json_fields(v, &req.fls_includes, &req.fls_excludes))
            } else {
                raw_val
            };

            let highlight = match (&req.highlight, &fls_val) {
                (Some(hl_spec), Some(val)) => build_highlights(val, hl_spec, &highlight_terms),
                _ => None,
            };

            // Evaluate script_fields, runtime_mappings, and requested `fields` / `stored_fields`
            let mut fields_map: BTreeMap<String, Vec<Value>> = BTreeMap::new();
            if let Some(val) = &fls_val {
                for (fname, spec) in &req.script_fields {
                    if let Ok(v) = eval_script_value(spec, val) {
                        if !v.is_null() {
                            fields_map.insert(fname.clone(), vec![v]);
                        }
                    }
                }
                for (rname, rdef) in &req.runtime_mappings {
                    if let Ok(v) = eval_script_value(&rdef.script, val) {
                        if !v.is_null() {
                            fields_map.insert(rname.clone(), vec![v]);
                        }
                    }
                }
                for req_f in req.fields.iter().chain(req.stored_fields.iter()) {
                    if fields_map.contains_key(req_f) || req_f == "_none_" {
                        continue;
                    }
                    if req_f == "*" {
                        if let Some(obj) = val.as_object() {
                            for (k, v) in obj {
                                fields_map.entry(k.clone()).or_insert_with(|| vec![v.clone()]);
                            }
                        }
                    } else if let Some(v) = rs_schema::get_dotted(val, req_f) {
                        fields_map.insert(req_f.clone(), vec![v.clone()]);
                    }
                }
            }
            // Apply FLS to `fields_map`
            if has_fls {
                fields_map.retain(|k, _| fls_allows_field(k, &req.fls_includes, &req.fls_excludes));
            }
            let fields = if fields_map.is_empty() {
                None
            } else {
                Some(fields_map)
            };

            // Compute `nested.inner_hits` if requested in query
            let inner_hits = if !nested_ih_specs.is_empty() {
                if let Some(val) = &fls_val {
                    let mut ih_out = BTreeMap::new();
                    for (npath, nq, ih_spec) in &nested_ih_specs {
                        let name = ih_spec.name.clone().unwrap_or_else(|| npath.clone());
                        let matched_elems =
                            collect_matched_nested_elements(val, npath, nq, req.now_ms);
                        let total = matched_elems.len();
                        let sub_hits: Vec<Value> = matched_elems
                            .into_iter()
                            .take(ih_spec.size)
                            .map(|(offset, elem)| {
                                json!({
                                    "_index": cand.index,
                                    "_id": id,
                                    "_nested": { "field": npath, "offset": offset },
                                    "_score": cand.score,
                                    "_source": elem
                                })
                            })
                            .collect();
                        ih_out.insert(
                            name,
                            json!({
                                "hits": {
                                    "total": { "value": total, "relation": "eq" },
                                    "max_score": cand.score,
                                    "hits": sub_hits
                                }
                            }),
                        );
                    }
                    if ih_out.is_empty() { None } else { Some(ih_out) }
                } else {
                    None
                }
            } else {
                None
            };

            let explanation = if req.explain {
                Some(json!({
                    "value": cand.score,
                    "description": format!("relevance score from query {:?} on segment {}", req.query, cand.seg.segment_id),
                    "details": []
                }))
            } else {
                None
            };

            let collapse_key = req.collapse.as_ref().and_then(|col| {
                let raw_f = col.field.strip_suffix(".keyword").unwrap_or(&col.field);
                let allowed_col = !has_fls
                    || fls_allows_field(&col.field, &req.fls_includes, &req.fls_excludes);
                if allowed_col {
                    if let Some(kw) = cand
                        .seg
                        .keyword_column(&col.field)
                        .or_else(|| cand.seg.keyword_column(raw_f))
                    {
                        if let Some(ord) = kw.get_first_ord(cand.doc_id) {
                            return Some(kw.dict_str(ord).to_string());
                        }
                    }
                    if let Some(ic) = cand
                        .seg
                        .i64_column(&col.field)
                        .or_else(|| cand.seg.i64_column(raw_f))
                    {
                        if let Some(v) = ic.get_first(cand.doc_id) {
                            return Some(v.to_string());
                        }
                    }
                }
                fls_val
                    .as_ref()
                    .and_then(|v| rs_schema::get_dotted(v, raw_f))
                    .map(|v| match v {
                        Value::String(st) => st.clone(),
                        other => other.to_string(),
                    })
            });

            let source = match (&req.source_filter, fls_val) {
                (SourceFilter::None, _) => None,
                (SourceFilter::All, v) => v,
                (SourceFilter::Patterns { includes, excludes }, Some(v)) => {
                    Some(filter_json_fields(v, includes, excludes))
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
                raw_source: None,
                highlight,
                fields,
                inner_hits,
                explanation,
                collapse_key,
            });
        }
        hits
    };
    prof.fetch_time_us = fetch_start.elapsed().as_micros() as u64;
    let timed_out = req
        .timeout_ms
        .map(|limit| exec_start.elapsed().as_millis() as u64 > limit)
        .unwrap_or(false);

    Ok(DistributedPartialResult {
        total_shards,
        successful_shards: total_shards,
        total_hits,
        total_hits_is_gte: prof.bmw_skipped_blocks > 0,
        max_score: if has_custom_sort { None } else { max_score },
        hits,
        agg_states: merged_aggs,
        suggest: suggest_out,
        timed_out,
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
        let analysis = Arc::new(idx.analysis.read().clone());
        for shard in &idx.shards {
            for seg in shard.segments_snapshot().iter() {
                work.push((mapping.clone(), analysis.clone(), seg.clone()));
            }
        }
    }
    let count: u64 = work
        .into_par_iter()
        .map(|(mapping, analysis, seg)| {
            ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = Some(analysis));
            let res = if can_prune_segment(query, &seg, &mapping, now_ms) {
                0u64
            } else {
                let counters = ExecCounters::default();
                let bm = eval_filter_bitmap(query, &seg, &mapping, now_ms, &counters);
                bm.len()
            };
            ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = None);
            res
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
        let analysis = Arc::new(idx.analysis.read().clone());
        ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = Some(analysis));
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
        ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = None);
    }
    out
}

fn execute_on_segment(
    w: SegmentWork,
    req: &SearchRequest,
    needed_top: usize,
    shared_hits: Arc<AtomicU64>,
    shared_min_score: Arc<AtomicU32>,
) -> SegmentExecOutput {
    ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = Some(w.analysis.clone()));
    let res = execute_on_segment_inner(w, req, needed_top, shared_hits, shared_min_score);
    ACTIVE_ANALYSIS.with(|c| *c.borrow_mut() = None);
    res
}

fn query_contains_date_math(q: &QueryNode) -> bool {
    match q {
        QueryNode::Range { gte, gt, lte, lt, .. } => {
            bound_uses_now(gte) || bound_uses_now(gt) || bound_uses_now(lte) || bound_uses_now(lt)
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => must
            .iter()
            .chain(filter.iter())
            .chain(should.iter())
            .chain(must_not.iter())
            .any(query_contains_date_math),
        QueryNode::ConstantScore { filter, .. }
        | QueryNode::Nested { query: filter, .. }
        | QueryNode::HasChild { query: filter, .. }
        | QueryNode::HasParent { query: filter, .. }
        | QueryNode::FunctionScore { query: filter, .. } => query_contains_date_math(filter),
        QueryNode::DisMax { queries, .. } => queries.iter().any(query_contains_date_math),
        QueryNode::Boosting {
            positive, negative, ..
        } => query_contains_date_math(positive) || query_contains_date_math(negative),
        QueryNode::Pinned { organic, .. } => query_contains_date_math(organic),
        _ => false,
    }
}

fn aggs_contain_date_math(aggs: &BTreeMap<String, AggSpec>) -> bool {
    for spec in aggs.values() {
        match spec {
            AggSpec::Filter { filter, sub_aggs } => {
                if query_contains_date_math(filter) || aggs_contain_date_math(sub_aggs) {
                    return true;
                }
            }
            AggSpec::Filters { filters, sub_aggs } => {
                if filters.values().any(query_contains_date_math)
                    || aggs_contain_date_math(sub_aggs)
                {
                    return true;
                }
            }
            AggSpec::Terms { sub_aggs, .. }
            | AggSpec::MultiTerms { sub_aggs, .. }
            | AggSpec::DateHistogram { sub_aggs, .. }
            | AggSpec::AutoDateHistogram { sub_aggs, .. }
            | AggSpec::Histogram { sub_aggs, .. }
            | AggSpec::Range { sub_aggs, .. }
            | AggSpec::DateRange { sub_aggs, .. }
            | AggSpec::IpRange { sub_aggs, .. }
            | AggSpec::GeoDistance { sub_aggs, .. }
            | AggSpec::GeohashGrid { sub_aggs, .. }
            | AggSpec::SignificantTerms { sub_aggs, .. }
            | AggSpec::Composite { sub_aggs, .. }
            | AggSpec::Global { sub_aggs }
            | AggSpec::Missing { sub_aggs, .. }
            | AggSpec::Nested { sub_aggs, .. }
            | AggSpec::ReverseNested { sub_aggs, .. }
            | AggSpec::Sampler { sub_aggs, .. } => {
                if aggs_contain_date_math(sub_aggs) {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// Returns `Some(constant_boost)` for queries whose score is identical for every matching document,
/// allowing zero-HashMap RoaringBitmap execution without altering scores or sort order.
fn constant_score_query_boost(q: &QueryNode) -> Option<f32> {
    match q {
        QueryNode::MatchAll { boost } => Some(*boost),
        QueryNode::MatchNone => Some(0.0),
        QueryNode::ConstantScore { boost, .. } => Some(*boost),
        QueryNode::Bool {
            must,
            should,
            boost,
            ..
        } if must.is_empty() && should.is_empty() => Some(*boost),
        QueryNode::Exists { .. } => Some(1.0),
        QueryNode::Terms { boost, .. }
        | QueryNode::Ids { boost, .. }
        | QueryNode::Range { boost, .. }
        | QueryNode::Prefix { boost, .. }
        | QueryNode::Wildcard { boost, .. }
        | QueryNode::Regexp { boost, .. }
        | QueryNode::Fuzzy { boost, .. }
        | QueryNode::Nested { boost, .. }
        | QueryNode::TermsSet { boost, .. }
        | QueryNode::GeoDistance { boost, .. }
        | QueryNode::GeoBoundingBox { boost, .. }
        | QueryNode::GeoPolygon { boost, .. }
        | QueryNode::GeoShape { boost, .. }
        | QueryNode::ParentId { boost, .. }
        | QueryNode::HasChild { boost, .. }
        | QueryNode::HasParent { boost, .. }
        | QueryNode::Percolate { boost, .. } => Some(*boost),
        _ => None,
    }
}

/// Zero-allocation Top-K selector for single-column numeric (`i64` / `f64`) sorts directly over a
/// `RoaringBitmap` or doc slice, avoiding millions of `CandidateHit` and `SortKey` heap allocations.
fn select_top_k_single_numeric_sort(
    w: &SegmentWork,
    bm: &RoaringBitmap,
    sort: &SortSpec,
    needed_top: usize,
    const_score: f32,
) -> Option<Vec<CandidateHit>> {
    if sort.geo_distance.is_some()
        || matches!(sort.field.as_str(), "_score" | "_doc" | "_id")
        || needed_top == 0
    {
        return None;
    }
    let field = w.mapping.resolve_alias(&sort.field);
    if let Some(icol) = w.seg.i64_column(field) {
        #[derive(Clone, Copy)]
        struct EntryI64 {
            missing: bool,
            val: i64,
            doc_id: DocId,
            desc: bool,
        }
        impl PartialEq for EntryI64 {
            fn eq(&self, o: &Self) -> bool {
                self.missing == o.missing && self.val == o.val && self.doc_id == o.doc_id
            }
        }
        impl Eq for EntryI64 {}
        impl PartialOrd for EntryI64 {
            fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
                Some(self.cmp(o))
            }
        }
        impl Ord for EntryI64 {
            fn cmp(&self, o: &Self) -> Ordering {
                // Max-heap by "worst" so `peek()` is the worst kept element to evict.
                let ord = match (self.missing, o.missing) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => {
                        if self.desc {
                            o.val.cmp(&self.val)
                        } else {
                            self.val.cmp(&o.val)
                        }
                    }
                };
                ord.then_with(|| self.doc_id.cmp(&o.doc_id))
            }
        }
        let desc = sort.order == SortOrder::Desc;
        let mut heap: BinaryHeap<EntryI64> = BinaryHeap::with_capacity(needed_top + 1);
        for d in bm.iter() {
            let (missing, val) = match icol.get_first(d) {
                Some(v) => (false, v),
                None => (true, 0),
            };
            let cand = EntryI64 {
                missing,
                val,
                doc_id: d,
                desc,
            };
            if heap.len() < needed_top {
                heap.push(cand);
            } else if let Some(worst) = heap.peek() {
                if cand < *worst {
                    heap.pop();
                    heap.push(cand);
                }
            }
        }
        let out = heap
            .into_iter()
            .map(|e| CandidateHit {
                index: w.index_name.clone(),
                seg: w.seg.clone(),
                doc_id: e.doc_id,
                score: const_score,
                sort_keys: vec![if e.missing {
                    SortKey::Missing
                } else {
                    SortKey::I64(e.val)
                }],
            })
            .collect();
        return Some(out);
    }
    if let Some(fcol) = w.seg.f64_column(field) {
        #[derive(Clone, Copy)]
        struct EntryF64 {
            missing: bool,
            val: f64,
            doc_id: DocId,
            desc: bool,
        }
        impl PartialEq for EntryF64 {
            fn eq(&self, o: &Self) -> bool {
                self.missing == o.missing
                    && self.val.to_bits() == o.val.to_bits()
                    && self.doc_id == o.doc_id
            }
        }
        impl Eq for EntryF64 {}
        impl PartialOrd for EntryF64 {
            fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
                Some(self.cmp(o))
            }
        }
        impl Ord for EntryF64 {
            fn cmp(&self, o: &Self) -> Ordering {
                let ord = match (self.missing, o.missing) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => {
                        if self.desc {
                            o.val.total_cmp(&self.val)
                        } else {
                            self.val.total_cmp(&o.val)
                        }
                    }
                };
                ord.then_with(|| self.doc_id.cmp(&o.doc_id))
            }
        }
        let desc = sort.order == SortOrder::Desc;
        let mut heap: BinaryHeap<EntryF64> = BinaryHeap::with_capacity(needed_top + 1);
        for d in bm.iter() {
            let (missing, val) = match fcol.get_first(d) {
                Some(v) => (false, v),
                None => (true, 0.0),
            };
            let cand = EntryF64 {
                missing,
                val,
                doc_id: d,
                desc,
            };
            if heap.len() < needed_top {
                heap.push(cand);
            } else if let Some(worst) = heap.peek() {
                if cand < *worst {
                    heap.pop();
                    heap.push(cand);
                }
            }
        }
        let out = heap
            .into_iter()
            .map(|e| CandidateHit {
                index: w.index_name.clone(),
                seg: w.seg.clone(),
                doc_id: e.doc_id,
                score: const_score,
                sort_keys: vec![if e.missing {
                    SortKey::Missing
                } else {
                    SortKey::F64(e.val)
                }],
            })
            .collect();
        return Some(out);
    }
    None
}

fn execute_on_segment_inner(
    w: SegmentWork,
    req: &SearchRequest,
    needed_top: usize,
    shared_hits: Arc<AtomicU64>,
    shared_min_score: Arc<AtomicU32>,
) -> SegmentExecOutput {
    let q_start = Instant::now();
    let has_global_agg = req
        .aggs
        .values()
        .any(|s| matches!(s, crate::dsl::AggSpec::Global { .. }));
    let has_knns = req.knn.is_some() || !req.knns.is_empty();

    // 0. Segment-level Aggregation Request Cache (mirrors ES Shard Request Cache for `size == 0`,
    //    auto-invalidated by `seg.cache_id` on merges and `seg.deletes_version()` on deletes).
    let agg_cache_eligible = req.size == 0
        && req.from == 0
        && !req.aggs.is_empty()
        && req.dls_filter.is_none()
        && req.fls_includes.is_empty()
        && req.fls_excludes.is_empty()
        && req.post_filter.is_none()
        && req.min_score.is_none()
        && req.terminate_after.is_none()
        && !has_knns
        && req.suggest.is_empty()
        && !query_contains_date_math(&req.query)
        && !aggs_contain_date_math(&req.aggs);

    let (agg_cache_key, del_ver_before) = if agg_cache_eligible {
        let del_ver = w.seg.deletes_version();
        let key_opt = serde_json::to_vec(&(&req.query, &req.aggs)).ok().map(|mut b| {
            b.push(0);
            b.extend_from_slice(w.index_name.as_bytes());
            xxh3_64(&b)
        });
        if let Some(k) = key_opt {
            if let Some(cached) = global_agg_cache().get(w.seg.cache_id, del_ver, k) {
                return SegmentExecOutput {
                    pruned: false,
                    zm_skipped_blocks: 0,
                    bmw_skipped_blocks: 0,
                    filter_cache_hits: 1,
                    scanned_docs: 0,
                    total_hits: cached.total_hits,
                    max_score: None,
                    candidates: Vec::new(),
                    aggs: cached.aggs.clone(),
                    query_us: q_start.elapsed().as_micros() as u64,
                    agg_us: 0,
                };
            }
        }
        (key_opt, del_ver)
    } else {
        (None, 0)
    };

    let counters = ExecCounters::with_context(
        &req.fls_includes,
        &req.fls_excludes,
        req.track_total_hits_limit,
        Some(shared_hits),
        Some(shared_min_score),
    );

    // 1. Segment-level ZoneMap & Bloom Filter pruning
    let can_prune = !has_knns
        && !has_global_agg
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

    // Optional Document-Level Security (DLS) bitmap restriction
    let dls_bm: Option<RoaringBitmap> = req
        .dls_filter
        .as_ref()
        .map(|dq| eval_filter_bitmap(dq, &w.seg, &w.mapping, req.now_ms, &counters));

    // Fast Zero-HashMap RoaringBitmap path for constant-score queries (Bool filter-only, Range,
    // GeoDistance, Nested, MatchAll, ConstantScore, etc.) when no rescore is needed!
    if !has_knns && req.rescore.is_empty() {
        if let Some(const_boost) = constant_score_query_boost(&req.query) {
            let mut bm = eval_filter_bitmap(&req.query, &w.seg, &w.mapping, req.now_ms, &counters);
            if let Some(ref allowed_dls) = dls_bm {
                bm &= allowed_dls;
            }
            if let Some(min_s) = req.min_score {
                if const_boost < min_s {
                    bm.clear();
                }
            }
            if let Some(cap) = req.terminate_after {
                let lim = cap as u64;
                if bm.len() > lim {
                    let mut capped = RoaringBitmap::new();
                    for d in bm.iter().take(cap as usize) {
                        capped.insert(d);
                    }
                    bm = capped;
                }
            }
            let query_us = q_start.elapsed().as_micros() as u64;

            // Aggregations BEFORE post_filter
            let agg_start = Instant::now();
            let aggs = if !req.aggs.is_empty() && (!bm.is_empty() || has_global_agg) {
                let matched_vec: Vec<DocId> = bm.iter().collect();
                let eval_fn = |q: &QueryNode, s: &SegmentReader, m: &IndexMapping, now: i64| {
                    let mut sub_bm = eval_filter_bitmap(q, s, m, now, &counters);
                    if let Some(ref dls) = dls_bm {
                        sub_bm &= dls;
                    }
                    sub_bm
                };
                let agg_sec = AggSecurityCtx {
                    dls_bm: dls_bm.as_ref(),
                    fls_includes: &req.fls_includes,
                    fls_excludes: &req.fls_excludes,
                };
                execute_segment_aggs(
                    &w.index_name,
                    &req.aggs,
                    &w.seg,
                    &matched_vec,
                    &w.mapping,
                    req.now_ms,
                    &eval_fn,
                    &agg_sec,
                )
            } else {
                empty_agg_map(&req.aggs)
            };
            let agg_us = agg_start.elapsed().as_micros() as u64;

            if let Some(pf) = &req.post_filter {
                bm &= eval_filter_bitmap(pf, &w.seg, &w.mapping, req.now_ms, &counters);
            }

            let total_hits = bm.len();
            if let Some(k) = agg_cache_key {
                if w.seg.deletes_version() == del_ver_before {
                    global_agg_cache().insert(
                        w.seg.cache_id,
                        del_ver_before,
                        k,
                        Arc::new(AggStateMapCacheEntry {
                            total_hits,
                            aggs: aggs.clone(),
                        }),
                    );
                }
            }

            let max_score = if total_hits > 0 && req.sort.is_empty() {
                Some(const_boost)
            } else {
                None
            };
            let candidates = if needed_top == 0 || bm.is_empty() {
                Vec::new()
            } else if req.sort.is_empty() {
                bm.iter()
                    .take(needed_top)
                    .map(|doc_id| CandidateHit {
                        index: w.index_name.clone(),
                        seg: w.seg.clone(),
                        doc_id,
                        score: const_boost,
                        sort_keys: Vec::new(),
                    })
                    .collect()
            } else if req.sort.len() == 1 && req.search_after.is_none() {
                if let Some(fast_cands) =
                    select_top_k_single_numeric_sort(&w, &bm, &req.sort[0], needed_top, const_boost)
                {
                    fast_cands
                } else {
                    let mut local: Vec<CandidateHit> = bm
                        .iter()
                        .map(|doc_id| {
                            let sort_keys = extract_sort_keys(
                                &w.seg,
                                doc_id,
                                const_boost,
                                &req.sort,
                                &w.mapping,
                            );
                            CandidateHit {
                                index: w.index_name.clone(),
                                seg: w.seg.clone(),
                                doc_id,
                                score: const_boost,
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
                    local
                }
            } else {
                let after_keys_opt: Option<Vec<SortKey>> = req
                    .search_after
                    .as_ref()
                    .map(|vals| vals.iter().map(SortKey::from_json).collect());
                let mut local: Vec<CandidateHit> = bm
                    .iter()
                    .filter_map(|doc_id| {
                        let sort_keys =
                            extract_sort_keys(&w.seg, doc_id, const_boost, &req.sort, &w.mapping);
                        if let Some(ref ak) = after_keys_opt {
                            if compare_sort_key_slices(&sort_keys, ak, &req.sort)
                                != Ordering::Greater
                            {
                                return None;
                            }
                        }
                        Some(CandidateHit {
                            index: w.index_name.clone(),
                            seg: w.seg.clone(),
                            doc_id,
                            score: const_boost,
                            sort_keys,
                        })
                    })
                    .collect();
                if local.len() > needed_top {
                    local.select_nth_unstable_by(needed_top, |a, b| {
                        compare_candidates(a, b, &req.sort)
                    });
                    local.truncate(needed_top);
                }
                local
            };

            return SegmentExecOutput {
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
            };
        }
    }

    // 2. Hybrid BM25 + multi-Vector kNN RRF path or standard scored path
    let (mut matched_docs, mut scores_opt): (Vec<DocId>, Option<Vec<f32>>) = if has_knns {
        let all_knns: Vec<&KnnRequest> = if !req.knns.is_empty() {
            req.knns.iter().collect()
        } else {
            req.knn.iter().collect()
        };
        let rank_k = req
            .rank_rrf
            .as_ref()
            .map(|r| r.rank_constant)
            .unwrap_or(60) as f32;
        let mut lists: Vec<Vec<(DocId, f32)>> = Vec::new();
        if req.has_explicit_query {
            lists.push(eval_scored(
                &req.query,
                &w.seg,
                &w.mapping,
                req.now_ms,
                &counters,
                None,
            ));
        }
        for kreq in all_knns {
            lists.push(eval_knn_scored(
                kreq,
                &w.seg,
                &w.mapping,
                req.now_ms,
                &counters,
                dls_bm.as_ref(),
            ));
        }
        let fused = if lists.len() == 1 {
            lists.pop().unwrap()
        } else {
            fuse_rrf_multi(lists, rank_k)
        };
        let mut docs = Vec::with_capacity(fused.len());
        let mut sc = Vec::with_capacity(fused.len());
        for (d, s) in fused {
            docs.push(d);
            sc.push(s);
        }
        (docs, Some(sc))
    } else {
        let need_scores = (req.sort.is_empty() && needed_top > 0)
            || req.sort.iter().any(|s| s.field == "_score")
            || req.min_score.is_some()
            || !req.rescore.is_empty();
        if need_scores {
            let bmw_top_k = if req.aggs.is_empty()
                && req.track_total_hits_limit.is_some()
                && req.post_filter.is_none()
                && req.dls_filter.is_none()
                && req.rescore.is_empty()
                && req.sort.is_empty()
                && req.collapse.is_none()
                && req.search_after.is_none()
                && req.min_score.is_none()
                && req.terminate_after.is_none()
            {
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

    // Enforce DLS restriction before aggregations AND hits
    if let Some(ref allowed_dls) = dls_bm {
        if let Some(scores) = &mut scores_opt {
            let mut nd = Vec::with_capacity(matched_docs.len());
            let mut ns = Vec::with_capacity(scores.len());
            for (d, s) in matched_docs.into_iter().zip(scores.drain(..)) {
                if allowed_dls.contains(d) {
                    nd.push(d);
                    ns.push(s);
                }
            }
            matched_docs = nd;
            *scores = ns;
        } else {
            matched_docs.retain(|d| allowed_dls.contains(*d));
        }
    }

    // Apply `terminate_after` early cap if requested
    if let Some(cap) = req.terminate_after {
        let limit = cap as usize;
        if matched_docs.len() > limit {
            matched_docs.truncate(limit);
            if let Some(sc) = &mut scores_opt {
                sc.truncate(limit);
            }
        }
    }

    // Apply `min_score` threshold
    if let Some(min_s) = req.min_score {
        if let Some(scores) = &mut scores_opt {
            let mut nd = Vec::with_capacity(matched_docs.len());
            let mut ns = Vec::with_capacity(scores.len());
            for (d, s) in matched_docs.into_iter().zip(scores.drain(..)) {
                if s >= min_s {
                    nd.push(d);
                    ns.push(s);
                }
            }
            matched_docs = nd;
            *scores = ns;
        }
    }

    let query_us = q_start.elapsed().as_micros() as u64;

    // 3. Columnar Batch Aggregations over `query` matches (BEFORE `post_filter` per ES spec!)
    let agg_start = Instant::now();
    let aggs = if !req.aggs.is_empty() && (!matched_docs.is_empty() || has_global_agg) {
        let eval_fn = |q: &QueryNode, s: &SegmentReader, m: &IndexMapping, now: i64| {
            let mut bm = eval_filter_bitmap(q, s, m, now, &counters);
            if let Some(ref dls) = dls_bm {
                bm &= dls;
            }
            bm
        };
        let agg_sec = AggSecurityCtx {
            dls_bm: dls_bm.as_ref(),
            fls_includes: &req.fls_includes,
            fls_excludes: &req.fls_excludes,
        };
        execute_segment_aggs(
            &w.index_name,
            &req.aggs,
            &w.seg,
            &matched_docs,
            &w.mapping,
            req.now_ms,
            &eval_fn,
            &agg_sec,
        )
    } else {
        empty_agg_map(&req.aggs)
    };
    let agg_us = agg_start.elapsed().as_micros() as u64;

    // 3.5. Apply `post_filter` AFTER aggregations so faceted counts remain intact while hits narrow!
    if let Some(pf) = &req.post_filter {
        let pf_bm = eval_filter_bitmap(pf, &w.seg, &w.mapping, req.now_ms, &counters);
        if let Some(scores) = &mut scores_opt {
            let mut nd = Vec::with_capacity(matched_docs.len());
            let mut ns = Vec::with_capacity(scores.len());
            for (d, s) in matched_docs.into_iter().zip(scores.drain(..)) {
                if pf_bm.contains(d) {
                    nd.push(d);
                    ns.push(s);
                }
            }
            matched_docs = nd;
            *scores = ns;
        } else {
            matched_docs.retain(|d| pf_bm.contains(*d));
        }
    }

    let total_hits = matched_docs
        .len()
        .max(counters.bmw_matched_docs.load(AtomicOrd::Relaxed) as usize) as u64;
    if let Some(k) = agg_cache_key {
        if w.seg.deletes_version() == del_ver_before {
            global_agg_cache().insert(
                w.seg.cache_id,
                del_ver_before,
                k,
                Arc::new(AggStateMapCacheEntry {
                    total_hits,
                    aggs: aggs.clone(),
                }),
            );
        }
    }

    // 3.6. Apply `rescore` window re-scoring on top candidates
    if !req.rescore.is_empty() && !matched_docs.is_empty() {
        let mut pairs: Vec<(DocId, f32)> = match scores_opt.take() {
            Some(sc) => matched_docs.iter().copied().zip(sc.into_iter()).collect(),
            None => matched_docs.iter().copied().map(|d| (d, 1.0)).collect(),
        };
        pairs.sort_by(|a, b| b.1.total_cmp(&a.1));
        for rs in &req.rescore {
            let win = rs.window_size.min(pairs.len());
            let rescore_map: HashMap<DocId, f32> = eval_scored(
                &rs.rescore_query,
                &w.seg,
                &w.mapping,
                req.now_ms,
                &counters,
                None,
            )
            .into_iter()
            .collect();
            for (d, sc) in pairs[..win].iter_mut() {
                let add = rescore_map.get(d).copied().unwrap_or(0.0);
                *sc = *sc * rs.query_weight + add * rs.rescore_query_weight;
            }
            pairs[..win].sort_by(|a, b| b.1.total_cmp(&a.1));
        }
        matched_docs = pairs.iter().map(|(d, _)| *d).collect();
        scores_opt = Some(pairs.into_iter().map(|(_, s)| s).collect());
    }

    // 4. Local Top-K candidate selection without touching `_source`.
    let mut max_score: Option<f32> = None;
    let mut candidates = Vec::new();
    let after_keys_opt: Option<Vec<SortKey>> = req
        .search_after
        .as_ref()
        .map(|vals| vals.iter().map(SortKey::from_json).collect());
    if needed_top > 0 && !matched_docs.is_empty() {
        let has_custom_sort = !req.sort.is_empty();
        if let Some(scores) = scores_opt {
            for &s in &scores {
                max_score = Some(max_score.map(|m| m.max(s)).unwrap_or(s));
            }
            if has_custom_sort {
                let mut local: Vec<CandidateHit> = matched_docs
                    .iter()
                    .copied()
                    .zip(scores.into_iter())
                    .filter_map(|(doc_id, score)| {
                        let sort_keys =
                            extract_sort_keys(&w.seg, doc_id, score, &req.sort, &w.mapping);
                        if let Some(ref ak) = after_keys_opt {
                            if compare_sort_key_slices(&sort_keys, ak, &req.sort)
                                != Ordering::Greater
                            {
                                return None;
                            }
                        }
                        Some(CandidateHit {
                            index: w.index_name.clone(),
                            seg: w.seg.clone(),
                            doc_id,
                            score,
                            sort_keys,
                        })
                    })
                    .collect();
                if local.len() > needed_top {
                    local.select_nth_unstable_by(needed_top, |a, b| {
                        compare_candidates(a, b, &req.sort)
                    });
                    local.truncate(needed_top);
                }
                candidates = local;
            } else {
                let mut pairs: Vec<(DocId, f32)> = matched_docs
                    .iter()
                    .copied()
                    .zip(scores.into_iter())
                    .collect();
                if pairs.len() > needed_top {
                    pairs.select_nth_unstable_by(needed_top, |a, b| {
                        b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0))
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
            }
        } else {
            let mut local: Vec<CandidateHit> = matched_docs
                .iter()
                .filter_map(|&doc_id| {
                    let sort_keys = extract_sort_keys(&w.seg, doc_id, 1.0, &req.sort, &w.mapping);
                    if let Some(ref ak) = after_keys_opt {
                        if compare_sort_key_slices(&sort_keys, ak, &req.sort) != Ordering::Greater {
                            return None;
                        }
                    }
                    Some(CandidateHit {
                        index: w.index_name.clone(),
                        seg: w.seg.clone(),
                        doc_id,
                        score: 1.0,
                        sort_keys,
                    })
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

/// Multi-list Reciprocal Rank Fusion (RRF): combines lexical BM25 + N vector kNN rankings seamlessly.
fn fuse_rrf_multi(lists: Vec<Vec<(DocId, f32)>>, rank_constant: f32) -> Vec<(DocId, f32)> {
    let mut fused: HashMap<DocId, f32> = HashMap::new();
    for mut list in lists {
        list.sort_by(|a, b| b.1.total_cmp(&a.1));
        for (rank, (doc_id, _)) in list.into_iter().enumerate() {
            *fused.entry(doc_id).or_insert(0.0) += 1.0 / (rank_constant + (rank as f32 + 1.0));
        }
    }
    fused.into_iter().collect()
}

fn eval_knn_scored(
    knn: &KnnRequest,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    counters: &ExecCounters,
    dls_bm: Option<&RoaringBitmap>,
) -> Vec<(DocId, f32)> {
    let Some(hnsw) = seg.vector_index(&knn.field) else {
        return Vec::new();
    };
    let mut allowed = if let Some(filter_q) = &knn.filter {
        eval_filter_bitmap(filter_q, seg, mapping, now_ms, counters)
    } else {
        live_docs_bitmap(seg)
    };
    if let Some(dls) = dls_bm {
        allowed &= dls;
    }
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
        QueryNode::Exists { field } => {
            let field = mapping.resolve_alias(field);
            !seg.has_field(field)
        }
        QueryNode::Term { field, value, .. } => {
            let field = mapping.resolve_alias(field);
            let ft = mapping.resolve_field(field).and_then(|f| f.field_type);
            if ft.is_some_and(|t| t.is_range_type()) {
                return false;
            }
            if let Some(s) = value.as_str() {
                let norm_s = normalize_term_for_field(field, s, mapping);
                // Do not Bloom-prune CIDR notation queries (e.g., "10.0.0.0/16") against exact IP strings.
                let is_cidr = norm_s.contains('/') && matches!(ft, Some(FieldType::Ip) | None);
                if !is_cidr && matches!(ft, Some(FieldType::Keyword) | Some(FieldType::Ip) | None) {
                    if seg.zonemap.keyword_blooms.contains_key(field)
                        && !seg.may_match_keyword(field, &norm_s)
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
            let field = mapping.resolve_alias(field);
            if seg.zonemap.i64_zones.contains_key(field) {
                let gte_v = gte.as_ref().map(|b| b.as_i64(now_ms, false));
                let gt_v = gt.as_ref().map(|b| b.as_i64(now_ms, true));
                let lte_v = lte.as_ref().map(|b| b.as_i64(now_ms, true));
                let lt_v = lt.as_ref().map(|b| b.as_i64(now_ms, false));
                if matches!(gte_v, Some(None))
                    || matches!(gt_v, Some(None))
                    || matches!(lte_v, Some(None))
                    || matches!(lt_v, Some(None))
                {
                    return true;
                }
                let lo = gte_v.flatten().or_else(|| gt_v.flatten().map(|v| v.saturating_add(1)));
                let hi = lte_v.flatten().or_else(|| lt_v.flatten().map(|v| v.saturating_sub(1)));
                return !seg.may_match_i64_range(field, lo, hi);
            }
            if seg.zonemap.f64_zones.contains_key(field) {
                let gte_v = gte.as_ref().map(|b| b.as_f64(now_ms, false));
                let gt_v = gt.as_ref().map(|b| b.as_f64(now_ms, true));
                let lte_v = lte.as_ref().map(|b| b.as_f64(now_ms, true));
                let lt_v = lt.as_ref().map(|b| b.as_f64(now_ms, false));
                if matches!(gte_v, Some(None))
                    || matches!(gt_v, Some(None))
                    || matches!(lte_v, Some(None))
                    || matches!(lt_v, Some(None))
                {
                    return true;
                }
                let lo = gte_v.flatten().or_else(|| gt_v.flatten());
                let hi = lte_v.flatten().or_else(|| lt_v.flatten());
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
            if min_should > should.len() {
                return true;
            }
            if min_should > 0 {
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

fn bound_uses_now(b: &Option<crate::dsl::RangeBound>) -> bool {
    match b {
        Some(crate::dsl::RangeBound::RawString(s)) => s.to_ascii_lowercase().contains("now"),
        _ => false,
    }
}

fn filter_cache_key(query: &QueryNode, mapping: &IndexMapping) -> Option<u64> {
    let resolved_field = match query {
        QueryNode::Term { field, .. }
        | QueryNode::Terms { field, .. }
        | QueryNode::Exists { field }
        | QueryNode::GeoDistance { field, .. }
        | QueryNode::GeoBoundingBox { field, .. }
        | QueryNode::GeoPolygon { field, .. } => mapping.resolve_alias(field),
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => {
            if bound_uses_now(gte)
                || bound_uses_now(gt)
                || bound_uses_now(lte)
                || bound_uses_now(lt)
            {
                return None;
            }
            mapping.resolve_alias(field)
        }
        QueryNode::Nested { path, query: inner, .. } => {
            if query_contains_date_math(inner) {
                return None;
            }
            path.as_str()
        }
        _ => return None,
    };
    let mut bytes = serde_json::to_vec(query).ok()?;
    bytes.push(0);
    bytes.extend_from_slice(resolved_field.as_bytes());
    Some(xxh3_64(&bytes))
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

fn eval_filter_and_in_place(
    query: &QueryNode,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
    acc: &mut RoaringBitmap,
    counters: &ExecCounters,
) {
    if let Some(key) = filter_cache_key(query, mapping) {
        let cache = global_filter_cache();
        if let Some(cached) = cache.get(seg.cache_id, key) {
            counters.filter_cache_hits.fetch_add(1, AtomicOrd::Relaxed);
            *acc &= &*cached;
            return;
        }
        let mut full_docs = RoaringBitmap::new();
        full_docs.insert_range(0..seg.doc_count);
        let full_bm = eval_filter_uncached(query, seg, mapping, now_ms, &full_docs, counters);
        let arc = Arc::new(full_bm);
        cache.insert(seg.cache_id, key, arc.clone());
        *acc &= &*arc;
        return;
    }
    *acc &= eval_filter_uncached(query, seg, mapping, now_ms, acc, counters);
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
    // Always evaluate and cache over the full segment doc range (0..seg.doc_count), then intersect
    // with `live` so narrowed `bool.filter` subsets or later deletions can never poison cache entries.
    if let Some(key) = filter_cache_key(query, mapping) {
        let cache = global_filter_cache();
        if let Some(cached) = cache.get(seg.cache_id, key) {
            counters.filter_cache_hits.fetch_add(1, AtomicOrd::Relaxed);
            return &*cached & live;
        }
        let mut full_docs = RoaringBitmap::new();
        full_docs.insert_range(0..seg.doc_count);
        let full_bm = eval_filter_uncached(query, seg, mapping, now_ms, &full_docs, counters);
        cache.insert(seg.cache_id, key, Arc::new(full_bm.clone()));
        return full_bm & live;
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
        QueryNode::Exists { field } => {
            let f = mapping.resolve_alias(field);
            posting_to_bitmap(seg.term_postings("_field_names", f))
        }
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
        QueryNode::Term { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            eval_term_bitmap(f, value, seg, mapping, live, now_ms)
        }
        QueryNode::Terms { field, values, .. } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            for v in values {
                bm |= eval_term_bitmap(f, v, seg, mapping, live, now_ms);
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
        } => {
            let f = mapping.resolve_alias(field);
            eval_range_bitmap(f, gte, gt, lte, lt, seg, live, now_ms, counters)
        }
        QueryNode::Prefix { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            for (_, off) in seg.terms_with_prefix(f, value) {
                bm |= posting_to_bitmap(seg.postings_at_offset(f, off));
            }
            bm
        }
        QueryNode::Wildcard { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(f) {
                if wildcard_match(value, &term) {
                    bm |= posting_to_bitmap(seg.postings_at_offset(f, off));
                }
            }
            bm
        }
        QueryNode::Regexp { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let Ok(re) = Regex::new(&format!("^(?:{value})$")) else {
                return RoaringBitmap::new();
            };
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(f) {
                if re.is_match(&term) {
                    bm |= posting_to_bitmap(seg.postings_at_offset(f, off));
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
            let f = mapping.resolve_alias(field);
            let target = value.to_lowercase();
            let mut bm = RoaringBitmap::new();
            for (term, off) in seg.all_terms(f) {
                if levenshtein_bounded(&target, &term, *fuzziness) <= *fuzziness {
                    bm |= posting_to_bitmap(seg.postings_at_offset(f, off));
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
            let f = mapping.resolve_alias(field);
            let an = resolve_search_analyzer(f, analyzer.as_deref(), mapping);
            let tokens = analyze_active(&an, query);
            if tokens.is_empty() {
                return RoaringBitmap::new();
            }
            match operator {
                MatchOperator::Or => {
                    let mut bm = RoaringBitmap::new();
                    for t in tokens {
                        bm |= posting_to_bitmap(seg.term_postings(f, &t.text));
                    }
                    bm
                }
                MatchOperator::And => {
                    let mut iter = tokens.into_iter();
                    let first = iter.next().unwrap();
                    let mut bm = posting_to_bitmap(seg.term_postings(f, &first.text));
                    for t in iter {
                        if bm.is_empty() {
                            break;
                        }
                        bm &= posting_to_bitmap(seg.term_postings(f, &t.text));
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
        } => {
            let f = mapping.resolve_alias(field);
            eval_phrase_docs(f, query, *slop, analyzer.as_deref(), seg, mapping, live, None, counters)
                .into_iter()
                .map(|(d, _)| d)
                .collect()
        }
        QueryNode::MatchPhrasePrefix {
            field,
            query,
            slop,
            max_expansions,
            analyzer,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            eval_phrase_prefix_docs(
                f,
                query,
                *slop,
                *max_expansions,
                analyzer.as_deref(),
                seg,
                mapping,
                live,
                counters,
            )
            .into_iter()
            .map(|(d, _)| d)
            .collect()
        }
        QueryNode::MatchBoolPrefix {
            field,
            query,
            operator,
            analyzer,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            let an = resolve_search_analyzer(f, analyzer.as_deref(), mapping);
            let tokens = analyze_active(&an, query);
            if tokens.is_empty() {
                return RoaringBitmap::new();
            }
            let last_idx = tokens.len() - 1;
            let mut clauses = Vec::with_capacity(tokens.len());
            for (i, tok) in tokens.into_iter().enumerate() {
                if i == last_idx {
                    clauses.push(QueryNode::Prefix {
                        field: f.to_string(),
                        value: tok.text,
                        boost: 1.0,
                    });
                } else {
                    clauses.push(QueryNode::Term {
                        field: f.to_string(),
                        value: Value::String(tok.text),
                        boost: 1.0,
                    });
                }
            }
            let expanded = match operator {
                MatchOperator::And => QueryNode::Bool {
                    must: clauses,
                    filter: Vec::new(),
                    should: Vec::new(),
                    must_not: Vec::new(),
                    minimum_should_match: None,
                    boost: 1.0,
                },
                MatchOperator::Or => QueryNode::Bool {
                    must: Vec::new(),
                    filter: Vec::new(),
                    should: clauses,
                    must_not: Vec::new(),
                    minimum_should_match: Some(1),
                    boost: 1.0,
                },
            };
            eval_filter_raw(&expanded, seg, mapping, now_ms, live, counters)
        }
        QueryNode::MultiMatch {
            query,
            fields,
            operator,
            is_phrase,
            match_type,
            ..
        } => {
            let target_fields = expand_target_fields(fields, mapping);
            let mut bm = RoaringBitmap::new();
            for (f, _) in target_fields {
                let sub = match match_type.as_str() {
                    "phrase" => QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: 1.0,
                    },
                    "phrase_prefix" => QueryNode::MatchPhrasePrefix {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        max_expansions: 50,
                        analyzer: None,
                        boost: 1.0,
                    },
                    "bool_prefix" => QueryNode::MatchBoolPrefix {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: 1.0,
                    },
                    _ if *is_phrase => QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: 1.0,
                    },
                    _ => QueryNode::Match {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: 1.0,
                    },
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
                let cur_live = bm.as_ref().unwrap_or(live);
                let c_bm = eval_filter_raw(clause, seg, mapping, now_ms, cur_live, counters);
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
            if min_should > should.len() {
                return RoaringBitmap::new();
            }
            if min_should > 0 {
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
            // Coarse candidate filtering via flattened fields (dropping parent-level must_not
            // which could falsely prune a parent containing both excluded and matching elements),
            // followed by zero-decompression columnar element-index evaluation when `__nested_len`
            // and `__ni` columns exist, falling back to `_source` only for legacy segments or
            // text/nested-in-nested predicates.
            let coarse_q = strip_negations_for_nested_coarse(query);
            let coarse = eval_filter_raw(&coarse_q, seg, mapping, now_ms, live, counters);
            if coarse.is_empty() {
                return coarse;
            }
            if let Some(len_col) = seg.i64_column(&format!("{path}.__nested_len")) {
                if let Some(compiled) = compile_nested_pred(query, seg, mapping, now_ms) {
                    let mut exact = RoaringBitmap::new();
                    let mut scratch = NestedScratch::default();
                    for d in coarse.iter() {
                        let Some(n_i64) = len_col.get_first(d) else {
                            continue;
                        };
                        if n_i64 <= 0 {
                            continue;
                        }
                        let n_elems = n_i64 as usize;
                        if n_elems <= 64 {
                            let all_mask = if n_elems == 64 {
                                u64::MAX
                            } else {
                                (1u64 << n_elems) - 1
                            };
                            if eval_compiled_nested_u64(&compiled, d, all_mask, &mut scratch) != 0 {
                                exact.insert(d);
                            }
                        } else if eval_compiled_nested_vec(&compiled, d, n_elems, &mut scratch)
                            .into_iter()
                            .any(|b| b)
                        {
                            exact.insert(d);
                        }
                    }
                    return exact;
                }
            }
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
        QueryNode::Script { script } => {
            let mut bm = RoaringBitmap::new();
            for d in live.iter() {
                if let Ok(raw) = seg.doc_source_bytes(d) {
                    if let Ok(mut doc_val) = serde_json::from_slice::<Value>(&raw) {
                        if counters.has_fls() {
                            doc_val = filter_json_fields(
                                doc_val,
                                &counters.fls_includes,
                                &counters.fls_excludes,
                            );
                        }
                        if eval_bool_expr(&script.source, &doc_val, &script.params).unwrap_or(false)
                        {
                            bm.insert(d);
                        }
                    }
                }
            }
            bm
        }
        QueryNode::TermsSet {
            field,
            terms,
            minimum_should_match_field,
            minimum_should_match_script,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            let mut counts: HashMap<DocId, usize> = HashMap::new();
            for t in terms {
                let tbm = eval_term_bitmap(f, t, seg, mapping, live, now_ms);
                for d in tbm.iter() {
                    *counts.entry(d).or_insert(0) += 1;
                }
            }
            let mut out = RoaringBitmap::new();
            for (d, matched) in counts {
                let req_cnt = if let Some(msm_field) = minimum_should_match_field {
                    seg.i64_column(msm_field)
                        .and_then(|c| c.get_first(d))
                        .unwrap_or(1)
                        .max(1) as usize
                } else if let Some(script) = minimum_should_match_script {
                    seg.doc_source_bytes(d)
                        .ok()
                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                        .and_then(|v| eval_numeric_expr(&script.source, &v, &script.params).ok())
                        .unwrap_or(1.0)
                        .max(1.0) as usize
                } else {
                    1
                };
                if matched >= req_cnt {
                    out.insert(d);
                }
            }
            out
        }
        QueryNode::GeoDistance {
            field,
            origin,
            distance_m,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            let lat_col_name = format!("{f}.__lat");
            let lon_col_name = format!("{f}.__lon");
            if let (Some(lats), Some(lons)) = (
                seg.f64_column(&lat_col_name),
                seg.f64_column(&lon_col_name),
            ) {
                // Fast bounding-box pre-filter (with 2% safety margin) avoids Haversine
                // trig (`sin`/`cos`/`sqrt`) for out-of-box points & skips whole 4096-doc blocks.
                let max_dlat = (distance_m / 111_000.0) * 1.02 + 1e-4;
                let min_lat = (origin.lat - max_dlat).max(-90.0);
                let max_lat = (origin.lat + max_dlat).min(90.0);
                let cos_min = origin
                    .lat
                    .to_radians()
                    .cos()
                    .abs()
                    .min(min_lat.to_radians().cos().abs())
                    .min(max_lat.to_radians().cos().abs());
                let lon_box: Option<(f64, f64)> = if cos_min > 1e-3 {
                    let max_dlon = max_dlat / cos_min;
                    if origin.lon - max_dlon > -179.9 && origin.lon + max_dlon < 179.9 {
                        Some((origin.lon - max_dlon, origin.lon + max_dlon))
                    } else {
                        None
                    }
                } else {
                    None
                };

                let num_blocks = (seg.doc_count as usize).div_ceil(ZONEMAP_BLOCK_DOCS);
                let mut skipped = 0usize;
                for blk in 0..num_blocks {
                    if !seg.may_match_f64_block(
                        &lat_col_name,
                        blk,
                        Some(min_lat),
                        None,
                        Some(max_lat),
                        None,
                    ) {
                        skipped += 1;
                        continue;
                    }
                    if let Some((min_lon, max_lon)) = lon_box {
                        if !seg.may_match_f64_block(
                            &lon_col_name,
                            blk,
                            Some(min_lon),
                            None,
                            Some(max_lon),
                            None,
                        ) {
                            skipped += 1;
                            continue;
                        }
                    }
                    let start = (blk * ZONEMAP_BLOCK_DOCS) as u32;
                    let end =
                        ((blk + 1) * ZONEMAP_BLOCK_DOCS).min(seg.doc_count as usize) as u32;
                    if start >= end || live.range_cardinality(start..=(end - 1)) == 0 {
                        continue;
                    }
                    for d in start..end {
                        if !live.contains(d) {
                            continue;
                        }
                        if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                            if lat < min_lat || lat > max_lat {
                                continue;
                            }
                            if let Some((min_lon, max_lon)) = lon_box {
                                if lon < min_lon || lon > max_lon {
                                    continue;
                                }
                            }
                            if let Ok(pt) = GeoPoint::new(lat, lon) {
                                if origin.distance_meters(pt) <= *distance_m {
                                    bm.insert(d);
                                }
                            }
                        }
                    }
                }
                if skipped > 0 {
                    counters
                        .zm_skipped_blocks
                        .fetch_add(skipped, AtomicOrd::Relaxed);
                }
            }
            bm
        }
        QueryNode::GeoBoundingBox {
            field,
            top_left,
            bottom_right,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            let min_lat = bottom_right.lat.min(top_left.lat);
            let max_lat = top_left.lat.max(bottom_right.lat);
            let min_lon = top_left.lon.min(bottom_right.lon);
            let max_lon = bottom_right.lon.max(top_left.lon);
            if let (Some(lats), Some(lons)) = (
                seg.f64_column(&format!("{f}.__lat")),
                seg.f64_column(&format!("{f}.__lon")),
            ) {
                for d in live.iter() {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        if lat >= min_lat && lat <= max_lat && lon >= min_lon && lon <= max_lon {
                            bm.insert(d);
                        }
                    }
                }
            }
            bm
        }
        QueryNode::GeoPolygon { field, points, .. } => {
            let f = mapping.resolve_alias(field);
            let mut bm = RoaringBitmap::new();
            if let (Some(lats), Some(lons)) = (
                seg.f64_column(&format!("{f}.__lat")),
                seg.f64_column(&format!("{f}.__lon")),
            ) {
                for d in live.iter() {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        if let Ok(pt) = GeoPoint::new(lat, lon) {
                            if point_in_polygon(pt, points) {
                                bm.insert(d);
                            }
                        }
                    }
                }
            }
            bm
        }
        QueryNode::GeoShape {
            field,
            top_left,
            bottom_right,
            polygon,
            relation,
            ..
        } => {
            let base = if let (Some(tl), Some(br)) = (top_left, bottom_right) {
                eval_filter_uncached(
                    &QueryNode::GeoBoundingBox {
                        field: field.clone(),
                        top_left: *tl,
                        bottom_right: *br,
                        boost: 1.0,
                    },
                    seg,
                    mapping,
                    now_ms,
                    live,
                    counters,
                )
            } else if !polygon.is_empty() {
                eval_filter_uncached(
                    &QueryNode::GeoPolygon {
                        field: field.clone(),
                        points: polygon.clone(),
                        boost: 1.0,
                    },
                    seg,
                    mapping,
                    now_ms,
                    live,
                    counters,
                )
            } else {
                RoaringBitmap::new()
            };
            if relation == "disjoint" {
                let mut inv = live.clone();
                inv -= base;
                inv
            } else {
                base
            }
        }
        QueryNode::SpanNear {
            field,
            terms,
            slop,
            in_order,
            ..
        } => eval_span_near_docs(field, terms, *slop, *in_order, seg)
            .into_iter()
            .collect(),
        QueryNode::MoreLikeThis {
            fields, like_texts, ..
        } => {
            let target_fields: Vec<(String, f32)> = if fields.is_empty() {
                expand_target_fields(&[], mapping)
            } else {
                fields.iter().map(|f| (f.clone(), 1.0)).collect()
            };
            let joined = like_texts.join(" ");
            eval_filter_raw(
                &QueryNode::MultiMatch {
                    query: joined,
                    fields: target_fields,
                    operator: MatchOperator::Or,
                    is_phrase: false,
                    match_type: "best_fields".into(),
                    tie_breaker: 0.0,
                    boost: 1.0,
                },
                seg,
                mapping,
                now_ms,
                live,
                counters,
            )
        }
        QueryNode::ParentId { child_type, id, .. } => {
            eval_join_parent_id(child_type, id, seg, mapping, live)
        }
        QueryNode::HasChild {
            child_type, query, ..
        } => {
            let child_bm = eval_filter_raw(query, seg, mapping, now_ms, live, counters);
            let join_f = find_join_field_name(mapping);
            let mut parent_ids: hashbrown::HashSet<String> = hashbrown::HashSet::new();
            if let (Some(name_col), Some(par_col)) = (
                seg.keyword_column(&format!("{join_f}.__name")),
                seg.keyword_column(&format!("{join_f}.__parent")),
            ) {
                for d in child_bm.iter() {
                    let is_type = name_col
                        .get_first_ord(d)
                        .map(|o| name_col.dict_str(o) == child_type)
                        .unwrap_or(false);
                    if is_type {
                        if let Some(po) = par_col.get_first_ord(d) {
                            parent_ids.insert(par_col.dict_str(po).to_string());
                        }
                    }
                }
            }
            let mut out = RoaringBitmap::new();
            for d in live.iter() {
                if let Some(did) = seg.doc_id_str(d) {
                    if parent_ids.contains(did) {
                        out.insert(d);
                    }
                }
            }
            out
        }
        QueryNode::HasParent {
            parent_type, query, ..
        } => {
            let parent_bm = eval_filter_raw(query, seg, mapping, now_ms, live, counters);
            let join_f = find_join_field_name(mapping);
            let mut matching_parent_ids: hashbrown::HashSet<String> = hashbrown::HashSet::new();
            if let Some(name_col) = seg.keyword_column(&format!("{join_f}.__name")) {
                for d in parent_bm.iter() {
                    let is_ptype = name_col
                        .get_first_ord(d)
                        .map(|o| name_col.dict_str(o) == parent_type)
                        .unwrap_or(false);
                    if is_ptype {
                        if let Some(id) = seg.doc_id_str(d) {
                            matching_parent_ids.insert(id.to_string());
                        }
                    }
                }
            }
            let mut out = RoaringBitmap::new();
            if let Some(par_col) = seg.keyword_column(&format!("{join_f}.__parent")) {
                for d in live.iter() {
                    if let Some(po) = par_col.get_first_ord(d) {
                        if matching_parent_ids.contains(par_col.dict_str(po)) {
                            out.insert(d);
                        }
                    }
                }
            }
            out
        }
        QueryNode::Pinned { organic, ids, .. } => {
            let mut bm = eval_filter_raw(organic, seg, mapping, now_ms, live, counters);
            bm |= eval_filter_raw(
                &QueryNode::Ids {
                    values: ids.clone(),
                    boost: 1.0,
                },
                seg,
                mapping,
                now_ms,
                live,
                counters,
            );
            bm
        }
        QueryNode::Percolate {
            field, document, ..
        } => {
            let mut bm = RoaringBitmap::new();
            if let Some(kw) = seg.keyword_column(field) {
                for d in live.iter() {
                    if let Some(ord) = kw.get_first_ord(d) {
                        let raw_q = kw.dict_str(ord);
                        if let Ok(qval) = serde_json::from_str::<Value>(raw_q) {
                            if let Ok(qnode) = crate::dsl::parse_query(&qval) {
                                if eval_query_on_json_element(document, "", &qnode, now_ms) {
                                    bm.insert(d);
                                }
                            }
                        }
                    }
                }
            }
            bm
        }
        QueryNode::RankFeature { field, .. } => {
            let mut bm = RoaringBitmap::new();
            if let Some(fcol) = seg.f64_column(field) {
                for d in live.iter() {
                    if fcol.get_first(d).map(|v| v > 0.0).unwrap_or(false) {
                        bm.insert(d);
                    }
                }
            }
            bm
        }
        QueryNode::Knn(knn) => eval_knn_scored(knn, seg, mapping, now_ms, counters, None)
            .into_iter()
            .map(|(d, _)| d)
            .collect(),
    }
}

#[derive(Default)]
struct NestedScratch {
    ords: Vec<u32>,
    i64s: Vec<i64>,
    f64s: Vec<f64>,
    nis: Vec<i64>,
}

enum CompiledNestedPred<'a> {
    AlwaysTrue,
    AlwaysFalse,
    ExistsNi {
        ni: rs_storage::I64ColumnView<'a>,
    },
    KwSingleOrd {
        kw: rs_storage::KeywordColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        target_ord: u32,
    },
    KwOrdMask {
        kw: rs_storage::KeywordColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        ord_mask: Vec<bool>,
    },
    I64Eq {
        col: rs_storage::I64ColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        targets: Vec<i64>,
    },
    F64Eq {
        col: rs_storage::F64ColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        targets: Vec<f64>,
    },
    I64Range {
        col: rs_storage::I64ColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        lo_inc: Option<i64>,
        lo_exc: Option<i64>,
        hi_inc: Option<i64>,
        hi_exc: Option<i64>,
    },
    F64Range {
        col: rs_storage::F64ColumnView<'a>,
        ni: rs_storage::I64ColumnView<'a>,
        lo_inc: Option<f64>,
        lo_exc: Option<f64>,
        hi_inc: Option<f64>,
        hi_exc: Option<f64>,
    },
    Bool {
        must: Vec<CompiledNestedPred<'a>>,
        should: Vec<CompiledNestedPred<'a>>,
        must_not: Vec<CompiledNestedPred<'a>>,
        min_should: usize,
    },
}

fn compile_nested_pred<'a>(
    q: &QueryNode,
    seg: &'a SegmentReader,
    mapping: &IndexMapping,
    now_ms: i64,
) -> Option<CompiledNestedPred<'a>> {
    match q {
        QueryNode::MatchAll { .. } => Some(CompiledNestedPred::AlwaysTrue),
        QueryNode::MatchNone => Some(CompiledNestedPred::AlwaysFalse),
        QueryNode::ConstantScore { filter, .. } => {
            compile_nested_pred(filter, seg, mapping, now_ms)
        }
        QueryNode::Exists { field } => {
            let f = mapping.resolve_alias(field);
            if let Some(ni) = seg.i64_column(&format!("{f}.__ni")) {
                Some(CompiledNestedPred::ExistsNi { ni })
            } else if !seg.has_field(f) {
                Some(CompiledNestedPred::AlwaysFalse)
            } else {
                None
            }
        }
        QueryNode::Term { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let ni_name = format!("{f}.__ni");
            match value {
                Value::String(s) => {
                    if let (Some(kw), Some(ni)) = (seg.keyword_column(f), seg.i64_column(&ni_name))
                    {
                        let norm_s = normalize_term_for_field(f, s, mapping);
                        if norm_s.contains('/')
                            && mapping
                                .resolve_field(f)
                                .and_then(|fm| fm.field_type)
                                == Some(FieldType::Ip)
                        {
                            let mut ord_mask = vec![false; kw.dict_count];
                            let mut any = false;
                            for o in 0..kw.dict_count {
                                if ip_in_cidr(kw.dict_str(o as u32), &norm_s) {
                                    ord_mask[o] = true;
                                    any = true;
                                }
                            }
                            return Some(if any {
                                CompiledNestedPred::KwOrdMask { kw, ni, ord_mask }
                            } else {
                                CompiledNestedPred::AlwaysFalse
                            });
                        }
                        if let Some(target_ord) = kw.lookup_ord(&norm_s) {
                            Some(CompiledNestedPred::KwSingleOrd { kw, ni, target_ord })
                        } else {
                            Some(CompiledNestedPred::AlwaysFalse)
                        }
                    } else if let (Some(col), Some(ni)) =
                        (seg.i64_column(f), seg.i64_column(&ni_name))
                    {
                        let target = s
                            .parse::<i64>()
                            .ok()
                            .or_else(|| rs_schema::parse_date_math(s, now_ms, false))?;
                        Some(CompiledNestedPred::I64Eq {
                            col,
                            ni,
                            targets: vec![target],
                        })
                    } else if !seg.has_field(f) {
                        Some(CompiledNestedPred::AlwaysFalse)
                    } else {
                        None
                    }
                }
                Value::Number(n) => {
                    if let (Some(col), Some(ni)) = (seg.i64_column(f), seg.i64_column(&ni_name)) {
                        let t = n.as_i64().or_else(|| {
                            n.as_f64().and_then(|v| {
                                if v.fract().abs() < 1e-9 {
                                    Some(v as i64)
                                } else {
                                    None
                                }
                            })
                        });
                        match t {
                            Some(v) => Some(CompiledNestedPred::I64Eq {
                                col,
                                ni,
                                targets: vec![v],
                            }),
                            None => Some(CompiledNestedPred::AlwaysFalse),
                        }
                    } else if let (Some(col), Some(ni)) =
                        (seg.f64_column(f), seg.i64_column(&ni_name))
                    {
                        let t = n.as_f64()?;
                        Some(CompiledNestedPred::F64Eq {
                            col,
                            ni,
                            targets: vec![t],
                        })
                    } else if !seg.has_field(f) {
                        Some(CompiledNestedPred::AlwaysFalse)
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        QueryNode::Terms { field, values, .. } => {
            if values.is_empty() {
                return Some(CompiledNestedPred::AlwaysFalse);
            }
            let f = mapping.resolve_alias(field);
            let ni_name = format!("{f}.__ni");
            if let (Some(kw), Some(ni)) = (seg.keyword_column(f), seg.i64_column(&ni_name)) {
                let mut ord_mask = vec![false; kw.dict_count];
                let mut any = false;
                for v in values {
                    let s = v.as_str()?;
                    let norm_s = normalize_term_for_field(f, s, mapping);
                    if let Some(ord) = kw.lookup_ord(&norm_s) {
                        ord_mask[ord as usize] = true;
                        any = true;
                    }
                }
                return Some(if any {
                    CompiledNestedPred::KwOrdMask { kw, ni, ord_mask }
                } else {
                    CompiledNestedPred::AlwaysFalse
                });
            }
            if let (Some(col), Some(ni)) = (seg.i64_column(f), seg.i64_column(&ni_name)) {
                let mut targets = Vec::with_capacity(values.len());
                for v in values {
                    if let Some(i) = v.as_i64() {
                        targets.push(i);
                    } else if let Some(s) = v.as_str() {
                        if let Some(i) = s
                            .parse::<i64>()
                            .ok()
                            .or_else(|| rs_schema::parse_date_math(s, now_ms, false))
                        {
                            targets.push(i);
                        }
                    } else {
                        return None;
                    }
                }
                return Some(if targets.is_empty() {
                    CompiledNestedPred::AlwaysFalse
                } else {
                    CompiledNestedPred::I64Eq { col, ni, targets }
                });
            }
            if let (Some(col), Some(ni)) = (seg.f64_column(f), seg.i64_column(&ni_name)) {
                let mut targets = Vec::with_capacity(values.len());
                for v in values {
                    targets.push(v.as_f64()?);
                }
                return Some(CompiledNestedPred::F64Eq { col, ni, targets });
            }
            if !seg.has_field(f) {
                Some(CompiledNestedPred::AlwaysFalse)
            } else {
                None
            }
        }
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => {
            let f = mapping.resolve_alias(field);
            let ni_name = format!("{f}.__ni");
            if let (Some(col), Some(ni)) = (seg.i64_column(f), seg.i64_column(&ni_name)) {
                let gte_v = gte.as_ref().map(|b| b.as_i64(now_ms, false));
                let gt_v = gt.as_ref().map(|b| b.as_i64(now_ms, true));
                let lte_v = lte.as_ref().map(|b| b.as_i64(now_ms, true));
                let lt_v = lt.as_ref().map(|b| b.as_i64(now_ms, false));
                if matches!(gte_v, Some(None))
                    || matches!(gt_v, Some(None))
                    || matches!(lte_v, Some(None))
                    || matches!(lt_v, Some(None))
                {
                    return Some(CompiledNestedPred::AlwaysFalse);
                }
                Some(CompiledNestedPred::I64Range {
                    col,
                    ni,
                    lo_inc: gte_v.flatten(),
                    lo_exc: gt_v.flatten(),
                    hi_inc: lte_v.flatten(),
                    hi_exc: lt_v.flatten(),
                })
            } else if let (Some(col), Some(ni)) = (seg.f64_column(f), seg.i64_column(&ni_name)) {
                let gte_v = gte.as_ref().map(|b| b.as_f64(now_ms, false));
                let gt_v = gt.as_ref().map(|b| b.as_f64(now_ms, true));
                let lte_v = lte.as_ref().map(|b| b.as_f64(now_ms, true));
                let lt_v = lt.as_ref().map(|b| b.as_f64(now_ms, false));
                if matches!(gte_v, Some(None))
                    || matches!(gt_v, Some(None))
                    || matches!(lte_v, Some(None))
                    || matches!(lt_v, Some(None))
                {
                    return Some(CompiledNestedPred::AlwaysFalse);
                }
                Some(CompiledNestedPred::F64Range {
                    col,
                    ni,
                    lo_inc: gte_v.flatten(),
                    lo_exc: gt_v.flatten(),
                    hi_inc: lte_v.flatten(),
                    hi_exc: lt_v.flatten(),
                })
            } else if !seg.has_field(f) {
                Some(CompiledNestedPred::AlwaysFalse)
            } else {
                None
            }
        }
        QueryNode::Prefix { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let ni_name = format!("{f}.__ni");
            if let (Some(kw), Some(ni)) = (seg.keyword_column(f), seg.i64_column(&ni_name)) {
                let mut ord_mask = vec![false; kw.dict_count];
                let mut any = false;
                for o in 0..kw.dict_count {
                    if kw.dict_str(o as u32).starts_with(value.as_str()) {
                        ord_mask[o] = true;
                        any = true;
                    }
                }
                Some(if any {
                    CompiledNestedPred::KwOrdMask { kw, ni, ord_mask }
                } else {
                    CompiledNestedPred::AlwaysFalse
                })
            } else if !seg.has_field(f) {
                Some(CompiledNestedPred::AlwaysFalse)
            } else {
                None
            }
        }
        QueryNode::Wildcard { field, value, .. } => {
            let f = mapping.resolve_alias(field);
            let ni_name = format!("{f}.__ni");
            if let (Some(kw), Some(ni)) = (seg.keyword_column(f), seg.i64_column(&ni_name)) {
                let mut ord_mask = vec![false; kw.dict_count];
                let mut any = false;
                for o in 0..kw.dict_count {
                    if wildcard_match(value, kw.dict_str(o as u32)) {
                        ord_mask[o] = true;
                        any = true;
                    }
                }
                Some(if any {
                    CompiledNestedPred::KwOrdMask { kw, ni, ord_mask }
                } else {
                    CompiledNestedPred::AlwaysFalse
                })
            } else if !seg.has_field(f) {
                Some(CompiledNestedPred::AlwaysFalse)
            } else {
                None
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
            let min_should = minimum_should_match.unwrap_or(
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                },
            );
            if min_should > should.len() {
                return Some(CompiledNestedPred::AlwaysFalse);
            }
            let mut cmust = Vec::with_capacity(must.len() + filter.len());
            for c in must.iter().chain(filter.iter()) {
                cmust.push(compile_nested_pred(c, seg, mapping, now_ms)?);
            }
            let mut cshould = Vec::with_capacity(should.len());
            for c in should {
                cshould.push(compile_nested_pred(c, seg, mapping, now_ms)?);
            }
            let mut cmust_not = Vec::with_capacity(must_not.len());
            for c in must_not {
                cmust_not.push(compile_nested_pred(c, seg, mapping, now_ms)?);
            }
            Some(CompiledNestedPred::Bool {
                must: cmust,
                should: cshould,
                must_not: cmust_not,
                min_should,
            })
        }
        _ => None,
    }
}

#[inline]
fn eval_compiled_nested_u64(
    pred: &CompiledNestedPred<'_>,
    doc_id: DocId,
    all_mask: u64,
    scratch: &mut NestedScratch,
) -> u64 {
    match pred {
        CompiledNestedPred::AlwaysTrue => all_mask,
        CompiledNestedPred::AlwaysFalse => 0,
        CompiledNestedPred::ExistsNi { ni } => {
            let mut m = 0u64;
            ni.for_each_value(doc_id, |idx| {
                if idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            });
            m & all_mask
        }
        CompiledNestedPred::KwSingleOrd { kw, ni, target_ord } => {
            scratch.ords.clear();
            scratch.nis.clear();
            kw.for_each_ord(doc_id, |o| scratch.ords.push(o));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&o, &idx) in scratch.ords.iter().zip(scratch.nis.iter()) {
                if o == *target_ord && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::KwOrdMask { kw, ni, ord_mask } => {
            scratch.ords.clear();
            scratch.nis.clear();
            kw.for_each_ord(doc_id, |o| scratch.ords.push(o));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&o, &idx) in scratch.ords.iter().zip(scratch.nis.iter()) {
                if ord_mask.get(o as usize).copied().unwrap_or(false) && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::I64Eq { col, ni, targets } => {
            scratch.i64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.i64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&v, &idx) in scratch.i64s.iter().zip(scratch.nis.iter()) {
                if targets.contains(&v) && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::F64Eq { col, ni, targets } => {
            scratch.f64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.f64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&v, &idx) in scratch.f64s.iter().zip(scratch.nis.iter()) {
                if targets.iter().any(|&t| (v - t).abs() < 1e-9) && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::I64Range {
            col,
            ni,
            lo_inc,
            lo_exc,
            hi_inc,
            hi_exc,
        } => {
            scratch.i64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.i64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&v, &idx) in scratch.i64s.iter().zip(scratch.nis.iter()) {
                let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                    && lo_exc.map(|x| v > x).unwrap_or(true);
                let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                    && hi_exc.map(|x| v < x).unwrap_or(true);
                if ok_lo && ok_hi && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::F64Range {
            col,
            ni,
            lo_inc,
            lo_exc,
            hi_inc,
            hi_exc,
        } => {
            scratch.f64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.f64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut m = 0u64;
            for (&v, &idx) in scratch.f64s.iter().zip(scratch.nis.iter()) {
                let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                    && lo_exc.map(|x| v > x).unwrap_or(true);
                let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                    && hi_exc.map(|x| v < x).unwrap_or(true);
                if ok_lo && ok_hi && idx >= 0 && idx < 64 {
                    m |= 1u64 << (idx as u32);
                }
            }
            m & all_mask
        }
        CompiledNestedPred::Bool {
            must,
            should,
            must_not,
            min_should,
        } => {
            let mut acc = all_mask;
            for c in must {
                acc &= eval_compiled_nested_u64(c, doc_id, acc, scratch);
                if acc == 0 {
                    return 0;
                }
            }
            for c in must_not {
                acc &= !eval_compiled_nested_u64(c, doc_id, acc, scratch);
                if acc == 0 {
                    return 0;
                }
            }
            if *min_should > 0 {
                if *min_should == 1 {
                    let mut u = 0u64;
                    for c in should {
                        u |= eval_compiled_nested_u64(c, doc_id, acc, scratch);
                    }
                    acc &= u;
                } else {
                    let mut counts = [0u16; 64];
                    for c in should {
                        let mut m = eval_compiled_nested_u64(c, doc_id, acc, scratch);
                        while m != 0 {
                            let bit = m.trailing_zeros() as usize;
                            counts[bit] += 1;
                            m &= m - 1;
                        }
                    }
                    let mut met = 0u64;
                    let mut rem = acc;
                    while rem != 0 {
                        let bit = rem.trailing_zeros() as usize;
                        if counts[bit] as usize >= *min_should {
                            met |= 1u64 << bit;
                        }
                        rem &= rem - 1;
                    }
                    acc = met;
                }
            }
            acc
        }
    }
}

fn eval_compiled_nested_vec(
    pred: &CompiledNestedPred<'_>,
    doc_id: DocId,
    n_elems: usize,
    scratch: &mut NestedScratch,
) -> Vec<bool> {
    match pred {
        CompiledNestedPred::AlwaysTrue => vec![true; n_elems],
        CompiledNestedPred::AlwaysFalse => vec![false; n_elems],
        CompiledNestedPred::ExistsNi { ni } => {
            let mut out = vec![false; n_elems];
            ni.for_each_value(doc_id, |idx| {
                if let Ok(u) = usize::try_from(idx) {
                    if u < n_elems {
                        out[u] = true;
                    }
                }
            });
            out
        }
        CompiledNestedPred::KwSingleOrd { kw, ni, target_ord } => {
            scratch.ords.clear();
            scratch.nis.clear();
            kw.for_each_ord(doc_id, |o| scratch.ords.push(o));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&o, &idx) in scratch.ords.iter().zip(scratch.nis.iter()) {
                if o == *target_ord {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::KwOrdMask { kw, ni, ord_mask } => {
            scratch.ords.clear();
            scratch.nis.clear();
            kw.for_each_ord(doc_id, |o| scratch.ords.push(o));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&o, &idx) in scratch.ords.iter().zip(scratch.nis.iter()) {
                if ord_mask.get(o as usize).copied().unwrap_or(false) {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::I64Eq { col, ni, targets } => {
            scratch.i64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.i64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&v, &idx) in scratch.i64s.iter().zip(scratch.nis.iter()) {
                if targets.contains(&v) {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::F64Eq { col, ni, targets } => {
            scratch.f64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.f64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&v, &idx) in scratch.f64s.iter().zip(scratch.nis.iter()) {
                if targets.iter().any(|&t| (v - t).abs() < 1e-9) {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::I64Range {
            col,
            ni,
            lo_inc,
            lo_exc,
            hi_inc,
            hi_exc,
        } => {
            scratch.i64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.i64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&v, &idx) in scratch.i64s.iter().zip(scratch.nis.iter()) {
                let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                    && lo_exc.map(|x| v > x).unwrap_or(true);
                let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                    && hi_exc.map(|x| v < x).unwrap_or(true);
                if ok_lo && ok_hi {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::F64Range {
            col,
            ni,
            lo_inc,
            lo_exc,
            hi_inc,
            hi_exc,
        } => {
            scratch.f64s.clear();
            scratch.nis.clear();
            col.for_each_value(doc_id, |v| scratch.f64s.push(v));
            ni.for_each_value(doc_id, |i| scratch.nis.push(i));
            let mut out = vec![false; n_elems];
            for (&v, &idx) in scratch.f64s.iter().zip(scratch.nis.iter()) {
                let ok_lo = lo_inc.map(|x| v >= x).unwrap_or(true)
                    && lo_exc.map(|x| v > x).unwrap_or(true);
                let ok_hi = hi_inc.map(|x| v <= x).unwrap_or(true)
                    && hi_exc.map(|x| v < x).unwrap_or(true);
                if ok_lo && ok_hi {
                    if let Ok(u) = usize::try_from(idx) {
                        if u < n_elems {
                            out[u] = true;
                        }
                    }
                }
            }
            out
        }
        CompiledNestedPred::Bool {
            must,
            should,
            must_not,
            min_should,
        } => {
            let mut acc = vec![true; n_elems];
            for c in must {
                let sub = eval_compiled_nested_vec(c, doc_id, n_elems, scratch);
                let mut any = false;
                for (a, b) in acc.iter_mut().zip(sub.into_iter()) {
                    *a &= b;
                    any |= *a;
                }
                if !any {
                    return acc;
                }
            }
            for c in must_not {
                let sub = eval_compiled_nested_vec(c, doc_id, n_elems, scratch);
                let mut any = false;
                for (a, b) in acc.iter_mut().zip(sub.into_iter()) {
                    *a &= !b;
                    any |= *a;
                }
                if !any {
                    return acc;
                }
            }
            if *min_should > 0 {
                let mut counts = vec![0usize; n_elems];
                for c in should {
                    let sub = eval_compiled_nested_vec(c, doc_id, n_elems, scratch);
                    for (cnt, b) in counts.iter_mut().zip(sub.into_iter()) {
                        if b {
                            *cnt += 1;
                        }
                    }
                }
                for (a, cnt) in acc.iter_mut().zip(counts.into_iter()) {
                    *a &= cnt >= *min_should;
                }
            }
            acc
        }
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

fn strip_negations_for_nested_coarse(q: &QueryNode) -> QueryNode {
    match q {
        QueryNode::Bool {
            must,
            filter,
            should,
            minimum_should_match,
            boost,
            ..
        } => QueryNode::Bool {
            must: must.iter().map(strip_negations_for_nested_coarse).collect(),
            filter: filter
                .iter()
                .map(strip_negations_for_nested_coarse)
                .collect(),
            should: should
                .iter()
                .map(strip_negations_for_nested_coarse)
                .collect(),
            must_not: Vec::new(),
            minimum_should_match: *minimum_should_match,
            boost: *boost,
        },
        QueryNode::ConstantScore { filter, boost } => QueryNode::ConstantScore {
            filter: Box::new(strip_negations_for_nested_coarse(filter)),
            boost: *boost,
        },
        other => other.clone(),
    }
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
            let gte_v = gte.as_ref().map(|b| b.as_f64(now_ms, false));
            let gt_v = gt.as_ref().map(|b| b.as_f64(now_ms, true));
            let lte_v = lte.as_ref().map(|b| b.as_f64(now_ms, true));
            let lt_v = lt.as_ref().map(|b| b.as_f64(now_ms, false));
            if matches!(gte_v, Some(None))
                || matches!(gt_v, Some(None))
                || matches!(lte_v, Some(None))
                || matches!(lt_v, Some(None))
            {
                return false;
            }
            let lo_ok = gte_v.flatten().map(|x| v >= x).unwrap_or(true)
                && gt_v.flatten().map(|x| v > x).unwrap_or(true);
            let hi_ok = lte_v.flatten().map(|x| v <= x).unwrap_or(true)
                && lt_v.flatten().map(|x| v < x).unwrap_or(true);
            lo_ok && hi_ok
        }
        QueryNode::Prefix { field, value, .. } => get_field(field)
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.to_lowercase().starts_with(&value.to_lowercase())),
        QueryNode::Wildcard { field, value, .. } => get_field(field)
            .and_then(|v| v.as_str())
            .is_some_and(|s| wildcard_match(&value.to_lowercase(), &s.to_lowercase())),
        QueryNode::Regexp { field, value, .. } => {
            let Ok(re) = Regex::new(&format!("^(?:{value})$")) else {
                return false;
            };
            get_field(field)
                .and_then(|v| v.as_str())
                .is_some_and(|s| re.is_match(s))
        }
        QueryNode::MatchPhrase { field, query, .. } => {
            let Some(text) = get_field(field).and_then(|v| v.as_str()) else {
                return false;
            };
            text.to_lowercase().contains(&query.to_lowercase())
        }
        QueryNode::MultiMatch {
            query,
            fields,
            operator,
            ..
        } => fields.iter().any(|(f, _)| {
            eval_query_on_json_element(
                elem,
                prefix,
                &QueryNode::Match {
                    field: f.clone(),
                    query: query.clone(),
                    operator: *operator,
                    analyzer: None,
                    boost: 1.0,
                },
                now_ms,
            )
        }),
        QueryNode::ConstantScore { filter, .. } => {
            eval_query_on_json_element(elem, prefix, filter, now_ms)
        }
        QueryNode::DisMax { queries, .. } => queries
            .iter()
            .any(|q| eval_query_on_json_element(elem, prefix, q, now_ms)),
        QueryNode::Boosting { positive, .. } => {
            eval_query_on_json_element(elem, prefix, positive, now_ms)
        }
        QueryNode::FunctionScore { query, .. } => {
            eval_query_on_json_element(elem, prefix, query, now_ms)
        }
        QueryNode::Nested { path, query, .. } => {
            let rel_path = path
                .strip_prefix(prefix)
                .and_then(|s| s.strip_prefix('.'))
                .unwrap_or(path);
            match_nested_in_doc(elem, rel_path, query, now_ms)
        }
        QueryNode::Match { field, query, operator, .. } => {
            let Some(text) = get_field(field).and_then(|v| v.as_str()) else {
                return false;
            };
            let lower = text.to_lowercase();
            let toks = analyze_active("standard", query);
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
            if min_s > should.len() {
                return false;
            }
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
        _ => false,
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
        QueryNode::MatchPhrasePrefix {
            field,
            query,
            slop,
            max_expansions,
            analyzer,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            eval_phrase_prefix_docs(
                field,
                query,
                *slop,
                *max_expansions,
                analyzer.as_deref(),
                seg,
                mapping,
                live,
                counters,
            )
            .into_iter()
            .map(|(d, sc)| (d, sc * *boost))
            .collect()
        }
        QueryNode::MatchBoolPrefix {
            field,
            query,
            operator,
            analyzer,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            let an = resolve_search_analyzer(field, analyzer.as_deref(), mapping);
            let tokens = analyze_active(&an, query);
            if tokens.is_empty() {
                return HashMap::new();
            }
            let last_idx = tokens.len() - 1;
            let mut acc: HashMap<DocId, (f32, usize)> = HashMap::new();
            for (i, tok) in tokens.iter().enumerate() {
                if i == last_idx {
                    let mut p_seen = hashbrown::HashSet::new();
                    for (_, off) in seg.terms_with_prefix(field, &tok.text).into_iter().take(50) {
                        if let Some(c) = seg.postings_at_offset(field, off) {
                            for (d, s) in
                                score_posting_bm25_bmw(seg, field, c, *boost, live, None, counters)
                            {
                                if p_seen.insert(d) {
                                    acc.entry(d)
                                        .and_modify(|(sc, cnt)| {
                                            *sc += s;
                                            *cnt += 1;
                                        })
                                        .or_insert((s, 1));
                                }
                            }
                        }
                    }
                } else if let Some(c) = seg.term_postings(field, &tok.text) {
                    for (d, s) in
                        score_posting_bm25_bmw(seg, field, c, *boost, live, None, counters)
                    {
                        acc.entry(d)
                            .and_modify(|(sc, cnt)| {
                                *sc += s;
                                *cnt += 1;
                            })
                            .or_insert((s, 1));
                    }
                }
            }
            let req = tokens.len();
            acc.into_iter()
                .filter_map(|(d, (sc, cnt))| {
                    if *operator == MatchOperator::And && cnt < req {
                        None
                    } else {
                        Some((d, sc))
                    }
                })
                .collect()
        }
        QueryNode::SpanNear {
            field,
            terms,
            slop,
            in_order,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            eval_span_near_docs(field, terms, *slop, *in_order, seg)
                .into_iter()
                .map(|d| (d, 1.5 * *boost))
                .collect()
        }
        QueryNode::MoreLikeThis {
            fields,
            like_texts,
            boost,
            ..
        } => {
            let target_fields: Vec<(String, f32)> = if fields.is_empty() {
                expand_target_fields(&[], mapping)
            } else {
                fields.iter().map(|f| (f.clone(), 1.0)).collect()
            };
            let joined = like_texts.join(" ");
            eval_scored_map(
                &QueryNode::MultiMatch {
                    query: joined,
                    fields: target_fields,
                    operator: MatchOperator::Or,
                    is_phrase: false,
                    match_type: "best_fields".into(),
                    tie_breaker: 0.0,
                    boost: *boost,
                },
                seg,
                mapping,
                now_ms,
                live,
                counters,
                bmw_top_k,
            )
        }
        QueryNode::Knn(knn) => eval_knn_scored(knn, seg, mapping, now_ms, counters, None)
            .into_iter()
            .collect(),
        QueryNode::Term {
            field,
            value,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            if let Some(s) = value.as_str() {
                let norm_s = normalize_term_for_field(field, s, mapping);
                if let Some(cursor) = seg.term_postings(field, &norm_s) {
                    return score_posting_bm25_bmw(
                        seg, field, cursor, *boost, live, bmw_top_k, counters,
                    );
                }
            }
            let bm = eval_term_bitmap(field, value, seg, mapping, live, now_ms);
            bm.iter().map(|d| (d, *boost)).collect()
        }
        QueryNode::Match {
            field,
            query,
            operator,
            analyzer,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            let an = resolve_search_analyzer(field, analyzer.as_deref(), mapping);
            let tokens = analyze_active(&an, query);
            if tokens.is_empty() || live.is_empty() {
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
                    .map(|c| {
                        score_posting_bm25_bmw(seg, field, c, *boost, live, bmw_top_k, counters)
                    })
                    .unwrap_or_default();
            }

            if *operator == MatchOperator::And {
                // Single-pass Block-Max Conjunction scorer: sorts by doc_freq asc, skips
                // non-overlapping / low-UB 128-doc blocks, lazily decodes TFs only on matches,
                // and avoids building intermediate RoaringBitmaps or decoding postings twice!
                let mut cursors: Vec<rs_storage::PostingCursor<'_>> =
                    Vec::with_capacity(unique_terms.len());
                for term in &unique_terms {
                    let Some(c) = seg.term_postings(field, term) else {
                        return HashMap::new();
                    };
                    cursors.push(c);
                }
                return score_conjunction_bmw(
                    seg,
                    field,
                    cursors,
                    *boost,
                    live,
                    bmw_top_k,
                    counters,
                );
            }

            // Disjunction (`MatchOperator::Or`): true Multi-Term Block-Max WAND when top-k is active!
            let cursors: Vec<rs_storage::PostingCursor<'_>> = unique_terms
                .iter()
                .filter_map(|t| seg.term_postings(field, t))
                .collect();
            if cursors.is_empty() {
                return HashMap::new();
            }
            if cursors.len() == 1 {
                return score_posting_bm25_bmw(
                    seg,
                    field,
                    cursors.into_iter().next().unwrap(),
                    *boost,
                    live,
                    bmw_top_k,
                    counters,
                );
            }
            if let Some(k) = bmw_top_k.filter(|&k| k > 0 && *boost >= 0.0) {
                return score_multi_term_bmw(seg, field, cursors, *boost, live, k, counters);
            }
            let cap = cursors
                .iter()
                .map(|c| c.doc_freq as usize)
                .sum::<usize>()
                .min(live.len() as usize);
            let mut out: HashMap<DocId, f32> = HashMap::with_capacity(cap);
            for cursor in cursors {
                score_posting_into(seg, field, cursor, *boost, live, &mut out);
            }
            out
        }
        QueryNode::MatchPhrase {
            field,
            query,
            slop,
            analyzer,
            boost,
        } => {
            let field = mapping.resolve_alias(field);
            eval_phrase_docs(
                field,
                query,
                *slop,
                analyzer.as_deref(),
                seg,
                mapping,
                live,
                bmw_top_k,
                counters,
            )
            .into_iter()
            .map(|(d, sc)| (d, sc * *boost))
            .collect()
        }
        QueryNode::MultiMatch {
            query,
            fields,
            operator,
            is_phrase,
            match_type,
            tie_breaker,
            boost,
        } => {
            let target_fields = expand_target_fields(fields, mapping);
            let mut per_doc: HashMap<DocId, (f32, f32)> = HashMap::new(); // (max, sum_others)
            for (f, f_boost) in target_fields {
                let sub = match match_type.as_str() {
                    "phrase" => QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: f_boost * *boost,
                    },
                    "phrase_prefix" => QueryNode::MatchPhrasePrefix {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        max_expansions: 50,
                        analyzer: None,
                        boost: f_boost * *boost,
                    },
                    "bool_prefix" => QueryNode::MatchBoolPrefix {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: f_boost * *boost,
                    },
                    _ if *is_phrase => QueryNode::MatchPhrase {
                        field: f,
                        query: query.clone(),
                        slop: 0,
                        analyzer: None,
                        boost: f_boost * *boost,
                    },
                    _ => QueryNode::Match {
                        field: f,
                        query: query.clone(),
                        operator: *operator,
                        analyzer: None,
                        boost: f_boost * *boost,
                    },
                };
                for (d, sc) in eval_scored_map(&sub, seg, mapping, now_ms, live, counters, None) {
                    per_doc
                        .entry(d)
                        .and_modify(|(mx, others)| {
                            if sc > *mx {
                                *others += *mx;
                                *mx = sc;
                            } else {
                                *others += sc;
                            }
                        })
                        .or_insert((sc, 0.0));
                }
            }
            let sum_all = matches!(match_type.as_str(), "most_fields" | "cross_fields");
            per_doc
                .into_iter()
                .map(|(d, (mx, others))| {
                    let final_s = if sum_all {
                        mx + others
                    } else {
                        mx + *tie_breaker * others
                    };
                    (d, final_s)
                })
                .collect()
        }
        QueryNode::Pinned {
            organic,
            ids,
            boost,
        } => {
            let mut base = eval_scored_map(organic, seg, mapping, now_ms, live, counters, None);
            let max_org = base.values().copied().fold(1.0f32, f32::max);
            let pin_base = max_org + 1000.0;
            for (rank, pid) in ids.iter().enumerate() {
                for d in live.iter() {
                    if seg.doc_id_str(d) == Some(pid.as_str()) {
                        let pin_score = (pin_base + (ids.len() - rank) as f32) * *boost;
                        base.insert(d, pin_score);
                        break;
                    }
                }
            }
            base
        }
        QueryNode::RankFeature {
            field,
            saturation_pivot,
            log_scaling,
            boost,
        } => {
            let mut out = HashMap::new();
            if let Some(fcol) = seg.f64_column(field) {
                for d in live.iter() {
                    if let Some(val) = fcol.get_first(d) {
                        if val > 0.0 {
                            let s = if let Some(pivot) = saturation_pivot {
                                val / (val + *pivot)
                            } else if let Some(sf) = log_scaling {
                                (sf + val).ln()
                            } else {
                                val / (val + 1.0)
                            };
                            out.insert(d, (s as f32) * *boost);
                        }
                    }
                }
            }
            out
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
            functions,
            score_mode,
            boost_mode,
        } => {
            let mut base = eval_scored_map(query, seg, mapping, now_ms, live, counters, None);
            // Precompute function filter bitmaps once per segment
            let fn_filters: Vec<Option<RoaringBitmap>> = functions
                .iter()
                .map(|f| {
                    f.filter
                        .as_ref()
                        .map(|fq| eval_filter_raw(fq, seg, mapping, now_ms, live, counters))
                })
                .collect();

            for (&d, sc) in base.iter_mut() {
                let mut func_scores: Vec<f64> = Vec::new();
                if weight.is_some() || field_value_factor.is_some() || script_score.is_some() {
                    let mut fv = weight.unwrap_or(1.0) as f64;
                    if let Some(fvf) = field_value_factor {
                        fv *= eval_field_value_factor(seg, d, fvf);
                    }
                    if let Some(script) = script_score {
                        if let Ok(raw) = seg.doc_source_bytes(d) {
                            if let Ok(mut doc_v) = serde_json::from_slice::<Value>(&raw) {
                                if counters.has_fls() {
                                    doc_v = filter_json_fields(
                                        doc_v,
                                        &counters.fls_includes,
                                        &counters.fls_excludes,
                                    );
                                }
                                if let Ok(sv) =
                                    eval_numeric_expr(&script.source, &doc_v, &script.params)
                                {
                                    fv *= sv;
                                }
                            }
                        }
                    }
                    func_scores.push(fv);
                }
                for (fspec, filt_bm) in functions.iter().zip(fn_filters.iter()) {
                    if let Some(bm) = filt_bm {
                        if !bm.contains(d) {
                            continue;
                        }
                    }
                    func_scores.push(eval_single_score_fn(seg, d, fspec, counters));
                }
                let combined: f64 = if func_scores.is_empty() {
                    1.0
                } else {
                    match score_mode.as_str() {
                        "sum" => func_scores.iter().sum(),
                        "avg" => func_scores.iter().sum::<f64>() / func_scores.len() as f64,
                        "first" => func_scores[0],
                        "max" => func_scores.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                        "min" => func_scores.iter().copied().fold(f64::INFINITY, f64::min),
                        _ => func_scores.iter().product(),
                    }
                };
                let fv = combined as f32;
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
            let mut allowed = if let Some((first, rest)) = filter.split_first() {
                let mut bm = eval_filter_raw(first, seg, mapping, now_ms, live, counters);
                for f in rest {
                    if bm.is_empty() {
                        return HashMap::new();
                    }
                    eval_filter_and_in_place(f, seg, mapping, now_ms, &mut bm, counters);
                }
                if bm.is_empty() {
                    return HashMap::new();
                }
                bm
            } else {
                live.clone()
            };
            for mn in must_not {
                allowed -= eval_filter_raw(mn, seg, mapping, now_ms, &allowed, counters);
                if allowed.is_empty() {
                    return HashMap::new();
                }
            }

            let must_bmw = if must.len() == 1 && should.is_empty() && *boost >= 0.0 {
                bmw_top_k
            } else {
                None
            };
            let mut scores: Option<HashMap<DocId, f32>> = None;
            for m in must {
                let m_scores =
                    eval_scored_map(m, seg, mapping, now_ms, &allowed, counters, must_bmw);
                scores = Some(match scores {
                    None => {
                        let mut m_filtered = m_scores;
                        m_filtered.retain(|d, _| allowed.contains(*d));
                        m_filtered
                    }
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
            if min_should > should.len() {
                return HashMap::new();
            }
            if !should.is_empty() {
                if must.is_empty() && should.len() == 1 && min_should == 1 && *boost >= 0.0 {
                    let mut s_scores = eval_scored_map(
                        &should[0],
                        seg,
                        mapping,
                        now_ms,
                        &allowed,
                        counters,
                        bmw_top_k,
                    );
                    s_scores.retain(|d, _| allowed.contains(*d));
                    scores = Some(s_scores);
                } else {
                    let mut should_acc: HashMap<DocId, (f32, usize)> = HashMap::new();
                    for s in should {
                        for (d, sc) in
                            eval_scored_map(s, seg, mapping, now_ms, &allowed, counters, None)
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
                            .filter_map(|(d, (sc, cnt))| {
                                if cnt >= min_should {
                                    Some((d, sc))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        scores = Some(filtered);
                    } else {
                        let mut base: HashMap<DocId, f32> =
                            allowed.iter().map(|d| (d, 1.0)).collect();
                        for (d, (sc, _)) in should_acc {
                            if let Some(v) = base.get_mut(&d) {
                                *v += sc;
                            }
                        }
                        scores = Some(base);
                    }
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
                | QueryNode::Nested { boost, .. }
                | QueryNode::TermsSet { boost, .. }
                | QueryNode::GeoDistance { boost, .. }
                | QueryNode::GeoBoundingBox { boost, .. }
                | QueryNode::GeoPolygon { boost, .. }
                | QueryNode::GeoShape { boost, .. }
                | QueryNode::ParentId { boost, .. }
                | QueryNode::HasChild { boost, .. }
                | QueryNode::HasParent { boost, .. }
                | QueryNode::Percolate { boost, .. } => *boost,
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
        self.doc_id == other.doc_id && self.score.to_bits() == other.score.to_bits()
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
            .total_cmp(&self.score)
            .then_with(|| other.doc_id.cmp(&self.doc_id))
    }
}

#[inline]
fn norm_from_slice(norms: Option<&[u8]>, doc_id: DocId) -> f32 {
    if let Some(s) = norms {
        let off = (doc_id as usize) * 2;
        if off + 2 <= s.len() {
            return u16::from_le_bytes([s[off], s[off + 1]]).max(1) as f32;
        }
    }
    1.0
}

/// Accumulates BM25 scores for a single term directly into `out`, skipping any 128-doc block
/// disjoint from `live` and only scoring documents present in `live`.
fn score_posting_into(
    seg: &SegmentReader,
    field: &str,
    mut cursor: rs_storage::PostingCursor<'_>,
    boost: f32,
    live: &RoaringBitmap,
    out: &mut HashMap<DocId, f32>,
) {
    let (Some(live_min), Some(live_max)) = (live.min(), live.max()) else {
        return;
    };
    let n = seg.doc_count.max(1) as f32;
    let df = cursor.doc_freq as f32;
    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln().max(0.0);
    let avg_dl = seg.field_avg_len(field);
    let norms = seg.field_norms_slice(field);

    let mut doc_buf = Vec::with_capacity(128);
    let mut tf_buf = Vec::with_capacity(128);
    let mut is_first = true;
    while let Some(hdr) = cursor.next_block() {
        let blk_last = hdr.last_doc_id;
        let blk_min = if is_first {
            0
        } else {
            cursor.prev_last_doc().saturating_add(1)
        };
        is_first = false;
        if blk_last < live_min {
            continue;
        }
        if blk_min > live_max {
            break;
        }
        if live.range_cardinality(blk_min..=blk_last) == 0 {
            continue;
        }
        cursor.decode_docs(&mut doc_buf);
        cursor.decode_tfs(&mut tf_buf);
        for (&d, &tf_u32) in doc_buf.iter().zip(tf_buf.iter()) {
            if !live.contains(d) {
                continue;
            }
            let tf = tf_u32 as f32;
            let dl = norm_from_slice(norms, d);
            let denom = tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avg_dl));
            let score = idf * ((tf * (BM25_K1 + 1.0)) / denom) * boost;
            *out.entry(d).or_insert(0.0) += score;
        }
    }
}

/// BM25 scoring with **Block-Max WAND (BMW)** upper-bound block skipping & `live` block skipping!
/// Honors ES 8.x `track_total_hits_limit` via `counters.can_early_terminate()`: counts exact hits
/// up to the threshold, then skips low-scoring 128-doc blocks without decoding docs or TFs.
fn score_posting_bm25_bmw(
    seg: &SegmentReader,
    field: &str,
    mut cursor: rs_storage::PostingCursor<'_>,
    boost: f32,
    live: &RoaringBitmap,
    top_k_limit: Option<usize>,
    counters: &ExecCounters,
) -> HashMap<DocId, f32> {
    let (Some(live_min), Some(live_max)) = (live.min(), live.max()) else {
        return HashMap::new();
    };
    let n = seg.doc_count.max(1) as f32;
    let df = cursor.doc_freq as f32;
    let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln().max(0.0);
    let avg_dl = seg.field_avg_len(field);
    let norms = seg.field_norms_slice(field);

    let mut doc_buf = Vec::with_capacity(128);
    let mut tf_buf = Vec::with_capacity(128);

    // Disable BMW block skipping when boost < 0 (upper bound would invert).
    if let Some(k) = top_k_limit.filter(|&k| k > 0 && boost >= 0.0) {
        let mut heap: BinaryHeap<MinScoreDoc> = BinaryHeap::with_capacity(k.min(100_000) + 1);
        let mut threshold = 0.0f32;
        let mut skipped = 0usize;
        let mut is_first = true;

        while let Some(hdr) = cursor.next_block() {
            let (blk_last, hdr_max_tf, hdr_min_norm) = (hdr.last_doc_id, hdr.max_tf, hdr.min_norm);
            let blk_min = if is_first {
                0
            } else {
                cursor.prev_last_doc().saturating_add(1)
            };
            is_first = false;
            if blk_last < live_min {
                continue;
            }
            if blk_min > live_max {
                break;
            }

            // Compute tight BM25 upper bound for this 128-doc block from header metadata ONLY.
            let max_tf = hdr_max_tf as f32;
            let min_dl = hdr_min_norm.max(1) as f32;
            let ub_denom = max_tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (min_dl / avg_dl));
            let block_max_score = idf * ((max_tf * (BM25_K1 + 1.0)) / ub_denom) * boost;

            let shared_floor = counters.load_shared_min_score();
            let eff_threshold = threshold.max(shared_floor);
            if counters.can_early_terminate()
                && ((heap.len() >= k && block_max_score <= eff_threshold)
                    || (shared_floor > 0.0 && block_max_score < shared_floor))
            {
                skipped += 1;
                continue;
            }
            if live.range_cardinality(blk_min..=blk_last) == 0 {
                continue;
            }

            cursor.decode_docs(&mut doc_buf);
            cursor.decode_tfs(&mut tf_buf);
            let mut blk_matches = 0u64;
            for (&d, &tf_u32) in doc_buf.iter().zip(tf_buf.iter()) {
                if !live.contains(d) {
                    continue;
                }
                blk_matches += 1;
                let tf = tf_u32 as f32;
                let dl = norm_from_slice(norms, d);
                let denom = tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avg_dl));
                let score = idf * ((tf * (BM25_K1 + 1.0)) / denom) * boost;
                if heap.len() < k {
                    if score >= shared_floor {
                        heap.push(MinScoreDoc { score, doc_id: d });
                        if heap.len() == k {
                            threshold = heap.peek().unwrap().score;
                            counters.raise_shared_min_score(threshold);
                        }
                    }
                } else if score > threshold {
                    heap.pop();
                    heap.push(MinScoreDoc { score, doc_id: d });
                    threshold = heap.peek().unwrap().score;
                    counters.raise_shared_min_score(threshold);
                }
            }
            counters.record_bmw_matches(blk_matches);
        }
        if skipped > 0 {
            counters
                .bmw_skipped_blocks
                .fetch_add(skipped, AtomicOrd::Relaxed);
        }
        return heap.into_iter().map(|x| (x.doc_id, x.score)).collect();
    }

    let mut out = HashMap::with_capacity((cursor.doc_freq as usize).min(live.len() as usize));
    score_posting_into(seg, field, cursor, boost, live, &mut out);
    out
}

/// Lazy block-level posting cursor shared by `MaxScoreBulkScorer` and `score_conjunction_bmw`.
struct LazyBmwTerm<'a> {
    cursor: rs_storage::PostingCursor<'a>,
    idf: f32,
    term_ub: f32,
    has_blk: bool,
    blk_min: DocId,
    blk_last: DocId,
    blk_ub: f32,
    docs_decoded: bool,
    tfs_decoded: bool,
    doc_buf: Vec<DocId>,
    tf_buf: Vec<u32>,
    is_first: bool,
}

impl<'a> LazyBmwTerm<'a> {
    fn new(cursor: rs_storage::PostingCursor<'a>, n: f32, avg_dl: f32, boost: f32) -> Self {
        let df = cursor.doc_freq as f32;
        let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln().max(0.0);
        let term_ub = idf * (BM25_K1 + 1.0) * boost;
        let mut t = Self {
            cursor,
            idf,
            term_ub,
            has_blk: false,
            blk_min: 0,
            blk_last: 0,
            blk_ub: 0.0,
            docs_decoded: false,
            tfs_decoded: false,
            doc_buf: Vec::with_capacity(128),
            tf_buf: Vec::with_capacity(128),
            is_first: true,
        };
        t.next_block(avg_dl, boost);
        t
    }

    #[inline]
    fn next_block(&mut self, avg_dl: f32, boost: f32) -> bool {
        if let Some(hdr) = self.cursor.next_block() {
            let (blk_last, hdr_max_tf, hdr_min_norm) = (hdr.last_doc_id, hdr.max_tf, hdr.min_norm);
            self.blk_min = if self.is_first {
                0
            } else {
                self.cursor.prev_last_doc().saturating_add(1)
            };
            self.is_first = false;
            self.blk_last = blk_last;
            let max_tf = hdr_max_tf as f32;
            let min_dl = hdr_min_norm.max(1) as f32;
            let ub_denom = max_tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (min_dl / avg_dl));
            self.blk_ub = self.idf * ((max_tf * (BM25_K1 + 1.0)) / ub_denom) * boost;
            self.docs_decoded = false;
            self.tfs_decoded = false;
            self.has_blk = true;
            true
        } else {
            self.has_blk = false;
            false
        }
    }

    #[inline]
    fn advance_hdr_to(&mut self, target: DocId, avg_dl: f32, boost: f32) -> usize {
        let mut skipped = 0usize;
        while self.has_blk && self.blk_last < target {
            skipped += 1;
            self.next_block(avg_dl, boost);
        }
        skipped
    }

    #[inline]
    fn ensure_docs(&mut self) {
        if !self.docs_decoded {
            self.cursor.decode_docs(&mut self.doc_buf);
            self.docs_decoded = true;
        }
    }

    #[inline]
    fn ensure_tfs(&mut self) {
        if !self.tfs_decoded {
            self.cursor.decode_tfs(&mut self.tf_buf);
            self.tfs_decoded = true;
        }
    }

    #[inline]
    fn bm25_score(&self, tf_u32: u32, dl: f32, avg_dl: f32, boost: f32) -> f32 {
        let tf = tf_u32 as f32;
        let denom = tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avg_dl));
        self.idf * ((tf * (BM25_K1 + 1.0)) / denom) * boost
    }
}

const MAXSCORE_WINDOW_DOCS: u32 = 256;
const MAXSCORE_WINDOW_WORDS: usize = (MAXSCORE_WINDOW_DOCS as usize) / 64;

#[inline]
fn window_bits_any_in_range(bits: &[u64; MAXSCORE_WINDOW_WORDS], lo_off: usize, hi_off: usize) -> bool {
    let w_lo = lo_off >> 6;
    let w_hi = hi_off >> 6;
    if w_lo == w_hi {
        let mask = (!0u64 << (lo_off & 63)) & (!0u64 >> (63 - (hi_off & 63)));
        return (bits[w_lo] & mask) != 0;
    }
    if (bits[w_lo] & (!0u64 << (lo_off & 63))) != 0 {
        return true;
    }
    for &word in &bits[w_lo + 1..w_hi] {
        if word != 0 {
            return true;
        }
    }
    (bits[w_hi] & (!0u64 >> (63 - (hi_off & 63)))) != 0
}

/// Single-pass **Block-Max Conjunction** scorer for `MatchOperator::And`:
/// sorts terms by ascending `doc_freq`, skips non-overlapping & low-UB 128-doc blocks,
/// intersects in stack-sized buffers without building intermediate `RoaringBitmap`s,
/// and decodes TFs lazily only for blocks with surviving matches.
fn score_conjunction_bmw(
    seg: &SegmentReader,
    field: &str,
    mut cursors: Vec<rs_storage::PostingCursor<'_>>,
    boost: f32,
    live: &RoaringBitmap,
    top_k_limit: Option<usize>,
    counters: &ExecCounters,
) -> HashMap<DocId, f32> {
    let (Some(live_min), Some(live_max)) = (live.min(), live.max()) else {
        return HashMap::new();
    };
    if cursors.is_empty() {
        return HashMap::new();
    }
    cursors.sort_unstable_by_key(|c| c.doc_freq);
    let n = seg.doc_count.max(1) as f32;
    let avg_dl = seg.field_avg_len(field);
    let norms = seg.field_norms_slice(field);

    let mut terms: Vec<LazyBmwTerm<'_>> = cursors
        .into_iter()
        .map(|c| LazyBmwTerm::new(c, n, avg_dl, boost))
        .collect();
    if terms.iter().any(|t| !t.has_blk) {
        return HashMap::new();
    }

    let bmw_k = top_k_limit.filter(|&k| k > 0 && boost >= 0.0);
    let mut heap: BinaryHeap<MinScoreDoc> =
        BinaryHeap::with_capacity(bmw_k.map(|k| k.min(100_000) + 1).unwrap_or(0));
    let mut out_map: HashMap<DocId, f32> = HashMap::new();
    let mut threshold = 0.0f32;
    let mut skipped_blocks = 0usize;

    // Reusable per-block candidate buffers (at most 128 docs per block).
    // Each entry holds `(doc_id, lead_idx, accumulated_other_score)`.
    let mut cands: Vec<(DocId, usize, f32)> = Vec::with_capacity(128);
    let mut next_cands: Vec<(DocId, usize, f32)> = Vec::with_capacity(128);

    'lead: while terms[0].has_blk {
        let lead_min = terms[0].blk_min;
        let lead_last = terms[0].blk_last;
        if lead_last < live_min {
            terms[0].next_block(avg_dl, boost);
            continue;
        }
        if lead_min > live_max {
            break;
        }

        let mut max_other_min = lead_min;
        for t in &mut terms[1..] {
            t.advance_hdr_to(lead_min, avg_dl, boost);
            if !t.has_blk {
                break 'lead;
            }
            if t.blk_min > max_other_min {
                max_other_min = t.blk_min;
            }
        }
        if max_other_min > lead_last {
            terms[0].advance_hdr_to(max_other_min, avg_dl, boost);
            continue;
        }

        let range_lo = max_other_min.max(live_min);
        let range_hi = lead_last.min(live_max);
        if range_lo > range_hi || live.range_cardinality(range_lo..=range_hi) == 0 {
            terms[0].next_block(avg_dl, boost);
            continue;
        }

        let shared_floor = if bmw_k.is_some() {
            counters.load_shared_min_score()
        } else {
            0.0
        };
        let eff_threshold = threshold.max(shared_floor);
        let early_ok = bmw_k.is_some_and(|k| {
            (heap.len() >= k || shared_floor > 0.0) && counters.can_early_terminate()
        });
        if early_ok {
            let mut sum_ub = terms[0].blk_ub;
            for t in &terms[1..] {
                sum_ub += if t.blk_last >= range_hi || t.cursor.remaining_blocks == 0 {
                    t.blk_ub
                } else {
                    t.term_ub
                };
            }
            if sum_ub < eff_threshold || (heap.len() >= bmw_k.unwrap_or(usize::MAX) && sum_ub <= threshold) {
                skipped_blocks += 1;
                terms[0].next_block(avg_dl, boost);
                continue;
            }
        }

        // Decode lead doc IDs only (defer TF decode until all terms match!).
        terms[0].ensure_docs();
        cands.clear();
        let lead_docs = &terms[0].doc_buf;
        let start_i = lead_docs.partition_point(|&d| d < range_lo);
        for (idx, &d) in lead_docs.iter().enumerate().skip(start_i) {
            if d > range_hi {
                break;
            }
            if live.contains(d) {
                cands.push((d, idx, 0.0f32));
            }
        }
        if cands.is_empty() {
            terms[0].next_block(avg_dl, boost);
            continue;
        }

        // Intersect with each remaining term in ascending doc_freq order, lazily decoding TFs
        // ONLY when a block actually yields a matching doc!
        for t in &mut terms[1..] {
            next_cands.clear();
            let mut prev_pos = 0usize;
            for &(d, lead_idx, acc_score) in &cands {
                if t.has_blk && t.blk_last < d {
                    t.advance_hdr_to(d, avg_dl, boost);
                    prev_pos = 0;
                }
                if !t.has_blk {
                    break;
                }
                if d < t.blk_min {
                    continue;
                }
                t.ensure_docs();
                let slice = &t.doc_buf[prev_pos..];
                let off = slice.partition_point(|&x| x < d);
                let pos = prev_pos + off;
                prev_pos = pos;
                if pos < t.doc_buf.len() && t.doc_buf[pos] == d {
                    t.ensure_tfs();
                    let dl = norm_from_slice(norms, d);
                    let s = t.bm25_score(t.tf_buf[pos], dl, avg_dl, boost);
                    next_cands.push((d, lead_idx, acc_score + s));
                }
            }
            std::mem::swap(&mut cands, &mut next_cands);
            if cands.is_empty() {
                break;
            }
        }

        if !cands.is_empty() {
            terms[0].ensure_tfs();
            counters.record_bmw_matches(cands.len() as u64);
            for &(d, lead_idx, other_score) in &cands {
                let dl = norm_from_slice(norms, d);
                let total =
                    other_score + terms[0].bm25_score(terms[0].tf_buf[lead_idx], dl, avg_dl, boost);
                if let Some(k) = bmw_k {
                    if heap.len() < k {
                        if total >= shared_floor {
                            heap.push(MinScoreDoc { score: total, doc_id: d });
                            if heap.len() == k {
                                threshold = heap.peek().unwrap().score;
                                counters.raise_shared_min_score(threshold);
                            }
                        }
                    } else if total > threshold {
                        heap.pop();
                        heap.push(MinScoreDoc { score: total, doc_id: d });
                        threshold = heap.peek().unwrap().score;
                        counters.raise_shared_min_score(threshold);
                    }
                } else {
                    out_map.insert(d, total);
                }
            }
        }

        terms[0].next_block(avg_dl, boost);
    }

    if skipped_blocks > 0 {
        counters
            .bmw_skipped_blocks
            .fetch_add(skipped_blocks, AtomicOrd::Relaxed);
    }
    if bmw_k.is_some() {
        heap.into_iter().map(|x| (x.doc_id, x.score)).collect()
    } else {
        out_map
    }
}

/// Multi-term disjunction **Lucene-9-style 2048-doc L1-Window MaxScoreBulkScorer**:
/// - Partitions terms into non-essential (`sum(term_ub) <= threshold`) and essential clauses.
/// - Evaluates in 2048-doc L1-cache-resident windows (`8 KB` score array + `256 B` live/match bitmasks):
///   zero `HashMap`, zero per-doc sorting, 1-cycle live bitmask filtering, and whole-window /
///   whole-block skipping when `block_ub` cannot beat the current Top-K threshold.
fn score_multi_term_bmw(
    seg: &SegmentReader,
    field: &str,
    cursors: Vec<rs_storage::PostingCursor<'_>>,
    boost: f32,
    live: &RoaringBitmap,
    k: usize,
    counters: &ExecCounters,
) -> HashMap<DocId, f32> {
    let (Some(live_min), Some(live_max)) = (live.min(), live.max()) else {
        return HashMap::new();
    };
    let n = seg.doc_count.max(1) as f32;
    let avg_dl = seg.field_avg_len(field);
    let norms = seg.field_norms_slice(field);

    let mut terms: Vec<LazyBmwTerm<'_>> = cursors
        .into_iter()
        .map(|c| LazyBmwTerm::new(c, n, avg_dl, boost))
        .filter(|t| t.has_blk)
        .collect();
    if terms.is_empty() {
        return HashMap::new();
    }

    // Sort ascending by `term_ub` so low-UB / high-DF terms become non-essential first.
    terms.sort_by(|a, b| a.term_ub.total_cmp(&b.term_ub));
    let m = terms.len();
    let mut prefix_ub = vec![0.0f32; m + 1];
    for i in 0..m {
        prefix_ub[i + 1] = prefix_ub[i] + terms[i].term_ub;
    }
    let total_max_ub = prefix_ub[m];

    let mut heap: BinaryHeap<MinScoreDoc> = BinaryHeap::with_capacity(k.min(100_000) + 1);
    let mut threshold = 0.0f32;
    let mut skipped_blocks = 0usize;
    let mut first_essential = 0usize;
    let mut win_eff_ub = vec![0.0f32; m];
    let mut win_prefix_ub = vec![0.0f32; m + 1];

    // L1-resident window buffers: 2 KB scores (never zero-filled; guarded by `match_bits`) + 128 B masks.
    let mut scores = [0.0f32; MAXSCORE_WINDOW_DOCS as usize];
    let mut live_bits = [0u64; MAXSCORE_WINDOW_WORDS];
    let mut match_bits = [0u64; MAXSCORE_WINDOW_WORDS];

    let mut w_start = (live_min / MAXSCORE_WINDOW_DOCS) * MAXSCORE_WINDOW_DOCS;

    while w_start <= live_max {
        let shared_floor = counters.load_shared_min_score();
        let eff_threshold = threshold.max(shared_floor);
        let early_ok = (heap.len() >= k || shared_floor > 0.0) && counters.can_early_terminate();
        if early_ok {
            while first_essential < m && prefix_ub[first_essential + 1] < eff_threshold {
                first_essential += 1;
            }
            if heap.len() >= k {
                while first_essential < m && prefix_ub[first_essential + 1] <= threshold {
                    first_essential += 1;
                }
            }
            if first_essential >= m {
                skipped_blocks += 1;
                break;
            }
        }

        if first_essential > 0 {
            // Docs matching only non-essential terms (`0..first_essential`) are skipped in this window,
            // so total hit count is now a lower bound (`relation: "gte"`).
            skipped_blocks += 1;
        }

        // Advance essential terms to `w_start` and jump over empty inter-posting gaps.
        let mut min_ess_start = u32::MAX;
        for t in &mut terms[first_essential..m] {
            t.advance_hdr_to(w_start, avg_dl, boost);
            if t.has_blk && t.blk_min < min_ess_start {
                min_ess_start = t.blk_min;
            }
        }
        if min_ess_start == u32::MAX || min_ess_start > live_max {
            break;
        }
        let next_aligned = (min_ess_start / MAXSCORE_WINDOW_DOCS) * MAXSCORE_WINDOW_DOCS;
        if next_aligned > w_start {
            w_start = next_aligned;
            continue;
        }

        let w_end = w_start
            .saturating_add(MAXSCORE_WINDOW_DOCS)
            .min(live_max.saturating_add(1));
        let w_len = (w_end - w_start) as usize;

        // Compute tight per-window upper bounds `win_eff_ub[i]` for every term BEFORE touching Roaring
        // or decoding any block (uses exact `blk_ub` whenever a single block covers `[w_start..w_end)`
        // or is the term's final block, and `0.0` when the term has no docs in this window!).
        let mut win_total_ub = 0.0f32;
        for i in 0..m {
            let eff = if i < first_essential {
                terms[i].term_ub
            } else {
                let t = &terms[i];
                if !t.has_blk || t.blk_min >= w_end {
                    0.0
                } else if t.blk_last >= w_end - 1 || t.cursor.remaining_blocks == 0 {
                    t.blk_ub
                } else {
                    t.term_ub
                }
            };
            win_eff_ub[i] = eff;
            win_prefix_ub[i] = win_total_ub;
            win_total_ub += eff;
        }
        win_prefix_ub[m] = win_total_ub;

        if early_ok
            && (win_total_ub < eff_threshold || (heap.len() >= k && win_total_ub <= threshold))
        {
            skipped_blocks += 1;
            w_start = w_end;
            continue;
        }

        // Per-window effective essential boundary: terms with tight window `eff_ub` may also
        // become non-essential inside this window even before global `term_ub` drops below threshold.
        let mut win_first_ess = first_essential;
        if early_ok {
            while win_first_ess < m
                && (win_prefix_ub[win_first_ess + 1] < eff_threshold
                    || (heap.len() >= k && win_prefix_ub[win_first_ess + 1] <= threshold))
            {
                win_first_ess += 1;
            }
            if win_first_ess >= m {
                skipped_blocks += 1;
                w_start = w_end;
                continue;
            }
            if win_first_ess > first_essential {
                skipped_blocks += 1;
            }
        }

        // Populate 64-byte `live_bits` bitmask once for the entire 512-doc window.
        let live_card = live.range_cardinality(w_start..w_end);
        if live_card == 0 {
            w_start = w_end;
            continue;
        }
        if live_card == w_len as u64 {
            live_bits.fill(!0u64);
            if w_len < MAXSCORE_WINDOW_DOCS as usize {
                let full_words = w_len >> 6;
                let rem_bits = w_len & 63;
                if rem_bits > 0 {
                    live_bits[full_words] = (1u64 << rem_bits) - 1;
                    for w in &mut live_bits[full_words + 1..] {
                        *w = 0;
                    }
                } else {
                    for w in &mut live_bits[full_words..] {
                        *w = 0;
                    }
                }
            }
        } else {
            live_bits.fill(0);
            for d in live.range(w_start..w_end) {
                let off = (d - w_start) as usize;
                live_bits[off >> 6] |= 1u64 << (off & 63);
            }
        }

        match_bits.fill(0);

        // Phase 1: Score window-essential terms into L1-resident `(scores, match_bits)`.
        for t_idx in win_first_ess..m {
            let t = &mut terms[t_idx];
            let other_win_ub = (win_total_ub - win_eff_ub[t_idx]).min(total_max_ub - t.term_ub);
            while t.has_blk && t.blk_min < w_end {
                let blk_sum_ub = t.blk_ub + other_win_ub;
                if early_ok
                    && (blk_sum_ub < eff_threshold || (heap.len() >= k && blk_sum_ub <= threshold))
                {
                    skipped_blocks += 1;
                    if t.blk_last < w_end {
                        t.next_block(avg_dl, boost);
                        continue;
                    }
                    break;
                }
                let lo_off = (t.blk_min.max(w_start) - w_start) as usize;
                let hi_off = (t.blk_last.min(w_end - 1) - w_start) as usize;
                if !window_bits_any_in_range(&live_bits, lo_off, hi_off) {
                    if t.blk_last < w_end {
                        t.next_block(avg_dl, boost);
                        continue;
                    }
                    break;
                }

                t.ensure_docs();
                t.ensure_tfs();
                let start_i = if t.blk_min < w_start {
                    t.doc_buf.partition_point(|&d| d < w_start)
                } else {
                    0
                };
                for (&d, &tf_u32) in t.doc_buf[start_i..].iter().zip(t.tf_buf[start_i..].iter()) {
                    if d >= w_end {
                        break;
                    }
                    let off = (d - w_start) as usize;
                    let w_idx = off >> 6;
                    let bit = 1u64 << (off & 63);
                    if (live_bits[w_idx] & bit) == 0 {
                        continue;
                    }
                    let dl = norm_from_slice(norms, d);
                    let s = t.bm25_score(tf_u32, dl, avg_dl, boost);
                    if (match_bits[w_idx] & bit) == 0 {
                        match_bits[w_idx] |= bit;
                        scores[off] = s;
                    } else {
                        scores[off] += s;
                    }
                }
                if t.blk_last < w_end {
                    t.next_block(avg_dl, boost);
                } else {
                    break;
                }
            }
        }

        // Count hits & prune candidates that cannot beat `threshold` even with all non-essential terms.
        let mut win_matches = 0u64;
        let non_ess_ub = win_prefix_ub[win_first_ess];
        let mut first_m_doc = u32::MAX;
        let mut last_m_doc = 0u32;
        for (w_idx, slot) in match_bits.iter_mut().enumerate() {
            let mut w = *slot;
            if w == 0 {
                continue;
            }
            win_matches += w.count_ones() as u64;
            if early_ok && win_first_ess > 0 {
                let mut kept = 0u64;
                while w != 0 {
                    let tz = w.trailing_zeros() as usize;
                    let bit = 1u64 << tz;
                    w &= w - 1;
                    let off = (w_idx << 6) + tz;
                    let max_possible = scores[off] + non_ess_ub;
                    if max_possible > eff_threshold
                        || (heap.len() < k && max_possible >= eff_threshold)
                    {
                        kept |= bit;
                    }
                }
                *slot = kept;
                w = kept;
            }
            if w != 0 {
                let lo = w_start + ((w_idx << 6) + w.trailing_zeros() as usize) as u32;
                let hi = w_start + ((w_idx << 6) + (63 - w.leading_zeros() as usize)) as u32;
                if lo < first_m_doc {
                    first_m_doc = lo;
                }
                if hi > last_m_doc {
                    last_m_doc = hi;
                }
            }
        }
        if win_matches > 0 {
            counters.record_bmw_matches(win_matches);
        }

        if first_m_doc == u32::MAX {
            w_start = w_end;
            continue;
        }

        // Phase 2: Score non-essential terms (highest UB first) ONLY on surviving matched bits!
        if win_first_ess > 0 {
            for t_idx in (0..win_first_ess).rev() {
                let rem_ub = win_prefix_ub[t_idx];
                let t = &mut terms[t_idx];
                skipped_blocks += t.advance_hdr_to(first_m_doc, avg_dl, boost);
                while t.has_blk && t.blk_min <= last_m_doc {
                    let lo_off = (t.blk_min.max(first_m_doc) - w_start) as usize;
                    let hi_off = (t.blk_last.min(last_m_doc) - w_start) as usize;
                    if !window_bits_any_in_range(&match_bits, lo_off, hi_off) {
                        if t.blk_last <= last_m_doc {
                            skipped_blocks += 1;
                            t.next_block(avg_dl, boost);
                            continue;
                        }
                        break;
                    }

                    t.ensure_docs();
                    t.ensure_tfs();
                    let start_i = if t.blk_min < first_m_doc {
                        t.doc_buf.partition_point(|&d| d < first_m_doc)
                    } else {
                        0
                    };
                    for (&d, &tf_u32) in t.doc_buf[start_i..].iter().zip(t.tf_buf[start_i..].iter()) {
                        if d > last_m_doc {
                            break;
                        }
                        let off = (d - w_start) as usize;
                        if (match_bits[off >> 6] & (1u64 << (off & 63))) == 0 {
                            continue;
                        }
                        let dl = norm_from_slice(norms, d);
                        scores[off] += t.bm25_score(tf_u32, dl, avg_dl, boost);
                    }
                    if t.blk_last < w_end {
                        t.next_block(avg_dl, boost);
                    } else {
                        break;
                    }
                }

                // Tighten `match_bits` after each non-essential term when early termination is active.
                if early_ok && t_idx > 0 {
                    let mut any_left = false;
                    first_m_doc = u32::MAX;
                    last_m_doc = 0;
                    for (w_idx, slot) in match_bits.iter_mut().enumerate() {
                        let mut w = *slot;
                        if w == 0 {
                            continue;
                        }
                        let mut kept = 0u64;
                        while w != 0 {
                            let tz = w.trailing_zeros() as usize;
                            let bit = 1u64 << tz;
                            w &= w - 1;
                            let off = (w_idx << 6) + tz;
                            let max_possible = scores[off] + rem_ub;
                            if max_possible > eff_threshold
                                || (heap.len() < k && max_possible >= eff_threshold)
                            {
                                kept |= bit;
                            }
                        }
                        *slot = kept;
                        if kept != 0 {
                            any_left = true;
                            let lo = w_start + ((w_idx << 6) + kept.trailing_zeros() as usize) as u32;
                            let hi =
                                w_start + ((w_idx << 6) + (63 - kept.leading_zeros() as usize)) as u32;
                            if lo < first_m_doc {
                                first_m_doc = lo;
                            }
                            if hi > last_m_doc {
                                last_m_doc = hi;
                            }
                        }
                    }
                    if !any_left {
                        break;
                    }
                }
            }
        }

        // Phase 3: Harvest surviving docs in `match_bits` into Top-K heap.
        for (w_idx, &word) in match_bits.iter().enumerate() {
            let mut w = word;
            while w != 0 {
                let tz = w.trailing_zeros() as usize;
                w &= w - 1;
                let off = (w_idx << 6) + tz;
                let s = scores[off];
                let d = w_start + off as u32;
                if heap.len() < k {
                    if s >= shared_floor {
                        heap.push(MinScoreDoc { score: s, doc_id: d });
                        if heap.len() == k {
                            threshold = heap.peek().unwrap().score;
                            counters.raise_shared_min_score(threshold);
                        }
                    }
                } else if s > threshold {
                    heap.pop();
                    heap.push(MinScoreDoc { score: s, doc_id: d });
                    threshold = heap.peek().unwrap().score;
                    counters.raise_shared_min_score(threshold);
                }
            }
        }

        w_start = w_end;
    }

    if skipped_blocks > 0 {
        counters
            .bmw_skipped_blocks
            .fetch_add(skipped_blocks, AtomicOrd::Relaxed);
    }
    heap.into_iter().map(|x| (x.doc_id, x.score)).collect()
}

/// Streaming 128-doc block-by-block conjunction phrase matcher (Lucene `ExactPhraseMatcher` style):
/// Drives from the rarest term 128 docs at a time, seeks other terms on demand in ascending
/// `doc_freq` order, lazily decodes positions ONLY for blocks with surviving conjunction hits,
/// and stops immediately on the exact block where `track_total_hits_limit` is reached (avoiding
/// full-segment posting scans on multi-million-doc indices!).
fn eval_phrase_docs(
    field: &str,
    query: &str,
    slop: u32,
    analyzer: Option<&str>,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    live: &RoaringBitmap,
    top_k_limit: Option<usize>,
    counters: &ExecCounters,
) -> Vec<(DocId, f32)> {
    let an = resolve_search_analyzer(field, analyzer, mapping);
    let tokens = analyze_active(&an, query);
    if tokens.is_empty() || live.is_empty() {
        return Vec::new();
    }
    if tokens.len() == 1 {
        return seg
            .term_postings(field, &tokens[0].text)
            .map(|c| {
                score_posting_bm25_bmw(seg, field, c, 1.0, live, top_k_limit, counters)
                    .into_iter()
                    .collect()
            })
            .unwrap_or_default();
    }
    let (Some(live_min), Some(live_max)) = (live.min(), live.max()) else {
        return Vec::new();
    };

    struct PhraseTermCursor<'a> {
        cursor: rs_storage::PostingCursor<'a>,
        doc_buf: Vec<DocId>,
        pos_buf: Option<Vec<Vec<u32>>>,
        block_last: DocId,
        has_block: bool,
        exhausted: bool,
    }

    impl<'a> PhraseTermCursor<'a> {
        fn new(cursor: rs_storage::PostingCursor<'a>) -> Self {
            Self {
                cursor,
                doc_buf: Vec::with_capacity(128),
                pos_buf: None,
                block_last: 0,
                has_block: false,
                exhausted: false,
            }
        }

        #[inline]
        fn find_doc_idx(&mut self, target: DocId) -> Option<usize> {
            if self.exhausted {
                return None;
            }
            if !self.has_block || self.block_last < target {
                let (found, _) = self.cursor.advance_to_block_ge(target);
                if !found {
                    self.exhausted = true;
                    return None;
                }
                self.block_last = self.cursor.current_header.as_ref().unwrap().last_doc_id;
                self.cursor.decode_docs(&mut self.doc_buf);
                self.pos_buf = None;
                self.has_block = true;
            }
            self.doc_buf.binary_search(&target).ok()
        }

        #[inline]
        fn positions_at(&mut self, idx: usize) -> &[u32] {
            let pbuf = self.pos_buf.get_or_insert_with(|| self.cursor.decode_positions());
            pbuf.get(idx).map(|v| v.as_slice()).unwrap_or(&[])
        }
    }

    let num_terms = tokens.len();
    let mut terms: Vec<PhraseTermCursor<'_>> = Vec::with_capacity(num_terms);
    for tok in &tokens {
        let Some(c) = seg.term_postings(field, &tok.text) else {
            return Vec::new();
        };
        terms.push(PhraseTermCursor::new(c));
    }

    // Order terms by ascending `doc_freq`; rarest term drives 128-doc blocks.
    let mut order: Vec<usize> = (0..num_terms).collect();
    order.sort_unstable_by_key(|&i| terms[i].cursor.doc_freq);
    let lead_idx = order[0];
    let other_order = &order[1..];

    let mut matched: Vec<(DocId, f32)> = Vec::new();
    let mut early_stopped = false;
    let mut is_first_block = true;
    let mut doc_indices = vec![0usize; num_terms];

    'lead: loop {
        let (blk_last, blk_min) = {
            let lead = &mut terms[lead_idx];
            let Some(hdr) = lead.cursor.next_block() else {
                break 'lead;
            };
            let last = hdr.last_doc_id;
            let min = if is_first_block {
                0
            } else {
                lead.cursor.prev_last_doc().saturating_add(1)
            };
            is_first_block = false;
            (last, min)
        };
        if blk_last < live_min {
            continue;
        }
        if blk_min > live_max {
            break 'lead;
        }
        if live.range_cardinality(blk_min..=blk_last) == 0 {
            continue;
        }

        // Decode lead block doc_ids (at most 128 docs), deferring positions until a doc survives.
        {
            let lead = &mut terms[lead_idx];
            lead.cursor.decode_docs(&mut lead.doc_buf);
            lead.pos_buf = None;
            lead.block_last = blk_last;
            lead.has_block = true;
        }

        let lead_len = terms[lead_idx].doc_buf.len();
        let mut blk_matches = 0u64;
        'doc: for li in 0..lead_len {
            let d = terms[lead_idx].doc_buf[li];
            if !live.contains(d) {
                continue;
            }
            doc_indices[lead_idx] = li;
            for &oi in other_order {
                match terms[oi].find_doc_idx(d) {
                    Some(idx) => doc_indices[oi] = idx,
                    None => {
                        if terms[oi].exhausted {
                            break 'lead;
                        }
                        continue 'doc;
                    }
                }
            }

            // All terms contain `d` -> lazily decode positions for current blocks and verify order/slop.
            for ti in 0..num_terms {
                let _ = terms[ti].positions_at(doc_indices[ti]);
            }
            let pos_ok = {
                let first_ps = terms[0]
                    .pos_buf
                    .as_ref()
                    .and_then(|v| v.get(doc_indices[0]))
                    .map(|v| v.as_slice())
                    .unwrap_or(&[]);
                let mut found = false;
                'pos: for &start_pos in first_ps {
                    let mut cur_pos = start_pos;
                    for ti in 1..num_terms {
                        let next_list = terms[ti]
                            .pos_buf
                            .as_ref()
                            .and_then(|v| v.get(doc_indices[ti]))
                            .map(|v| v.as_slice())
                            .unwrap_or(&[]);
                        let min_p = cur_pos + 1;
                        let max_p = cur_pos + 1 + slop;
                        let idx = next_list.partition_point(|&p| p < min_p);
                        if idx < next_list.len() && next_list[idx] <= max_p {
                            cur_pos = next_list[idx];
                        } else {
                            continue 'pos;
                        }
                    }
                    found = true;
                    break;
                }
                found
            };

            if pos_ok {
                matched.push((d, 2.0));
                blk_matches += 1;
            }
        }

        if let Some(k) = top_k_limit {
            counters.record_bmw_matches(blk_matches);
            if k > 0 && matched.len() >= k && counters.can_early_terminate() {
                if terms[lead_idx].cursor.remaining_blocks > 0 {
                    early_stopped = true;
                }
                break 'lead;
            }
        }
    }

    if early_stopped {
        counters
            .bmw_skipped_blocks
            .fetch_add(1, AtomicOrd::Relaxed);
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

/// Evaluates `term` query on ES `*_range` fields (`integer_range`, `long_range`, `double_range`,
/// `float_range`, `date_range`, `ip_range`) stored as `{field}.__gte` / `{field}.__lte` columns.
fn eval_range_field_term(
    field: &str,
    target: f64,
    seg: &SegmentReader,
    live: &RoaringBitmap,
) -> Option<RoaringBitmap> {
    let gte_name = format!("{field}.__gte");
    let lte_name = format!("{field}.__lte");
    let gte_col = seg.f64_column(&gte_name);
    let lte_col = seg.f64_column(&lte_name);
    if gte_col.is_none() && lte_col.is_none() {
        return None;
    }
    let mut out = RoaringBitmap::new();
    if gte_col.is_some() && !seg.may_match_f64_range(&gte_name, None, Some(target)) {
        return Some(out);
    }
    if lte_col.is_some() && !seg.may_match_f64_range(&lte_name, Some(target), None) {
        return Some(out);
    }
    let num_blocks = (seg.doc_count as usize).div_ceil(ZONEMAP_BLOCK_DOCS);
    for blk in 0..num_blocks {
        if gte_col.is_some()
            && !seg.may_match_f64_block(&gte_name, blk, None, None, Some(target), None)
        {
            continue;
        }
        if lte_col.is_some()
            && !seg.may_match_f64_block(&lte_name, blk, Some(target), None, None, None)
        {
            continue;
        }
        let start = (blk * ZONEMAP_BLOCK_DOCS) as u32;
        let end = ((blk + 1) * ZONEMAP_BLOCK_DOCS).min(seg.doc_count as usize) as u32;
        for d in start..end {
            if !live.contains(d) {
                continue;
            }
            let lo = gte_col.as_ref().and_then(|c| c.get_first(d));
            let hi = lte_col.as_ref().and_then(|c| c.get_first(d));
            if lo.is_none() && hi.is_none() {
                continue;
            }
            let ok_lo = lo.map(|v| target >= v).unwrap_or(true);
            let ok_hi = hi.map(|v| target <= v).unwrap_or(true);
            if ok_lo && ok_hi {
                out.insert(d);
            }
        }
    }
    Some(out)
}

/// Zero-allocation fast IPv4 byte parser (20x faster than `IpAddr::from_str`).
#[inline]
fn parse_ipv4_bytes_fast(b: &[u8]) -> Option<u32> {
    if b.len() < 7 || b.len() > 15 {
        return None;
    }
    let mut octets = [0u8; 4];
    let mut idx = 0usize;
    let mut val = 0u32;
    let mut digits = 0u32;
    for &c in b {
        if c == b'.' {
            if digits == 0 || idx >= 3 {
                return None;
            }
            octets[idx] = val as u8;
            idx += 1;
            val = 0;
            digits = 0;
        } else if c.is_ascii_digit() {
            val = val * 10 + (c - b'0') as u32;
            if val > 255 {
                return None;
            }
            digits += 1;
        } else {
            return None;
        }
    }
    if idx != 3 || digits == 0 {
        return None;
    }
    octets[3] = val as u8;
    Some(u32::from_be_bytes(octets))
}

/// Parses an IPv4 CIDR string (e.g., `"10.0.0.0/12"`) ONCE into `(masked_net, mask, prefix_len)`.
fn parse_ipv4_cidr_fast(cidr: &str) -> Option<(u32, u32, u32)> {
    let (ip_str, pfx_str) = cidr.trim().split_once('/')?;
    let net = parse_ipv4_bytes_fast(ip_str.as_bytes())?;
    let prefix: u32 = pfx_str.parse().ok()?;
    if prefix > 32 {
        return None;
    }
    let mask = if prefix == 0 {
        0u32
    } else {
        !0u32 << (32 - prefix)
    };
    Some((net & mask, mask, prefix))
}

fn eval_term_bitmap(
    field: &str,
    value: &Value,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    live: &RoaringBitmap,
    now_ms: i64,
) -> RoaringBitmap {
    let ft = mapping.resolve_field(field).and_then(|f| f.field_type);
    match value {
        Value::String(s) => {
            if let Some(range_ft) = ft.filter(|t| t.is_range_type()) {
                let target_opt = match range_ft {
                    FieldType::DateRange => rs_schema::parse_date_math(s, now_ms, false)
                        .or_else(|| rs_schema::parse_date_to_millis(s))
                        .map(|m| m as f64),
                    FieldType::IpRange => rs_schema::parse_ipv4_u32(s).map(|ip| ip as f64),
                    _ => s.trim().parse::<f64>().ok(),
                };
                if let Some(target) = target_opt {
                    if let Some(rbm) = eval_range_field_term(field, target, seg, live) {
                        return rbm;
                    }
                }
            }
            let norm_s = normalize_term_for_field(field, s, mapping);
            if norm_s.contains('/') {
                if let Some(kw) = seg.keyword_column(field) {
                    // Fast IPv4 CIDR path: parse CIDR ONCE, binary-search sorted dictionary by
                    // ASCII octet prefix (e.g., `"10."` for `/8../15`), and parse only candidate
                    // dictionary entries with zero-allocation byte parser (40x faster than ip_in_cidr!).
                    let mut matched_ords = vec![false; kw.dict_count];
                    let mut any_match = false;
                    if let Some((masked_net, mask, prefix)) = parse_ipv4_cidr_fast(&norm_s) {
                        let [o0, o1, o2, _] = masked_net.to_be_bytes();
                        let ascii_pfx: Option<String> = if prefix >= 24 {
                            Some(format!("{o0}.{o1}.{o2}."))
                        } else if prefix >= 16 {
                            Some(format!("{o0}.{o1}."))
                        } else if prefix >= 8 {
                            Some(format!("{o0}."))
                        } else {
                            None
                        };
                        let exact_octet_boundary = prefix == 8 || prefix == 16 || prefix == 24;
                        let start_ord = if let Some(ref pfx) = ascii_pfx {
                            let mut lo = 0usize;
                            let mut hi = kw.dict_count;
                            while lo < hi {
                                let mid = lo + (hi - lo) / 2;
                                if kw.dict_str(mid as u32) < pfx.as_str() {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            lo
                        } else {
                            0
                        };
                        for ord in start_ord..kw.dict_count {
                            let cand = kw.dict_str(ord as u32);
                            if let Some(ref pfx) = ascii_pfx {
                                if !cand.starts_with(pfx.as_str()) {
                                    break;
                                }
                            }
                            let is_hit = if exact_octet_boundary {
                                parse_ipv4_bytes_fast(cand.as_bytes()).is_some()
                            } else {
                                parse_ipv4_bytes_fast(cand.as_bytes())
                                    .is_some_and(|ip| (ip & mask) == masked_net)
                            };
                            if is_hit {
                                matched_ords[ord] = true;
                                any_match = true;
                            }
                        }
                    } else {
                        for ord in 0..kw.dict_count {
                            if ip_in_cidr(kw.dict_str(ord as u32), &norm_s) {
                                matched_ords[ord] = true;
                                any_match = true;
                            }
                        }
                    }
                    if any_match {
                        let mut cidr_bm = RoaringBitmap::new();
                        for d in live.iter() {
                            let mut hit = false;
                            kw.for_each_ord(d, |ord| {
                                if matched_ords.get(ord as usize).copied().unwrap_or(false) {
                                    hit = true;
                                }
                            });
                            if hit {
                                cidr_bm.insert(d);
                            }
                        }
                        if !cidr_bm.is_empty() {
                            return cidr_bm;
                        }
                    }
                }
            }
            let bm = posting_to_bitmap(seg.term_postings(field, &norm_s));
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
            if let Some(target) = n.as_f64() {
                if ft.is_some_and(|t| t.is_range_type())
                    || (seg.i64_column(field).is_none() && seg.f64_column(field).is_none())
                {
                    if let Some(rbm) = eval_range_field_term(field, target, seg, live) {
                        return rbm;
                    }
                }
            }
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
                    if bcol.contains(d, *b) {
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
        let gte_v = gte.as_ref().map(|b| b.as_i64(now_ms, false));
        let gt_v = gt.as_ref().map(|b| b.as_i64(now_ms, true));
        let lte_v = lte.as_ref().map(|b| b.as_i64(now_ms, true));
        let lt_v = lt.as_ref().map(|b| b.as_i64(now_ms, false));
        if matches!(gte_v, Some(None))
            || matches!(gt_v, Some(None))
            || matches!(lte_v, Some(None))
            || matches!(lt_v, Some(None))
        {
            return out;
        }
        let lo_inc = gte_v.flatten();
        let lo_exc = gt_v.flatten();
        let hi_inc = lte_v.flatten();
        let hi_exc = lt_v.flatten();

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
        let gte_v = gte.as_ref().map(|b| b.as_f64(now_ms, false));
        let gt_v = gt.as_ref().map(|b| b.as_f64(now_ms, true));
        let lte_v = lte.as_ref().map(|b| b.as_f64(now_ms, true));
        let lt_v = lt.as_ref().map(|b| b.as_f64(now_ms, false));
        if matches!(gte_v, Some(None))
            || matches!(gt_v, Some(None))
            || matches!(lte_v, Some(None))
            || matches!(lt_v, Some(None))
        {
            return out;
        }
        let lo_inc = gte_v.flatten();
        let lo_exc = gt_v.flatten();
        let hi_inc = lte_v.flatten();
        let hi_exc = lt_v.flatten();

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
    let mut last_was_should = false;

    for token in parts {
        match token.as_str() {
            "AND" | "&&" => {
                // Promote left-hand operand of `A AND B` from `should` into `must`.
                if last_was_should {
                    if let Some(prev) = should.pop() {
                        must.push(prev);
                    }
                    last_was_should = false;
                }
                next_must = true;
                continue;
            }
            "OR" | "||" => {
                next_must = false;
                last_was_should = false;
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
                if matches!(ft, Some(FieldType::Boolean))
                    && (clean_val.eq_ignore_ascii_case("true")
                        || clean_val.eq_ignore_ascii_case("false"))
                {
                    QueryNode::Term {
                        field: field.to_string(),
                        value: Value::Bool(clean_val.eq_ignore_ascii_case("true")),
                        boost: 1.0,
                    }
                } else if matches!(
                    ft,
                    Some(
                        FieldType::Long
                            | FieldType::Integer
                            | FieldType::Short
                            | FieldType::Byte
                            | FieldType::UnsignedLong
                            | FieldType::Double
                            | FieldType::Float
                            | FieldType::HalfFloat
                            | FieldType::ScaledFloat
                    )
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
                } else if matches!(
                    ft,
                    Some(FieldType::Keyword | FieldType::Ip | FieldType::Date)
                ) {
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
                match_type: if is_phrase {
                    "phrase".into()
                } else {
                    "best_fields".into()
                },
                tie_breaker: 0.0,
                boost: 1.0,
            }
        };

        if is_neg {
            must_not.push(clause);
            last_was_should = false;
        } else if next_must {
            must.push(clause);
            last_was_should = false;
        } else {
            should.push(clause);
            last_was_should = true;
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

fn meters_to_geo_unit(meters: f64, unit: &str) -> f64 {
    match unit.trim().to_ascii_lowercase().as_str() {
        "km" | "kilometers" | "kilometer" => meters / 1000.0,
        "mi" | "miles" | "mile" => meters / 1609.344,
        "yd" | "yards" | "yard" => meters / 0.9144,
        "ft" | "feet" | "foot" => meters / 0.3048,
        "in" | "inch" | "inches" => meters / 0.0254,
        "cm" | "centimeters" | "centimeter" => meters * 100.0,
        "mm" | "millimeters" | "millimeter" => meters * 1000.0,
        "nm" | "nmi" | "nauticalmiles" | "nauticalmile" => meters / 1852.0,
        _ => meters,
    }
}

fn extract_sort_keys(
    seg: &SegmentReader,
    doc_id: DocId,
    score: f32,
    sorts: &[SortSpec],
    mapping: &IndexMapping,
) -> Vec<SortKey> {
    sorts
        .iter()
        .map(|s| {
            if let Some(gd) = &s.geo_distance {
                let field = mapping.resolve_alias(&gd.field);
                if let (Some(lats), Some(lons)) = (
                    seg.f64_column(&format!("{field}.__lat")),
                    seg.f64_column(&format!("{field}.__lon")),
                ) {
                    let mut lat_vals = Vec::with_capacity(2);
                    let mut lon_vals = Vec::with_capacity(2);
                    lats.for_each_value(doc_id, |v| lat_vals.push(v));
                    lons.for_each_value(doc_id, |v| lon_vals.push(v));
                    let mut best: Option<f64> = None;
                    for (&la, &lo) in lat_vals.iter().zip(lon_vals.iter()) {
                        if let Ok(pt) = GeoPoint::new(la, lo) {
                            let d = meters_to_geo_unit(gd.origin.distance_meters(pt), &gd.unit);
                            best = Some(match best {
                                None => d,
                                Some(prev) => match s.order {
                                    SortOrder::Asc => prev.min(d),
                                    SortOrder::Desc => prev.max(d),
                                },
                            });
                        }
                    }
                    return best.map(SortKey::F64).unwrap_or(SortKey::Missing);
                }
                return SortKey::Missing;
            }
            match s.field.as_str() {
                "_score" => SortKey::Score(score),
                "_doc" => SortKey::I64(doc_id as i64),
                "_id" => seg
                    .doc_id_str(doc_id)
                    .map(|id| SortKey::Str(id.to_string()))
                    .unwrap_or(SortKey::Missing),
                raw_field => {
                    let field = mapping.resolve_alias(raw_field);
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
            .total_cmp(&a.score)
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
            .total_cmp(&a.score.unwrap_or(0.0))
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

/// Recursively filters a JSON `_source` document according to ES dotted include/exclude patterns
/// (supporting nested paths like `user.ssn` and wildcards like `pii.*`).
pub fn filter_json_fields(val: Value, includes: &[String], excludes: &[String]) -> Value {
    if includes.is_empty() && excludes.is_empty() {
        return val;
    }
    filter_json_fields_at(val, "", includes, excludes).unwrap_or_else(|| Value::Object(Map::new()))
}

fn path_is_excluded(path: &str, excludes: &[String]) -> bool {
    excludes.iter().any(|p| {
        p == path
            || wildcard_match(p, path)
            || (!p.contains('*') && !p.contains('?') && path.starts_with(&format!("{p}.")))
    })
}

fn path_is_directly_included(path: &str, includes: &[String]) -> bool {
    includes.is_empty()
        || includes.iter().any(|p| {
            p == "*"
                || p == path
                || wildcard_match(p, path)
                || (!p.contains('*') && !p.contains('?') && path.starts_with(&format!("{p}.")))
        })
}

fn path_could_have_included_descendant(path: &str, includes: &[String]) -> bool {
    if includes.is_empty() {
        return true;
    }
    let prefix = format!("{path}.");
    includes.iter().any(|p| {
        p == "*"
            || p.starts_with(&prefix)
            || wildcard_match(p, path)
            || (p.contains('*')
                && p.split('.')
                    .next()
                    .map(|seg| wildcard_match(seg, path.split('.').next().unwrap_or(path)))
                    .unwrap_or(false))
    })
}

fn filter_json_fields_at(
    val: Value,
    cur_path: &str,
    includes: &[String],
    excludes: &[String],
) -> Option<Value> {
    if !cur_path.is_empty() && path_is_excluded(cur_path, excludes) {
        return None;
    }
    match val {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let next_path = if cur_path.is_empty() {
                    k.clone()
                } else {
                    format!("{cur_path}.{k}")
                };
                if path_is_excluded(&next_path, excludes) {
                    continue;
                }
                let direct_inc = path_is_directly_included(&next_path, includes);
                if direct_inc {
                    if !excludes.is_empty() && (v.is_object() || v.is_array()) {
                        if let Some(filtered) = filter_json_fields_at(v, &next_path, &[], excludes)
                        {
                            out.insert(k, filtered);
                        }
                    } else {
                        out.insert(k, v);
                    }
                } else if (v.is_object() || v.is_array())
                    && path_could_have_included_descendant(&next_path, includes)
                {
                    if let Some(filtered) =
                        filter_json_fields_at(v, &next_path, includes, excludes)
                    {
                        let keep = match &filtered {
                            Value::Object(m) => !m.is_empty(),
                            Value::Array(a) => !a.is_empty(),
                            _ => true,
                        };
                        if keep {
                            out.insert(k, filtered);
                        }
                    }
                }
            }
            Some(Value::Object(out))
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                if item.is_object() || item.is_array() {
                    if let Some(filtered) =
                        filter_json_fields_at(item, cur_path, includes, excludes)
                    {
                        out.push(filtered);
                    }
                } else {
                    out.push(item);
                }
            }
            Some(Value::Array(out))
        }
        other => Some(other),
    }
}

/// Fail-closed DLS evaluator against a single JSON document (used by GET / HEAD / _source / _mget / _explain).
/// Supports standard ES DLS query types; unsupported query forms fail closed (`false`).
pub fn eval_dls_query_on_json(q: &QueryNode, doc: &Value, now_ms: i64) -> bool {
    match q {
        QueryNode::MatchAll { .. } => true,
        QueryNode::MatchNone => false,
        QueryNode::Term { field, value, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            json_value_matches_term(actual, value)
        }
        QueryNode::Terms { field, values, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            values.iter().any(|v| json_value_matches_term(actual, v))
        }
        QueryNode::Exists { field, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            match rs_schema::get_dotted(doc, f) {
                None | Some(Value::Null) => false,
                Some(Value::Array(arr)) => arr.iter().any(|v| !v.is_null()),
                Some(_) => true,
            }
        }
        QueryNode::Prefix { field, value, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            json_strings(actual)
                .iter()
                .any(|s| s.starts_with(value.as_str()))
        }
        QueryNode::Wildcard { field, value, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            json_strings(actual).iter().any(|s| wildcard_match(value, s))
        }
        QueryNode::Regexp { field, value, .. } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            let Ok(re) = regex::Regex::new(&format!("^(?:{value})$")) else {
                return false;
            };
            json_strings(actual).iter().any(|s| re.is_match(s))
        }
        QueryNode::Range {
            field,
            gte,
            gt,
            lte,
            lt,
            ..
        } => {
            let f = field.strip_suffix(".keyword").unwrap_or(field);
            let Some(actual) = rs_schema::get_dotted(doc, f) else {
                return false;
            };
            let nums = json_numbers_or_dates(actual);
            if nums.is_empty() {
                return false;
            }
            let lo_gte = gte.as_ref().and_then(|b| b.as_f64(now_ms, false));
            let lo_gt = gt.as_ref().and_then(|b| b.as_f64(now_ms, true));
            let hi_lte = lte.as_ref().and_then(|b| b.as_f64(now_ms, true));
            let hi_lt = lt.as_ref().and_then(|b| b.as_f64(now_ms, false));
            if (gte.is_some() && lo_gte.is_none())
                || (gt.is_some() && lo_gt.is_none())
                || (lte.is_some() && hi_lte.is_none())
                || (lt.is_some() && hi_lt.is_none())
            {
                return false;
            }
            nums.into_iter().any(|n| {
                lo_gte.map(|v| n >= v).unwrap_or(true)
                    && lo_gt.map(|v| n > v).unwrap_or(true)
                    && hi_lte.map(|v| n <= v).unwrap_or(true)
                    && hi_lt.map(|v| n < v).unwrap_or(true)
            })
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            must_not,
            minimum_should_match,
            ..
        } => {
            if !must.iter().all(|c| eval_dls_query_on_json(c, doc, now_ms)) {
                return false;
            }
            if !filter.iter().all(|c| eval_dls_query_on_json(c, doc, now_ms)) {
                return false;
            }
            if must_not.iter().any(|c| eval_dls_query_on_json(c, doc, now_ms)) {
                return false;
            }
            let min_should = minimum_should_match.unwrap_or_else(|| {
                if must.is_empty() && filter.is_empty() && !should.is_empty() {
                    1
                } else {
                    0
                }
            });
            if min_should > 0 {
                let matched = should
                    .iter()
                    .filter(|c| eval_dls_query_on_json(c, doc, now_ms))
                    .count();
                if matched < min_should {
                    return false;
                }
            }
            true
        }
        QueryNode::ConstantScore { filter, .. } => eval_dls_query_on_json(filter, doc, now_ms),
        _ => false,
    }
}

fn json_value_matches_term(actual: &Value, expected: &Value) -> bool {
    match actual {
        Value::Array(arr) => arr
            .iter()
            .any(|item| json_value_matches_term(item, expected)),
        Value::String(s) => match expected {
            Value::String(e) => s == e,
            _ => false,
        },
        Value::Bool(b) => match expected {
            Value::Bool(e) => b == e,
            Value::String(e) => (e == "true" && *b) || (e == "false" && !*b),
            _ => false,
        },
        Value::Number(n) => match expected {
            Value::Number(en) => {
                if let (Some(a), Some(b)) = (n.as_i64(), en.as_i64()) {
                    a == b
                } else if let (Some(a), Some(b)) = (n.as_f64(), en.as_f64()) {
                    (a - b).abs() < 1e-9
                } else {
                    false
                }
            }
            Value::String(e) => e
                .parse::<f64>()
                .ok()
                .and_then(|ev| n.as_f64().map(|v| (v - ev).abs() < 1e-9))
                .unwrap_or(false),
            _ => false,
        },
        _ => actual == expected,
    }
}

fn json_strings(actual: &Value) -> Vec<&str> {
    match actual {
        Value::String(s) => vec![s.as_str()],
        Value::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
        _ => Vec::new(),
    }
}

fn json_numbers_or_dates(actual: &Value) -> Vec<f64> {
    match actual {
        Value::Number(n) => n.as_f64().into_iter().collect(),
        Value::String(s) => rs_schema::parse_date_to_millis(s)
            .map(|ms| ms as f64)
            .or_else(|| s.parse::<f64>().ok())
            .into_iter()
            .collect(),
        Value::Array(arr) => arr.iter().flat_map(json_numbers_or_dates).collect(),
        _ => Vec::new(),
    }
}

fn collect_query_highlight_terms(q: &QueryNode) -> Vec<String> {
    let mut terms = Vec::new();
    fn walk(q: &QueryNode, out: &mut Vec<String>) {
        match q {
            QueryNode::Term { value: Value::String(s), .. } => out.push(s.to_lowercase()),
            QueryNode::Fuzzy { value, .. } => out.push(value.to_lowercase()),
            QueryNode::Match { query, .. }
            | QueryNode::MatchPhrase { query, .. }
            | QueryNode::MatchPhrasePrefix { query, .. }
            | QueryNode::MatchBoolPrefix { query, .. }
            | QueryNode::MultiMatch { query, .. }
            | QueryNode::QueryString { query, .. } => {
                for tok in analyze_active("standard", query) {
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
        // Map lowercase chars back to original byte spans so case-folding length changes
        // never panic and inserted pre/post tags are never matched by subsequent terms.
        let mut lower_chars: Vec<char> = Vec::with_capacity(text.len());
        let mut orig_byte_spans: Vec<(usize, usize)> = Vec::with_capacity(text.len());
        for (bidx, ch) in text.char_indices() {
            let end_b = bidx + ch.len_utf8();
            for lc in ch.to_lowercase() {
                lower_chars.push(lc);
                orig_byte_spans.push((bidx, end_b));
            }
        }
        let mut spans: Vec<(usize, usize)> = Vec::new();
        for term in terms {
            if term.is_empty() {
                continue;
            }
            let needle: Vec<char> = term.to_lowercase().chars().collect();
            let nlen = needle.len();
            if nlen == 0 || nlen > lower_chars.len() {
                continue;
            }
            let mut i = 0;
            while i + nlen <= lower_chars.len() {
                if lower_chars[i..i + nlen] == needle[..] {
                    let s_byte = orig_byte_spans[i].0;
                    let e_byte = orig_byte_spans[i + nlen - 1].1;
                    spans.push((s_byte, e_byte));
                    i += nlen;
                } else {
                    i += 1;
                }
            }
        }
        if !spans.is_empty() {
            spans.sort_by_key(|&(s, e)| (s, e));
            let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
            for (s, e) in spans {
                if let Some(last) = merged.last_mut() {
                    if s <= last.1 {
                        last.1 = last.1.max(e);
                        continue;
                    }
                }
                merged.push((s, e));
            }
            let mut highlighted = String::with_capacity(text.len() + merged.len() * 12);
            let mut cursor = 0usize;
            for (s, e) in merged {
                if s >= cursor && e <= text.len() && text.is_char_boundary(s) && text.is_char_boundary(e) {
                    highlighted.push_str(&text[cursor..s]);
                    highlighted.push_str(&spec.pre_tag);
                    highlighted.push_str(&text[s..e]);
                    highlighted.push_str(&spec.post_tag);
                    cursor = e;
                }
            }
            highlighted.push_str(&text[cursor..]);
            let frag = if spec.fragment_size > 0 && highlighted.chars().count() > spec.fragment_size * 2 {
                highlighted.chars().take(spec.fragment_size * 2).collect()
            } else {
                highlighted
            };
            out.insert(
                field.clone(),
                vec![frag]
                    .into_iter()
                    .take(spec.number_of_fragments.max(1))
                    .collect(),
            );
        } else if spec.no_match_size > 0 {
            let fallback: String = text.chars().take(spec.no_match_size).collect();
            out.insert(field.clone(), vec![fallback]);
        }
    }
    if out.is_empty() { None } else { Some(out) }
}

fn eval_single_score_fn(
    seg: &SegmentReader,
    doc_id: DocId,
    fspec: &ScoreFunction,
    counters: &ExecCounters,
) -> f64 {
    let mut val = fspec.weight.unwrap_or(1.0) as f64;
    if let Some(fvf) = &fspec.field_value_factor {
        val *= eval_field_value_factor(seg, doc_id, fvf);
    }
    if let Some(script) = &fspec.script_score {
        if let Ok(raw) = seg.doc_source_bytes(doc_id) {
            if let Ok(mut doc_v) = serde_json::from_slice::<Value>(&raw) {
                if counters.has_fls() {
                    doc_v = filter_json_fields(
                        doc_v,
                        &counters.fls_includes,
                        &counters.fls_excludes,
                    );
                }
                if let Ok(sv) = eval_numeric_expr(&script.source, &doc_v, &script.params) {
                    val *= sv;
                }
            }
        }
    }
    if let Some(decay) = &fspec.decay {
        val *= eval_decay_score(seg, doc_id, decay);
    }
    if let Some(seed) = fspec.random_seed {
        let mut buf = [0u8; 16];
        buf[0..8].copy_from_slice(&seed.to_le_bytes());
        buf[8..12].copy_from_slice(&doc_id.to_le_bytes());
        buf[12..16].copy_from_slice(&(seg.segment_id as u32).to_le_bytes());
        let h = xxh3_64(&buf);
        let unit = (h as f64) / (u64::MAX as f64);
        val *= unit;
    }
    val
}

fn eval_decay_score(seg: &SegmentReader, doc_id: DocId, decay: &DecaySpec) -> f64 {
    let raw = seg
        .f64_column(&decay.field)
        .and_then(|c| c.get_first(doc_id))
        .or_else(|| {
            seg.i64_column(&decay.field)
                .and_then(|c| c.get_first(doc_id).map(|v| v as f64))
        });
    let Some(v) = raw else {
        return 1.0;
    };
    let dist = ((v - decay.origin).abs() - decay.offset).max(0.0);
    if dist <= 0.0 {
        return 1.0;
    }
    match decay.kind.as_str() {
        "gauss" => {
            let sigma2 = -(decay.scale * decay.scale) / (2.0 * decay.decay.ln());
            (-(dist * dist) / (2.0 * sigma2.max(1e-12))).exp()
        }
        "exp" => {
            let lambda = decay.decay.ln() / decay.scale;
            (lambda * dist).exp()
        }
        "linear" => {
            let slope = (1.0 - decay.decay) / decay.scale;
            (1.0 - slope * dist).max(0.0)
        }
        _ => 1.0,
    }
}

fn eval_phrase_prefix_docs(
    field: &str,
    query: &str,
    slop: u32,
    max_expansions: usize,
    analyzer: Option<&str>,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    live: &RoaringBitmap,
    counters: &ExecCounters,
) -> Vec<(DocId, f32)> {
    let an = resolve_search_analyzer(field, analyzer, mapping);
    let tokens = analyze_active(&an, query);
    if tokens.is_empty() {
        return Vec::new();
    }
    if tokens.len() == 1 {
        let mut out = HashMap::new();
        for (_, off) in seg.terms_with_prefix(field, &tokens[0].text).into_iter().take(max_expansions) {
            let bm = posting_to_bitmap(seg.postings_at_offset(field, off));
            for d in bm.iter() {
                if live.contains(d) {
                    out.insert(d, 1.5f32);
                }
            }
        }
        return out.into_iter().collect();
    }
    let last_prefix = &tokens[tokens.len() - 1].text;
    let prefix_terms = seg.terms_with_prefix(field, last_prefix);
    let mut matched = HashMap::new();
    for (expanded_term, _) in prefix_terms.into_iter().take(max_expansions) {
        let mut expanded_q = tokens[..tokens.len() - 1]
            .iter()
            .map(|t| t.text.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        expanded_q.push(' ');
        expanded_q.push_str(&expanded_term);
        for (d, sc) in eval_phrase_docs(
            field,
            &expanded_q,
            slop,
            analyzer,
            seg,
            mapping,
            live,
            None,
            counters,
        ) {
            matched.entry(d).or_insert(sc);
        }
    }
    matched.into_iter().collect()
}

fn eval_span_near_docs(
    field: &str,
    terms: &[String],
    slop: u32,
    in_order: bool,
    seg: &SegmentReader,
) -> Vec<DocId> {
    if terms.is_empty() {
        return Vec::new();
    }
    let mut maps: Vec<HashMap<DocId, Vec<u32>>> = Vec::with_capacity(terms.len());
    let mut cand: Option<RoaringBitmap> = None;
    for t in terms {
        let Some(mut cursor) = seg.term_postings(field, &t.to_lowercase()) else {
            return Vec::new();
        };
        let mut pmap = HashMap::new();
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
        cand = Some(match cand {
            None => bm,
            Some(prev) => prev & bm,
        });
        if cand.as_ref().unwrap().is_empty() {
            return Vec::new();
        }
        maps.push(pmap);
    }
    let mut matched = Vec::new();
    for d in cand.unwrap().iter() {
        if in_order {
            if phrase_positions_match(&maps, d, slop) {
                matched.push(d);
            }
        } else {
            // Unordered proximity check: min span across one position per term <= terms.len() - 1 + slop
            let max_span = (terms.len().saturating_sub(1) as u32) + slop;
            if let Some(first_ps) = maps[0].get(&d) {
                let ok = first_ps.iter().any(|&p0| {
                    maps[1..].iter().all(|m| {
                        m.get(&d)
                            .map(|ps| ps.iter().any(|&p| p.abs_diff(p0) <= max_span))
                            .unwrap_or(false)
                    })
                });
                if ok {
                    matched.push(d);
                }
            }
        }
    }
    matched
}

fn find_join_field_name(mapping: &IndexMapping) -> String {
    for (fname, ftype) in mapping.flattened_field_types() {
        if ftype == FieldType::Join {
            return fname;
        }
    }
    "join_field".to_string()
}

fn eval_join_parent_id(
    child_type: &str,
    parent_id: &str,
    seg: &SegmentReader,
    mapping: &IndexMapping,
    live: &RoaringBitmap,
) -> RoaringBitmap {
    let jf = find_join_field_name(mapping);
    let mut out = RoaringBitmap::new();
    if let (Some(name_col), Some(par_col)) = (
        seg.keyword_column(&format!("{jf}.__name")),
        seg.keyword_column(&format!("{jf}.__parent")),
    ) {
        for d in live.iter() {
            let type_ok = name_col
                .get_first_ord(d)
                .map(|o| name_col.dict_str(o) == child_type)
                .unwrap_or(false);
            let par_ok = par_col
                .get_first_ord(d)
                .map(|o| par_col.dict_str(o) == parent_id)
                .unwrap_or(false);
            if type_ok && par_ok {
                out.insert(d);
            }
        }
    }
    out
}

fn collect_nested_inner_hits(q: &QueryNode, out: &mut Vec<(String, QueryNode, InnerHitsSpec)>) {
    match q {
        QueryNode::Nested {
            path,
            query,
            inner_hits,
            ..
        } => {
            if let Some(ih) = inner_hits {
                out.push((path.clone(), (**query).clone(), ih.clone()));
            }
            collect_nested_inner_hits(query, out);
        }
        QueryNode::Bool {
            must,
            filter,
            should,
            ..
        } => {
            for c in must.iter().chain(filter.iter()).chain(should.iter()) {
                collect_nested_inner_hits(c, out);
            }
        }
        QueryNode::ConstantScore { filter, .. }
        | QueryNode::FunctionScore { query: filter, .. } => collect_nested_inner_hits(filter, out),
        _ => {}
    }
}

fn collect_matched_nested_elements(
    doc: &Value,
    path: &str,
    query: &QueryNode,
    now_ms: i64,
) -> Vec<(usize, Value)> {
    let Some(cur) = rs_schema::get_dotted(doc, path) else {
        return Vec::new();
    };
    match cur {
        Value::Array(arr) => arr
            .iter()
            .enumerate()
            .filter(|(_, elem)| eval_query_on_json_element(elem, path, query, now_ms))
            .map(|(i, elem)| (i, elem.clone()))
            .collect(),
        Value::Object(_) => {
            if eval_query_on_json_element(cur, path, query, now_ms) {
                vec![(0, cur.clone())]
            } else {
                Vec::new()
            }
        }
        _ => Vec::new(),
    }
}

pub fn fls_allows_field(field: &str, includes: &[String], excludes: &[String]) -> bool {
    let f = field.strip_suffix(".keyword").unwrap_or(field);
    if path_is_excluded(field, excludes) || path_is_excluded(f, excludes) {
        return false;
    }
    if !includes.is_empty()
        && !path_is_directly_included(field, includes)
        && !path_is_directly_included(f, includes)
    {
        return false;
    }
    true
}

fn execute_suggest(work: &[SegmentWork], req: &SearchRequest) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    let has_fls = !req.fls_includes.is_empty() || !req.fls_excludes.is_empty();
    let counters = ExecCounters::with_fls(&req.fls_includes, &req.fls_excludes);
    for (name, spec) in &req.suggest {
        match &spec.kind {
            SuggestKind::Completion { field, size } => {
                if has_fls && !fls_allows_field(field, &req.fls_includes, &req.fls_excludes) {
                    out.insert(
                        name.clone(),
                        json!([{
                            "text": spec.text,
                            "offset": 0,
                            "length": spec.text.len(),
                            "options": []
                        }]),
                    );
                    continue;
                }
                let prefix = spec.text.to_lowercase();
                let mut options: Vec<(f64, String, String, String, Value)> = Vec::new();
                for w in work {
                    let suggest_col = w.seg.keyword_column(&format!("{field}.__suggest"));
                    let weight_col = w.seg.f64_column(&format!("{field}.__weight"));
                    let dls_bm = req
                        .dls_filter
                        .as_ref()
                        .map(|dq| eval_filter_bitmap(dq, &w.seg, &w.mapping, req.now_ms, &counters));
                    let del = w.seg.deleted_bitmap_clone();
                    if let Some(scol) = suggest_col {
                        for d in 0..w.seg.doc_count {
                            if del.contains(d) {
                                continue;
                            }
                            if let Some(ref dls) = dls_bm {
                                if !dls.contains(d) {
                                    continue;
                                }
                            }
                            let weight = weight_col
                                .as_ref()
                                .and_then(|c| c.get_first(d))
                                .unwrap_or(1.0);
                            scol.for_each_ord(d, |ord| {
                                let cand = scol.dict_str(ord);
                                if cand.to_lowercase().starts_with(&prefix) {
                                    let id = w.seg.doc_id_str(d).unwrap_or_default().to_string();
                                    let mut src = w
                                        .seg
                                        .doc_source_bytes(d)
                                        .ok()
                                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                                        .unwrap_or(Value::Null);
                                    if has_fls {
                                        src = filter_json_fields(
                                            src,
                                            &req.fls_includes,
                                            &req.fls_excludes,
                                        );
                                    }
                                    options.push((
                                        weight,
                                        cand.to_string(),
                                        w.index_name.clone(),
                                        id,
                                        src,
                                    ));
                                }
                            });
                        }
                    }
                }
                options.sort_by(|a, b| b.0.total_cmp(&a.0));
                options.truncate(*size);
                let opt_json: Vec<Value> = options
                    .into_iter()
                    .map(|(sc, text, idx, id, src)| {
                        json!({
                            "text": text,
                            "_index": idx,
                            "_id": id,
                            "_score": sc,
                            "_source": src
                        })
                    })
                    .collect();
                out.insert(
                    name.clone(),
                    json!([{
                        "text": spec.text,
                        "offset": 0,
                        "length": spec.text.len(),
                        "options": opt_json
                    }]),
                );
            }
            SuggestKind::Term { field, size } | SuggestKind::Phrase { field, size } => {
                if has_fls && !fls_allows_field(field, &req.fls_includes, &req.fls_excludes) {
                    out.insert(
                        name.clone(),
                        json!([{
                            "text": spec.text,
                            "offset": 0,
                            "length": spec.text.len(),
                            "options": []
                        }]),
                    );
                    continue;
                }
                let target = spec.text.to_lowercase();
                let mut candidates: BTreeMap<String, (f64, u32)> = BTreeMap::new();
                for w in work {
                    let dls_bm = req
                        .dls_filter
                        .as_ref()
                        .map(|dq| eval_filter_bitmap(dq, &w.seg, &w.mapping, req.now_ms, &counters));
                    for (term, off) in w.seg.all_terms(field) {
                        if term == target {
                            continue;
                        }
                        let dist = levenshtein_bounded(&target, &term, 2);
                        if dist <= 2 {
                            let df = if let Some(ref dls) = dls_bm {
                                let mut c = 0u32;
                                let mut docs_buf = Vec::with_capacity(128);
                                if let Some(mut cursor) = w.seg.postings_at_offset(field, off) {
                                    while cursor.next_block().is_some() {
                                        docs_buf.clear();
                                        cursor.decode_docs(&mut docs_buf);
                                        for &d in &docs_buf {
                                            if dls.contains(d) {
                                                c += 1;
                                            }
                                        }
                                    }
                                }
                                if c == 0 {
                                    continue;
                                }
                                c
                            } else {
                                w.seg
                                    .postings_at_offset(field, off)
                                    .map(|c| c.doc_freq)
                                    .unwrap_or(1)
                            };
                            let score = 1.0 - (dist as f64 / target.chars().count().max(1) as f64);
                            candidates
                                .entry(term)
                                .and_modify(|(s, f)| {
                                    *f += df;
                                    if score > *s {
                                        *s = score;
                                    }
                                })
                                .or_insert((score.max(0.1), df));
                        }
                    }
                }
                let mut sorted: Vec<(String, f64, u32)> = candidates
                    .into_iter()
                    .map(|(t, (s, f))| (t, s, f))
                    .collect();
                sorted.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.2.cmp(&a.2)));
                sorted.truncate(*size);
                let opt_json: Vec<Value> = sorted
                    .into_iter()
                    .map(|(text, score, freq)| json!({ "text": text, "score": score, "freq": freq }))
                    .collect();
                out.insert(
                    name.clone(),
                    json!([{
                        "text": spec.text,
                        "offset": 0,
                        "length": spec.text.len(),
                        "options": opt_json
                    }]),
                );
            }
        }
    }
    out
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

    #[test]
    fn test_full_es8_query_and_agg_compat() {
        use rs_storage::{BulkAction, IndexSettings, ShardWriteRequest, StorageEngine, WriteOpType};
        use serde_json::json;

        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.data_dir = tmp.path().to_path_buf();
        let engine = StorageEngine::open(cfg).unwrap();

        let mapping = IndexMapping::from_es_json(json!({
            "properties": {
                "title": { "type": "text" },
                "category": { "type": "keyword" },
                "tags": { "type": "keyword" },
                "required_tags": { "type": "integer" },
                "price": { "type": "double" },
                "secret": { "type": "keyword" },
                "tenant": { "type": "keyword" },
                "ip": { "type": "ip" },
                "location": { "type": "geo_point" },
                "pagerank": { "type": "rank_feature" },
                "title_alias": { "type": "alias", "path": "title" },
                "suggest_title": { "type": "completion" },
                "rel": { "type": "join", "relations": { "question": "answer" } },
                "comments": {
                    "type": "nested",
                    "properties": {
                        "author": { "type": "keyword" },
                        "score": { "type": "integer" }
                    }
                }
            }
        }))
        .unwrap();
        engine
            .create_index("places", Some(IndexSettings::default()), Some(mapping), None)
            .unwrap();

        let docs = vec![
            (
                "p1",
                json!({
                    "title": "Rust search engine architecture",
                    "category": "tech",
                    "tags": ["rust", "search", "fast"],
                    "required_tags": 2,
                    "price": 100.0,
                    "secret": "top-secret-1",
                    "tenant": "acme",
                    "ip": "10.0.1.5",
                    "location": { "lat": 31.2304, "lon": 121.4737 },
                    "pagerank": 8.0,
                    "suggest_title": "rustsearch engine",
                    "rel": "question",
                    "comments": [
                        { "author": "alice", "score": 9 },
                        { "author": "bob", "score": 3 }
                    ]
                }),
            ),
            (
                "p2",
                json!({
                    "title": "Rust distributed cluster replication",
                    "category": "tech",
                    "tags": ["rust", "raft"],
                    "required_tags": 2,
                    "price": 200.0,
                    "secret": "top-secret-2",
                    "tenant": "acme",
                    "ip": "10.0.2.9",
                    "location": { "lat": 31.2400, "lon": 121.4800 },
                    "pagerank": 2.0,
                    "suggest_title": "rust raft cluster",
                    "rel": { "name": "answer", "parent": "p1" },
                    "comments": [{ "author": "alice", "score": 4 }]
                }),
            ),
            (
                "p3",
                json!({
                    "title": "Coffee shop near Beijing",
                    "category": "food",
                    "tags": ["coffee"],
                    "required_tags": 1,
                    "price": 50.0,
                    "secret": "top-secret-3",
                    "tenant": "other",
                    "ip": "192.168.1.42",
                    "location": { "lat": 39.9042, "lon": 116.4074 },
                    "pagerank": 1.0,
                    "suggest_title": "coffee espresso"
                }),
            ),
        ];

        let actions: Vec<BulkAction> = docs
            .into_iter()
            .map(|(id, d)| BulkAction {
                index: "places".into(),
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
        let bulk_res = engine.bulk(actions, true).unwrap();
        for item in &bulk_res {
            assert!(item.outcome.is_ok(), "bulk item failed: {item:?}");
        }
        let indices = engine.resolve_indices("places").unwrap();

        // 1. Geo distance & bounding box & polygon
        let geo_req = SearchRequest::from_es_json(&json!({
            "query": {
                "geo_distance": {
                    "distance": "5km",
                    "location": { "lat": 31.2304, "lon": 121.4737 }
                }
            }
        }))
        .unwrap();
        let geo_resp = execute_search(&indices, &geo_req).unwrap();
        assert_eq!(geo_resp.total_hits, 2);

        // 2. CIDR IP term query
        let ip_req = SearchRequest::from_es_json(&json!({
            "query": { "term": { "ip": "10.0.0.0/16" } }
        }))
        .unwrap();
        let ip_resp = execute_search(&indices, &ip_req).unwrap();
        assert_eq!(ip_resp.total_hits, 2);

        // 3. Collapse + inner_hits + post_filter + min_score + explain + runtime_mappings + fields
        let adv_req = SearchRequest::from_es_json(&json!({
            "query": { "match_all": {} },
            "post_filter": { "term": { "category": "tech" } },
            "collapse": {
                "field": "category",
                "inner_hits": { "name": "top_in_cat", "size": 2 }
            },
            "runtime_mappings": {
                "double_price": {
                    "type": "double",
                    "script": { "source": "doc['price'].value * 2" }
                }
            },
            "fields": ["double_price", "category"],
            "explain": true,
            "aggs": {
                "all_cats": { "terms": { "field": "category", "order": { "_key": "asc" } } }
            }
        }))
        .unwrap();
        let adv_resp = execute_search(&indices, &adv_req).unwrap();
        // post_filter keeps tech only, collapse yields 1 hit, but aggs see all 3 docs!
        assert_eq!(adv_resp.hits.len(), 1);
        assert!(adv_resp.hits[0].inner_hits.is_some());
        assert!(adv_resp.hits[0].explanation.is_some());
        assert!(adv_resp.hits[0].fields.as_ref().unwrap().get("double_price").is_some());
        assert_eq!(adv_resp.aggs["all_cats"]["buckets"].as_array().unwrap().len(), 2);

        // 4. Nested inner_hits
        let ni_req = SearchRequest::from_es_json(&json!({
            "query": {
                "nested": {
                    "path": "comments",
                    "inner_hits": { "name": "matched_comments", "size": 5 },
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
        let ni_resp = execute_search(&indices, &ni_req).unwrap();
        assert_eq!(ni_resp.total_hits, 1);
        let ih = ni_resp.hits[0].inner_hits.as_ref().unwrap();
        assert_eq!(ih["matched_comments"]["hits"]["total"]["value"], 1);

        // 5. match_phrase_prefix, match_bool_prefix, span_near, terms_set, script, pinned, rank_feature, join
        let pp_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "match_phrase_prefix": { "title": "rust sear" } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(pp_resp.total_hits, 1);
        assert_eq!(pp_resp.hits[0].id, "p1");

        let span_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "span_near": {
                        "clauses": [
                            { "span_term": { "title": "rust" } },
                            { "span_term": { "title": "engine" } }
                        ],
                        "slop": 1,
                        "in_order": true
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(span_resp.total_hits, 1);

        let ts_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "terms_set": {
                        "tags": {
                            "terms": ["rust", "search", "coffee"],
                            "minimum_should_match_field": "required_tags"
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        // p1 has 2 matching tags (req 2 -> match), p2 has 1 (req 2 -> no), p3 has 1 (req 1 -> match)
        assert_eq!(ts_resp.total_hits, 2);

        let join_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "has_child": {
                        "type": "answer",
                        "query": { "match": { "title": "cluster" } }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(join_resp.total_hits, 1);
        assert_eq!(join_resp.hits[0].id, "p1");

        let pin_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "pinned": {
                        "ids": ["p3"],
                        "organic": { "match": { "title": "rust" } }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(pin_resp.hits[0].id, "p3");

        let rf_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "rank_feature": { "field": "pagerank", "saturation": { "pivot": 5.0 } } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(rf_resp.hits[0].id, "p1");

        // 6. Suggest (completion + term) + Rescore
        let sug_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "match": { "title": "rust" } },
                "rescore": {
                    "window_size": 10,
                    "query": {
                        "rescore_query": { "match_phrase": { "title": "rust distributed" } },
                        "query_weight": 0.5,
                        "rescore_query_weight": 2.0
                    }
                },
                "suggest": {
                    "title-suggest": {
                        "prefix": "rust",
                        "completion": { "field": "suggest_title", "size": 5 }
                    },
                    "typo-fix": {
                        "text": "ruts",
                        "term": { "field": "title" }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(sug_resp.hits[0].id, "p2");
        let sug = &sug_resp.suggest;
        assert!(!sug["title-suggest"][0]["options"].as_array().unwrap().is_empty());

        // 7. Full new Aggregations: bucket_script, stats_bucket, ip_range, geo_distance, geohash_grid, geo_bounds, geo_centroid, global, string_stats, MAD, top_metrics
        let full_agg_resp = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "size": 0,
                "query": { "term": { "category": "tech" } },
                "aggs": {
                    "all_docs_global": { "global": {}, "aggs": { "avg_all": { "avg": { "field": "price" } } } },
                    "by_cat": {
                        "terms": { "field": "category", "include": "te.*", "missing": "none" },
                        "aggs": {
                            "sum_p": { "sum": { "field": "price" } },
                            "cnt_p": { "value_count": { "field": "price" } },
                            "ratio": {
                                "bucket_script": {
                                    "buckets_path": { "s": "sum_p", "c": "cnt_p" },
                                    "script": "params.s / params.c"
                                }
                            }
                        }
                    },
                    "cat_stats": { "stats_bucket": { "buckets_path": "by_cat>sum_p" } },
                    "ips": { "ip_range": { "field": "ip", "ranges": [{ "mask": "10.0.0.0/16" }] } },
                    "geo_rings": {
                        "geo_distance": {
                            "field": "location",
                            "origin": { "lat": 31.2304, "lon": 121.4737 },
                            "ranges": [{ "to": 5000 }]
                        }
                    },
                    "geo_grid": { "geohash_grid": { "field": "location", "precision": 4 } },
                    "bounds": { "geo_bounds": { "field": "location" } },
                    "centroid": { "geo_centroid": { "field": "location" } },
                    "str_stats": { "string_stats": { "field": "category" } },
                    "mad_price": { "median_absolute_deviation": { "field": "price" } },
                    "top_m": { "top_metrics": { "metrics": { "field": "price" }, "sort": { "price": "desc" } } }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(full_agg_resp.aggs["all_docs_global"]["doc_count"], 3);
        assert!((full_agg_resp.aggs["by_cat"]["buckets"][0]["ratio"]["value"].as_f64().unwrap() - 150.0).abs() < 1e-6);
        assert!((full_agg_resp.aggs["cat_stats"]["sum"].as_f64().unwrap() - 300.0).abs() < 1e-6);
        assert_eq!(full_agg_resp.aggs["ips"]["buckets"][0]["doc_count"], 2);
        assert_eq!(full_agg_resp.aggs["geo_rings"]["buckets"][0]["doc_count"], 2);
        assert!(!full_agg_resp.aggs["geo_grid"]["buckets"].as_array().unwrap().is_empty());
        assert!(full_agg_resp.aggs["bounds"]["bounds"]["top_left"].is_object());
        assert!(full_agg_resp.aggs["centroid"]["location"]["lat"].is_f64());
        assert_eq!(full_agg_resp.aggs["str_stats"]["count"], 2);
        assert!(full_agg_resp.aggs["mad_price"]["value"].is_f64());
        assert_eq!(full_agg_resp.aggs["top_m"]["top"][0]["metrics"]["price"], 200.0);

        // 8. DLS + FLS enforcement
        let mut sec_req = SearchRequest::from_es_json(&json!({ "query": { "match_all": {} } })).unwrap();
        sec_req.dls_filter = Some(crate::dsl::parse_query(&json!({ "term": { "tenant": "acme" } })).unwrap());
        sec_req.fls_excludes = vec!["secret".into()];
        let sec_resp = execute_search(&indices, &sec_req).unwrap();
        assert_eq!(sec_resp.total_hits, 2);
        for h in &sec_resp.hits {
            let src = h.source.as_ref().unwrap();
            assert!(src.get("secret").is_none());
            assert_eq!(src["tenant"], "acme");
        }

        // 9. Percolator index test
        let perc_mapping = IndexMapping::from_es_json(json!({
            "properties": {
                "query": { "type": "percolator" },
                "message": { "type": "text" }
            }
        }))
        .unwrap();
        engine
            .create_index("alerts", Some(IndexSettings::default()), Some(perc_mapping), None)
            .unwrap();
        engine
            .bulk(
                vec![BulkAction {
                    index: "alerts".into(),
                    id: "rule1".into(),
                    routing: None,
                    request: ShardWriteRequest::Put {
                        id: "rule1".into(),
                        source: serde_json::to_vec(&json!({
                            "query": { "match": { "message": "error" } }
                        }))
                        .unwrap(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                }],
                true,
            )
            .unwrap();
        let alert_idx = engine.resolve_indices("alerts").unwrap();
        let perc_resp = execute_search(
            &alert_idx,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "percolate": {
                        "field": "query",
                        "document": { "message": "critical error happened" }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(perc_resp.total_hits, 1);
        assert_eq!(perc_resp.hits[0].id, "rule1");
    }

    #[test]
    fn test_filter_cache_isolation_subset_poisoning_now_math_and_pit_limits() {
        let dir = tempdir().unwrap();
        let engine = StorageEngine::open(NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();

        // 1. Cross-index segment_id=1 collision test (single-shard indices so both segs have segment_id=1)
        let mut map = IndexMapping::default();
        map.properties.insert(
            "status".into(),
            rs_schema::FieldMapping::simple(rs_schema::FieldType::Keyword),
        );
        map.properties.insert(
            "tag".into(),
            rs_schema::FieldMapping::simple(rs_schema::FieldType::Keyword),
        );
        map.properties.insert(
            "price".into(),
            rs_schema::FieldMapping::simple(rs_schema::FieldType::Long),
        );
        map.properties.insert(
            "ts".into(),
            rs_schema::FieldMapping::simple(rs_schema::FieldType::Date),
        );
        let one_shard = rs_storage::IndexSettings {
            number_of_shards: 1,
            ..Default::default()
        };
        engine
            .create_index("cache_idx_a", Some(one_shard.clone()), Some(map.clone()), None)
            .unwrap();
        engine
            .create_index("cache_idx_b", Some(one_shard), Some(map), None)
            .unwrap();

        // idx_a has 3 docs: doc0 (status=ok, tag=x, price=50), doc1 (status=ok, tag=y, price=50), doc2 (ts far future)
        engine
            .index_doc(
                "cache_idx_a",
                "a1".into(),
                br#"{"status":"ok","tag":"x","price":50,"ts":1700000000000}"#.to_vec(),
                None,
                WriteOpType::Index,
                None,
                None,
                false,
            )
            .unwrap();
        engine
            .index_doc(
                "cache_idx_a",
                "a2".into(),
                br#"{"status":"ok","tag":"y","price":50,"ts":1700000010000}"#.to_vec(),
                None,
                WriteOpType::Index,
                None,
                None,
                false,
            )
            .unwrap();
        engine
            .index_doc(
                "cache_idx_a",
                "a3".into(),
                br#"{"status":"other","tag":"z","price":5,"ts":1700000100000}"#.to_vec(),
                None,
                WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();

        // idx_b has 2 docs: doc0 (status=err), doc1 (status=ok) -> BloomFilter won't prune status=ok,
        // and segment_id is ALSO 1!
        engine
            .index_doc(
                "cache_idx_b",
                "b1".into(),
                br#"{"status":"err","tag":"z","price":10,"ts":1700000000000}"#.to_vec(),
                None,
                WriteOpType::Index,
                None,
                None,
                false,
            )
            .unwrap();
        engine
            .index_doc(
                "cache_idx_b",
                "b2".into(),
                br#"{"status":"ok","tag":"z","price":10,"ts":1700000000000}"#.to_vec(),
                None,
                WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();

        let idx_a = engine.resolve_indices("cache_idx_a").unwrap();
        let idx_b = engine.resolve_indices("cache_idx_b").unwrap();

        // Warm filter cache on idx_a with status=ok (matches doc_ids {0, 1})
        let r_a = execute_search(
            &idx_a,
            &SearchRequest::from_es_json(&json!({
                "query": { "constant_score": { "filter": { "term": { "status": "ok" } } } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_a.total_hits, 2);

        // Query idx_b with SAME filter status=ok -> MUST match ONLY b2 (1 hit), NOT {0, 1} from idx_a!
        let r_b = execute_search(
            &idx_b,
            &SearchRequest::from_es_json(&json!({
                "query": { "constant_score": { "filter": { "term": { "status": "ok" } } } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            r_b.total_hits, 1,
            "SegmentFilterCache leaked idx_a segment_id=1 bitmap into idx_b!"
        );
        assert_eq!(r_b.hits[0].id, "b2");

        // 2. Bool filter subset poisoning test on idx_a:
        // First filter narrows live to {a1}, second range(price>=40) evaluates on narrowed subset
        let _r_narrow = execute_search(
            &idx_a,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "bool": {
                        "filter": [
                            { "term": { "tag": "x" } },
                            { "range": { "price": { "gte": 40 } } }
                        ]
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let r_price = execute_search(
            &idx_a,
            &SearchRequest::from_es_json(&json!({
                "query": { "constant_score": { "filter": { "range": { "price": { "gte": 40 } } } } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            r_price.total_hits, 2,
            "bool.filter subset poisoned standalone range filter cache!"
        );

        // 3. Relative `now` date math range must NOT stick stale in filter cache (a3 prevents zonemap prune)
        let mut req_t1 = SearchRequest::from_es_json(&json!({
            "query": { "constant_score": { "filter": { "range": { "ts": { "gte": "now-5s" } } } } }
        }))
        .unwrap();
        req_t1.now_ms = 1_700_000_002_000; // matches a1, a2, a3 (3 hits)
        let res_t1 = execute_search(&idx_a, &req_t1).unwrap();
        assert_eq!(res_t1.total_hits, 3);

        let mut req_t2 = SearchRequest::from_es_json(&json!({
            "query": { "constant_score": { "filter": { "range": { "ts": { "gte": "now-5s" } } } } }
        }))
        .unwrap();
        req_t2.now_ms = 1_700_000_020_000; // matches ONLY a3 (1 hit)
        let res_t2 = execute_search(&idx_a, &req_t2).unwrap();
        assert_eq!(
            res_t2.total_hits, 1,
            "relative `now` range query returned stale cached bitmap!"
        );

        // 4. Huge keep_alive_ms must NOT panic Instant + Duration, and PIT count must be bounded
        let sm = crate::cache::SearchSessionManager::new();
        let pit_id = sm.create_pit(&idx_a, u64::MAX);
        assert!(sm.get_pit(&pit_id).is_ok());
        for _ in 0..600 {
            let _ = sm.create_pit(&idx_a, 60_000);
        }
        assert!(sm.active_pit_count() <= 512, "PIT count unbounded");
        let scroll_id = sm.create_scroll(1, 1, 10, vec![json!({"_id":"1"})], 0, u64::MAX);
        assert!(sm.next_scroll(&scroll_id, u64::MAX).is_ok());
    }

    #[test]
    fn test_dsl_rejects_zero_interval_and_huge_result_window() {
        // 1. composite date_histogram with fixed_interval: "0s" must be rejected (would div-by-zero panic)
        let res = SearchRequest::from_es_json(&json!({
            "aggs": {
                "c": {
                    "composite": {
                        "sources": [
                            { "d": { "date_histogram": { "field": "ts", "fixed_interval": "0s" } } }
                        ]
                    }
                }
            }
        }));
        assert!(res.is_err(), "composite date_histogram accepted 0s interval");

        // 2. date_histogram with fixed_interval: "0s" must be rejected
        let res2 = SearchRequest::from_es_json(&json!({
            "aggs": { "dh": { "date_histogram": { "field": "ts", "fixed_interval": "0s" } } }
        }));
        assert!(res2.is_err(), "date_histogram accepted 0s interval");

        // 3. Unbounded size / from must be rejected instead of OOMing BinaryHeap::with_capacity
        let res3 = SearchRequest::from_es_json(&json!({ "size": 10_000_000_000u64 }));
        assert!(res3.is_err(), "unbounded search size was accepted");
    }

    #[test]
    fn test_query_and_agg_core_correctness_regressions() {
        let dir = tempdir().unwrap();
        let engine = StorageEngine::open(NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();

        let mapping = IndexMapping::from_es_json(json!({
            "properties": {
                "title": { "type": "text" },
                "brand": { "type": "keyword", "normalizer": "lowercase" },
                "brand_alias": { "type": "alias", "path": "brand" },
                "group": { "type": "keyword" },
                "tags": { "type": "keyword" },
                "price": { "type": "long" },
                "ts": { "type": "date" },
                "comments": {
                    "type": "nested",
                    "properties": {
                        "author": { "type": "keyword" },
                        "status": { "type": "keyword" }
                    }
                }
            }
        }))
        .unwrap();
        let one_shard = rs_storage::IndexSettings {
            number_of_shards: 1,
            ..Default::default()
        };
        engine
            .create_index("qtest", Some(one_shard), Some(mapping), None)
            .unwrap();

        let docs = vec![
            ("1", json!({"title": "rust search em engine", "brand": "Apple", "group": "g1", "tags": ["rust", "rust"], "price": 300, "ts": "2026-01-15T10:00:00Z", "comments": [{"author": "a", "status": "spam"}, {"author": "b", "status": "ok"}]})),
            ("2", json!({"title": "search only engine", "brand": "Samsung", "group": "g1", "tags": ["go"], "price": 100, "ts": "2026-01-15T12:00:00Z", "comments": [{"author": "a", "status": "spam"}]})),
            ("3", json!({"title": "rust search fast", "brand": "Apple", "group": "g2", "tags": ["java"], "price": 200, "ts": "2026-01-16T00:00:00Z", "comments": []})),
        ];
        for (i, (id, d)) in docs.iter().enumerate() {
            engine
                .index_doc(
                    "qtest",
                    (*id).into(),
                    serde_json::to_vec(d).unwrap(),
                    None,
                    WriteOpType::Index,
                    None,
                    None,
                    i + 1 == docs.len(),
                )
                .unwrap();
        }
        let indices = engine.resolve_indices("qtest").unwrap();

        // 1. sort + min_score must still honor sort order (price asc: 100, 200, 300)
        let r_sort = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "match_all": {} },
                "min_score": 0.5,
                "sort": [{ "price": "asc" }]
            }))
            .unwrap(),
        )
        .unwrap();
        let ids: Vec<&str> = r_sort.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids, vec!["2", "3", "1"], "sort ignored when scores_opt was Some");

        // 2. QueryString `rust AND search` must require BOTH terms (exclude doc 2 which only has 'search')
        let r_qs = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "query_string": { "query": "rust AND search", "default_field": "title" } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_qs.total_hits, 2, "QueryString A AND B matched doc without A");

        // 3. Bool with empty should + minimum_should_match: 1 must match 0 docs
        let r_msm = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "bool": { "should": [], "minimum_should_match": 1 } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_msm.total_hits, 0, "empty should with minimum_should_match=1 matched all docs");

        // 4. Nested query with must_not must still find doc 1 (has both status=spam and status=ok elements)
        let r_nested = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": {
                    "nested": {
                        "path": "comments",
                        "query": {
                            "bool": {
                                "must": [{ "term": { "comments.author": "b" } }],
                                "must_not": [{ "term": { "comments.status": "spam" } }]
                            }
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_nested.total_hits, 1, "nested must_not falsely pruned parent doc");
        assert_eq!(r_nested.hits[0].id, "1");

        // 5. Normalizer 'lowercase' query with uppercase 'APPLE' + field alias 'brand_alias'
        let r_norm = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "term": { "brand_alias": "APPLE" } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_norm.total_hits, 2, "normalizer/alias failed for term query");

        // 6. Range with invalid bound must return 0 hits (not unbounded match-all)
        let r_bad_range = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "range": { "price": { "gte": "not-a-number" } } }
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_bad_range.total_hits, 0, "invalid range bound degraded to match-all");

        // 7. Terms agg must deduplicate per-doc multi-value duplicates (doc 1 has tags: ["rust", "rust"] -> doc_count 1)
        // AND resolve alias `brand_alias`
        let r_agg = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "size": 0,
                "aggs": {
                    "tags_agg": { "terms": { "field": "tags" } },
                    "brand_agg": { "terms": { "field": "brand_alias" } }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let tag_buckets = r_agg.aggs["tags_agg"]["buckets"].as_array().unwrap();
        let rust_bucket = tag_buckets.iter().find(|b| b["key"] == "rust").unwrap();
        assert_eq!(rust_bucket["doc_count"], 1, "duplicate multi-value inflated terms doc_count");
        let brand_buckets = r_agg.aggs["brand_agg"]["buckets"].as_array().unwrap();
        assert!(!brand_buckets.is_empty(), "terms agg failed to resolve field alias");

        // 8. Collapse must still deduplicate by group even when _source is false
        let r_col = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "_source": false,
                "collapse": { "field": "group" },
                "sort": [{ "price": "asc" }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(r_col.hits.len(), 2, "collapse broke when _source=false");

        // 9. Highlight with term "em" must NOT corrupt inserted <em> tags
        let r_hl = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "query": { "match": { "title": "rust em" } },
                "highlight": { "fields": { "title": {} } }
            }))
            .unwrap(),
        )
        .unwrap();
        let hl_hit = r_hl.hits.iter().find(|h| h.id == "1").unwrap();
        let frag = &hl_hit.highlight.as_ref().unwrap()["title"][0];
        assert!(
            !frag.contains("<<em>em</em>>") && !frag.contains("</<em>em</em>>"),
            "highlight corrupted its own <em> tags: {frag}"
        );

        // 10. date_range to="2026-01-16" must NOT double-count 2026-01-16T00:00:00Z across adjacent buckets
        let r_dr = execute_search(
            &indices,
            &SearchRequest::from_es_json(&json!({
                "size": 0,
                "aggs": {
                    "dr": {
                        "date_range": {
                            "field": "ts",
                            "ranges": [
                                { "key": "before", "to": "2026-01-16" },
                                { "key": "on_or_after", "from": "2026-01-16" }
                            ]
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let dr_b = r_dr.aggs["dr"]["buckets"].as_array().unwrap();
        assert_eq!(dr_b[0]["doc_count"], 2, "date_range `to` double-counted boundary doc");
        assert_eq!(dr_b[1]["doc_count"], 1);
    }
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod executor_tests;
