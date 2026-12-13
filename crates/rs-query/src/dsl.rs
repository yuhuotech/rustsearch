use chrono::Utc;
use rs_common::{Result, RsError};
use rs_schema::{
    GeoPoint, ScriptSpec, parse_date_math, parse_date_to_millis, parse_distance_meters,
    parse_duration_ms,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchOperator {
    Or,
    And,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RangeBound {
    Number(f64),
    Int(i64),
    RawString(String),
}

impl RangeBound {
    pub fn as_i64(&self, now_ms: i64, round_up: bool) -> Option<i64> {
        match self {
            RangeBound::Int(i) => Some(*i),
            RangeBound::Number(f) => Some(*f as i64),
            RangeBound::RawString(s) => {
                if let Ok(i) = s.trim().parse::<i64>() {
                    Some(i)
                } else {
                    parse_date_math(s, now_ms, round_up).or_else(|| parse_date_to_millis(s))
                }
            }
        }
    }

    pub fn as_f64(&self, now_ms: i64, round_up: bool) -> Option<f64> {
        match self {
            RangeBound::Number(f) => Some(*f),
            RangeBound::Int(i) => Some(*i as f64),
            RangeBound::RawString(s) => s
                .trim()
                .parse::<f64>()
                .ok()
                .or_else(|| parse_date_math(s, now_ms, round_up).map(|m| m as f64)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldValueFactor {
    pub field: String,
    pub factor: f64,
    pub modifier: String, // "none" | "log" | "log1p" | "sqrt" | "square" | "reciprocal"
    pub missing: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecaySpec {
    pub kind: String, // "gauss" | "exp" | "linear"
    pub field: String,
    pub origin: f64,
    pub scale: f64,
    pub offset: f64,
    pub decay: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoreFunction {
    pub filter: Option<QueryNode>,
    pub weight: Option<f32>,
    pub field_value_factor: Option<FieldValueFactor>,
    pub script_score: Option<ScriptSpec>,
    pub decay: Option<DecaySpec>,
    pub random_seed: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InnerHitsSpec {
    pub name: Option<String>,
    pub size: usize,
    pub sort: Vec<SortSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollapseSpec {
    pub field: String,
    #[serde(default)]
    pub inner_hits: Vec<InnerHitsSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RescoreSpec {
    pub window_size: usize,
    pub rescore_query: QueryNode,
    pub query_weight: f32,
    pub rescore_query_weight: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeFieldDef {
    pub field_type: String,
    pub script: ScriptSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SuggestKind {
    Term { field: String, size: usize },
    Phrase { field: String, size: usize },
    Completion { field: String, size: usize },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuggestSpec {
    pub text: String,
    pub kind: SuggestKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpRangeDef {
    pub key: Option<String>,
    pub mask: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnnRequest {
    pub field: String,
    pub query_vector: Vec<f32>,
    pub k: usize,
    pub num_candidates: usize,
    pub filter: Option<Box<QueryNode>>,
    pub boost: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RrfSpec {
    pub window_size: usize,
    pub rank_constant: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QueryNode {
    MatchAll {
        boost: f32,
    },
    MatchNone,
    Term {
        field: String,
        value: Value,
        boost: f32,
    },
    Terms {
        field: String,
        values: Vec<Value>,
        boost: f32,
    },
    Ids {
        values: Vec<String>,
        boost: f32,
    },
    Exists {
        field: String,
    },
    Range {
        field: String,
        gte: Option<RangeBound>,
        gt: Option<RangeBound>,
        lte: Option<RangeBound>,
        lt: Option<RangeBound>,
        boost: f32,
    },
    Prefix {
        field: String,
        value: String,
        boost: f32,
    },
    Wildcard {
        field: String,
        value: String,
        boost: f32,
    },
    Regexp {
        field: String,
        value: String,
        boost: f32,
    },
    Fuzzy {
        field: String,
        value: String,
        fuzziness: usize,
        boost: f32,
    },
    Match {
        field: String,
        query: String,
        operator: MatchOperator,
        analyzer: Option<String>,
        boost: f32,
    },
    MatchPhrase {
        field: String,
        query: String,
        slop: u32,
        analyzer: Option<String>,
        boost: f32,
    },
    MatchPhrasePrefix {
        field: String,
        query: String,
        slop: u32,
        max_expansions: usize,
        analyzer: Option<String>,
        boost: f32,
    },
    MatchBoolPrefix {
        field: String,
        query: String,
        operator: MatchOperator,
        analyzer: Option<String>,
        boost: f32,
    },
    MultiMatch {
        query: String,
        fields: Vec<(String, f32)>,
        operator: MatchOperator,
        is_phrase: bool,
        #[serde(default)]
        match_type: String,
        #[serde(default)]
        tie_breaker: f32,
        boost: f32,
    },
    QueryString {
        query: String,
        default_field: Option<String>,
        fields: Vec<(String, f32)>,
        default_operator: MatchOperator,
        boost: f32,
    },
    Bool {
        must: Vec<QueryNode>,
        filter: Vec<QueryNode>,
        should: Vec<QueryNode>,
        must_not: Vec<QueryNode>,
        minimum_should_match: Option<usize>,
        boost: f32,
    },
    ConstantScore {
        filter: Box<QueryNode>,
        boost: f32,
    },
    DisMax {
        queries: Vec<QueryNode>,
        tie_breaker: f32,
        boost: f32,
    },
    Boosting {
        positive: Box<QueryNode>,
        negative: Box<QueryNode>,
        negative_boost: f32,
    },
    FunctionScore {
        query: Box<QueryNode>,
        field_value_factor: Option<FieldValueFactor>,
        script_score: Option<ScriptSpec>,
        weight: Option<f32>,
        #[serde(default)]
        functions: Vec<ScoreFunction>,
        #[serde(default)]
        score_mode: String,
        boost_mode: String, // "multiply" | "replace" | "sum" | "avg" | "max" | "min"
    },
    Nested {
        path: String,
        query: Box<QueryNode>,
        #[serde(default)]
        inner_hits: Option<InnerHitsSpec>,
        boost: f32,
    },
    Script {
        script: ScriptSpec,
    },
    TermsSet {
        field: String,
        terms: Vec<Value>,
        minimum_should_match_field: Option<String>,
        minimum_should_match_script: Option<ScriptSpec>,
        boost: f32,
    },
    GeoDistance {
        field: String,
        origin: GeoPoint,
        distance_m: f64,
        boost: f32,
    },
    GeoBoundingBox {
        field: String,
        top_left: GeoPoint,
        bottom_right: GeoPoint,
        boost: f32,
    },
    GeoPolygon {
        field: String,
        points: Vec<GeoPoint>,
        boost: f32,
    },
    GeoShape {
        field: String,
        top_left: Option<GeoPoint>,
        bottom_right: Option<GeoPoint>,
        polygon: Vec<GeoPoint>,
        relation: String,
        boost: f32,
    },
    SpanNear {
        field: String,
        terms: Vec<String>,
        slop: u32,
        in_order: bool,
        boost: f32,
    },
    MoreLikeThis {
        fields: Vec<String>,
        like_texts: Vec<String>,
        min_term_freq: usize,
        boost: f32,
    },
    HasChild {
        child_type: String,
        query: Box<QueryNode>,
        boost: f32,
    },
    HasParent {
        parent_type: String,
        query: Box<QueryNode>,
        boost: f32,
    },
    ParentId {
        child_type: String,
        id: String,
        boost: f32,
    },
    Pinned {
        organic: Box<QueryNode>,
        ids: Vec<String>,
        boost: f32,
    },
    Percolate {
        field: String,
        document: Value,
        boost: f32,
    },
    RankFeature {
        field: String,
        saturation_pivot: Option<f64>,
        log_scaling: Option<f64>,
        boost: f32,
    },
    Knn(KnnRequest),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SortOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeoDistanceSortSpec {
    pub field: String,
    pub origin: GeoPoint,
    #[serde(default = "default_geo_unit")]
    pub unit: String,
}

fn default_geo_unit() -> String {
    "km".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SortSpec {
    pub field: String,
    pub order: SortOrder,
    #[serde(default)]
    pub geo_distance: Option<GeoDistanceSortSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SourceFilter {
    All,
    None,
    Patterns {
        includes: Vec<String>,
        excludes: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HighlightSpec {
    pub fields: Vec<String>,
    pub pre_tag: String,
    pub post_tag: String,
    pub fragment_size: usize,
    #[serde(default = "default_num_frags")]
    pub number_of_fragments: usize,
    #[serde(default)]
    pub no_match_size: usize,
    #[serde(default)]
    pub highlight_query: Option<Box<QueryNode>>,
}

fn default_num_frags() -> usize {
    5
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggRangeDef {
    pub key: Option<String>,
    pub from: Option<f64>,
    pub to: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompositeSource {
    pub name: String,
    pub field: String,
    pub date_interval_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PipelineAggSpec {
    BucketSort {
        sort: Vec<SortSpec>,
        from: usize,
        size: Option<usize>,
    },
    BucketSelector {
        buckets_path: BTreeMap<String, String>,
        script: ScriptSpec,
    },
    BucketScript {
        buckets_path: BTreeMap<String, String>,
        script: ScriptSpec,
    },
    SumBucket {
        buckets_path: String,
    },
    AvgBucket {
        buckets_path: String,
    },
    MinBucket {
        buckets_path: String,
    },
    MaxBucket {
        buckets_path: String,
    },
    StatsBucket {
        buckets_path: String,
    },
    ExtendedStatsBucket {
        buckets_path: String,
    },
    PercentilesBucket {
        buckets_path: String,
        percents: Vec<f64>,
    },
    CumulativeSum {
        buckets_path: String,
    },
    Derivative {
        buckets_path: String,
    },
    SerialDiff {
        buckets_path: String,
        lag: usize,
    },
    MovingFn {
        buckets_path: String,
        window: usize,
        script: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggSpec {
    Terms {
        field: String,
        size: usize,
        #[serde(default)]
        order: Option<(String, SortOrder)>,
        #[serde(default)]
        include: Option<String>,
        #[serde(default)]
        exclude: Option<String>,
        #[serde(default)]
        missing: Option<String>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    MultiTerms {
        fields: Vec<String>,
        size: usize,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    DateHistogram {
        field: String,
        interval_ms: i64,
        #[serde(default)]
        calendar_interval: Option<String>,
        min_doc_count: u64,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    AutoDateHistogram {
        field: String,
        target_buckets: usize,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Histogram {
        field: String,
        interval: f64,
        min_doc_count: u64,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Range {
        field: String,
        ranges: Vec<AggRangeDef>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    DateRange {
        field: String,
        ranges: Vec<AggRangeDef>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    IpRange {
        field: String,
        ranges: Vec<IpRangeDef>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    GeoDistance {
        field: String,
        origin: GeoPoint,
        unit: String,
        ranges: Vec<AggRangeDef>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    GeohashGrid {
        field: String,
        precision: usize,
        size: usize,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Global {
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Nested {
        path: String,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    ReverseNested {
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    SignificantTerms {
        field: String,
        size: usize,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Sampler {
        shard_size: usize,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Filter {
        filter: Box<QueryNode>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Filters {
        filters: BTreeMap<String, QueryNode>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Missing {
        field: String,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Composite {
        sources: Vec<CompositeSource>,
        size: usize,
        after: Option<BTreeMap<String, Value>>,
        sub_aggs: BTreeMap<String, AggSpec>,
    },
    Avg {
        field: String,
    },
    Sum {
        field: String,
    },
    Min {
        field: String,
    },
    Max {
        field: String,
    },
    ValueCount {
        field: String,
    },
    Stats {
        field: String,
    },
    ExtendedStats {
        field: String,
    },
    Cardinality {
        field: String,
    },
    Percentiles {
        field: String,
        percents: Vec<f64>,
    },
    PercentileRanks {
        field: String,
        values: Vec<f64>,
    },
    WeightedAvg {
        value_field: String,
        weight_field: String,
    },
    MedianAbsoluteDeviation {
        field: String,
    },
    StringStats {
        field: String,
    },
    GeoBounds {
        field: String,
    },
    GeoCentroid {
        field: String,
    },
    TopHits {
        size: usize,
        sort: Vec<SortSpec>,
    },
    TopMetrics {
        size: usize,
        sort: Vec<SortSpec>,
        metrics: Vec<String>,
    },
    ScriptedMetric {
        init_script: Option<ScriptSpec>,
        map_script: ScriptSpec,
        combine_script: Option<ScriptSpec>,
        reduce_script: Option<ScriptSpec>,
    },
    Pipeline(PipelineAggSpec),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchRequest {
    pub query: QueryNode,
    pub has_explicit_query: bool,
    pub knn: Option<KnnRequest>,
    #[serde(default)]
    pub knns: Vec<KnnRequest>,
    pub rank_rrf: Option<RrfSpec>,
    #[serde(default)]
    pub post_filter: Option<QueryNode>,
    #[serde(default)]
    pub collapse: Option<CollapseSpec>,
    #[serde(default)]
    pub rescore: Vec<RescoreSpec>,
    #[serde(default)]
    pub suggest: BTreeMap<String, SuggestSpec>,
    #[serde(default)]
    pub runtime_mappings: BTreeMap<String, RuntimeFieldDef>,
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default)]
    pub stored_fields: Vec<String>,
    #[serde(default)]
    pub min_score: Option<f32>,
    #[serde(default)]
    pub explain: bool,
    #[serde(default)]
    pub routing: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub terminate_after: Option<u64>,
    #[serde(default)]
    pub dfs_query_then_fetch: bool,
    #[serde(default)]
    pub dls_filter: Option<QueryNode>,
    #[serde(default)]
    pub fls_includes: Vec<String>,
    #[serde(default)]
    pub fls_excludes: Vec<String>,
    pub from: usize,
    pub size: usize,
    pub sort: Vec<SortSpec>,
    pub search_after: Option<Vec<Value>>,
    pub pit_id: Option<String>,
    pub source_filter: SourceFilter,
    pub highlight: Option<HighlightSpec>,
    pub script_fields: BTreeMap<String, ScriptSpec>,
    pub aggs: BTreeMap<String, AggSpec>,
    pub track_total_hits: bool,
    /// ES 8.x default `track_total_hits` threshold (`Some(10_000)` by default; `None` when
    /// explicitly set to `true` for unbounded exact counting; `Some(0)` when `false` or `0`).
    #[serde(default = "default_track_total_hits_limit")]
    pub track_total_hits_limit: Option<u64>,
    /// Internal HTTP fast-path flag: when true and no `_source` transformation/FLS/highlight/collapse
    /// is active, skips JSON parsing and carries raw UTF-8 `_source` JSON bytes straight to output.
    #[serde(default)]
    pub raw_source_passthrough: bool,
    pub profile: bool,
    pub now_ms: i64,
}

fn default_track_total_hits_limit() -> Option<u64> {
    Some(10_000)
}

impl Default for SearchRequest {
    fn default() -> Self {
        Self {
            query: QueryNode::MatchAll { boost: 1.0 },
            has_explicit_query: false,
            knn: None,
            knns: Vec::new(),
            rank_rrf: None,
            post_filter: None,
            collapse: None,
            rescore: Vec::new(),
            suggest: BTreeMap::new(),
            runtime_mappings: BTreeMap::new(),
            fields: Vec::new(),
            stored_fields: Vec::new(),
            min_score: None,
            explain: false,
            routing: None,
            timeout_ms: None,
            terminate_after: None,
            dfs_query_then_fetch: false,
            dls_filter: None,
            fls_includes: Vec::new(),
            fls_excludes: Vec::new(),
            from: 0,
            size: 10,
            sort: Vec::new(),
            search_after: None,
            pit_id: None,
            source_filter: SourceFilter::All,
            highlight: None,
            script_fields: BTreeMap::new(),
            aggs: BTreeMap::new(),
            track_total_hits: true,
            track_total_hits_limit: Some(10_000),
            raw_source_passthrough: false,
            profile: false,
            now_ms: Utc::now().timestamp_millis(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchProfile {
    pub total_segments: usize,
    pub pruned_segments: usize,
    pub zonemap_skipped_blocks: usize,
    pub bmw_skipped_blocks: usize,
    pub filter_cache_hits: usize,
    pub scanned_docs: u64,
    pub query_time_us: u64,
    pub agg_time_us: u64,
    pub fetch_time_us: u64,
}

impl SearchRequest {
    pub fn from_es_json(val: &Value) -> Result<Self> {
        let mut req = Self::default();
        if val.is_null() {
            return Ok(req);
        }
        let obj = val
            .as_object()
            .ok_or_else(|| RsError::ParsingException("search request body must be a JSON object".into()))?;

        if let Some(q) = obj.get("query") {
            req.query = parse_query(q)?;
            req.has_explicit_query = true;
        }
        if let Some(knn_v) = obj.get("knn") {
            if let Some(arr) = knn_v.as_array() {
                for kv in arr {
                    req.knns.push(parse_knn(kv)?);
                }
                req.knn = req.knns.first().cloned();
            } else {
                let k = parse_knn(knn_v)?;
                req.knn = Some(k.clone());
                req.knns.push(k);
            }
        }
        if let Some(pf) = obj.get("post_filter") {
            req.post_filter = Some(parse_query(pf)?);
        }
        if let Some(col_v) = obj.get("collapse").and_then(|v| v.as_object()) {
            let field = req_str(col_v, "field", "collapse")?;
            let mut inner_hits = Vec::new();
            if let Some(ih_v) = col_v.get("inner_hits") {
                match ih_v {
                    Value::Array(arr) => {
                        for item in arr {
                            inner_hits.push(parse_inner_hits(item)?);
                        }
                    }
                    Value::Object(_) => inner_hits.push(parse_inner_hits(ih_v)?),
                    _ => {}
                }
            }
            req.collapse = Some(CollapseSpec { field, inner_hits });
        }
        if let Some(res_v) = obj.get("rescore") {
            let items: Vec<&Value> = match res_v {
                Value::Array(arr) => arr.iter().collect(),
                single => vec![single],
            };
            for item in items {
                let m = as_obj(item, "rescore")?;
                let window_size = m
                    .get("window_size")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(50)
                    .min(100_000) as usize;
                let qobj = as_obj(
                    m.get("query")
                        .ok_or_else(|| RsError::ParsingException("rescore missing 'query'".into()))?,
                    "rescore.query",
                )?;
                let rq = parse_query(
                    qobj.get("rescore_query").ok_or_else(|| {
                        RsError::ParsingException("rescore.query missing 'rescore_query'".into())
                    })?,
                )?;
                let qw = qobj.get("query_weight").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
                let rqw = qobj
                    .get("rescore_query_weight")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0) as f32;
                req.rescore.push(RescoreSpec {
                    window_size,
                    rescore_query: rq,
                    query_weight: qw,
                    rescore_query_weight: rqw,
                });
            }
        }
        if let Some(sug_obj) = obj.get("suggest").and_then(|v| v.as_object()) {
            let global_text = sug_obj
                .get("text")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            for (sname, sdef) in sug_obj {
                if sname == "text" {
                    continue;
                }
                if let Some(sm) = sdef.as_object() {
                    let text = sm
                        .get("text")
                        .or_else(|| sm.get("prefix"))
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string())
                        .or_else(|| global_text.clone())
                        .unwrap_or_default();
                    if let Some(c) = sm.get("completion").and_then(|v| v.as_object()) {
                        let field = req_str(c, "field", "suggest.completion")?;
                        let size = c.get("size").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
                        req.suggest.insert(
                            sname.clone(),
                            SuggestSpec {
                                text,
                                kind: SuggestKind::Completion { field, size },
                            },
                        );
                    } else if let Some(t) = sm.get("term").and_then(|v| v.as_object()) {
                        let field = req_str(t, "field", "suggest.term")?;
                        let size = t.get("size").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
                        req.suggest.insert(
                            sname.clone(),
                            SuggestSpec {
                                text,
                                kind: SuggestKind::Term { field, size },
                            },
                        );
                    } else if let Some(p) = sm.get("phrase").and_then(|v| v.as_object()) {
                        let field = req_str(p, "field", "suggest.phrase")?;
                        let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
                        req.suggest.insert(
                            sname.clone(),
                            SuggestSpec {
                                text,
                                kind: SuggestKind::Phrase { field, size },
                            },
                        );
                    }
                }
            }
        }
        if let Some(rm_obj) = obj.get("runtime_mappings").and_then(|v| v.as_object()) {
            for (fname, fdef) in rm_obj {
                if let Some(fm) = fdef.as_object() {
                    let field_type = fm
                        .get("type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("keyword")
                        .to_string();
                    if let Some(sv) = fm.get("script") {
                        req.runtime_mappings.insert(
                            fname.clone(),
                            RuntimeFieldDef {
                                field_type,
                                script: ScriptSpec::from_es_json(sv)?,
                            },
                        );
                    }
                }
            }
        }
        if let Some(fields_arr) = obj.get("fields").and_then(|v| v.as_array()) {
            for fv in fields_arr {
                if let Some(s) = fv.as_str() {
                    req.fields.push(s.to_string());
                } else if let Some(s) = fv.get("field").and_then(|x| x.as_str()) {
                    req.fields.push(s.to_string());
                }
            }
        }
        if let Some(sf_v) = obj.get("stored_fields") {
            req.stored_fields = extract_str_list(Some(sf_v));
        }
        if let Some(ms) = obj.get("min_score").and_then(|v| v.as_f64()) {
            req.min_score = Some(ms as f32);
        }
        if let Some(ex) = obj.get("explain").and_then(|v| v.as_bool()) {
            req.explain = ex;
        }
        if let Some(ta) = obj.get("terminate_after").and_then(|v| v.as_u64()) {
            req.terminate_after = Some(ta);
        }
        if let Some(to) = obj.get("timeout").and_then(|v| v.as_str()) {
            req.timeout_ms = parse_duration_ms(to).map(|m| m as u64);
        }
        if let Some(rank_v) = obj.get("rank").and_then(|r| r.get("rrf")) {
            req.rank_rrf = Some(RrfSpec {
                window_size: rank_v
                    .get("window_size")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(100) as usize,
                rank_constant: rank_v
                    .get("rank_constant")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(60) as usize,
            });
        }
        const MAX_RESULT_WINDOW: u64 = 100_000;
        if let Some(from) = obj.get("from").and_then(|v| v.as_u64()) {
            if from > MAX_RESULT_WINDOW {
                return Err(RsError::IllegalArgument(format!(
                    "result window 'from' [{from}] exceeds maximum allowed [{MAX_RESULT_WINDOW}]"
                )));
            }
            req.from = from as usize;
        }
        if let Some(size) = obj.get("size").and_then(|v| v.as_u64()) {
            if size > MAX_RESULT_WINDOW {
                return Err(RsError::IllegalArgument(format!(
                    "result window 'size' [{size}] exceeds maximum allowed [{MAX_RESULT_WINDOW}]"
                )));
            }
            req.size = size as usize;
        }
        if (req.from as u64).saturating_add(req.size as u64) > MAX_RESULT_WINDOW {
            return Err(RsError::IllegalArgument(format!(
                "result window from + size [{}] exceeds maximum allowed [{MAX_RESULT_WINDOW}]",
                (req.from as u64).saturating_add(req.size as u64)
            )));
        }
        if let Some(sort_v) = obj.get("sort") {
            req.sort = parse_sort(sort_v)?;
        }
        if let Some(sa) = obj.get("search_after").and_then(|v| v.as_array()) {
            req.search_after = Some(sa.clone());
        }
        if let Some(pit) = obj.get("pit").and_then(|p| p.get("id")).and_then(|v| v.as_str()) {
            req.pit_id = Some(pit.to_string());
        }
        if let Some(src_v) = obj.get("_source") {
            req.source_filter = parse_source_filter(src_v);
        }
        if let Some(hl_v) = obj.get("highlight") {
            req.highlight = parse_highlight(hl_v);
        }
        if let Some(sf_obj) = obj.get("script_fields").and_then(|v| v.as_object()) {
            for (name, spec_v) in sf_obj {
                let s_val = spec_v.get("script").unwrap_or(spec_v);
                req.script_fields
                    .insert(name.clone(), ScriptSpec::from_es_json(s_val)?);
            }
        }
        if let Some(aggs_v) = obj.get("aggs").or_else(|| obj.get("aggregations")) {
            req.aggs = parse_aggs(aggs_v, req.now_ms)?;
        }
        if let Some(tth) = obj.get("track_total_hits") {
            match tth {
                Value::Bool(true) => {
                    req.track_total_hits = true;
                    req.track_total_hits_limit = None;
                }
                Value::Bool(false) => {
                    req.track_total_hits = false;
                    req.track_total_hits_limit = Some(0);
                }
                Value::Number(n) => {
                    let lim = n.as_u64().unwrap_or(10_000);
                    req.track_total_hits = lim > 0;
                    req.track_total_hits_limit = Some(lim);
                }
                _ => {
                    req.track_total_hits = true;
                    req.track_total_hits_limit = None;
                }
            }
        }
        if let Some(p) = obj.get("profile").and_then(|v| v.as_bool()) {
            req.profile = p;
        }
        Ok(req)
    }
}

fn parse_knn(val: &Value) -> Result<KnnRequest> {
    let map = as_obj(val, "knn")?;
    let field = req_str(map, "field", "knn")?;
    let vec_arr = map
        .get("query_vector")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RsError::ParsingException("knn missing 'query_vector' array".into()))?;
    let mut query_vector = Vec::with_capacity(vec_arr.len());
    for x in vec_arr {
        let f = x
            .as_f64()
            .ok_or_else(|| RsError::ParsingException("knn query_vector must contain numbers".into()))?
            as f32;
        query_vector.push(f);
    }
    let k_u64 = map.get("k").and_then(|v| v.as_u64()).unwrap_or(10);
    if k_u64 > 10_000 {
        return Err(RsError::IllegalArgument(format!(
            "knn 'k' [{k_u64}] exceeds maximum allowed [10000]"
        )));
    }
    let k = k_u64 as usize;
    let num_candidates_u64 = map
        .get("num_candidates")
        .and_then(|v| v.as_u64())
        .unwrap_or_else(|| k_u64.saturating_mul(4).max(50));
    if num_candidates_u64 > 100_000 {
        return Err(RsError::IllegalArgument(format!(
            "knn 'num_candidates' [{num_candidates_u64}] exceeds maximum allowed [100000]"
        )));
    }
    let num_candidates = num_candidates_u64 as usize;
    let filter = match map.get("filter") {
        Some(f) if !f.is_null() => Some(Box::new(parse_query(f)?)),
        _ => None,
    };
    let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
    Ok(KnnRequest {
        field,
        query_vector,
        k,
        num_candidates,
        filter,
        boost,
    })
}

pub fn parse_query(val: &Value) -> Result<QueryNode> {
    let obj = val
        .as_object()
        .ok_or_else(|| RsError::ParsingException("query clause must be a JSON object".into()))?;
    if obj.is_empty() {
        return Ok(QueryNode::MatchAll { boost: 1.0 });
    }

    let (kind, body) = obj.iter().next().unwrap();
    match kind.as_str() {
        "match_all" => {
            let boost = body.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::MatchAll { boost })
        }
        "match_none" => Ok(QueryNode::MatchNone),
        "term" => {
            let map = as_obj(body, "term")?;
            let (field, spec) = single_entry(map, "term")?;
            let (value, boost) = if let Some(inner) = spec.as_object() {
                let v = inner
                    .get("value")
                    .cloned()
                    .ok_or_else(|| RsError::ParsingException("term query missing 'value'".into()))?;
                let b = inner.get("boost").and_then(|x| x.as_f64()).unwrap_or(1.0) as f32;
                (v, b)
            } else {
                (spec.clone(), 1.0)
            };
            Ok(QueryNode::Term {
                field: field.clone(),
                value,
                boost,
            })
        }
        "terms" => {
            let map = as_obj(body, "terms")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let (field, arr_v) = map
                .iter()
                .find(|(k, _)| k.as_str() != "boost")
                .ok_or_else(|| RsError::ParsingException("terms query missing field".into()))?;
            let values = arr_v
                .as_array()
                .ok_or_else(|| RsError::ParsingException("terms query values must be an array".into()))?
                .clone();
            Ok(QueryNode::Terms {
                field: field.clone(),
                values,
                boost,
            })
        }
        "ids" => {
            let map = as_obj(body, "ids")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let values = map
                .get("values")
                .and_then(|v| v.as_array())
                .ok_or_else(|| RsError::ParsingException("ids query requires 'values' array".into()))?
                .iter()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect();
            Ok(QueryNode::Ids { values, boost })
        }
        "exists" => {
            let map = as_obj(body, "exists")?;
            let field = req_str(map, "field", "exists")?;
            Ok(QueryNode::Exists { field })
        }
        "range" => {
            let map = as_obj(body, "range")?;
            let (field, spec) = single_entry(map, "range")?;
            let spec_obj = as_obj(spec, "range field")?;
            let boost = spec_obj.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Range {
                field: field.clone(),
                gte: spec_obj.get("gte").or_else(|| spec_obj.get("from")).and_then(parse_bound),
                gt: spec_obj.get("gt").and_then(parse_bound),
                lte: spec_obj.get("lte").or_else(|| spec_obj.get("to")).and_then(parse_bound),
                lt: spec_obj.get("lt").and_then(parse_bound),
                boost,
            })
        }
        "prefix" => {
            let map = as_obj(body, "prefix")?;
            let (field, spec) = single_entry(map, "prefix")?;
            let (value, boost) = extract_str_and_boost(spec, "value")?;
            Ok(QueryNode::Prefix {
                field: field.clone(),
                value,
                boost,
            })
        }
        "wildcard" => {
            let map = as_obj(body, "wildcard")?;
            let (field, spec) = single_entry(map, "wildcard")?;
            let (value, boost) = extract_str_and_boost(spec, "value")?;
            Ok(QueryNode::Wildcard {
                field: field.clone(),
                value,
                boost,
            })
        }
        "regexp" => {
            let map = as_obj(body, "regexp")?;
            let (field, spec) = single_entry(map, "regexp")?;
            let (value, boost) = extract_str_and_boost(spec, "value")?;
            Ok(QueryNode::Regexp {
                field: field.clone(),
                value,
                boost,
            })
        }
        "fuzzy" => {
            let map = as_obj(body, "fuzzy")?;
            let (field, spec) = single_entry(map, "fuzzy")?;
            let (value, fuzziness, boost) = if let Some(inner) = spec.as_object() {
                let v = inner
                    .get("value")
                    .map(value_as_string)
                    .ok_or_else(|| RsError::ParsingException("fuzzy query missing 'value'".into()))?;
                let fz = match inner.get("fuzziness") {
                    Some(Value::Number(n)) => n.as_u64().unwrap_or(1) as usize,
                    Some(Value::String(s)) if s.eq_ignore_ascii_case("auto") => {
                        if v.chars().count() >= 6 { 2 } else { 1 }
                    }
                    Some(Value::String(s)) => s.parse::<usize>().unwrap_or(1),
                    _ => 1,
                }
                .min(2);
                let b = inner.get("boost").and_then(|x| x.as_f64()).unwrap_or(1.0) as f32;
                (v, fz, b)
            } else {
                let v = value_as_string(spec);
                let fz = if v.chars().count() >= 6 { 2 } else { 1 };
                (v, fz, 1.0)
            };
            Ok(QueryNode::Fuzzy {
                field: field.clone(),
                value,
                fuzziness,
                boost,
            })
        }
        "match" => {
            let map = as_obj(body, "match")?;
            let (field, spec) = single_entry(map, "match")?;
            if let Some(inner) = spec.as_object() {
                let query = inner
                    .get("query")
                    .map(value_as_string)
                    .ok_or_else(|| RsError::ParsingException("match query missing 'query'".into()))?;
                let operator = parse_operator(inner.get("operator"));
                let analyzer = inner
                    .get("analyzer")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let boost = inner.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
                Ok(QueryNode::Match {
                    field: field.clone(),
                    query,
                    operator,
                    analyzer,
                    boost,
                })
            } else {
                Ok(QueryNode::Match {
                    field: field.clone(),
                    query: value_as_string(spec),
                    operator: MatchOperator::Or,
                    analyzer: None,
                    boost: 1.0,
                })
            }
        }
        "match_phrase" => {
            let map = as_obj(body, "match_phrase")?;
            let (field, spec) = single_entry(map, "match_phrase")?;
            if let Some(inner) = spec.as_object() {
                let query = inner
                    .get("query")
                    .map(value_as_string)
                    .ok_or_else(|| {
                        RsError::ParsingException("match_phrase missing 'query'".into())
                    })?;
                let slop = inner.get("slop").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                let analyzer = inner
                    .get("analyzer")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let boost = inner.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
                Ok(QueryNode::MatchPhrase {
                    field: field.clone(),
                    query,
                    slop,
                    analyzer,
                    boost,
                })
            } else {
                Ok(QueryNode::MatchPhrase {
                    field: field.clone(),
                    query: value_as_string(spec),
                    slop: 0,
                    analyzer: None,
                    boost: 1.0,
                })
            }
        }
        "match_phrase_prefix" => {
            let map = as_obj(body, "match_phrase_prefix")?;
            let (field, spec) = single_entry(map, "match_phrase_prefix")?;
            if let Some(inner) = spec.as_object() {
                let query = inner
                    .get("query")
                    .map(value_as_string)
                    .ok_or_else(|| {
                        RsError::ParsingException("match_phrase_prefix missing 'query'".into())
                    })?;
                let slop = inner.get("slop").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                let max_expansions = inner
                    .get("max_expansions")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(50) as usize;
                let analyzer = inner
                    .get("analyzer")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let boost = inner.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
                Ok(QueryNode::MatchPhrasePrefix {
                    field: field.clone(),
                    query,
                    slop,
                    max_expansions,
                    analyzer,
                    boost,
                })
            } else {
                Ok(QueryNode::MatchPhrasePrefix {
                    field: field.clone(),
                    query: value_as_string(spec),
                    slop: 0,
                    max_expansions: 50,
                    analyzer: None,
                    boost: 1.0,
                })
            }
        }
        "match_bool_prefix" => {
            let map = as_obj(body, "match_bool_prefix")?;
            let (field, spec) = single_entry(map, "match_bool_prefix")?;
            if let Some(inner) = spec.as_object() {
                let query = inner
                    .get("query")
                    .map(value_as_string)
                    .ok_or_else(|| {
                        RsError::ParsingException("match_bool_prefix missing 'query'".into())
                    })?;
                let operator = parse_operator(inner.get("operator"));
                let analyzer = inner
                    .get("analyzer")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let boost = inner.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
                Ok(QueryNode::MatchBoolPrefix {
                    field: field.clone(),
                    query,
                    operator,
                    analyzer,
                    boost,
                })
            } else {
                Ok(QueryNode::MatchBoolPrefix {
                    field: field.clone(),
                    query: value_as_string(spec),
                    operator: MatchOperator::Or,
                    analyzer: None,
                    boost: 1.0,
                })
            }
        }
        "multi_match" => {
            let map = as_obj(body, "multi_match")?;
            let query = map
                .get("query")
                .map(value_as_string)
                .ok_or_else(|| RsError::ParsingException("multi_match missing 'query'".into()))?;
            let fields = map
                .get("fields")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .map(parse_field_boost)
                        .collect()
                })
                .unwrap_or_default();
            let operator = parse_operator(map.get("operator"));
            let match_type = map
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("best_fields")
                .to_string();
            let is_phrase = matches!(match_type.as_str(), "phrase" | "phrase_prefix");
            let tie_breaker = map
                .get("tie_breaker")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0) as f32;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::MultiMatch {
                query,
                fields,
                operator,
                is_phrase,
                match_type,
                tie_breaker,
                boost,
            })
        }
        "query_string" | "simple_query_string" => {
            let map = as_obj(body, kind)?;
            let query = map
                .get("query")
                .map(value_as_string)
                .ok_or_else(|| RsError::ParsingException(format!("{kind} missing 'query'")))?;
            let default_field = map
                .get("default_field")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let fields = map
                .get("fields")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .map(parse_field_boost)
                        .collect()
                })
                .unwrap_or_default();
            let default_operator = parse_operator(map.get("default_operator"));
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::QueryString {
                query,
                default_field,
                fields,
                default_operator,
                boost,
            })
        }
        "bool" => {
            let map = as_obj(body, "bool")?;
            let must = parse_query_list(map.get("must"))?;
            let filter = parse_query_list(map.get("filter"))?;
            let should = parse_query_list(map.get("should"))?;
            let must_not = parse_query_list(map.get("must_not"))?;
            let minimum_should_match = map.get("minimum_should_match").and_then(|v| {
                v.as_u64()
                    .map(|u| u as usize)
                    .or_else(|| v.as_str().and_then(|s| s.parse::<usize>().ok()))
            });
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Bool {
                must,
                filter,
                should,
                must_not,
                minimum_should_match,
                boost,
            })
        }
        "constant_score" => {
            let map = as_obj(body, "constant_score")?;
            let filter_v = map
                .get("filter")
                .ok_or_else(|| RsError::ParsingException("constant_score missing 'filter'".into()))?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::ConstantScore {
                filter: Box::new(parse_query(filter_v)?),
                boost,
            })
        }
        "dis_max" => {
            let map = as_obj(body, "dis_max")?;
            let queries = parse_query_list(map.get("queries"))?;
            let tie_breaker = map.get("tie_breaker").and_then(|v| v.as_f64()).unwrap_or(0.0) as f32;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::DisMax {
                queries,
                tie_breaker,
                boost,
            })
        }
        "boosting" => {
            let map = as_obj(body, "boosting")?;
            let pos = map
                .get("positive")
                .ok_or_else(|| RsError::ParsingException("boosting missing 'positive'".into()))?;
            let neg = map
                .get("negative")
                .ok_or_else(|| RsError::ParsingException("boosting missing 'negative'".into()))?;
            let neg_boost = map
                .get("negative_boost")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.5) as f32;
            Ok(QueryNode::Boosting {
                positive: Box::new(parse_query(pos)?),
                negative: Box::new(parse_query(neg)?),
                negative_boost: neg_boost,
            })
        }
        "function_score" => {
            let map = as_obj(body, "function_score")?;
            let query = match map.get("query") {
                Some(q) => parse_query(q)?,
                None => QueryNode::MatchAll { boost: 1.0 },
            };
            let field_value_factor = parse_fvf(map.get("field_value_factor"))?;
            let script_score = if let Some(ss) = map.get("script_score") {
                let s = ss.get("script").unwrap_or(ss);
                Some(ScriptSpec::from_es_json(s)?)
            } else {
                None
            };
            let weight = map.get("weight").and_then(|v| v.as_f64()).map(|f| f as f32);
            let mut functions = Vec::new();
            if let Some(arr) = map.get("functions").and_then(|v| v.as_array()) {
                for fitem in arr {
                    functions.push(parse_score_function(fitem)?);
                }
            }
            if let Some(top_decay) = parse_decay_from_map(map)? {
                functions.push(ScoreFunction {
                    filter: None,
                    weight: None,
                    field_value_factor: None,
                    script_score: None,
                    decay: Some(top_decay),
                    random_seed: None,
                });
            }
            if let Some(rs) = map.get("random_score") {
                let seed = rs.get("seed").and_then(|v| v.as_u64()).unwrap_or(42);
                functions.push(ScoreFunction {
                    filter: None,
                    weight: None,
                    field_value_factor: None,
                    script_score: None,
                    decay: None,
                    random_seed: Some(seed),
                });
            }
            let score_mode = map
                .get("score_mode")
                .and_then(|v| v.as_str())
                .unwrap_or("multiply")
                .to_string();
            let boost_mode = map
                .get("boost_mode")
                .and_then(|v| v.as_str())
                .unwrap_or("multiply")
                .to_string();
            Ok(QueryNode::FunctionScore {
                query: Box::new(query),
                field_value_factor,
                script_score,
                weight,
                functions,
                score_mode,
                boost_mode,
            })
        }
        "nested" => {
            let map = as_obj(body, "nested")?;
            let path = req_str(map, "path", "nested")?;
            let q = map
                .get("query")
                .ok_or_else(|| RsError::ParsingException("nested query missing 'query'".into()))?;
            let inner_hits = match map.get("inner_hits") {
                Some(ih) if !ih.is_null() => Some(parse_inner_hits(ih)?),
                _ => None,
            };
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Nested {
                path,
                query: Box::new(parse_query(q)?),
                inner_hits,
                boost,
            })
        }
        "script" => {
            let map = as_obj(body, "script")?;
            let s = map.get("script").unwrap_or(body);
            Ok(QueryNode::Script {
                script: ScriptSpec::from_es_json(s)?,
            })
        }
        "terms_set" => {
            let map = as_obj(body, "terms_set")?;
            let (field, spec) = single_entry(map, "terms_set")?;
            let sm = as_obj(spec, "terms_set field")?;
            let terms = sm
                .get("terms")
                .and_then(|v| v.as_array())
                .cloned()
                .ok_or_else(|| RsError::ParsingException("terms_set missing 'terms'".into()))?;
            let minimum_should_match_field = sm
                .get("minimum_should_match_field")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let minimum_should_match_script = match sm.get("minimum_should_match_script") {
                Some(s) => Some(ScriptSpec::from_es_json(s)?),
                None => None,
            };
            let boost = sm.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::TermsSet {
                field: field.clone(),
                terms,
                minimum_should_match_field,
                minimum_should_match_script,
                boost,
            })
        }
        "geo_distance" => {
            let map = as_obj(body, "geo_distance")?;
            let dist_str = req_str(map, "distance", "geo_distance")?;
            let distance_m = parse_distance_meters(&dist_str)?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let (field, origin_v) = map
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "distance" | "distance_type" | "boost" | "_name"))
                .ok_or_else(|| RsError::ParsingException("geo_distance missing field".into()))?;
            let origin = GeoPoint::from_es_value(origin_v)?;
            Ok(QueryNode::GeoDistance {
                field: field.clone(),
                origin,
                distance_m,
                boost,
            })
        }
        "geo_bounding_box" => {
            let map = as_obj(body, "geo_bounding_box")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let (field, box_v) = map
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "boost" | "type" | "_name"))
                .ok_or_else(|| RsError::ParsingException("geo_bounding_box missing field".into()))?;
            let bm = as_obj(box_v, "geo_bounding_box")?;
            let (top_left, bottom_right) = if let (Some(tl), Some(br)) =
                (bm.get("top_left"), bm.get("bottom_right"))
            {
                (GeoPoint::from_es_value(tl)?, GeoPoint::from_es_value(br)?)
            } else if let (Some(top), Some(left), Some(bottom), Some(right)) = (
                bm.get("top").and_then(|v| v.as_f64()),
                bm.get("left").and_then(|v| v.as_f64()),
                bm.get("bottom").and_then(|v| v.as_f64()),
                bm.get("right").and_then(|v| v.as_f64()),
            ) {
                (GeoPoint::new(top, left)?, GeoPoint::new(bottom, right)?)
            } else {
                return Err(RsError::ParsingException(
                    "geo_bounding_box requires top_left/bottom_right or top/left/bottom/right".into(),
                ));
            };
            Ok(QueryNode::GeoBoundingBox {
                field: field.clone(),
                top_left,
                bottom_right,
                boost,
            })
        }
        "geo_polygon" => {
            let map = as_obj(body, "geo_polygon")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let (field, poly_v) = map
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "boost" | "_name"))
                .ok_or_else(|| RsError::ParsingException("geo_polygon missing field".into()))?;
            let pm = as_obj(poly_v, "geo_polygon")?;
            let pts_arr = pm
                .get("points")
                .and_then(|v| v.as_array())
                .ok_or_else(|| RsError::ParsingException("geo_polygon missing 'points'".into()))?;
            let mut points = Vec::with_capacity(pts_arr.len());
            for pv in pts_arr {
                points.push(GeoPoint::from_es_value(pv)?);
            }
            Ok(QueryNode::GeoPolygon {
                field: field.clone(),
                points,
                boost,
            })
        }
        "geo_shape" => {
            let map = as_obj(body, "geo_shape")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let (field, spec_v) = map
                .iter()
                .find(|(k, _)| !matches!(k.as_str(), "boost" | "_name"))
                .ok_or_else(|| RsError::ParsingException("geo_shape missing field".into()))?;
            let sm = as_obj(spec_v, "geo_shape")?;
            let shape = sm
                .get("shape")
                .and_then(|v| v.as_object())
                .ok_or_else(|| RsError::ParsingException("geo_shape missing 'shape'".into()))?;
            let stype = shape
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("envelope")
                .to_ascii_lowercase();
            let relation = shape
                .get("relation")
                .or_else(|| sm.get("relation"))
                .and_then(|v| v.as_str())
                .unwrap_or("intersects")
                .to_ascii_lowercase();
            let mut top_left = None;
            let mut bottom_right = None;
            let mut polygon = Vec::new();
            if stype == "envelope" {
                if let Some(coords) = shape.get("coordinates").and_then(|v| v.as_array()) {
                    if coords.len() >= 2 {
                        top_left = Some(GeoPoint::from_es_value(&coords[0])?);
                        bottom_right = Some(GeoPoint::from_es_value(&coords[1])?);
                    }
                }
            } else if stype == "polygon" {
                if let Some(rings) = shape.get("coordinates").and_then(|v| v.as_array()) {
                    if let Some(outer) = rings.first().and_then(|v| v.as_array()) {
                        for pt in outer {
                            polygon.push(GeoPoint::from_es_value(pt)?);
                        }
                    }
                }
            }
            Ok(QueryNode::GeoShape {
                field: field.clone(),
                top_left,
                bottom_right,
                polygon,
                relation,
                boost,
            })
        }
        "span_term" => {
            let map = as_obj(body, "span_term")?;
            let (field, spec) = single_entry(map, "span_term")?;
            let (val, boost) = extract_str_and_boost(spec, "value")?;
            Ok(QueryNode::Term {
                field: field.clone(),
                value: Value::String(val),
                boost,
            })
        }
        "span_near" => {
            let map = as_obj(body, "span_near")?;
            let clauses = map
                .get("clauses")
                .and_then(|v| v.as_array())
                .ok_or_else(|| RsError::ParsingException("span_near missing 'clauses'".into()))?;
            let slop = map.get("slop").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            let in_order = map.get("in_order").and_then(|v| v.as_bool()).unwrap_or(true);
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            let mut field = String::new();
            let mut terms = Vec::new();
            for c in clauses {
                if let Some(st) = c.get("span_term").and_then(|v| v.as_object()) {
                    if let Some((f, sv)) = st.iter().next() {
                        if field.is_empty() {
                            field = f.clone();
                        }
                        let (t, _) = extract_str_and_boost(sv, "value")?;
                        terms.push(t);
                    }
                }
            }
            Ok(QueryNode::SpanNear {
                field,
                terms,
                slop,
                in_order,
                boost,
            })
        }
        "more_like_this" => {
            let map = as_obj(body, "more_like_this")?;
            let fields = extract_str_list(map.get("fields"));
            let mut like_texts = Vec::new();
            if let Some(like_v) = map.get("like") {
                match like_v {
                    Value::String(s) => like_texts.push(s.clone()),
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(s) = item.as_str() {
                                like_texts.push(s.to_string());
                            } else if let Some(doc_obj) = item.get("doc").and_then(|v| v.as_object()) {
                                for v in doc_obj.values() {
                                    if let Some(s) = v.as_str() {
                                        like_texts.push(s.to_string());
                                    }
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            let min_term_freq = map
                .get("min_term_freq")
                .and_then(|v| v.as_u64())
                .unwrap_or(1) as usize;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::MoreLikeThis {
                fields,
                like_texts,
                min_term_freq,
                boost,
            })
        }
        "has_child" => {
            let map = as_obj(body, "has_child")?;
            let child_type = req_str(map, "type", "has_child")?;
            let q = map
                .get("query")
                .ok_or_else(|| RsError::ParsingException("has_child missing 'query'".into()))?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::HasChild {
                child_type,
                query: Box::new(parse_query(q)?),
                boost,
            })
        }
        "has_parent" => {
            let map = as_obj(body, "has_parent")?;
            let parent_type = req_str(map, "parent_type", "has_parent")?;
            let q = map
                .get("query")
                .ok_or_else(|| RsError::ParsingException("has_parent missing 'query'".into()))?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::HasParent {
                parent_type,
                query: Box::new(parse_query(q)?),
                boost,
            })
        }
        "parent_id" => {
            let map = as_obj(body, "parent_id")?;
            let child_type = req_str(map, "type", "parent_id")?;
            let id = req_str(map, "id", "parent_id")?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::ParentId {
                child_type,
                id,
                boost,
            })
        }
        "pinned" => {
            let map = as_obj(body, "pinned")?;
            let ids = extract_str_list(map.get("ids"));
            let organic = match map.get("organic") {
                Some(q) => parse_query(q)?,
                None => QueryNode::MatchAll { boost: 1.0 },
            };
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Pinned {
                organic: Box::new(organic),
                ids,
                boost,
            })
        }
        "percolate" => {
            let map = as_obj(body, "percolate")?;
            let field = req_str(map, "field", "percolate")?;
            let document = map
                .get("document")
                .cloned()
                .ok_or_else(|| RsError::ParsingException("percolate missing 'document'".into()))?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Percolate {
                field,
                document,
                boost,
            })
        }
        "rank_feature" => {
            let map = as_obj(body, "rank_feature")?;
            let field = req_str(map, "field", "rank_feature")?;
            let saturation_pivot = map
                .get("saturation")
                .and_then(|s| s.get("pivot"))
                .and_then(|v| v.as_f64());
            let log_scaling = map
                .get("log")
                .and_then(|l| l.get("scaling_factor"))
                .and_then(|v| v.as_f64());
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::RankFeature {
                field,
                saturation_pivot,
                log_scaling,
                boost,
            })
        }
        "knn" => Ok(QueryNode::Knn(parse_knn(body)?)),
        other => Err(RsError::ParsingException(format!(
            "unsupported query type [{other}]"
        ))),
    }
}

fn parse_query_list(val: Option<&Value>) -> Result<Vec<QueryNode>> {
    match val {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) => arr.iter().map(parse_query).collect(),
        Some(single) => Ok(vec![parse_query(single)?]),
    }
}

fn parse_bound(v: &Value) -> Option<RangeBound> {
    match v {
        Value::Null => None,
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(RangeBound::Int(i))
            } else {
                n.as_f64().map(RangeBound::Number)
            }
        }
        Value::String(s) => Some(RangeBound::RawString(s.clone())),
        _ => None,
    }
}

fn parse_operator(v: Option<&Value>) -> MatchOperator {
    match v.and_then(|x| x.as_str()).map(|s| s.to_lowercase()).as_deref() {
        Some("and") => MatchOperator::And,
        _ => MatchOperator::Or,
    }
}

fn parse_field_boost(raw: &str) -> (String, f32) {
    if let Some((f, b)) = raw.split_once('^') {
        (f.to_string(), b.parse::<f32>().unwrap_or(1.0))
    } else {
        (raw.to_string(), 1.0)
    }
}

fn extract_str_and_boost(spec: &Value, key: &str) -> Result<(String, f32)> {
    if let Some(inner) = spec.as_object() {
        let v = inner
            .get(key)
            .or_else(|| inner.get("wildcard"))
            .map(value_as_string)
            .ok_or_else(|| RsError::ParsingException(format!("missing '{key}'")))?;
        let b = inner.get("boost").and_then(|x| x.as_f64()).unwrap_or(1.0) as f32;
        Ok((v, b))
    } else {
        Ok((value_as_string(spec), 1.0))
    }
}

fn as_obj<'a>(v: &'a Value, ctx: &str) -> Result<&'a serde_json::Map<String, Value>> {
    v.as_object()
        .ok_or_else(|| RsError::ParsingException(format!("[{ctx}] expects a JSON object")))
}

fn single_entry<'a>(
    map: &'a serde_json::Map<String, Value>,
    ctx: &str,
) -> Result<(&'a String, &'a Value)> {
    map.iter()
        .next()
        .ok_or_else(|| RsError::ParsingException(format!("[{ctx}] cannot be empty")))
}

fn value_as_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

pub fn parse_sort(val: &Value) -> Result<Vec<SortSpec>> {
    let items: Vec<&Value> = match val {
        Value::Array(arr) => arr.iter().collect(),
        single => vec![single],
    };
    let mut specs = Vec::new();
    for item in items {
        match item {
            Value::String(field) => {
                let order = if field == "_score" {
                    SortOrder::Desc
                } else {
                    SortOrder::Asc
                };
                specs.push(SortSpec {
                    field: field.clone(),
                    order,
                    geo_distance: None,
                });
            }
            Value::Object(map) => {
                for (field, spec) in map {
                    if field == "_geo_distance" {
                        if let Value::Object(inner) = spec {
                            let order_str = inner
                                .get("order")
                                .and_then(|v| v.as_str())
                                .unwrap_or("asc");
                            let order = if order_str.eq_ignore_ascii_case("desc") {
                                SortOrder::Desc
                            } else {
                                SortOrder::Asc
                            };
                            let unit = inner
                                .get("unit")
                                .and_then(|v| v.as_str())
                                .unwrap_or("km")
                                .to_string();
                            let mut geo_field: Option<(String, GeoPoint)> = None;
                            for (k, v) in inner {
                                if matches!(
                                    k.as_str(),
                                    "order"
                                        | "unit"
                                        | "mode"
                                        | "distance_type"
                                        | "ignore_unmapped"
                                        | "nested"
                                ) {
                                    continue;
                                }
                                if let Ok(pt) = GeoPoint::from_es_value(v) {
                                    geo_field = Some((k.clone(), pt));
                                    break;
                                }
                            }
                            if let Some((gf, origin)) = geo_field {
                                specs.push(SortSpec {
                                    field: "_geo_distance".to_string(),
                                    order,
                                    geo_distance: Some(GeoDistanceSortSpec {
                                        field: gf,
                                        origin,
                                        unit,
                                    }),
                                });
                                continue;
                            }
                        }
                    }
                    let order_str = match spec {
                        Value::String(s) => s.as_str(),
                        Value::Object(inner) => inner
                            .get("order")
                            .and_then(|v| v.as_str())
                            .unwrap_or("asc"),
                        _ => "asc",
                    };
                    let order = if order_str.eq_ignore_ascii_case("desc") {
                        SortOrder::Desc
                    } else {
                        SortOrder::Asc
                    };
                    specs.push(SortSpec {
                        field: field.clone(),
                        order,
                        geo_distance: None,
                    });
                }
            }
            _ => {}
        }
    }
    Ok(specs)
}

fn parse_source_filter(val: &Value) -> SourceFilter {
    match val {
        Value::Bool(false) => SourceFilter::None,
        Value::Bool(true) => SourceFilter::All,
        Value::String(pat) => SourceFilter::Patterns {
            includes: vec![pat.clone()],
            excludes: Vec::new(),
        },
        Value::Array(arr) => SourceFilter::Patterns {
            includes: arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect(),
            excludes: Vec::new(),
        },
        Value::Object(map) => {
            let includes = extract_str_list(map.get("includes"));
            let excludes = extract_str_list(map.get("excludes"));
            SourceFilter::Patterns { includes, excludes }
        }
        _ => SourceFilter::All,
    }
}

fn extract_str_list(val: Option<&Value>) -> Vec<String> {
    match val {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => Vec::new(),
    }
}

fn parse_highlight(val: &Value) -> Option<HighlightSpec> {
    let obj = val.as_object()?;
    let fields: Vec<String> = obj
        .get("fields")
        .and_then(|v| v.as_object())
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let pre_tag = obj
        .get("pre_tags")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|v| v.as_str())
        .unwrap_or("<em>")
        .to_string();
    let post_tag = obj
        .get("post_tags")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|v| v.as_str())
        .unwrap_or("</em>")
        .to_string();
    let fragment_size = obj
        .get("fragment_size")
        .and_then(|v| v.as_u64())
        .unwrap_or(150) as usize;
    let number_of_fragments = obj
        .get("number_of_fragments")
        .and_then(|v| v.as_u64())
        .unwrap_or(5) as usize;
    let no_match_size = obj
        .get("no_match_size")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;
    let highlight_query = obj
        .get("highlight_query")
        .and_then(|q| parse_query(q).ok())
        .map(Box::new);
    Some(HighlightSpec {
        fields,
        pre_tag,
        post_tag,
        fragment_size,
        number_of_fragments,
        no_match_size,
        highlight_query,
    })
}

fn parse_inner_hits(val: &Value) -> Result<InnerHitsSpec> {
    let m = as_obj(val, "inner_hits")?;
    let name = m.get("name").and_then(|v| v.as_str()).map(|s| s.to_string());
    let size = m.get("size").and_then(|v| v.as_u64()).unwrap_or(3) as usize;
    let sort = match m.get("sort") {
        Some(sv) => parse_sort(sv)?,
        None => Vec::new(),
    };
    Ok(InnerHitsSpec { name, size, sort })
}

fn parse_fvf(val: Option<&Value>) -> Result<Option<FieldValueFactor>> {
    let Some(fvf) = val.and_then(|v| v.as_object()) else {
        return Ok(None);
    };
    Ok(Some(FieldValueFactor {
        field: req_str(fvf, "field", "field_value_factor")?,
        factor: fvf.get("factor").and_then(|v| v.as_f64()).unwrap_or(1.0),
        modifier: fvf
            .get("modifier")
            .and_then(|v| v.as_str())
            .unwrap_or("none")
            .to_string(),
        missing: fvf.get("missing").and_then(|v| v.as_f64()).unwrap_or(1.0),
    }))
}

fn parse_decay_from_map(map: &serde_json::Map<String, Value>) -> Result<Option<DecaySpec>> {
    for kind in ["gauss", "exp", "linear"] {
        if let Some(d_obj) = map.get(kind).and_then(|v| v.as_object()) {
            if let Some((field, cfg_v)) = d_obj.iter().next() {
                let cfg = as_obj(cfg_v, kind)?;
                let parse_num_or_date = |v: &Value| -> f64 {
                    v.as_f64()
                        .or_else(|| {
                            v.as_str().and_then(|s| {
                                s.parse::<f64>()
                                    .ok()
                                    .or_else(|| parse_date_to_millis(s).map(|m| m as f64))
                                    .or_else(|| parse_duration_ms(s).map(|m| m as f64))
                            })
                        })
                        .unwrap_or(0.0)
                };
                let origin = cfg.get("origin").map(parse_num_or_date).unwrap_or(0.0);
                let scale = cfg
                    .get("scale")
                    .map(parse_num_or_date)
                    .unwrap_or(1.0)
                    .max(1e-9);
                let offset = cfg.get("offset").map(parse_num_or_date).unwrap_or(0.0);
                let decay = cfg
                    .get("decay")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.5)
                    .clamp(1e-6, 0.999999);
                return Ok(Some(DecaySpec {
                    kind: kind.to_string(),
                    field: field.clone(),
                    origin,
                    scale,
                    offset,
                    decay,
                }));
            }
        }
    }
    Ok(None)
}

fn parse_score_function(val: &Value) -> Result<ScoreFunction> {
    let map = as_obj(val, "function_score.function")?;
    let filter = match map.get("filter") {
        Some(f) => Some(parse_query(f)?),
        None => None,
    };
    let weight = map.get("weight").and_then(|v| v.as_f64()).map(|f| f as f32);
    let field_value_factor = parse_fvf(map.get("field_value_factor"))?;
    let script_score = match map.get("script_score") {
        Some(ss) => Some(ScriptSpec::from_es_json(ss.get("script").unwrap_or(ss))?),
        None => None,
    };
    let decay = parse_decay_from_map(map)?;
    let random_seed = map
        .get("random_score")
        .map(|rs| rs.get("seed").and_then(|v| v.as_u64()).unwrap_or(42));
    Ok(ScoreFunction {
        filter,
        weight,
        field_value_factor,
        script_score,
        decay,
        random_seed,
    })
}

fn parse_aggs(val: &Value, now_ms: i64) -> Result<BTreeMap<String, AggSpec>> {
    let obj = as_obj(val, "aggs")?;
    let mut out = BTreeMap::new();
    for (agg_name, def_val) in obj {
        let def = as_obj(def_val, agg_name)?;
        let sub_aggs = if let Some(sub) = def.get("aggs").or_else(|| def.get("aggregations")) {
            parse_aggs(sub, now_ms)?
        } else {
            BTreeMap::new()
        };

        let (agg_type, params) = def
            .iter()
            .find(|(k, _)| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))
            .ok_or_else(|| {
                RsError::ParsingException(format!("aggregation [{agg_name}] missing type clause"))
            })?;

        let spec = match agg_type.as_str() {
            "terms" => {
                let p = as_obj(params, "terms")?;
                let field = req_str(p, "field", "terms")?;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                let order = p
                    .get("order")
                    .and_then(|v| v.as_object())
                    .and_then(|m| m.iter().next())
                    .map(|(k, v)| {
                        let ord = if v
                            .as_str()
                            .map(|s| s.eq_ignore_ascii_case("asc"))
                            .unwrap_or(false)
                        {
                            SortOrder::Asc
                        } else {
                            SortOrder::Desc
                        };
                        (k.clone(), ord)
                    });
                let include = p
                    .get("include")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let exclude = p
                    .get("exclude")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let missing = p.get("missing").map(value_as_string);
                AggSpec::Terms {
                    field,
                    size,
                    order,
                    include,
                    exclude,
                    missing,
                    sub_aggs,
                }
            }
            "multi_terms" => {
                let p = as_obj(params, "multi_terms")?;
                let terms_arr = p
                    .get("terms")
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| RsError::ParsingException("multi_terms missing 'terms' array".into()))?;
                let fields: Vec<String> = terms_arr
                    .iter()
                    .filter_map(|t| t.get("field").and_then(|v| v.as_str()).map(|s| s.to_string()))
                    .collect();
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                AggSpec::MultiTerms {
                    fields,
                    size,
                    sub_aggs,
                }
            }
            "date_histogram" => {
                let p = as_obj(params, "date_histogram")?;
                let field = req_str(p, "field", "date_histogram")?;
                let cal_raw = p.get("calendar_interval").and_then(|v| v.as_str());
                let raw_interval = p
                    .get("fixed_interval")
                    .or_else(|| p.get("calendar_interval"))
                    .or_else(|| p.get("interval"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("1h");
                let interval_ms = parse_duration_ms(raw_interval).ok_or_else(|| {
                    RsError::ParsingException(format!(
                        "invalid date_histogram interval [{raw_interval}]"
                    ))
                })?;
                if interval_ms <= 0 {
                    return Err(RsError::IllegalArgument(format!(
                        "date_histogram interval [{raw_interval}] must be positive"
                    )));
                }
                let calendar_interval = cal_raw
                    .or_else(|| {
                        if p.get("fixed_interval").is_none()
                            && matches!(
                                raw_interval,
                                "year" | "1y" | "quarter" | "1q" | "month" | "1M" | "week" | "1w" | "day" | "1d"
                            )
                        {
                            Some(raw_interval)
                        } else {
                            None
                        }
                    })
                    .map(|s| s.to_string());
                let min_doc_count = p.get("min_doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                AggSpec::DateHistogram {
                    field,
                    interval_ms,
                    calendar_interval,
                    min_doc_count,
                    sub_aggs,
                }
            }
            "auto_date_histogram" => {
                let p = as_obj(params, "auto_date_histogram")?;
                let field = req_str(p, "field", "auto_date_histogram")?;
                let target_buckets = p
                    .get("buckets")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(10)
                    .max(1) as usize;
                AggSpec::AutoDateHistogram {
                    field,
                    target_buckets,
                    sub_aggs,
                }
            }
            "histogram" => {
                let p = as_obj(params, "histogram")?;
                let field = req_str(p, "field", "histogram")?;
                let interval = p
                    .get("interval")
                    .and_then(|v| v.as_f64())
                    .ok_or_else(|| RsError::ParsingException("histogram missing 'interval'".into()))?;
                if !interval.is_finite() || interval <= 0.0 {
                    return Err(RsError::IllegalArgument("histogram interval must be finite and > 0".into()));
                }
                let min_doc_count = p.get("min_doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                AggSpec::Histogram {
                    field,
                    interval,
                    min_doc_count,
                    sub_aggs,
                }
            }
            "range" | "date_range" => {
                let p = as_obj(params, agg_type)?;
                let field = req_str(p, "field", agg_type)?;
                let arr = p
                    .get("ranges")
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| RsError::ParsingException(format!("{agg_type} missing 'ranges'")))?;
                let mut ranges = Vec::with_capacity(arr.len());
                for r in arr {
                    let ro = as_obj(r, "range item")?;
                    ranges.push(AggRangeDef {
                        key: ro.get("key").and_then(|v| v.as_str()).map(|s| s.to_string()),
                        from: ro
                            .get("from")
                            .and_then(parse_bound)
                            .and_then(|b| b.as_f64(now_ms, false)),
                        to: ro
                            .get("to")
                            .and_then(parse_bound)
                            .and_then(|b| b.as_f64(now_ms, false)),
                    });
                }
                if agg_type == "date_range" {
                    AggSpec::DateRange {
                        field,
                        ranges,
                        sub_aggs,
                    }
                } else {
                    AggSpec::Range {
                        field,
                        ranges,
                        sub_aggs,
                    }
                }
            }
            "filter" => AggSpec::Filter {
                filter: Box::new(parse_query(params)?),
                sub_aggs,
            },
            "filters" => {
                let p = as_obj(params, "filters")?;
                let fobj = as_obj(
                    p.get("filters")
                        .ok_or_else(|| RsError::ParsingException("filters agg missing 'filters'".into()))?,
                    "filters.filters",
                )?;
                let mut map = BTreeMap::new();
                for (k, qv) in fobj {
                    map.insert(k.clone(), parse_query(qv)?);
                }
                AggSpec::Filters {
                    filters: map,
                    sub_aggs,
                }
            }
            "missing" => {
                let p = as_obj(params, "missing")?;
                let field = req_str(p, "field", "missing")?;
                AggSpec::Missing { field, sub_aggs }
            }
            "composite" => {
                let p = as_obj(params, "composite")?;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                let after = p
                    .get("after")
                    .and_then(|v| v.as_object())
                    .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
                let src_arr = p
                    .get("sources")
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| RsError::ParsingException("composite missing 'sources'".into()))?;
                let mut sources = Vec::new();
                for item in src_arr {
                    if let Some(m) = item.as_object() {
                        if let Some((sname, def)) = m.iter().next() {
                            if let Some(t) = def.get("terms").and_then(|v| v.as_object()) {
                                sources.push(CompositeSource {
                                    name: sname.clone(),
                                    field: req_str(t, "field", "composite.terms")?,
                                    date_interval_ms: None,
                                });
                            } else if let Some(dh) =
                                def.get("date_histogram").and_then(|v| v.as_object())
                            {
                                let raw_iv = dh
                                    .get("fixed_interval")
                                    .or_else(|| dh.get("calendar_interval"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("1h");
                                let iv_ms = parse_duration_ms(raw_iv).ok_or_else(|| {
                                    RsError::ParsingException(format!(
                                        "invalid composite date_histogram interval [{raw_iv}]"
                                    ))
                                })?;
                                if iv_ms <= 0 {
                                    return Err(RsError::IllegalArgument(format!(
                                        "composite date_histogram interval [{raw_iv}] must be positive"
                                    )));
                                }
                                sources.push(CompositeSource {
                                    name: sname.clone(),
                                    field: req_str(dh, "field", "composite.date_histogram")?,
                                    date_interval_ms: Some(iv_ms),
                                });
                            }
                        }
                    }
                }
                AggSpec::Composite {
                    sources,
                    size,
                    after,
                    sub_aggs,
                }
            }
            "avg" => AggSpec::Avg {
                field: req_str(as_obj(params, "avg")?, "field", "avg")?,
            },
            "sum" => AggSpec::Sum {
                field: req_str(as_obj(params, "sum")?, "field", "sum")?,
            },
            "min" => AggSpec::Min {
                field: req_str(as_obj(params, "min")?, "field", "min")?,
            },
            "max" => AggSpec::Max {
                field: req_str(as_obj(params, "max")?, "field", "max")?,
            },
            "value_count" => AggSpec::ValueCount {
                field: req_str(as_obj(params, "value_count")?, "field", "value_count")?,
            },
            "stats" => AggSpec::Stats {
                field: req_str(as_obj(params, "stats")?, "field", "stats")?,
            },
            "extended_stats" => AggSpec::ExtendedStats {
                field: req_str(as_obj(params, "extended_stats")?, "field", "extended_stats")?,
            },
            "cardinality" => AggSpec::Cardinality {
                field: req_str(as_obj(params, "cardinality")?, "field", "cardinality")?,
            },
            "percentiles" => {
                let p = as_obj(params, "percentiles")?;
                let field = req_str(p, "field", "percentiles")?;
                let percents = p
                    .get("percents")
                    .and_then(|v| v.as_array())
                    .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
                    .unwrap_or_else(|| vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]);
                AggSpec::Percentiles { field, percents }
            }
            "percentile_ranks" => {
                let p = as_obj(params, "percentile_ranks")?;
                let field = req_str(p, "field", "percentile_ranks")?;
                let values = p
                    .get("values")
                    .and_then(|v| v.as_array())
                    .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
                    .unwrap_or_default();
                AggSpec::PercentileRanks { field, values }
            }
            "weighted_avg" => {
                let p = as_obj(params, "weighted_avg")?;
                let vf = req_str(
                    as_obj(
                        p.get("value")
                            .ok_or_else(|| RsError::ParsingException("weighted_avg missing 'value'".into()))?,
                        "weighted_avg.value",
                    )?,
                    "field",
                    "weighted_avg.value",
                )?;
                let wf = req_str(
                    as_obj(
                        p.get("weight")
                            .ok_or_else(|| RsError::ParsingException("weighted_avg missing 'weight'".into()))?,
                        "weighted_avg.weight",
                    )?,
                    "field",
                    "weighted_avg.weight",
                )?;
                AggSpec::WeightedAvg {
                    value_field: vf,
                    weight_field: wf,
                }
            }
            "ip_range" => {
                let p = as_obj(params, "ip_range")?;
                let field = req_str(p, "field", "ip_range")?;
                let arr = p
                    .get("ranges")
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| RsError::ParsingException("ip_range missing 'ranges'".into()))?;
                let mut ranges = Vec::with_capacity(arr.len());
                for r in arr {
                    let ro = as_obj(r, "ip_range item")?;
                    ranges.push(IpRangeDef {
                        key: ro.get("key").and_then(|v| v.as_str()).map(|s| s.to_string()),
                        mask: ro.get("mask").and_then(|v| v.as_str()).map(|s| s.to_string()),
                        from: ro.get("from").and_then(|v| v.as_str()).map(|s| s.to_string()),
                        to: ro.get("to").and_then(|v| v.as_str()).map(|s| s.to_string()),
                    });
                }
                AggSpec::IpRange {
                    field,
                    ranges,
                    sub_aggs,
                }
            }
            "geo_distance" => {
                let p = as_obj(params, "geo_distance")?;
                let field = req_str(p, "field", "geo_distance")?;
                let origin = GeoPoint::from_es_value(
                    p.get("origin")
                        .ok_or_else(|| RsError::ParsingException("geo_distance agg missing 'origin'".into()))?,
                )?;
                let unit = p
                    .get("unit")
                    .and_then(|v| v.as_str())
                    .unwrap_or("m")
                    .to_string();
                let arr = p
                    .get("ranges")
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| RsError::ParsingException("geo_distance agg missing 'ranges'".into()))?;
                let mut ranges = Vec::with_capacity(arr.len());
                for r in arr {
                    let ro = as_obj(r, "geo_distance range")?;
                    ranges.push(AggRangeDef {
                        key: ro.get("key").and_then(|v| v.as_str()).map(|s| s.to_string()),
                        from: ro.get("from").and_then(|v| v.as_f64()),
                        to: ro.get("to").and_then(|v| v.as_f64()),
                    });
                }
                AggSpec::GeoDistance {
                    field,
                    origin,
                    unit,
                    ranges,
                    sub_aggs,
                }
            }
            "geohash_grid" | "geotile_grid" => {
                let p = as_obj(params, agg_type)?;
                let field = req_str(p, "field", agg_type)?;
                let precision = p.get("precision").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(10_000) as usize;
                AggSpec::GeohashGrid {
                    field,
                    precision,
                    size,
                    sub_aggs,
                }
            }
            "global" => AggSpec::Global { sub_aggs },
            "nested" => {
                let p = as_obj(params, "nested agg")?;
                let path = req_str(p, "path", "nested agg")?;
                AggSpec::Nested { path, sub_aggs }
            }
            "reverse_nested" => AggSpec::ReverseNested { sub_aggs },
            "significant_terms" | "significant_text" => {
                let p = as_obj(params, agg_type)?;
                let field = req_str(p, "field", agg_type)?;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
                AggSpec::SignificantTerms {
                    field,
                    size,
                    sub_aggs,
                }
            }
            "sampler" | "diversified_sampler" => {
                let p = as_obj(params, agg_type)?;
                let shard_size = p
                    .get("shard_size")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(100) as usize;
                AggSpec::Sampler {
                    shard_size,
                    sub_aggs,
                }
            }
            "median_absolute_deviation" => AggSpec::MedianAbsoluteDeviation {
                field: req_str(as_obj(params, "median_absolute_deviation")?, "field", "median_absolute_deviation")?,
            },
            "string_stats" => AggSpec::StringStats {
                field: req_str(as_obj(params, "string_stats")?, "field", "string_stats")?,
            },
            "geo_bounds" => AggSpec::GeoBounds {
                field: req_str(as_obj(params, "geo_bounds")?, "field", "geo_bounds")?,
            },
            "geo_centroid" => AggSpec::GeoCentroid {
                field: req_str(as_obj(params, "geo_centroid")?, "field", "geo_centroid")?,
            },
            "top_metrics" => {
                let p = as_obj(params, "top_metrics")?;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(1) as usize;
                let sort = match p.get("sort") {
                    Some(sv) => parse_sort(sv)?,
                    None => Vec::new(),
                };
                let metrics = match p.get("metrics") {
                    Some(Value::Array(arr)) => arr
                        .iter()
                        .filter_map(|m| m.get("field").and_then(|v| v.as_str()).map(|s| s.to_string()))
                        .collect(),
                    Some(Value::Object(m)) => m
                        .get("field")
                        .and_then(|v| v.as_str())
                        .map(|s| vec![s.to_string()])
                        .unwrap_or_default(),
                    _ => Vec::new(),
                };
                AggSpec::TopMetrics {
                    size,
                    sort,
                    metrics,
                }
            }
            "scripted_metric" => {
                let p = as_obj(params, "scripted_metric")?;
                let init_script = p
                    .get("init_script")
                    .and_then(|v| ScriptSpec::from_es_json(v).ok());
                let map_script = ScriptSpec::from_es_json(
                    p.get("map_script")
                        .ok_or_else(|| RsError::ParsingException("scripted_metric missing 'map_script'".into()))?,
                )?;
                let combine_script = p
                    .get("combine_script")
                    .and_then(|v| ScriptSpec::from_es_json(v).ok());
                let reduce_script = p
                    .get("reduce_script")
                    .and_then(|v| ScriptSpec::from_es_json(v).ok());
                AggSpec::ScriptedMetric {
                    init_script,
                    map_script,
                    combine_script,
                    reduce_script,
                }
            }
            "bucket_script" => {
                let p = as_obj(params, "bucket_script")?;
                let bp = as_obj(
                    p.get("buckets_path")
                        .ok_or_else(|| RsError::ParsingException("bucket_script missing 'buckets_path'".into()))?,
                    "buckets_path",
                )?;
                let buckets_path: BTreeMap<String, String> = bp
                    .iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect();
                let script = ScriptSpec::from_es_json(
                    p.get("script")
                        .ok_or_else(|| RsError::ParsingException("bucket_script missing 'script'".into()))?,
                )?;
                AggSpec::Pipeline(PipelineAggSpec::BucketScript {
                    buckets_path,
                    script,
                })
            }
            "stats_bucket" => AggSpec::Pipeline(PipelineAggSpec::StatsBucket {
                buckets_path: req_str(as_obj(params, "stats_bucket")?, "buckets_path", "stats_bucket")?,
            }),
            "extended_stats_bucket" => AggSpec::Pipeline(PipelineAggSpec::ExtendedStatsBucket {
                buckets_path: req_str(
                    as_obj(params, "extended_stats_bucket")?,
                    "buckets_path",
                    "extended_stats_bucket",
                )?,
            }),
            "percentiles_bucket" => {
                let p = as_obj(params, "percentiles_bucket")?;
                let buckets_path = req_str(p, "buckets_path", "percentiles_bucket")?;
                let percents = p
                    .get("percents")
                    .and_then(|v| v.as_array())
                    .map(|arr| arr.iter().filter_map(|v| v.as_f64()).collect())
                    .unwrap_or_else(|| vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]);
                AggSpec::Pipeline(PipelineAggSpec::PercentilesBucket {
                    buckets_path,
                    percents,
                })
            }
            "serial_diff" => {
                let p = as_obj(params, "serial_diff")?;
                let buckets_path = req_str(p, "buckets_path", "serial_diff")?;
                let lag = p.get("lag").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
                AggSpec::Pipeline(PipelineAggSpec::SerialDiff { buckets_path, lag })
            }
            "moving_fn" | "moving_avg" => {
                let p = as_obj(params, agg_type)?;
                let buckets_path = req_str(p, "buckets_path", agg_type)?;
                let window = p.get("window").and_then(|v| v.as_u64()).unwrap_or(5).max(1) as usize;
                let script = p
                    .get("script")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                AggSpec::Pipeline(PipelineAggSpec::MovingFn {
                    buckets_path,
                    window,
                    script,
                })
            }
            "top_hits" => {
                let p = as_obj(params, "top_hits")?;
                let size = p.get("size").and_then(|v| v.as_u64()).unwrap_or(3) as usize;
                let sort = match p.get("sort") {
                    Some(sv) => parse_sort(sv)?,
                    None => Vec::new(),
                };
                AggSpec::TopHits { size, sort }
            }
            // ---------- Pipeline Aggregations ----------
            "bucket_sort" => {
                let p = as_obj(params, "bucket_sort")?;
                let sort = match p.get("sort") {
                    Some(sv) => parse_sort(sv)?,
                    None => Vec::new(),
                };
                let from = p.get("from").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
                let size = p.get("size").and_then(|v| v.as_u64()).map(|u| u as usize);
                AggSpec::Pipeline(PipelineAggSpec::BucketSort { sort, from, size })
            }
            "bucket_selector" => {
                let p = as_obj(params, "bucket_selector")?;
                let bp = as_obj(
                    p.get("buckets_path")
                        .ok_or_else(|| RsError::ParsingException("bucket_selector missing 'buckets_path'".into()))?,
                    "buckets_path",
                )?;
                let buckets_path: BTreeMap<String, String> = bp
                    .iter()
                    .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                    .collect();
                let script = ScriptSpec::from_es_json(
                    p.get("script")
                        .ok_or_else(|| RsError::ParsingException("bucket_selector missing 'script'".into()))?,
                )?;
                AggSpec::Pipeline(PipelineAggSpec::BucketSelector {
                    buckets_path,
                    script,
                })
            }
            "sum_bucket" => AggSpec::Pipeline(PipelineAggSpec::SumBucket {
                buckets_path: req_str(as_obj(params, "sum_bucket")?, "buckets_path", "sum_bucket")?,
            }),
            "avg_bucket" => AggSpec::Pipeline(PipelineAggSpec::AvgBucket {
                buckets_path: req_str(as_obj(params, "avg_bucket")?, "buckets_path", "avg_bucket")?,
            }),
            "min_bucket" => AggSpec::Pipeline(PipelineAggSpec::MinBucket {
                buckets_path: req_str(as_obj(params, "min_bucket")?, "buckets_path", "min_bucket")?,
            }),
            "max_bucket" => AggSpec::Pipeline(PipelineAggSpec::MaxBucket {
                buckets_path: req_str(as_obj(params, "max_bucket")?, "buckets_path", "max_bucket")?,
            }),
            "cumulative_sum" => AggSpec::Pipeline(PipelineAggSpec::CumulativeSum {
                buckets_path: req_str(
                    as_obj(params, "cumulative_sum")?,
                    "buckets_path",
                    "cumulative_sum",
                )?,
            }),
            "derivative" => AggSpec::Pipeline(PipelineAggSpec::Derivative {
                buckets_path: req_str(as_obj(params, "derivative")?, "buckets_path", "derivative")?,
            }),
            other => {
                return Err(RsError::ParsingException(format!(
                    "unsupported aggregation type [{other}]"
                )));
            }
        };
        out.insert(agg_name.clone(), spec);
    }
    Ok(out)
}

fn req_str(map: &serde_json::Map<String, Value>, key: &str, ctx: &str) -> Result<String> {
    map.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| RsError::ParsingException(format!("[{ctx}] missing string '{key}'")))
}

#[cfg(test)]
#[path = "dsl_tests.rs"]
mod dsl_tests;
