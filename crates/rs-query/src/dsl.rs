use chrono::Utc;
use rs_common::{Result, RsError};
use rs_schema::{ScriptSpec, parse_date_math, parse_date_to_millis, parse_duration_ms};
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
    MultiMatch {
        query: String,
        fields: Vec<(String, f32)>,
        operator: MatchOperator,
        is_phrase: bool,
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
        boost_mode: String, // "multiply" | "replace" | "sum" | "avg" | "max" | "min"
    },
    Nested {
        path: String,
        query: Box<QueryNode>,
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
pub struct SortSpec {
    pub field: String,
    pub order: SortOrder,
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
    CumulativeSum {
        buckets_path: String,
    },
    Derivative {
        buckets_path: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggSpec {
    Terms {
        field: String,
        size: usize,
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
    TopHits {
        size: usize,
        sort: Vec<SortSpec>,
    },
    Pipeline(PipelineAggSpec),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchRequest {
    pub query: QueryNode,
    pub has_explicit_query: bool,
    pub knn: Option<KnnRequest>,
    pub rank_rrf: Option<RrfSpec>,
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
    pub profile: bool,
    pub now_ms: i64,
}

impl Default for SearchRequest {
    fn default() -> Self {
        Self {
            query: QueryNode::MatchAll { boost: 1.0 },
            has_explicit_query: false,
            knn: None,
            rank_rrf: None,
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
            let knn_obj = if let Some(arr) = knn_v.as_array() {
                arr.first()
            } else {
                Some(knn_v)
            };
            if let Some(kv) = knn_obj {
                req.knn = Some(parse_knn(kv)?);
            }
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
        if let Some(from) = obj.get("from").and_then(|v| v.as_u64()) {
            req.from = from as usize;
        }
        if let Some(size) = obj.get("size").and_then(|v| v.as_u64()) {
            req.size = size as usize;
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
            req.track_total_hits = match tth {
                Value::Bool(b) => *b,
                Value::Number(n) => n.as_u64().unwrap_or(10_000) > 0,
                _ => true,
            };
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
    let k = map.get("k").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
    let num_candidates = map
        .get("num_candidates")
        .and_then(|v| v.as_u64())
        .unwrap_or((k * 4).max(50) as u64) as usize;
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
            let is_phrase = matches!(
                map.get("type").and_then(|v| v.as_str()),
                Some("phrase") | Some("phrase_prefix")
            );
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::MultiMatch {
                query,
                fields,
                operator,
                is_phrase,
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
            let field_value_factor = if let Some(fvf) = map.get("field_value_factor").and_then(|v| v.as_object()) {
                Some(FieldValueFactor {
                    field: req_str(fvf, "field", "field_value_factor")?,
                    factor: fvf.get("factor").and_then(|v| v.as_f64()).unwrap_or(1.0),
                    modifier: fvf
                        .get("modifier")
                        .and_then(|v| v.as_str())
                        .unwrap_or("none")
                        .to_string(),
                    missing: fvf.get("missing").and_then(|v| v.as_f64()).unwrap_or(1.0),
                })
            } else {
                None
            };
            let script_score = if let Some(ss) = map.get("script_score") {
                let s = ss.get("script").unwrap_or(ss);
                Some(ScriptSpec::from_es_json(s)?)
            } else {
                None
            };
            let weight = map.get("weight").and_then(|v| v.as_f64()).map(|f| f as f32);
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
                boost_mode,
            })
        }
        "nested" => {
            let map = as_obj(body, "nested")?;
            let path = req_str(map, "path", "nested")?;
            let q = map
                .get("query")
                .ok_or_else(|| RsError::ParsingException("nested query missing 'query'".into()))?;
            let boost = map.get("boost").and_then(|v| v.as_f64()).unwrap_or(1.0) as f32;
            Ok(QueryNode::Nested {
                path,
                query: Box::new(parse_query(q)?),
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
                });
            }
            Value::Object(map) => {
                for (field, spec) in map {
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
    Some(HighlightSpec {
        fields,
        pre_tag,
        post_tag,
        fragment_size,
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
                AggSpec::Terms {
                    field,
                    size,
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
                let min_doc_count = p.get("min_doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                AggSpec::DateHistogram {
                    field,
                    interval_ms: interval_ms.max(1),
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
                if interval <= 0.0 {
                    return Err(RsError::IllegalArgument("histogram interval must be > 0".into()));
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
                            .and_then(|b| b.as_f64(now_ms, true)),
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
                                sources.push(CompositeSource {
                                    name: sname.clone(),
                                    field: req_str(dh, "field", "composite.date_histogram")?,
                                    date_interval_ms: Some(parse_duration_ms(raw_iv).unwrap_or(3_600_000)),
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
