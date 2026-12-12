use crate::dsl::{AggRangeDef, AggSpec, CompositeSource, PipelineAggSpec, SortOrder, SortSpec};
use crate::sketches::{HllSketch, QuantileDigest};
use chrono::DateTime;
use hashbrown::HashMap;
use roaring::RoaringBitmap;
use rs_common::{DocId, simd_stats_f64};
use rs_schema::{IndexMapping, eval_bool_expr};
use rs_storage::SegmentReader;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const BATCH_SIZE: usize = 4096;

/// Composable, serializable intermediate aggregation state for parallel segment & multi-node merging.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggState {
    Terms {
        size: usize,
        buckets: HashMap<String, (u64, BTreeMap<String, AggState>)>,
    },
    MultiTerms {
        size: usize,
        buckets: HashMap<Vec<String>, (u64, BTreeMap<String, AggState>)>,
    },
    DateHistogram {
        interval_ms: i64,
        min_doc_count: u64,
        buckets: BTreeMap<i64, (u64, BTreeMap<String, AggState>)>,
    },
    AutoDateHistogram {
        target_buckets: usize,
        min_ts: i64,
        max_ts: i64,
        /// Raw timestamps aggregated into fine-grained 1-minute or exact buckets before adaptive re-binning
        raw_buckets: BTreeMap<i64, (u64, BTreeMap<String, AggState>)>,
    },
    Histogram {
        interval: f64,
        min_doc_count: u64,
        buckets: BTreeMap<i64, (u64, BTreeMap<String, AggState>)>,
    },
    Range {
        is_date: bool,
        defs: Vec<AggRangeDef>,
        buckets: Vec<(u64, BTreeMap<String, AggState>)>,
    },
    Filter {
        doc_count: u64,
        sub_aggs: BTreeMap<String, AggState>,
    },
    Filters {
        buckets: BTreeMap<String, (u64, BTreeMap<String, AggState>)>,
    },
    Missing {
        doc_count: u64,
        sub_aggs: BTreeMap<String, AggState>,
    },
    Composite {
        sources: Vec<CompositeSource>,
        size: usize,
        after: Option<BTreeMap<String, Value>>,
        buckets: BTreeMap<Vec<String>, (u64, BTreeMap<String, AggState>)>,
    },
    MetricStats {
        kind: MetricKind,
        count: u64,
        sum: f64,
        sum_of_squares: f64,
        min: f64,
        max: f64,
    },
    WeightedAvg {
        weighted_sum: f64,
        weight_sum: f64,
    },
    Cardinality {
        hll: HllSketch,
    },
    Percentiles {
        percents: Vec<f64>,
        digest: QuantileDigest,
    },
    PercentileRanks {
        values: Vec<f64>,
        digest: QuantileDigest,
    },
    TopHits {
        size: usize,
        sort: Vec<SortSpec>,
        total: u64,
        /// `(sort_key_num, index_name, doc_id, source_json)`
        hits: Vec<(f64, String, String, Value)>,
    },
    Pipeline(PipelineAggSpec),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetricKind {
    Avg,
    Sum,
    Min,
    Max,
    ValueCount,
    Stats,
    ExtendedStats,
}

impl AggState {
    pub fn empty_from_spec(spec: &AggSpec) -> Self {
        match spec {
            AggSpec::Terms { size, .. } => AggState::Terms {
                size: *size,
                buckets: HashMap::new(),
            },
            AggSpec::MultiTerms { size, .. } => AggState::MultiTerms {
                size: *size,
                buckets: HashMap::new(),
            },
            AggSpec::DateHistogram {
                interval_ms,
                min_doc_count,
                ..
            } => AggState::DateHistogram {
                interval_ms: *interval_ms,
                min_doc_count: *min_doc_count,
                buckets: BTreeMap::new(),
            },
            AggSpec::AutoDateHistogram { target_buckets, .. } => AggState::AutoDateHistogram {
                target_buckets: *target_buckets,
                min_ts: i64::MAX,
                max_ts: i64::MIN,
                raw_buckets: BTreeMap::new(),
            },
            AggSpec::Histogram {
                interval,
                min_doc_count,
                ..
            } => AggState::Histogram {
                interval: *interval,
                min_doc_count: *min_doc_count,
                buckets: BTreeMap::new(),
            },
            AggSpec::Range {
                ranges, sub_aggs, ..
            } => AggState::Range {
                is_date: false,
                defs: ranges.clone(),
                buckets: ranges.iter().map(|_| (0, empty_agg_map(sub_aggs))).collect(),
            },
            AggSpec::DateRange {
                ranges, sub_aggs, ..
            } => AggState::Range {
                is_date: true,
                defs: ranges.clone(),
                buckets: ranges.iter().map(|_| (0, empty_agg_map(sub_aggs))).collect(),
            },
            AggSpec::Filter { sub_aggs, .. } => AggState::Filter {
                doc_count: 0,
                sub_aggs: empty_agg_map(sub_aggs),
            },
            AggSpec::Filters {
                filters, sub_aggs, ..
            } => AggState::Filters {
                buckets: filters
                    .keys()
                    .map(|k| (k.clone(), (0, empty_agg_map(sub_aggs))))
                    .collect(),
            },
            AggSpec::Missing { sub_aggs, .. } => AggState::Missing {
                doc_count: 0,
                sub_aggs: empty_agg_map(sub_aggs),
            },
            AggSpec::Composite {
                sources,
                size,
                after,
                ..
            } => AggState::Composite {
                sources: sources.clone(),
                size: *size,
                after: after.clone(),
                buckets: BTreeMap::new(),
            },
            AggSpec::Avg { .. } => new_metric(MetricKind::Avg),
            AggSpec::Sum { .. } => new_metric(MetricKind::Sum),
            AggSpec::Min { .. } => new_metric(MetricKind::Min),
            AggSpec::Max { .. } => new_metric(MetricKind::Max),
            AggSpec::ValueCount { .. } => new_metric(MetricKind::ValueCount),
            AggSpec::Stats { .. } => new_metric(MetricKind::Stats),
            AggSpec::ExtendedStats { .. } => new_metric(MetricKind::ExtendedStats),
            AggSpec::WeightedAvg { .. } => AggState::WeightedAvg {
                weighted_sum: 0.0,
                weight_sum: 0.0,
            },
            AggSpec::Cardinality { .. } => AggState::Cardinality {
                hll: HllSketch::new(),
            },
            AggSpec::Percentiles { percents, .. } => AggState::Percentiles {
                percents: percents.clone(),
                digest: QuantileDigest::new(),
            },
            AggSpec::PercentileRanks { values, .. } => AggState::PercentileRanks {
                values: values.clone(),
                digest: QuantileDigest::new(),
            },
            AggSpec::TopHits { size, sort } => AggState::TopHits {
                size: *size,
                sort: sort.clone(),
                total: 0,
                hits: Vec::new(),
            },
            AggSpec::Pipeline(p) => AggState::Pipeline(p.clone()),
        }
    }

    pub fn merge_from(&mut self, other: AggState) {
        match (self, other) {
            (AggState::Terms { buckets: a, .. }, AggState::Terms { buckets: b, .. }) => {
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (
                AggState::MultiTerms { buckets: a, .. },
                AggState::MultiTerms { buckets: b, .. },
            ) => {
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (
                AggState::DateHistogram { buckets: a, .. },
                AggState::DateHistogram { buckets: b, .. },
            )
            | (AggState::Histogram { buckets: a, .. }, AggState::Histogram { buckets: b, .. }) => {
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (
                AggState::AutoDateHistogram {
                    min_ts: mina,
                    max_ts: maxa,
                    raw_buckets: a,
                    ..
                },
                AggState::AutoDateHistogram {
                    min_ts: minb,
                    max_ts: maxb,
                    raw_buckets: b,
                    ..
                },
            ) => {
                if minb < *mina {
                    *mina = minb;
                }
                if maxb > *maxa {
                    *maxa = maxb;
                }
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (AggState::Range { buckets: a, .. }, AggState::Range { buckets: b, .. }) => {
                for ((ca, sa), (cb, sb)) in a.iter_mut().zip(b.into_iter()) {
                    *ca += cb;
                    merge_agg_maps(sa, sb);
                }
            }
            (
                AggState::Filter {
                    doc_count: ca,
                    sub_aggs: sa,
                },
                AggState::Filter {
                    doc_count: cb,
                    sub_aggs: sb,
                },
            )
            | (
                AggState::Missing {
                    doc_count: ca,
                    sub_aggs: sa,
                },
                AggState::Missing {
                    doc_count: cb,
                    sub_aggs: sb,
                },
            ) => {
                *ca += cb;
                merge_agg_maps(sa, sb);
            }
            (AggState::Filters { buckets: a }, AggState::Filters { buckets: b }) => {
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (AggState::Composite { buckets: a, .. }, AggState::Composite { buckets: b, .. }) => {
                for (k, (cnt, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((cnt_a, sub_a)) => {
                            *cnt_a += cnt;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (cnt, sub_b));
                        }
                    }
                }
            }
            (
                AggState::MetricStats {
                    count: ca,
                    sum: sa,
                    sum_of_squares: ssq_a,
                    min: min_a,
                    max: max_a,
                    ..
                },
                AggState::MetricStats {
                    count: cb,
                    sum: sb,
                    sum_of_squares: ssq_b,
                    min: min_b,
                    max: max_b,
                    ..
                },
            ) => {
                if cb > 0 {
                    *ca += cb;
                    *sa += sb;
                    *ssq_a += ssq_b;
                    if min_b < *min_a {
                        *min_a = min_b;
                    }
                    if max_b > *max_a {
                        *max_a = max_b;
                    }
                }
            }
            (
                AggState::WeightedAvg {
                    weighted_sum: wsa,
                    weight_sum: wa,
                },
                AggState::WeightedAvg {
                    weighted_sum: wsb,
                    weight_sum: wb,
                },
            ) => {
                *wsa += wsb;
                *wa += wb;
            }
            (AggState::Cardinality { hll: a }, AggState::Cardinality { hll: b }) => {
                a.merge_from(&b);
            }
            (AggState::Percentiles { digest: a, .. }, AggState::Percentiles { digest: b, .. })
            | (
                AggState::PercentileRanks { digest: a, .. },
                AggState::PercentileRanks { digest: b, .. },
            ) => {
                a.merge_from(&b);
            }
            (
                AggState::TopHits {
                    size,
                    sort,
                    total: ta,
                    hits: ha,
                },
                AggState::TopHits {
                    total: tb,
                    hits: hb,
                    ..
                },
            ) => {
                *ta += tb;
                ha.extend(hb);
                let desc = sort
                    .first()
                    .map(|s| s.order == SortOrder::Desc)
                    .unwrap_or(true);
                ha.sort_by(|x, y| {
                    let ord = x.0.partial_cmp(&y.0).unwrap_or(std::cmp::Ordering::Equal);
                    if desc { ord.reverse() } else { ord }
                });
                ha.truncate(*size);
            }
            _ => {}
        }
    }

    pub fn to_es_json(&self) -> Value {
        match self {
            AggState::Terms { size, buckets } => {
                let mut sorted: Vec<(&String, &(u64, BTreeMap<String, AggState>))> =
                    buckets.iter().collect();
                sorted.sort_by(|a, b| b.1.0.cmp(&a.1.0).then_with(|| a.0.cmp(b.0)));

                let total_docs: u64 = sorted.iter().map(|(_, (c, _))| *c).sum();
                let mut out_buckets: Vec<Map<String, Value>> = sorted
                    .iter()
                    .take(*size)
                    .map(|(k, (cnt, sub))| {
                        let mut m = Map::new();
                        m.insert("key".into(), json!(k));
                        m.insert("doc_count".into(), json!(cnt));
                        for (sn, sv) in sub {
                            if !matches!(sv, AggState::Pipeline(_)) {
                                m.insert(sn.clone(), sv.to_es_json());
                            }
                        }
                        m
                    })
                    .collect();

                if let Some((_, (_, first_sub))) = sorted.first() {
                    apply_bucket_pipelines(&mut out_buckets, first_sub);
                }

                let shown_docs: u64 = out_buckets
                    .iter()
                    .filter_map(|b| b.get("doc_count").and_then(|v| v.as_u64()))
                    .sum();
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": total_docs.saturating_sub(shown_docs),
                    "buckets": out_buckets.into_iter().map(Value::Object).collect::<Vec<_>>()
                })
            }
            AggState::MultiTerms { size, buckets } => {
                let mut sorted: Vec<(&Vec<String>, &(u64, BTreeMap<String, AggState>))> =
                    buckets.iter().collect();
                sorted.sort_by(|a, b| b.1.0.cmp(&a.1.0).then_with(|| a.0.cmp(b.0)));
                let mut out_buckets: Vec<Map<String, Value>> = sorted
                    .iter()
                    .take(*size)
                    .map(|(k, (cnt, sub))| {
                        let mut m = Map::new();
                        m.insert("key".into(), json!(k));
                        m.insert("key_as_string".into(), json!(k.join("|")));
                        m.insert("doc_count".into(), json!(cnt));
                        for (sn, sv) in sub {
                            if !matches!(sv, AggState::Pipeline(_)) {
                                m.insert(sn.clone(), sv.to_es_json());
                            }
                        }
                        m
                    })
                    .collect();
                if let Some((_, (_, first_sub))) = sorted.first() {
                    apply_bucket_pipelines(&mut out_buckets, first_sub);
                }
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": 0,
                    "buckets": out_buckets.into_iter().map(Value::Object).collect::<Vec<_>>()
                })
            }
            AggState::DateHistogram {
                interval_ms,
                min_doc_count,
                buckets,
            } => {
                let mut out: Vec<Map<String, Value>> = Vec::new();
                if let (Some((&first_k, _)), Some((&last_k, _))) =
                    (buckets.first_key_value(), buckets.last_key_value())
                {
                    if *min_doc_count == 0 && *interval_ms > 0 {
                        let steps = ((last_k - first_k) / *interval_ms).min(10_000);
                        for i in 0..=steps {
                            let k = first_k + i * *interval_ms;
                            let (cnt, sub_opt) = buckets
                                .get(&k)
                                .map(|(c, s)| (*c, Some(s)))
                                .unwrap_or((0, None));
                            out.push(date_bucket_map(k, cnt, sub_opt));
                        }
                    } else {
                        for (&k, (cnt, sub)) in buckets {
                            if *cnt >= *min_doc_count {
                                out.push(date_bucket_map(k, *cnt, Some(sub)));
                            }
                        }
                    }
                    if let Some((_, (_, first_sub))) = buckets.iter().next() {
                        apply_bucket_pipelines(&mut out, first_sub);
                    }
                }
                json!({ "buckets": out.into_iter().map(Value::Object).collect::<Vec<_>>() })
            }
            AggState::AutoDateHistogram {
                target_buckets,
                min_ts,
                max_ts,
                raw_buckets,
            } => {
                if raw_buckets.is_empty() || *min_ts > *max_ts {
                    return json!({ "buckets": [], "interval": "1m" });
                }
                let span = (*max_ts - *min_ts).max(1);
                let candidates: &[(i64, &str)] = &[
                    (1_000, "1s"),
                    (10_000, "10s"),
                    (60_000, "1m"),
                    (300_000, "5m"),
                    (900_000, "15m"),
                    (3_600_000, "1h"),
                    (10_800_000, "3h"),
                    (86_400_000, "1d"),
                    (604_800_000, "7d"),
                ];
                let desired = (span / (*target_buckets as i64).max(1)).max(1);
                let &(iv_ms, iv_label) = candidates
                    .iter()
                    .find(|&&(ms, _)| ms >= desired)
                    .unwrap_or(&candidates[candidates.len() - 1]);
                let mut rebinned: BTreeMap<i64, (u64, BTreeMap<String, AggState>)> = BTreeMap::new();
                for (&ts, (cnt, sub)) in raw_buckets {
                    let k = ts.div_euclid(iv_ms) * iv_ms;
                    match rebinned.get_mut(&k) {
                        Some((c, s)) => {
                            *c += cnt;
                            merge_agg_maps(s, sub.clone());
                        }
                        None => {
                            rebinned.insert(k, (*cnt, sub.clone()));
                        }
                    }
                }
                let out: Vec<Value> = rebinned
                    .iter()
                    .map(|(&k, (c, s))| Value::Object(date_bucket_map(k, *c, Some(s))))
                    .collect();
                json!({ "buckets": out, "interval": iv_label })
            }
            AggState::Histogram {
                interval,
                min_doc_count,
                buckets,
            } => {
                let mut out: Vec<Map<String, Value>> = Vec::new();
                for (&bucket_idx, (cnt, sub)) in buckets {
                    if *cnt < *min_doc_count {
                        continue;
                    }
                    let mut m = Map::new();
                    m.insert("key".into(), json!(bucket_idx as f64 * *interval));
                    m.insert("doc_count".into(), json!(cnt));
                    for (sn, sv) in sub {
                        if !matches!(sv, AggState::Pipeline(_)) {
                            m.insert(sn.clone(), sv.to_es_json());
                        }
                    }
                    out.push(m);
                }
                if let Some((_, (_, first_sub))) = buckets.iter().next() {
                    apply_bucket_pipelines(&mut out, first_sub);
                }
                json!({ "buckets": out.into_iter().map(Value::Object).collect::<Vec<_>>() })
            }
            AggState::Range {
                is_date,
                defs,
                buckets,
            } => {
                let out: Vec<Value> = defs
                    .iter()
                    .zip(buckets.iter())
                    .map(|(def, (cnt, sub))| {
                        let key = def.key.clone().unwrap_or_else(|| {
                            format!(
                                "{}-{}",
                                def.from.map(|f| f.to_string()).unwrap_or_else(|| "*".into()),
                                def.to.map(|t| t.to_string()).unwrap_or_else(|| "*".into())
                            )
                        });
                        let mut m = Map::new();
                        m.insert("key".into(), json!(key));
                        if let Some(f) = def.from {
                            m.insert("from".into(), json!(f));
                            if *is_date {
                                if let Some(dt) = DateTime::from_timestamp_millis(f as i64) {
                                    m.insert("from_as_string".into(), json!(dt.to_rfc3339()));
                                }
                            }
                        }
                        if let Some(t) = def.to {
                            m.insert("to".into(), json!(t));
                            if *is_date {
                                if let Some(dt) = DateTime::from_timestamp_millis(t as i64) {
                                    m.insert("to_as_string".into(), json!(dt.to_rfc3339()));
                                }
                            }
                        }
                        m.insert("doc_count".into(), json!(cnt));
                        for (sn, sv) in sub {
                            if !matches!(sv, AggState::Pipeline(_)) {
                                m.insert(sn.clone(), sv.to_es_json());
                            }
                        }
                        Value::Object(m)
                    })
                    .collect();
                json!({ "buckets": out })
            }
            AggState::Filter {
                doc_count,
                sub_aggs,
            }
            | AggState::Missing {
                doc_count,
                sub_aggs,
            } => {
                let mut m = Map::new();
                m.insert("doc_count".into(), json!(doc_count));
                for (sn, sv) in sub_aggs {
                    if !matches!(sv, AggState::Pipeline(_)) {
                        m.insert(sn.clone(), sv.to_es_json());
                    }
                }
                Value::Object(m)
            }
            AggState::Filters { buckets } => {
                let mut out = Map::new();
                for (name, (cnt, sub)) in buckets {
                    let mut m = Map::new();
                    m.insert("doc_count".into(), json!(cnt));
                    for (sn, sv) in sub {
                        if !matches!(sv, AggState::Pipeline(_)) {
                            m.insert(sn.clone(), sv.to_es_json());
                        }
                    }
                    out.insert(name.clone(), Value::Object(m));
                }
                json!({ "buckets": Value::Object(out) })
            }
            AggState::Composite {
                sources,
                size,
                after,
                buckets,
            } => {
                let after_vec: Option<Vec<String>> = after.as_ref().map(|a| {
                    sources
                        .iter()
                        .map(|s| {
                            a.get(&s.name)
                                .map(|v| match v {
                                    Value::String(st) => st.clone(),
                                    other => other.to_string(),
                                })
                                .unwrap_or_default()
                        })
                        .collect()
                });
                let mut out = Vec::new();
                let mut last_key_obj: Option<Map<String, Value>> = None;
                for (key_vec, (cnt, sub)) in buckets {
                    if let Some(ref av) = after_vec {
                        if key_vec <= av {
                            continue;
                        }
                    }
                    let mut key_obj = Map::new();
                    for (src, val_str) in sources.iter().zip(key_vec.iter()) {
                        if src.date_interval_ms.is_some() {
                            if let Ok(ts) = val_str.parse::<i64>() {
                                key_obj.insert(src.name.clone(), json!(ts));
                            } else {
                                key_obj.insert(src.name.clone(), json!(val_str));
                            }
                        } else {
                            key_obj.insert(src.name.clone(), json!(val_str));
                        }
                    }
                    last_key_obj = Some(key_obj.clone());
                    let mut m = Map::new();
                    m.insert("key".into(), Value::Object(key_obj));
                    m.insert("doc_count".into(), json!(cnt));
                    for (sn, sv) in sub {
                        if !matches!(sv, AggState::Pipeline(_)) {
                            m.insert(sn.clone(), sv.to_es_json());
                        }
                    }
                    out.push(Value::Object(m));
                    if out.len() >= *size {
                        break;
                    }
                }
                let mut root = Map::new();
                if let Some(ak) = last_key_obj {
                    root.insert("after_key".into(), Value::Object(ak));
                }
                root.insert("buckets".into(), Value::Array(out));
                Value::Object(root)
            }
            AggState::MetricStats {
                kind,
                count,
                sum,
                sum_of_squares,
                min,
                max,
            } => {
                let c = *count;
                match kind {
                    MetricKind::ValueCount => json!({ "value": c }),
                    MetricKind::Sum => json!({ "value": sum }),
                    MetricKind::Avg => {
                        if c == 0 {
                            json!({ "value": Value::Null })
                        } else {
                            json!({ "value": sum / c as f64 })
                        }
                    }
                    MetricKind::Min => {
                        if c == 0 {
                            json!({ "value": Value::Null })
                        } else {
                            json!({ "value": min })
                        }
                    }
                    MetricKind::Max => {
                        if c == 0 {
                            json!({ "value": Value::Null })
                        } else {
                            json!({ "value": max })
                        }
                    }
                    MetricKind::Stats => {
                        if c == 0 {
                            json!({
                                "count": 0, "min": Value::Null, "max": Value::Null,
                                "avg": Value::Null, "sum": 0.0
                            })
                        } else {
                            json!({
                                "count": c, "min": min, "max": max,
                                "avg": sum / c as f64, "sum": sum
                            })
                        }
                    }
                    MetricKind::ExtendedStats => {
                        if c == 0 {
                            json!({
                                "count": 0, "min": Value::Null, "max": Value::Null,
                                "avg": Value::Null, "sum": 0.0, "sum_of_squares": Value::Null,
                                "variance": Value::Null, "std_deviation": Value::Null
                            })
                        } else {
                            let avg = sum / c as f64;
                            let var = ((sum_of_squares / c as f64) - avg * avg).max(0.0);
                            let std_dev = var.sqrt();
                            json!({
                                "count": c, "min": min, "max": max,
                                "avg": avg, "sum": sum, "sum_of_squares": sum_of_squares,
                                "variance": var, "std_deviation": std_dev,
                                "std_deviation_bounds": {
                                    "upper": avg + 2.0 * std_dev,
                                    "lower": avg - 2.0 * std_dev
                                }
                            })
                        }
                    }
                }
            }
            AggState::WeightedAvg {
                weighted_sum,
                weight_sum,
            } => {
                if *weight_sum == 0.0 {
                    json!({ "value": Value::Null })
                } else {
                    json!({ "value": weighted_sum / weight_sum })
                }
            }
            AggState::Cardinality { hll } => json!({ "value": hll.estimate() }),
            AggState::Percentiles { percents, digest } => {
                let mut d = digest.clone();
                let mut values = Map::new();
                for &p in percents {
                    let key = format!("{p:.1}");
                    match d.percentile(p) {
                        Some(v) => values.insert(key, json!(v)),
                        None => values.insert(key, Value::Null),
                    };
                }
                json!({ "values": Value::Object(values) })
            }
            AggState::PercentileRanks { values, digest } => {
                let mut d = digest.clone();
                let mut out = Map::new();
                for &v in values {
                    let key = format!("{v:.1}");
                    match d.percentile_rank(v) {
                        Some(rank) => out.insert(key, json!(rank)),
                        None => out.insert(key, Value::Null),
                    };
                }
                json!({ "values": Value::Object(out) })
            }
            AggState::TopHits { total, hits, .. } => {
                let hit_vals: Vec<Value> = hits
                    .iter()
                    .map(|(score, idx, id, src)| {
                        json!({
                            "_index": idx,
                            "_id": id,
                            "_score": score,
                            "_source": src
                        })
                    })
                    .collect();
                json!({
                    "hits": {
                        "total": { "value": total, "relation": "eq" },
                        "max_score": hits.first().map(|h| h.0),
                        "hits": hit_vals
                    }
                })
            }
            AggState::Pipeline(_) => json!({}),
        }
    }
}

/// Applies sibling pipeline aggregations (`sum_bucket`, `avg_bucket`, `min_bucket`, `max_bucket`)
/// over finalized top-level aggregation JSON outputs.
pub fn finalize_aggs_with_pipelines(states: &BTreeMap<String, AggState>) -> BTreeMap<String, Value> {
    let mut out: BTreeMap<String, Value> = states
        .iter()
        .filter(|(_, s)| !matches!(s, AggState::Pipeline(_)))
        .map(|(k, s)| (k.clone(), s.to_es_json()))
        .collect();

    for (name, state) in states {
        let AggState::Pipeline(pipe) = state else {
            continue;
        };
        let (path, mode) = match pipe {
            PipelineAggSpec::SumBucket { buckets_path } => (buckets_path.as_str(), "sum"),
            PipelineAggSpec::AvgBucket { buckets_path } => (buckets_path.as_str(), "avg"),
            PipelineAggSpec::MinBucket { buckets_path } => (buckets_path.as_str(), "min"),
            PipelineAggSpec::MaxBucket { buckets_path } => (buckets_path.as_str(), "max"),
            _ => continue,
        };
        let vals = resolve_sibling_bucket_values(&out, path);
        let result = if vals.is_empty() {
            json!({ "value": Value::Null })
        } else {
            match mode {
                "sum" => json!({ "value": vals.iter().sum::<f64>() }),
                "avg" => json!({ "value": vals.iter().sum::<f64>() / vals.len() as f64 }),
                "min" => json!({ "value": vals.iter().copied().fold(f64::INFINITY, f64::min) }),
                "max" => json!({ "value": vals.iter().copied().fold(f64::NEG_INFINITY, f64::max) }),
                _ => json!({ "value": Value::Null }),
            }
        };
        out.insert(name.clone(), result);
    }

    out
}

fn resolve_sibling_bucket_values(aggs_json: &BTreeMap<String, Value>, path: &str) -> Vec<f64> {
    let Some((agg_name, metric_path)) = path.split_once('>') else {
        return Vec::new();
    };
    let Some(parent) = aggs_json.get(agg_name.trim()) else {
        return Vec::new();
    };
    let Some(buckets) = parent.get("buckets").and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    buckets
        .iter()
        .filter_map(|b| extract_bucket_metric(b, metric_path.trim()))
        .collect()
}

fn extract_bucket_metric(bucket: &Value, path: &str) -> Option<f64> {
    if path == "_count" {
        return bucket.get("doc_count").and_then(|v| v.as_f64());
    }
    let mut cur = bucket;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    cur.as_f64().or_else(|| cur.get("value").and_then(|v| v.as_f64()))
}

/// Applies parent-scoped pipeline aggs (`cumulative_sum`, `derivative`, `bucket_selector`, `bucket_sort`).
fn apply_bucket_pipelines(
    buckets: &mut Vec<Map<String, Value>>,
    sub_specs: &BTreeMap<String, AggState>,
) {
    // 1. cumulative_sum & derivative
    for (name, st) in sub_specs {
        match st {
            AggState::Pipeline(PipelineAggSpec::CumulativeSum { buckets_path }) => {
                let mut acc = 0.0f64;
                for b in buckets.iter_mut() {
                    let v = extract_bucket_metric(&Value::Object(b.clone()), buckets_path)
                        .unwrap_or(0.0);
                    acc += v;
                    b.insert(name.clone(), json!({ "value": acc }));
                }
            }
            AggState::Pipeline(PipelineAggSpec::Derivative { buckets_path }) => {
                let mut prev: Option<f64> = None;
                for b in buckets.iter_mut() {
                    let cur = extract_bucket_metric(&Value::Object(b.clone()), buckets_path);
                    if let (Some(p), Some(c)) = (prev, cur) {
                        b.insert(name.clone(), json!({ "value": c - p }));
                    }
                    prev = cur;
                }
            }
            _ => {}
        }
    }

    // 2. bucket_selector (filter buckets via sandboxed painless expression)
    for (_, st) in sub_specs {
        if let AggState::Pipeline(PipelineAggSpec::BucketSelector {
            buckets_path,
            script,
        }) = st
        {
            buckets.retain(|b| {
                let mut params = script.params.clone();
                let b_val = Value::Object(b.clone());
                for (var, path) in buckets_path {
                    if let Some(num) = extract_bucket_metric(&b_val, path) {
                        params.insert(var.clone(), json!(num));
                    }
                }
                eval_bool_expr(&script.source, &b_val, &params).unwrap_or(false)
            });
        }
    }

    // 3. bucket_sort (sort + paginate buckets)
    for (_, st) in sub_specs {
        if let AggState::Pipeline(PipelineAggSpec::BucketSort { sort, from, size }) = st {
            if !sort.is_empty() {
                buckets.sort_by(|a, b| {
                    let va = Value::Object(a.clone());
                    let vb = Value::Object(b.clone());
                    for s in sort {
                        let ka = extract_bucket_metric(&va, &s.field).unwrap_or(0.0);
                        let kb = extract_bucket_metric(&vb, &s.field).unwrap_or(0.0);
                        let ord = ka.partial_cmp(&kb).unwrap_or(std::cmp::Ordering::Equal);
                        let ord = if s.order == SortOrder::Desc {
                            ord.reverse()
                        } else {
                            ord
                        };
                        if ord != std::cmp::Ordering::Equal {
                            return ord;
                        }
                    }
                    std::cmp::Ordering::Equal
                });
            }
            if *from > 0 {
                if *from >= buckets.len() {
                    buckets.clear();
                } else {
                    buckets.drain(0..*from);
                }
            }
            if let Some(sz) = size {
                buckets.truncate(*sz);
            }
        }
    }
}

fn date_bucket_map(
    ts_ms: i64,
    cnt: u64,
    sub: Option<&BTreeMap<String, AggState>>,
) -> Map<String, Value> {
    let key_as_str = DateTime::from_timestamp_millis(ts_ms)
        .map(|d| d.to_rfc3339())
        .unwrap_or_else(|| ts_ms.to_string());
    let mut m = Map::new();
    m.insert("key_as_string".into(), json!(key_as_str));
    m.insert("key".into(), json!(ts_ms));
    m.insert("doc_count".into(), json!(cnt));
    if let Some(sub_map) = sub {
        for (sn, sv) in sub_map {
            if !matches!(sv, AggState::Pipeline(_)) {
                m.insert(sn.clone(), sv.to_es_json());
            }
        }
    }
    m
}

fn new_metric(kind: MetricKind) -> AggState {
    AggState::MetricStats {
        kind,
        count: 0,
        sum: 0.0,
        sum_of_squares: 0.0,
        min: f64::INFINITY,
        max: f64::NEG_INFINITY,
    }
}

pub fn empty_agg_map(specs: &BTreeMap<String, AggSpec>) -> BTreeMap<String, AggState> {
    specs
        .iter()
        .map(|(k, v)| (k.clone(), AggState::empty_from_spec(v)))
        .collect()
}

pub fn merge_agg_maps(
    target: &mut BTreeMap<String, AggState>,
    incoming: BTreeMap<String, AggState>,
) {
    for (k, v) in incoming {
        match target.get_mut(&k) {
            Some(existing) => existing.merge_from(v),
            None => {
                target.insert(k, v);
            }
        }
    }
}

/// Evaluates aggregations over a segment's matched `doc_ids` using 4096-doc SIMD columnar batches.
pub fn execute_segment_aggs<F>(
    index_name: &str,
    specs: &BTreeMap<String, AggSpec>,
    seg: &SegmentReader,
    matched_docs: &[DocId],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
) -> BTreeMap<String, AggState>
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    let mut results = BTreeMap::new();
    if matched_docs.is_empty() {
        return empty_agg_map(specs);
    }
    for (name, spec) in specs {
        let state = eval_single_agg(
            index_name,
            spec,
            seg,
            matched_docs,
            mapping,
            now_ms,
            eval_filter,
        );
        results.insert(name.clone(), state);
    }
    results
}

fn eval_single_agg<F>(
    index_name: &str,
    spec: &AggSpec,
    seg: &SegmentReader,
    docs: &[DocId],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
) -> AggState
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    match spec {
        AggSpec::Pipeline(p) => AggState::Pipeline(p.clone()),
        AggSpec::Terms {
            field,
            size,
            sub_aggs,
        } => {
            let has_non_pipe_subs = sub_aggs.values().any(|s| !matches!(s, AggSpec::Pipeline(_)));
            if let Some(kw_col) = seg.keyword_column(field) {
                if !has_non_pipe_subs {
                    let mut counts = vec![0u64; kw_col.dict_count];
                    for batch in docs.chunks(BATCH_SIZE) {
                        for &doc_id in batch {
                            kw_col.for_each_ord(doc_id, |ord| {
                                counts[ord as usize] += 1;
                            });
                        }
                    }
                    let mut buckets = HashMap::new();
                    for (ord, cnt) in counts.into_iter().enumerate() {
                        if cnt > 0 {
                            buckets.insert(
                                kw_col.dict_str(ord as u32).to_string(),
                                (cnt, empty_agg_map(sub_aggs)),
                            );
                        }
                    }
                    return AggState::Terms {
                        size: *size,
                        buckets,
                    };
                } else {
                    let mut ord_docs: Vec<Vec<DocId>> = vec![Vec::new(); kw_col.dict_count];
                    for &doc_id in docs {
                        kw_col.for_each_ord(doc_id, |ord| {
                            ord_docs[ord as usize].push(doc_id);
                        });
                    }
                    let mut buckets = HashMap::new();
                    for (ord, dlist) in ord_docs.into_iter().enumerate() {
                        if !dlist.is_empty() {
                            let cnt = dlist.len() as u64;
                            let sub = execute_segment_aggs(
                                index_name,
                                sub_aggs,
                                seg,
                                &dlist,
                                mapping,
                                now_ms,
                                eval_filter,
                            );
                            buckets.insert(kw_col.dict_str(ord as u32).to_string(), (cnt, sub));
                        }
                    }
                    return AggState::Terms {
                        size: *size,
                        buckets,
                    };
                }
            }

            if let Some(i_col) = seg.i64_column(field) {
                let mut grouped: HashMap<i64, Vec<DocId>> = HashMap::new();
                for &doc_id in docs {
                    i_col.for_each_value(doc_id, |v| {
                        grouped.entry(v).or_default().push(doc_id);
                    });
                }
                let mut buckets = HashMap::with_capacity(grouped.len());
                for (k, dlist) in grouped {
                    let cnt = dlist.len() as u64;
                    let sub = execute_segment_aggs(
                        index_name,
                        sub_aggs,
                        seg,
                        &dlist,
                        mapping,
                        now_ms,
                        eval_filter,
                    );
                    buckets.insert(k.to_string(), (cnt, sub));
                }
                return AggState::Terms {
                    size: *size,
                    buckets,
                };
            }

            if let Some(b_col) = seg.bool_column(field) {
                let mut t_docs = Vec::new();
                let mut f_docs = Vec::new();
                for &doc_id in docs {
                    if let Some(b) = b_col.get(doc_id) {
                        if b {
                            t_docs.push(doc_id);
                        } else {
                            f_docs.push(doc_id);
                        }
                    }
                }
                let mut buckets = HashMap::new();
                for (label, dlist) in [("true", t_docs), ("false", f_docs)] {
                    if !dlist.is_empty() {
                        let cnt = dlist.len() as u64;
                        let sub = execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &dlist,
                            mapping,
                            now_ms,
                            eval_filter,
                        );
                        buckets.insert(label.to_string(), (cnt, sub));
                    }
                }
                return AggState::Terms {
                    size: *size,
                    buckets,
                };
            }

            AggState::Terms {
                size: *size,
                buckets: HashMap::new(),
            }
        }
        AggSpec::MultiTerms {
            fields,
            size,
            sub_aggs,
        } => {
            let mut grouped: HashMap<Vec<String>, Vec<DocId>> = HashMap::new();
            for &d in docs {
                let mut key = Vec::with_capacity(fields.len());
                let mut all_present = true;
                for f in fields {
                    if let Some(v) = read_column_string_val(seg, f, d) {
                        key.push(v);
                    } else {
                        all_present = false;
                        break;
                    }
                }
                if all_present {
                    grouped.entry(key).or_default().push(d);
                }
            }
            let mut buckets = HashMap::with_capacity(grouped.len());
            for (k, dlist) in grouped {
                let cnt = dlist.len() as u64;
                let sub = execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &dlist,
                    mapping,
                    now_ms,
                    eval_filter,
                );
                buckets.insert(k, (cnt, sub));
            }
            AggState::MultiTerms {
                size: *size,
                buckets,
            }
        }
        AggSpec::DateHistogram {
            field,
            interval_ms,
            min_doc_count,
            sub_aggs,
        } => {
            let mut buckets: BTreeMap<i64, (u64, BTreeMap<String, AggState>)> = BTreeMap::new();
            let has_non_pipe_subs = sub_aggs.values().any(|s| !matches!(s, AggSpec::Pipeline(_)));
            if let Some(col) = seg.i64_column(field) {
                if !has_non_pipe_subs {
                    for batch in docs.chunks(BATCH_SIZE) {
                        for &doc_id in batch {
                            col.for_each_value(doc_id, |ts| {
                                let b = ts.div_euclid(*interval_ms) * *interval_ms;
                                buckets
                                    .entry(b)
                                    .or_insert_with(|| (0, empty_agg_map(sub_aggs)))
                                    .0 += 1;
                            });
                        }
                    }
                } else {
                    let mut grouped: BTreeMap<i64, Vec<DocId>> = BTreeMap::new();
                    for &doc_id in docs {
                        col.for_each_value(doc_id, |ts| {
                            let b = ts.div_euclid(*interval_ms) * *interval_ms;
                            grouped.entry(b).or_default().push(doc_id);
                        });
                    }
                    for (b, dlist) in grouped {
                        let cnt = dlist.len() as u64;
                        let sub = execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &dlist,
                            mapping,
                            now_ms,
                            eval_filter,
                        );
                        buckets.insert(b, (cnt, sub));
                    }
                }
            }
            AggState::DateHistogram {
                interval_ms: *interval_ms,
                min_doc_count: *min_doc_count,
                buckets,
            }
        }
        AggSpec::AutoDateHistogram {
            field,
            target_buckets,
            sub_aggs,
        } => {
            let mut min_ts = i64::MAX;
            let mut max_ts = i64::MIN;
            let mut grouped: BTreeMap<i64, Vec<DocId>> = BTreeMap::new();
            if let Some(col) = seg.i64_column(field) {
                for &d in docs {
                    col.for_each_value(d, |ts| {
                        if ts < min_ts {
                            min_ts = ts;
                        }
                        if ts > max_ts {
                            max_ts = ts;
                        }
                        // Pre-bucket at 1-minute resolution for compact merging
                        let fine = ts.div_euclid(60_000) * 60_000;
                        grouped.entry(fine).or_default().push(d);
                    });
                }
            }
            let mut raw_buckets = BTreeMap::new();
            for (k, dlist) in grouped {
                let cnt = dlist.len() as u64;
                let sub = execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &dlist,
                    mapping,
                    now_ms,
                    eval_filter,
                );
                raw_buckets.insert(k, (cnt, sub));
            }
            AggState::AutoDateHistogram {
                target_buckets: *target_buckets,
                min_ts,
                max_ts,
                raw_buckets,
            }
        }
        AggSpec::Histogram {
            field,
            interval,
            min_doc_count,
            sub_aggs,
        } => {
            let mut grouped: BTreeMap<i64, Vec<DocId>> = BTreeMap::new();
            for_each_numeric(seg, field, docs, |doc_id, val| {
                let idx = (val / *interval).floor() as i64;
                grouped.entry(idx).or_default().push(doc_id);
            });
            let mut buckets = BTreeMap::new();
            for (b, dlist) in grouped {
                let cnt = dlist.len() as u64;
                let sub = execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &dlist,
                    mapping,
                    now_ms,
                    eval_filter,
                );
                buckets.insert(b, (cnt, sub));
            }
            AggState::Histogram {
                interval: *interval,
                min_doc_count: *min_doc_count,
                buckets,
            }
        }
        AggSpec::Range {
            field,
            ranges,
            sub_aggs,
        }
        | AggSpec::DateRange {
            field,
            ranges,
            sub_aggs,
        } => {
            let is_date = matches!(spec, AggSpec::DateRange { .. });
            let mut grouped: Vec<Vec<DocId>> = vec![Vec::new(); ranges.len()];
            for_each_numeric(seg, field, docs, |doc_id, val| {
                for (i, r) in ranges.iter().enumerate() {
                    let ge_ok = r.from.map(|f| val >= f).unwrap_or(true);
                    let lt_ok = r.to.map(|t| val < t).unwrap_or(true);
                    if ge_ok && lt_ok {
                        grouped[i].push(doc_id);
                    }
                }
            });
            let buckets = grouped
                .into_iter()
                .map(|dlist| {
                    let cnt = dlist.len() as u64;
                    let sub = if dlist.is_empty() {
                        empty_agg_map(sub_aggs)
                    } else {
                        execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &dlist,
                            mapping,
                            now_ms,
                            eval_filter,
                        )
                    };
                    (cnt, sub)
                })
                .collect();
            AggState::Range {
                is_date,
                defs: ranges.clone(),
                buckets,
            }
        }
        AggSpec::Filter { filter, sub_aggs } => {
            let filter_bm = eval_filter(filter, seg, mapping, now_ms);
            let sub_docs: Vec<DocId> = docs
                .iter()
                .copied()
                .filter(|d| filter_bm.contains(*d))
                .collect();
            let doc_count = sub_docs.len() as u64;
            let sub = if sub_docs.is_empty() {
                empty_agg_map(sub_aggs)
            } else {
                execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &sub_docs,
                    mapping,
                    now_ms,
                    eval_filter,
                )
            };
            AggState::Filter {
                doc_count,
                sub_aggs: sub,
            }
        }
        AggSpec::Filters { filters, sub_aggs } => {
            let mut buckets = BTreeMap::new();
            for (name, q) in filters {
                let bm = eval_filter(q, seg, mapping, now_ms);
                let sub_docs: Vec<DocId> = docs
                    .iter()
                    .copied()
                    .filter(|d| bm.contains(*d))
                    .collect();
                let cnt = sub_docs.len() as u64;
                let sub = if sub_docs.is_empty() {
                    empty_agg_map(sub_aggs)
                } else {
                    execute_segment_aggs(
                        index_name,
                        sub_aggs,
                        seg,
                        &sub_docs,
                        mapping,
                        now_ms,
                        eval_filter,
                    )
                };
                buckets.insert(name.clone(), (cnt, sub));
            }
            AggState::Filters { buckets }
        }
        AggSpec::Missing { field, sub_aggs } => {
            let exists_bm = eval_filter(
                &crate::dsl::QueryNode::Exists {
                    field: field.clone(),
                },
                seg,
                mapping,
                now_ms,
            );
            let missing_docs: Vec<DocId> = docs
                .iter()
                .copied()
                .filter(|d| !exists_bm.contains(*d))
                .collect();
            let doc_count = missing_docs.len() as u64;
            let sub = if missing_docs.is_empty() {
                empty_agg_map(sub_aggs)
            } else {
                execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &missing_docs,
                    mapping,
                    now_ms,
                    eval_filter,
                )
            };
            AggState::Missing {
                doc_count,
                sub_aggs: sub,
            }
        }
        AggSpec::Composite {
            sources,
            size,
            after,
            sub_aggs,
        } => {
            let mut grouped: BTreeMap<Vec<String>, Vec<DocId>> = BTreeMap::new();
            for &d in docs {
                let mut key = Vec::with_capacity(sources.len());
                let mut ok = true;
                for s in sources {
                    if let Some(iv) = s.date_interval_ms {
                        if let Some(ts) = seg.i64_column(&s.field).and_then(|c| c.get_first(d)) {
                            key.push((ts.div_euclid(iv) * iv).to_string());
                        } else {
                            ok = false;
                            break;
                        }
                    } else if let Some(v) = read_column_string_val(seg, &s.field, d) {
                        key.push(v);
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    grouped.entry(key).or_default().push(d);
                }
            }
            let mut buckets = BTreeMap::new();
            for (k, dlist) in grouped {
                let cnt = dlist.len() as u64;
                let sub = execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &dlist,
                    mapping,
                    now_ms,
                    eval_filter,
                );
                buckets.insert(k, (cnt, sub));
            }
            AggState::Composite {
                sources: sources.clone(),
                size: *size,
                after: after.clone(),
                buckets,
            }
        }
        AggSpec::Avg { field } => compute_numeric_metric(seg, field, docs, MetricKind::Avg),
        AggSpec::Sum { field } => compute_numeric_metric(seg, field, docs, MetricKind::Sum),
        AggSpec::Min { field } => compute_numeric_metric(seg, field, docs, MetricKind::Min),
        AggSpec::Max { field } => compute_numeric_metric(seg, field, docs, MetricKind::Max),
        AggSpec::ValueCount { field } => {
            compute_numeric_metric(seg, field, docs, MetricKind::ValueCount)
        }
        AggSpec::Stats { field } => compute_numeric_metric(seg, field, docs, MetricKind::Stats),
        AggSpec::ExtendedStats { field } => {
            compute_numeric_metric(seg, field, docs, MetricKind::ExtendedStats)
        }
        AggSpec::WeightedAvg {
            value_field,
            weight_field,
        } => {
            let mut wsum = 0.0;
            let mut wt = 0.0;
            for &d in docs {
                if let (Some(v), Some(w)) = (
                    read_numeric_first(seg, value_field, d),
                    read_numeric_first(seg, weight_field, d),
                ) {
                    wsum += v * w;
                    wt += w;
                }
            }
            AggState::WeightedAvg {
                weighted_sum: wsum,
                weight_sum: wt,
            }
        }
        AggSpec::Cardinality { field } => {
            let mut hll = HllSketch::new();
            if let Some(kw) = seg.keyword_column(field) {
                let mut seen = vec![false; kw.dict_count];
                for &d in docs {
                    kw.for_each_ord(d, |ord| seen[ord as usize] = true);
                }
                for (ord, hit) in seen.into_iter().enumerate() {
                    if hit {
                        hll.add_bytes(kw.dict_str(ord as u32).as_bytes());
                    }
                }
            } else if let Some(icol) = seg.i64_column(field) {
                for &d in docs {
                    icol.for_each_value(d, |v| hll.add_i64(v));
                }
            } else if let Some(fcol) = seg.f64_column(field) {
                for &d in docs {
                    fcol.for_each_value(d, |v| hll.add_bytes(&v.to_bits().to_le_bytes()));
                }
            }
            AggState::Cardinality { hll }
        }
        AggSpec::Percentiles { field, percents } => {
            let mut digest = QuantileDigest::new();
            for_each_numeric(seg, field, docs, |_, v| digest.add(v));
            AggState::Percentiles {
                percents: percents.clone(),
                digest,
            }
        }
        AggSpec::PercentileRanks { field, values } => {
            let mut digest = QuantileDigest::new();
            for_each_numeric(seg, field, docs, |_, v| digest.add(v));
            AggState::PercentileRanks {
                values: values.clone(),
                digest,
            }
        }
        AggSpec::TopHits { size, sort } => {
            let sort_field = sort.first().map(|s| s.field.as_str());
            let desc = sort
                .first()
                .map(|s| s.order == SortOrder::Desc)
                .unwrap_or(true);
            let mut scored: Vec<(f64, DocId)> = docs
                .iter()
                .map(|&d| {
                    let k = match sort_field {
                        Some(f) if f != "_score" && f != "_doc" => {
                            read_numeric_first(seg, f, d).unwrap_or(0.0)
                        }
                        _ => d as f64,
                    };
                    (k, d)
                })
                .collect();
            scored.sort_by(|a, b| {
                let o = a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal);
                if desc { o.reverse() } else { o }
            });
            scored.truncate(*size);
            let hits = scored
                .into_iter()
                .filter_map(|(sc, d)| {
                    let id = seg.doc_id_str(d)?.to_string();
                    let src = seg
                        .doc_source_bytes(d)
                        .ok()
                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                        .unwrap_or(Value::Null);
                    Some((sc, index_name.to_string(), id, src))
                })
                .collect();
            AggState::TopHits {
                size: *size,
                sort: sort.clone(),
                total: docs.len() as u64,
                hits,
            }
        }
    }
}

fn read_column_string_val(seg: &SegmentReader, field: &str, d: DocId) -> Option<String> {
    if let Some(kw) = seg.keyword_column(field) {
        return kw.get_first_ord(d).map(|o| kw.dict_str(o).to_string());
    }
    if let Some(ic) = seg.i64_column(field) {
        return ic.get_first(d).map(|v| v.to_string());
    }
    if let Some(fc) = seg.f64_column(field) {
        return fc.get_first(d).map(|v| v.to_string());
    }
    if let Some(bc) = seg.bool_column(field) {
        return bc.get(d).map(|b| b.to_string());
    }
    None
}

fn read_numeric_first(seg: &SegmentReader, field: &str, d: DocId) -> Option<f64> {
    if let Some(ic) = seg.i64_column(field) {
        return ic.get_first(d).map(|v| v as f64);
    }
    if let Some(fc) = seg.f64_column(field) {
        return fc.get_first(d);
    }
    None
}

fn for_each_numeric<F: FnMut(DocId, f64)>(
    seg: &SegmentReader,
    field: &str,
    docs: &[DocId],
    mut f: F,
) {
    if let Some(icol) = seg.i64_column(field) {
        for batch in docs.chunks(BATCH_SIZE) {
            for &d in batch {
                icol.for_each_value(d, |v| f(d, v as f64));
            }
        }
    } else if let Some(fcol) = seg.f64_column(field) {
        for batch in docs.chunks(BATCH_SIZE) {
            for &d in batch {
                fcol.for_each_value(d, |v| f(d, v));
            }
        }
    }
}

/// Hardware-accelerated SIMD columnar batch reduction (4096-row chunks, NEON / AVX2).
fn compute_numeric_metric(
    seg: &SegmentReader,
    field: &str,
    docs: &[DocId],
    kind: MetricKind,
) -> AggState {
    let mut count = 0u64;
    let mut sum = 0.0f64;
    let mut sum_of_squares = 0.0f64;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let need_ssq = kind == MetricKind::ExtendedStats;

    if kind == MetricKind::ValueCount {
        if let Some(kw) = seg.keyword_column(field) {
            for &d in docs {
                kw.for_each_ord(d, |_| count += 1);
            }
            return AggState::MetricStats {
                kind,
                count,
                sum,
                sum_of_squares,
                min,
                max,
            };
        }
    }

    if let Some(icol) = seg.i64_column(field) {
        let mut buf = Vec::with_capacity(BATCH_SIZE);
        for batch in docs.chunks(BATCH_SIZE) {
            buf.clear();
            for &d in batch {
                icol.for_each_value(d, |v| buf.push(v as f64));
            }
            if !buf.is_empty() {
                count += buf.len() as u64;
                let (bs, bssq, bmin, bmax) = simd_stats_f64(&buf, need_ssq);
                sum += bs;
                sum_of_squares += bssq;
                if bmin < min {
                    min = bmin;
                }
                if bmax > max {
                    max = bmax;
                }
            }
        }
    } else if let Some(fcol) = seg.f64_column(field) {
        let mut buf = Vec::with_capacity(BATCH_SIZE);
        for batch in docs.chunks(BATCH_SIZE) {
            buf.clear();
            for &d in batch {
                fcol.for_each_value(d, |v| buf.push(v));
            }
            if !buf.is_empty() {
                count += buf.len() as u64;
                let (bs, bssq, bmin, bmax) = simd_stats_f64(&buf, need_ssq);
                sum += bs;
                sum_of_squares += bssq;
                if bmin < min {
                    min = bmin;
                }
                if bmax > max {
                    max = bmax;
                }
            }
        }
    }

    AggState::MetricStats {
        kind,
        count,
        sum,
        sum_of_squares,
        min,
        max,
    }
}
