use crate::dsl::{
    AggRangeDef, AggSpec, CompositeSource, IpRangeDef, PipelineAggSpec, SortOrder, SortSpec,
};
use crate::sketches::{HllSketch, QuantileDigest};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};
use hashbrown::HashMap;
use regex::Regex;
use roaring::RoaringBitmap;
use rs_common::{DocId, simd_stats_f64};
use rs_schema::{
    GeoPoint, IndexMapping, eval_bool_expr, eval_numeric_expr, eval_script_value, ip_in_cidr,
    parse_ipv4_u32,
};
use rs_storage::SegmentReader;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const BATCH_SIZE: usize = 4096;

/// Cached segment-level aggregation result stored in `SegmentAggCache`.
#[derive(Debug, Clone)]
pub struct AggStateMapCacheEntry {
    pub total_hits: u64,
    pub aggs: BTreeMap<String, AggState>,
}

/// Computes exact UTC calendar bucket floor for ES `calendar_interval` or fixed `interval_ms`.
#[inline]
pub(crate) fn date_bucket_floor(ts_ms: i64, interval_ms: i64, cal: Option<&str>) -> i64 {
    if let Some(unit) = cal {
        if let Some(dt) = DateTime::from_timestamp_millis(ts_ms) {
            let floored = match unit {
                "year" | "1y" => Utc.with_ymd_and_hms(dt.year(), 1, 1, 0, 0, 0).single(),
                "quarter" | "1q" => {
                    let q_month = ((dt.month() - 1) / 3) * 3 + 1;
                    Utc.with_ymd_and_hms(dt.year(), q_month, 1, 0, 0, 0).single()
                }
                "month" | "1M" => Utc
                    .with_ymd_and_hms(dt.year(), dt.month(), 1, 0, 0, 0)
                    .single(),
                "week" | "1w" => {
                    let days_from_mon = dt.weekday().num_days_from_monday() as i64;
                    let day_start = Utc
                        .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
                        .single();
                    day_start.map(|d| d - chrono::Duration::days(days_from_mon))
                }
                "day" | "1d" => Utc
                    .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
                    .single(),
                _ => None,
            };
            if let Some(f) = floored {
                return f.timestamp_millis();
            }
        }
    }
    let iv = interval_ms.max(1);
    ts_ms.div_euclid(iv).saturating_mul(iv)
}

/// Advances a calendar bucket start timestamp by exactly one calendar unit (or `interval_ms`).
#[inline]
fn date_bucket_next(k_ms: i64, interval_ms: i64, cal: Option<&str>) -> i64 {
    if let Some(unit) = cal {
        if let Some(dt) = DateTime::from_timestamp_millis(k_ms) {
            let next = match unit {
                "year" | "1y" => NaiveDate::from_ymd_opt(dt.year() + 1, 1, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .map(|ndt| Utc.from_utc_datetime(&ndt)),
                "quarter" | "1q" => {
                    let (y, m) = if dt.month() >= 10 {
                        (dt.year() + 1, 1)
                    } else {
                        (dt.year(), dt.month() + 3)
                    };
                    NaiveDate::from_ymd_opt(y, m, 1)
                        .and_then(|d| d.and_hms_opt(0, 0, 0))
                        .map(|ndt| Utc.from_utc_datetime(&ndt))
                }
                "month" | "1M" => {
                    let (y, m) = if dt.month() == 12 {
                        (dt.year() + 1, 1)
                    } else {
                        (dt.year(), dt.month() + 1)
                    };
                    NaiveDate::from_ymd_opt(y, m, 1)
                        .and_then(|d| d.and_hms_opt(0, 0, 0))
                        .map(|ndt| Utc.from_utc_datetime(&ndt))
                }
                "week" | "1w" => Some(dt + chrono::Duration::days(7)),
                "day" | "1d" => Some(dt + chrono::Duration::days(1)),
                _ => None,
            };
            if let Some(n) = next {
                return n.timestamp_millis();
            }
        }
    }
    k_ms.saturating_add(interval_ms.max(1))
}

/// Composable, serializable intermediate aggregation state for parallel segment & multi-node merging.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggState {
    Terms {
        size: usize,
        #[serde(default)]
        order: Option<(String, SortOrder)>,
        buckets: HashMap<String, (u64, BTreeMap<String, AggState>)>,
    },
    MultiTerms {
        size: usize,
        buckets: HashMap<Vec<String>, (u64, BTreeMap<String, AggState>)>,
    },
    DateHistogram {
        interval_ms: i64,
        #[serde(default)]
        calendar_interval: Option<String>,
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
    IpRange {
        defs: Vec<IpRangeDef>,
        buckets: Vec<(u64, BTreeMap<String, AggState>)>,
    },
    GeohashGrid {
        size: usize,
        buckets: HashMap<String, (u64, BTreeMap<String, AggState>)>,
    },
    SignificantTerms {
        size: usize,
        fg_total: u64,
        bg_total: u64,
        buckets: HashMap<String, (u64, u64, BTreeMap<String, AggState>)>,
    },
    GeoBounds {
        top: f64,
        bottom: f64,
        left: f64,
        right: f64,
        count: u64,
    },
    GeoCentroid {
        sum_lat: f64,
        sum_lon: f64,
        count: u64,
    },
    MedianAbsoluteDeviation {
        values: Vec<f64>,
    },
    StringStats {
        count: u64,
        min_len: usize,
        max_len: usize,
        sum_len: usize,
        char_counts: BTreeMap<char, u64>,
        total_chars: u64,
    },
    TopMetrics {
        size: usize,
        sort: Vec<SortSpec>,
        /// `(sort_key, sort_json, metrics_map)`
        rows: Vec<(f64, Vec<Value>, Map<String, Value>)>,
    },
    ScriptedMetric {
        values: Vec<Value>,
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
            AggSpec::Terms { size, order, .. } => AggState::Terms {
                size: *size,
                order: order.clone(),
                buckets: HashMap::new(),
            },
            AggSpec::MultiTerms { size, .. } => AggState::MultiTerms {
                size: *size,
                buckets: HashMap::new(),
            },
            AggSpec::DateHistogram {
                interval_ms,
                calendar_interval,
                min_doc_count,
                ..
            } => AggState::DateHistogram {
                interval_ms: *interval_ms,
                calendar_interval: calendar_interval.clone(),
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
            AggSpec::IpRange {
                ranges, sub_aggs, ..
            } => AggState::IpRange {
                defs: ranges.clone(),
                buckets: ranges.iter().map(|_| (0, empty_agg_map(sub_aggs))).collect(),
            },
            AggSpec::GeoDistance {
                ranges, sub_aggs, ..
            } => AggState::Range {
                is_date: false,
                defs: ranges.clone(),
                buckets: ranges.iter().map(|_| (0, empty_agg_map(sub_aggs))).collect(),
            },
            AggSpec::GeohashGrid { size, .. } => AggState::GeohashGrid {
                size: *size,
                buckets: HashMap::new(),
            },
            AggSpec::Global { sub_aggs }
            | AggSpec::Nested { sub_aggs, .. }
            | AggSpec::ReverseNested { sub_aggs }
            | AggSpec::Sampler { sub_aggs, .. } => AggState::Filter {
                doc_count: 0,
                sub_aggs: empty_agg_map(sub_aggs),
            },
            AggSpec::SignificantTerms { size, .. } => AggState::SignificantTerms {
                size: *size,
                fg_total: 0,
                bg_total: 0,
                buckets: HashMap::new(),
            },
            AggSpec::GeoBounds { .. } => AggState::GeoBounds {
                top: f64::NEG_INFINITY,
                bottom: f64::INFINITY,
                left: f64::INFINITY,
                right: f64::NEG_INFINITY,
                count: 0,
            },
            AggSpec::GeoCentroid { .. } => AggState::GeoCentroid {
                sum_lat: 0.0,
                sum_lon: 0.0,
                count: 0,
            },
            AggSpec::MedianAbsoluteDeviation { .. } => AggState::MedianAbsoluteDeviation {
                values: Vec::new(),
            },
            AggSpec::StringStats { .. } => AggState::StringStats {
                count: 0,
                min_len: usize::MAX,
                max_len: 0,
                sum_len: 0,
                char_counts: BTreeMap::new(),
                total_chars: 0,
            },
            AggSpec::TopMetrics { size, sort, .. } => AggState::TopMetrics {
                size: *size,
                sort: sort.clone(),
                rows: Vec::new(),
            },
            AggSpec::ScriptedMetric { .. } => AggState::ScriptedMetric { values: Vec::new() },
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
            (AggState::IpRange { buckets: a, .. }, AggState::IpRange { buckets: b, .. }) => {
                for ((ca, sa), (cb, sb)) in a.iter_mut().zip(b.into_iter()) {
                    *ca += cb;
                    merge_agg_maps(sa, sb);
                }
            }
            (
                AggState::GeohashGrid { buckets: a, .. },
                AggState::GeohashGrid { buckets: b, .. },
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
                AggState::SignificantTerms {
                    fg_total: fga,
                    bg_total: bga,
                    buckets: a,
                    ..
                },
                AggState::SignificantTerms {
                    fg_total: fgb,
                    bg_total: bgb,
                    buckets: b,
                    ..
                },
            ) => {
                *fga += fgb;
                *bga += bgb;
                for (k, (fg, bg, sub_b)) in b {
                    match a.get_mut(&k) {
                        Some((f1, b1, sub_a)) => {
                            *f1 += fg;
                            *b1 += bg;
                            merge_agg_maps(sub_a, sub_b);
                        }
                        None => {
                            a.insert(k, (fg, bg, sub_b));
                        }
                    }
                }
            }
            (
                AggState::GeoBounds {
                    top: ta,
                    bottom: ba,
                    left: la,
                    right: ra,
                    count: ca,
                },
                AggState::GeoBounds {
                    top: tb,
                    bottom: bb,
                    left: lb,
                    right: rb,
                    count: cb,
                },
            ) => {
                if cb > 0 {
                    *ca += cb;
                    if tb > *ta { *ta = tb; }
                    if bb < *ba { *ba = bb; }
                    if lb < *la { *la = lb; }
                    if rb > *ra { *ra = rb; }
                }
            }
            (
                AggState::GeoCentroid {
                    sum_lat: la,
                    sum_lon: loa,
                    count: ca,
                },
                AggState::GeoCentroid {
                    sum_lat: lb,
                    sum_lon: lob,
                    count: cb,
                },
            ) => {
                *la += lb;
                *loa += lob;
                *ca += cb;
            }
            (
                AggState::MedianAbsoluteDeviation { values: a },
                AggState::MedianAbsoluteDeviation { values: b },
            ) => {
                if a.len() < 100_000 {
                    a.extend(b.into_iter().take(100_000 - a.len()));
                }
            }
            (
                AggState::StringStats {
                    count: ca,
                    min_len: mina,
                    max_len: maxa,
                    sum_len: sa,
                    char_counts: cca,
                    total_chars: tca,
                },
                AggState::StringStats {
                    count: cb,
                    min_len: minb,
                    max_len: maxb,
                    sum_len: sb,
                    char_counts: ccb,
                    total_chars: tcb,
                },
            ) => {
                if cb > 0 {
                    *ca += cb;
                    if minb < *mina { *mina = minb; }
                    if maxb > *maxa { *maxa = maxb; }
                    *sa += sb;
                    *tca += tcb;
                    for (ch, cnt) in ccb {
                        *cca.entry(ch).or_insert(0) += cnt;
                    }
                }
            }
            (
                AggState::TopMetrics {
                    size,
                    sort,
                    rows: ra,
                },
                AggState::TopMetrics { rows: rb, .. },
            ) => {
                ra.extend(rb);
                let desc = sort
                    .first()
                    .map(|s| s.order == SortOrder::Desc)
                    .unwrap_or(true);
                ra.sort_by(|x, y| {
                    let o = x.0.total_cmp(&y.0);
                    if desc { o.reverse() } else { o }
                });
                ra.truncate(*size);
            }
            (
                AggState::ScriptedMetric { values: a },
                AggState::ScriptedMetric { values: b },
            ) => {
                a.extend(b);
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
                    let ord = x.0.total_cmp(&y.0);
                    if desc { ord.reverse() } else { ord }
                });
                ha.truncate(*size);
            }
            _ => {}
        }
    }

    pub fn to_es_json(&self) -> Value {
        match self {
            AggState::Terms {
                size,
                order,
                buckets,
            } => {
                let mut out_buckets: Vec<Map<String, Value>> = buckets
                    .iter()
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

                let total_docs: u64 = buckets.values().map(|(c, _)| *c).sum();

                if let Some((ord_field, ord_dir)) = order {
                    out_buckets.sort_by(|a, b| {
                        let cmp = if ord_field == "_key" {
                            let ka = a.get("key").and_then(|v| v.as_str()).unwrap_or("");
                            let kb = b.get("key").and_then(|v| v.as_str()).unwrap_or("");
                            ka.cmp(kb)
                        } else if ord_field == "_count" {
                            let ca = a.get("doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                            let cb = b.get("doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                            ca.cmp(&cb)
                        } else {
                            let va = extract_bucket_metric(&Value::Object(a.clone()), ord_field)
                                .unwrap_or(f64::NEG_INFINITY);
                            let vb = extract_bucket_metric(&Value::Object(b.clone()), ord_field)
                                .unwrap_or(f64::NEG_INFINITY);
                            va.total_cmp(&vb)
                        };
                        match ord_dir {
                            SortOrder::Asc => cmp,
                            SortOrder::Desc => cmp.reverse(),
                        }
                    });
                } else {
                    out_buckets.sort_by(|a, b| {
                        let ca = a.get("doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                        let cb = b.get("doc_count").and_then(|v| v.as_u64()).unwrap_or(0);
                        cb.cmp(&ca).then_with(|| {
                            let ka = a.get("key").and_then(|v| v.as_str()).unwrap_or("");
                            let kb = b.get("key").and_then(|v| v.as_str()).unwrap_or("");
                            ka.cmp(kb)
                        })
                    });
                }

                // Run bucket pipeline aggregations (bucket_selector / bucket_sort) BEFORE size truncation.
                if let Some((_, (_, first_sub))) = buckets.iter().next() {
                    apply_bucket_pipelines(&mut out_buckets, first_sub);
                }
                out_buckets.truncate(*size);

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
                out_buckets.truncate(*size);
                json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": 0,
                    "buckets": out_buckets.into_iter().map(Value::Object).collect::<Vec<_>>()
                })
            }
            AggState::DateHistogram {
                interval_ms,
                calendar_interval,
                min_doc_count,
                buckets,
            } => {
                let mut out: Vec<Map<String, Value>> = Vec::new();
                if let (Some((&first_k, _)), Some((&last_k, _))) =
                    (buckets.first_key_value(), buckets.last_key_value())
                {
                    if *min_doc_count == 0 && *interval_ms > 0 {
                        let mut cur = first_k;
                        for _ in 0..=10_000 {
                            let (cnt, sub_opt) = buckets
                                .get(&cur)
                                .map(|(c, s)| (*c, Some(s)))
                                .unwrap_or((0, None));
                            out.push(date_bucket_map(cur, cnt, sub_opt));
                            if cur >= last_k {
                                break;
                            }
                            let nxt = date_bucket_next(cur, *interval_ms, calendar_interval.as_deref());
                            if nxt <= cur {
                                break;
                            }
                            cur = nxt;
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
                    let iv = iv_ms.max(1);
                    let k = ts.div_euclid(iv).saturating_mul(iv);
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
                let cmp_composite_keys = |a: &[String], b: &[String]| -> std::cmp::Ordering {
                    for (idx, src) in sources.iter().enumerate() {
                        let sa = a.get(idx).map(|s| s.as_str()).unwrap_or("");
                        let sb = b.get(idx).map(|s| s.as_str()).unwrap_or("");
                        let ord = if src.date_interval_ms.is_some() {
                            match (sa.parse::<i64>(), sb.parse::<i64>()) {
                                (Ok(ia), Ok(ib)) => ia.cmp(&ib),
                                _ => sa.cmp(sb),
                            }
                        } else if let (Ok(ia), Ok(ib)) = (sa.parse::<i64>(), sb.parse::<i64>()) {
                            ia.cmp(&ib)
                        } else {
                            sa.cmp(sb)
                        };
                        if ord != std::cmp::Ordering::Equal {
                            return ord;
                        }
                    }
                    a.cmp(b)
                };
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
                let mut ordered: Vec<(&Vec<String>, &(u64, BTreeMap<String, AggState>))> =
                    buckets.iter().collect();
                ordered.sort_by(|(ka, _), (kb, _)| cmp_composite_keys(ka, kb));

                let mut out = Vec::new();
                let mut last_key_obj: Option<Map<String, Value>> = None;
                for (key_vec, (cnt, sub)) in ordered {
                    if let Some(ref av) = after_vec {
                        if cmp_composite_keys(key_vec, av) != std::cmp::Ordering::Greater {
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
            AggState::IpRange { defs, buckets } => {
                let out: Vec<Value> = defs
                    .iter()
                    .zip(buckets.iter())
                    .map(|(def, (cnt, sub))| {
                        let key = def.key.clone().or_else(|| def.mask.clone()).unwrap_or_else(|| {
                            format!(
                                "{}-{}",
                                def.from.as_deref().unwrap_or("*"),
                                def.to.as_deref().unwrap_or("*")
                            )
                        });
                        let mut m = Map::new();
                        m.insert("key".into(), json!(key));
                        if let Some(f) = &def.from {
                            m.insert("from".into(), json!(f));
                        }
                        if let Some(t) = &def.to {
                            m.insert("to".into(), json!(t));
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
            AggState::GeohashGrid { size, buckets } => {
                let mut sorted: Vec<(&String, &(u64, BTreeMap<String, AggState>))> =
                    buckets.iter().collect();
                sorted.sort_by(|a, b| b.1.0.cmp(&a.1.0).then_with(|| a.0.cmp(b.0)));
                let out: Vec<Value> = sorted
                    .into_iter()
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
                        Value::Object(m)
                    })
                    .collect();
                json!({ "buckets": out })
            }
            AggState::SignificantTerms {
                size,
                fg_total,
                bg_total,
                buckets,
            } => {
                let fgt = (*fg_total).max(1) as f64;
                let bgt = (*bg_total).max(1) as f64;
                let mut scored: Vec<(f64, &String, u64, u64, &BTreeMap<String, AggState>)> = buckets
                    .iter()
                    .filter_map(|(k, (fg, bg, sub))| {
                        let fg_rate = *fg as f64 / fgt;
                        let bg_rate = (*bg).max(1) as f64 / bgt;
                        let jlh = (fg_rate - bg_rate) * (fg_rate / bg_rate);
                        if jlh > 0.0 {
                            Some((jlh, k, *fg, *bg, sub))
                        } else {
                            None
                        }
                    })
                    .collect();
                scored.sort_by(|a, b| b.0.total_cmp(&a.0));
                let out: Vec<Value> = scored
                    .into_iter()
                    .take(*size)
                    .map(|(score, k, fg, bg, sub)| {
                        let mut m = Map::new();
                        m.insert("key".into(), json!(k));
                        m.insert("doc_count".into(), json!(fg));
                        m.insert("score".into(), json!(score));
                        m.insert("bg_count".into(), json!(bg));
                        for (sn, sv) in sub {
                            if !matches!(sv, AggState::Pipeline(_)) {
                                m.insert(sn.clone(), sv.to_es_json());
                            }
                        }
                        Value::Object(m)
                    })
                    .collect();
                json!({ "doc_count": fg_total, "bg_count": bg_total, "buckets": out })
            }
            AggState::GeoBounds {
                top,
                bottom,
                left,
                right,
                count,
            } => {
                if *count == 0 {
                    json!({})
                } else {
                    json!({
                        "bounds": {
                            "top_left": { "lat": top, "lon": left },
                            "bottom_right": { "lat": bottom, "lon": right }
                        }
                    })
                }
            }
            AggState::GeoCentroid {
                sum_lat,
                sum_lon,
                count,
            } => {
                if *count == 0 {
                    json!({ "count": 0 })
                } else {
                    json!({
                        "location": {
                            "lat": sum_lat / *count as f64,
                            "lon": sum_lon / *count as f64
                        },
                        "count": count
                    })
                }
            }
            AggState::MedianAbsoluteDeviation { values } => {
                if values.is_empty() {
                    json!({ "value": Value::Null })
                } else {
                    let mut v = values.clone();
                    v.sort_by(|a, b| a.total_cmp(b));
                    let med = median_sorted(&v);
                    let mut devs: Vec<f64> = v.iter().map(|x| (x - med).abs()).collect();
                    devs.sort_by(|a, b| a.total_cmp(b));
                    json!({ "value": median_sorted(&devs) })
                }
            }
            AggState::StringStats {
                count,
                min_len,
                max_len,
                sum_len,
                char_counts,
                total_chars,
            } => {
                if *count == 0 {
                    json!({
                        "count": 0,
                        "min_length": Value::Null,
                        "max_length": Value::Null,
                        "avg_length": Value::Null,
                        "entropy": 0.0
                    })
                } else {
                    let tc = (*total_chars).max(1) as f64;
                    let mut entropy = 0.0f64;
                    let mut dist = Map::new();
                    for (ch, &cnt) in char_counts {
                        let p = cnt as f64 / tc;
                        if p > 0.0 {
                            entropy -= p * p.log2();
                        }
                        dist.insert(ch.to_string(), json!(p));
                    }
                    json!({
                        "count": count,
                        "min_length": min_len,
                        "max_length": max_len,
                        "avg_length": *sum_len as f64 / *count as f64,
                        "entropy": entropy,
                        "distribution": Value::Object(dist)
                    })
                }
            }
            AggState::TopMetrics { rows, .. } => {
                let top: Vec<Value> = rows
                    .iter()
                    .map(|(_, sort_vals, metrics)| {
                        json!({
                            "sort": sort_vals,
                            "metrics": Value::Object(metrics.clone())
                        })
                    })
                    .collect();
                json!({ "top": top })
            }
            AggState::ScriptedMetric { values } => {
                if values.len() == 1 {
                    json!({ "value": values[0] })
                } else {
                    json!({ "value": values })
                }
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
            PipelineAggSpec::StatsBucket { buckets_path } => (buckets_path.as_str(), "stats"),
            PipelineAggSpec::ExtendedStatsBucket { buckets_path } => {
                (buckets_path.as_str(), "extended_stats")
            }
            PipelineAggSpec::PercentilesBucket {
                buckets_path,
                percents,
            } => {
                let vals = resolve_sibling_bucket_values(&out, buckets_path);
                let mut d = QuantileDigest::new();
                for v in vals {
                    d.add(v);
                }
                let mut map = Map::new();
                for &p in percents {
                    map.insert(
                        format!("{p:.1}"),
                        d.percentile(p).map(|x| json!(x)).unwrap_or(Value::Null),
                    );
                }
                out.insert(name.clone(), json!({ "values": Value::Object(map) }));
                continue;
            }
            _ => continue,
        };
        let vals = resolve_sibling_bucket_values(&out, path);
        let result = if vals.is_empty() {
            if mode == "stats" || mode == "extended_stats" {
                json!({ "count": 0, "min": Value::Null, "max": Value::Null, "avg": Value::Null, "sum": 0.0 })
            } else {
                json!({ "value": Value::Null })
            }
        } else {
            let sum: f64 = vals.iter().sum();
            let count = vals.len();
            let avg = sum / count as f64;
            let min = vals.iter().copied().fold(f64::INFINITY, f64::min);
            let max = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            match mode {
                "sum" => json!({ "value": sum }),
                "avg" => json!({ "value": avg }),
                "min" => json!({ "value": min }),
                "max" => json!({ "value": max }),
                "stats" => json!({ "count": count, "min": min, "max": max, "avg": avg, "sum": sum }),
                "extended_stats" => {
                    let ssq: f64 = vals.iter().map(|v| v * v).sum();
                    let var = ((ssq / count as f64) - avg * avg).max(0.0);
                    let sd = var.sqrt();
                    json!({
                        "count": count, "min": min, "max": max, "avg": avg, "sum": sum,
                        "sum_of_squares": ssq, "variance": var, "std_deviation": sd,
                        "std_deviation_bounds": { "upper": avg + 2.0 * sd, "lower": avg - 2.0 * sd }
                    })
                }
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
    // 1. cumulative_sum, derivative, serial_diff, moving_fn, bucket_script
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
            AggState::Pipeline(PipelineAggSpec::SerialDiff { buckets_path, lag }) => {
                let series: Vec<Option<f64>> = buckets
                    .iter()
                    .map(|b| extract_bucket_metric(&Value::Object(b.clone()), buckets_path))
                    .collect();
                for (i, b) in buckets.iter_mut().enumerate() {
                    if i >= *lag {
                        if let (Some(cur), Some(prev)) = (series[i], series[i - *lag]) {
                            b.insert(name.clone(), json!({ "value": cur - prev }));
                        }
                    }
                }
            }
            AggState::Pipeline(PipelineAggSpec::MovingFn {
                buckets_path,
                window,
                ..
            }) => {
                let series: Vec<Option<f64>> = buckets
                    .iter()
                    .map(|b| extract_bucket_metric(&Value::Object(b.clone()), buckets_path))
                    .collect();
                for (i, b) in buckets.iter_mut().enumerate() {
                    let start = i.saturating_sub(*window);
                    let vals: Vec<f64> = series[start..i].iter().filter_map(|v| *v).collect();
                    let val = if vals.is_empty() {
                        series[i].unwrap_or(0.0)
                    } else {
                        vals.iter().sum::<f64>() / vals.len() as f64
                    };
                    b.insert(name.clone(), json!({ "value": val }));
                }
            }
            AggState::Pipeline(PipelineAggSpec::BucketScript {
                buckets_path,
                script,
            }) => {
                for b in buckets.iter_mut() {
                    let mut params = script.params.clone();
                    let b_val = Value::Object(b.clone());
                    let mut all_present = true;
                    for (var, path) in buckets_path {
                        if let Some(num) = extract_bucket_metric(&b_val, path) {
                            params.insert(var.clone(), json!(num));
                        } else {
                            all_present = false;
                        }
                    }
                    if all_present {
                        if let Ok(num) = eval_numeric_expr(&script.source, &b_val, &params) {
                            b.insert(name.clone(), json!({ "value": num }));
                        }
                    }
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
                        let ord = ka.total_cmp(&kb);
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

/// Per-segment security context enforcing Document-Level Security (DLS) and Field-Level Security (FLS)
/// inside all aggregations (including `global`, `significant_terms`, `top_hits`, and `scripted_metric`).
#[derive(Default, Clone, Copy)]
pub struct AggSecurityCtx<'a> {
    pub dls_bm: Option<&'a RoaringBitmap>,
    pub fls_includes: &'a [String],
    pub fls_excludes: &'a [String],
}

impl<'a> AggSecurityCtx<'a> {
    pub fn has_fls(&self) -> bool {
        !self.fls_includes.is_empty() || !self.fls_excludes.is_empty()
    }

    pub fn field_allowed(&self, field: &str, mapping: &IndexMapping) -> bool {
        if !self.has_fls() {
            return true;
        }
        let resolved = mapping.resolve_alias(field);
        crate::executor::fls_allows_field(field, self.fls_includes, self.fls_excludes)
            && crate::executor::fls_allows_field(resolved, self.fls_includes, self.fls_excludes)
    }
}

fn agg_spec_fields_allowed(spec: &AggSpec, mapping: &IndexMapping, sec: &AggSecurityCtx<'_>) -> bool {
    if !sec.has_fls() {
        return true;
    }
    match spec {
        AggSpec::Avg { field }
        | AggSpec::Sum { field }
        | AggSpec::Min { field }
        | AggSpec::Max { field }
        | AggSpec::Stats { field }
        | AggSpec::ExtendedStats { field, .. }
        | AggSpec::ValueCount { field }
        | AggSpec::Cardinality { field }
        | AggSpec::Percentiles { field, .. }
        | AggSpec::PercentileRanks { field, .. }
        | AggSpec::MedianAbsoluteDeviation { field }
        | AggSpec::StringStats { field }
        | AggSpec::Terms { field, .. }
        | AggSpec::Histogram { field, .. }
        | AggSpec::DateHistogram { field, .. }
        | AggSpec::AutoDateHistogram { field, .. }
        | AggSpec::Range { field, .. }
        | AggSpec::DateRange { field, .. }
        | AggSpec::IpRange { field, .. }
        | AggSpec::GeoDistance { field, .. }
        | AggSpec::GeohashGrid { field, .. }
        | AggSpec::GeoBounds { field }
        | AggSpec::GeoCentroid { field }
        | AggSpec::SignificantTerms { field, .. }
        | AggSpec::Missing { field, .. } => sec.field_allowed(field, mapping),
        AggSpec::WeightedAvg {
            value_field,
            weight_field,
        } => sec.field_allowed(value_field, mapping) && sec.field_allowed(weight_field, mapping),
        AggSpec::MultiTerms { fields, .. } => fields
            .iter()
            .all(|f| sec.field_allowed(f, mapping)),
        AggSpec::Composite { sources, .. } => sources
            .iter()
            .all(|s| sec.field_allowed(&s.field, mapping)),
        AggSpec::TopMetrics { metrics, sort, .. } => {
            metrics.iter().all(|m| sec.field_allowed(m, mapping))
                && sort
                    .iter()
                    .all(|s| s.field.starts_with('_') || sec.field_allowed(&s.field, mapping))
        }
        AggSpec::Nested { path, .. } => sec.field_allowed(path, mapping),
        AggSpec::TopHits { sort, .. } => sort
            .iter()
            .all(|s| s.field.starts_with('_') || sec.field_allowed(&s.field, mapping)),
        AggSpec::Filter { .. }
        | AggSpec::Filters { .. }
        | AggSpec::Global { .. }
        | AggSpec::ReverseNested { .. }
        | AggSpec::Sampler { .. }
        | AggSpec::ScriptedMetric { .. }
        | AggSpec::Pipeline(_) => true,
    }
}

/// Evaluates aggregations over a segment's matched `doc_ids` using 4096-doc SIMD columnar batches.
#[allow(clippy::too_many_arguments)]
pub fn execute_segment_aggs<F>(
    index_name: &str,
    specs: &BTreeMap<String, AggSpec>,
    seg: &SegmentReader,
    matched_docs: &[DocId],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
    sec: &AggSecurityCtx<'_>,
) -> BTreeMap<String, AggState>
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    let mut results = BTreeMap::new();
    let has_global = specs.values().any(|s| matches!(s, AggSpec::Global { .. }));
    if matched_docs.is_empty() && !has_global {
        return empty_agg_map(specs);
    }
    for (name, spec) in specs {
        let state = if matched_docs.is_empty() && !matches!(spec, AggSpec::Global { .. }) {
            AggState::empty_from_spec(spec)
        } else {
            eval_single_agg(
                index_name,
                spec,
                seg,
                matched_docs,
                mapping,
                now_ms,
                eval_filter,
                sec,
            )
        };
        results.insert(name.clone(), state);
    }
    results
}

#[allow(clippy::too_many_arguments)]
fn eval_single_agg<F>(
    index_name: &str,
    spec: &AggSpec,
    seg: &SegmentReader,
    docs: &[DocId],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
    sec: &AggSecurityCtx<'_>,
) -> AggState
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    if !agg_spec_fields_allowed(spec, mapping, sec) {
        return AggState::empty_from_spec(spec);
    }
    match spec {
        AggSpec::Pipeline(p) => AggState::Pipeline(p.clone()),
        AggSpec::Terms {
            field,
            size,
            order,
            include,
            exclude,
            missing,
            sub_aggs,
        } => {
            let eff_field = mapping.resolve_alias(field);
            let inc_re = include.as_deref().and_then(|p| Regex::new(p).ok());
            let exc_re = exclude.as_deref().and_then(|p| Regex::new(p).ok());
            let key_allowed = |k: &str| -> bool {
                if let Some(ref re) = inc_re {
                    if !re.is_match(k) {
                        return false;
                    }
                }
                if let Some(ref re) = exc_re {
                    if re.is_match(k) {
                        return false;
                    }
                }
                true
            };

            let has_non_pipe_subs = sub_aggs.values().any(|s| !matches!(s, AggSpec::Pipeline(_)));
            if let Some(kw_col) = seg.keyword_column(eff_field) {
                let mut missing_docs = Vec::new();
                if !has_non_pipe_subs && missing.is_none() {
                    let mut counts = vec![0u64; kw_col.dict_count];
                    let mut extra_ords: Vec<u32> = Vec::new();
                    for batch in docs.chunks(BATCH_SIZE) {
                        for &doc_id in batch {
                            let mut first_ord: Option<u32> = None;
                            extra_ords.clear();
                            kw_col.for_each_ord(doc_id, |ord| {
                                if first_ord == Some(ord) || extra_ords.contains(&ord) {
                                    return;
                                }
                                if first_ord.is_none() {
                                    first_ord = Some(ord);
                                } else {
                                    extra_ords.push(ord);
                                }
                                counts[ord as usize] += 1;
                            });
                        }
                    }
                    let mut buckets = HashMap::new();
                    for (ord, cnt) in counts.into_iter().enumerate() {
                        if cnt > 0 {
                            let k = kw_col.dict_str(ord as u32);
                            if key_allowed(k) {
                                buckets.insert(k.to_string(), (cnt, empty_agg_map(sub_aggs)));
                            }
                        }
                    }
                    return AggState::Terms {
                        size: *size,
                        order: order.clone(),
                        buckets,
                    };
                } else {
                    let mut ord_docs: Vec<Vec<DocId>> = vec![Vec::new(); kw_col.dict_count];
                    for &doc_id in docs {
                        let mut hit = false;
                        kw_col.for_each_ord(doc_id, |ord| {
                            hit = true;
                            let slot = &mut ord_docs[ord as usize];
                            if slot.last() != Some(&doc_id) {
                                slot.push(doc_id);
                            }
                        });
                        if !hit && missing.is_some() {
                            missing_docs.push(doc_id);
                        }
                    }
                    let mut buckets = HashMap::new();
                    for (ord, dlist) in ord_docs.into_iter().enumerate() {
                        if !dlist.is_empty() {
                            let k = kw_col.dict_str(ord as u32);
                            if !key_allowed(k) {
                                continue;
                            }
                            let cnt = dlist.len() as u64;
                            let sub = execute_segment_aggs(
                                index_name,
                                sub_aggs,
                                seg,
                                &dlist,
                                mapping,
                                now_ms,
                                eval_filter,
                                sec,
                            );
                            buckets.insert(k.to_string(), (cnt, sub));
                        }
                    }
                    if let Some(miss_key) = missing {
                        if !missing_docs.is_empty() && key_allowed(miss_key) {
                            let cnt = missing_docs.len() as u64;
                            let sub = execute_segment_aggs(
                                index_name,
                                sub_aggs,
                                seg,
                                &missing_docs,
                                mapping,
                                now_ms,
                                eval_filter,
                                sec,
                            );
                            buckets.insert(miss_key.clone(), (cnt, sub));
                        }
                    }
                    return AggState::Terms {
                        size: *size,
                        order: order.clone(),
                        buckets,
                    };
                }
            }

            if let Some(i_col) = seg.i64_column(eff_field) {
                let mut grouped: HashMap<i64, Vec<DocId>> = HashMap::new();
                let mut missing_docs = Vec::new();
                for &doc_id in docs {
                    let mut hit = false;
                    i_col.for_each_value(doc_id, |v| {
                        hit = true;
                        let slot = grouped.entry(v).or_default();
                        if slot.last() != Some(&doc_id) {
                            slot.push(doc_id);
                        }
                    });
                    if !hit && missing.is_some() {
                        missing_docs.push(doc_id);
                    }
                }
                let mut buckets = HashMap::with_capacity(grouped.len());
                for (k, dlist) in grouped {
                    let ks = k.to_string();
                    if !key_allowed(&ks) {
                        continue;
                    }
                    let cnt = dlist.len() as u64;
                    let sub = execute_segment_aggs(
                        index_name,
                        sub_aggs,
                        seg,
                        &dlist,
                        mapping,
                        now_ms,
                        eval_filter,
                        sec,
                    );
                    buckets.insert(ks, (cnt, sub));
                }
                if let Some(miss_key) = missing {
                    if !missing_docs.is_empty() {
                        let cnt = missing_docs.len() as u64;
                        let sub = execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &missing_docs,
                            mapping,
                            now_ms,
                            eval_filter,
                            sec,
                        );
                        buckets.insert(miss_key.clone(), (cnt, sub));
                    }
                }
                return AggState::Terms {
                    size: *size,
                    order: order.clone(),
                    buckets,
                };
            }

            if let Some(b_col) = seg.bool_column(eff_field) {
                let mut t_docs = Vec::new();
                let mut f_docs = Vec::new();
                for &doc_id in docs {
                    b_col.for_each_value(doc_id, |b| {
                        if b {
                            t_docs.push(doc_id);
                        } else {
                            f_docs.push(doc_id);
                        }
                    });
                }
                let mut buckets = HashMap::new();
                for (label, dlist) in [("true", t_docs), ("false", f_docs)] {
                    if !dlist.is_empty() && key_allowed(label) {
                        let cnt = dlist.len() as u64;
                        let sub = execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &dlist,
                            mapping,
                            now_ms,
                            eval_filter,
                            sec,
                        );
                        buckets.insert(label.to_string(), (cnt, sub));
                    }
                }
                return AggState::Terms {
                    size: *size,
                    order: order.clone(),
                    buckets,
                };
            }

            let mut buckets = HashMap::new();
            if let Some(miss_key) = missing {
                if !docs.is_empty() {
                    let sub = execute_segment_aggs(
                        index_name,
                        sub_aggs,
                        seg,
                        docs,
                        mapping,
                        now_ms,
                        eval_filter,
                        sec,
                    );
                    buckets.insert(miss_key.clone(), (docs.len() as u64, sub));
                }
            }
            AggState::Terms {
                size: *size,
                order: order.clone(),
                buckets,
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
                    if let Some(v) = read_column_string_val(seg, mapping.resolve_alias(f), d) {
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
                    sec,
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
            calendar_interval,
            min_doc_count,
            sub_aggs,
        } => {
            let mut buckets: BTreeMap<i64, (u64, BTreeMap<String, AggState>)> = BTreeMap::new();
            let eff_field = mapping.resolve_alias(field);
            let cal_opt = calendar_interval.as_deref();
            let has_non_pipe_subs = sub_aggs.values().any(|s| !matches!(s, AggSpec::Pipeline(_)));
            if let Some(col) = seg.i64_column(eff_field) {
                if !has_non_pipe_subs {
                    let mut seen_b: Vec<i64> = Vec::new();
                    for batch in docs.chunks(BATCH_SIZE) {
                        for &doc_id in batch {
                            let mut first_b: Option<i64> = None;
                            seen_b.clear();
                            col.for_each_value(doc_id, |ts| {
                                let b = date_bucket_floor(ts, *interval_ms, cal_opt);
                                if first_b == Some(b) || seen_b.contains(&b) {
                                    return;
                                }
                                if first_b.is_none() {
                                    first_b = Some(b);
                                } else {
                                    seen_b.push(b);
                                }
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
                            let b = date_bucket_floor(ts, *interval_ms, cal_opt);
                            let slot = grouped.entry(b).or_default();
                            if slot.last() != Some(&doc_id) {
                                slot.push(doc_id);
                            }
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
                            sec,
                        );
                        buckets.insert(b, (cnt, sub));
                    }
                }
            }
            AggState::DateHistogram {
                interval_ms: *interval_ms,
                calendar_interval: calendar_interval.clone(),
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
            let eff_field = mapping.resolve_alias(field);
            if let Some(col) = seg.i64_column(eff_field) {
                for &d in docs {
                    col.for_each_value(d, |ts| {
                        if ts < min_ts {
                            min_ts = ts;
                        }
                        if ts > max_ts {
                            max_ts = ts;
                        }
                        // Pre-bucket at 1-minute resolution for compact merging
                        let fine = ts.div_euclid(60_000).saturating_mul(60_000);
                        let slot = grouped.entry(fine).or_default();
                        if slot.last() != Some(&d) {
                            slot.push(d);
                        }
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
                    sec,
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
            let eff_field = mapping.resolve_alias(field);
            let mut grouped: BTreeMap<i64, Vec<DocId>> = BTreeMap::new();
            for_each_numeric(seg, eff_field, docs, |doc_id, val| {
                let idx = (val / *interval).floor() as i64;
                let slot = grouped.entry(idx).or_default();
                if slot.last() != Some(&doc_id) {
                    slot.push(doc_id);
                }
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
                    sec,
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
            let eff_field = mapping.resolve_alias(field);
            let mut grouped: Vec<Vec<DocId>> = vec![Vec::new(); ranges.len()];
            for_each_numeric(seg, eff_field, docs, |doc_id, val| {
                for (i, r) in ranges.iter().enumerate() {
                    let ge_ok = r.from.map(|f| val >= f).unwrap_or(true);
                    let lt_ok = r.to.map(|t| val < t).unwrap_or(true);
                    if ge_ok && lt_ok && grouped[i].last() != Some(&doc_id) {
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
                            sec,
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
                    sec,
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
                        sec,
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
                    sec,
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
                    let eff = mapping.resolve_alias(&s.field);
                    if let Some(iv) = s.date_interval_ms {
                        let iv_safe = iv.max(1);
                        if let Some(ts) = seg.i64_column(eff).and_then(|c| c.get_first(d)) {
                            key.push(ts.div_euclid(iv_safe).saturating_mul(iv_safe).to_string());
                        } else {
                            ok = false;
                            break;
                        }
                    } else if let Some(v) = read_column_string_val(seg, eff, d) {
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
                    sec,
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
        AggSpec::Avg { field } => compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::Avg),
        AggSpec::Sum { field } => compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::Sum),
        AggSpec::Min { field } => compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::Min),
        AggSpec::Max { field } => compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::Max),
        AggSpec::ValueCount { field } => {
            compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::ValueCount)
        }
        AggSpec::Stats { field } => compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::Stats),
        AggSpec::ExtendedStats { field } => {
            compute_numeric_metric(seg, mapping.resolve_alias(field), docs, MetricKind::ExtendedStats)
        }
        AggSpec::WeightedAvg {
            value_field,
            weight_field,
        } => {
            let vf = mapping.resolve_alias(value_field);
            let wf = mapping.resolve_alias(weight_field);
            let mut wsum = 0.0;
            let mut wt = 0.0;
            for &d in docs {
                if let (Some(v), Some(w)) = (
                    read_numeric_first(seg, vf, d),
                    read_numeric_first(seg, wf, d),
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
            let eff = mapping.resolve_alias(field);
            let mut hll = HllSketch::new();
            if let Some(kw) = seg.keyword_column(eff) {
                let mut seen = vec![false; kw.dict_count];
                for &d in docs {
                    kw.for_each_ord(d, |ord| seen[ord as usize] = true);
                }
                for (ord, hit) in seen.into_iter().enumerate() {
                    if hit {
                        hll.add_bytes(kw.dict_str(ord as u32).as_bytes());
                    }
                }
            } else if let Some(icol) = seg.i64_column(eff) {
                for &d in docs {
                    icol.for_each_value(d, |v| hll.add_i64(v));
                }
            } else if let Some(fcol) = seg.f64_column(eff) {
                for &d in docs {
                    fcol.for_each_value(d, |v| hll.add_bytes(&v.to_bits().to_le_bytes()));
                }
            }
            AggState::Cardinality { hll }
        }
        AggSpec::Percentiles { field, percents } => {
            let mut digest = QuantileDigest::new();
            for_each_numeric(seg, mapping.resolve_alias(field), docs, |_, v| digest.add(v));
            AggState::Percentiles {
                percents: percents.clone(),
                digest,
            }
        }
        AggSpec::PercentileRanks { field, values } => {
            let mut digest = QuantileDigest::new();
            for_each_numeric(seg, mapping.resolve_alias(field), docs, |_, v| digest.add(v));
            AggState::PercentileRanks {
                values: values.clone(),
                digest,
            }
        }
        AggSpec::IpRange {
            field,
            ranges,
            sub_aggs,
        } => {
            let eff = mapping.resolve_alias(field);
            let mut per_range: Vec<Vec<DocId>> = vec![Vec::new(); ranges.len()];
            if let Some(kw) = seg.keyword_column(eff) {
                for &d in docs {
                    kw.for_each_ord(d, |ord| {
                        let ip_s = kw.dict_str(ord);
                        let ip_u = parse_ipv4_u32(ip_s);
                        for (idx, r) in ranges.iter().enumerate() {
                            let matched = if let Some(mask) = &r.mask {
                                ip_in_cidr(ip_s, mask)
                            } else if let Some(val) = ip_u {
                                let lo_ok = r
                                    .from
                                    .as_deref()
                                    .and_then(parse_ipv4_u32)
                                    .map(|f| val >= f)
                                    .unwrap_or(true);
                                let hi_ok = r
                                    .to
                                    .as_deref()
                                    .and_then(parse_ipv4_u32)
                                    .map(|t| val < t)
                                    .unwrap_or(true);
                                lo_ok && hi_ok
                            } else {
                                false
                            };
                            if matched {
                                per_range[idx].push(d);
                            }
                        }
                    });
                }
            }
            let buckets = per_range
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
                            sec,
                        )
                    };
                    (cnt, sub)
                })
                .collect();
            AggState::IpRange {
                defs: ranges.clone(),
                buckets,
            }
        }
        AggSpec::GeoDistance {
            field,
            origin,
            unit,
            ranges,
            sub_aggs,
        } => {
            let unit_div = match unit.to_ascii_lowercase().as_str() {
                "km" | "kilometers" => 1_000.0,
                "mi" | "miles" => 1_609.344,
                _ => 1.0,
            };
            let eff = mapping.resolve_alias(field);
            let mut per_range: Vec<Vec<DocId>> = vec![Vec::new(); ranges.len()];
            let lat_col = seg.f64_column(&format!("{eff}.__lat"));
            let lon_col = seg.f64_column(&format!("{eff}.__lon"));
            if let (Some(lats), Some(lons)) = (lat_col, lon_col) {
                for &d in docs {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        if let Ok(pt) = GeoPoint::new(lat, lon) {
                            let dist = origin.distance_meters(pt) / unit_div;
                            for (idx, r) in ranges.iter().enumerate() {
                                let lo_ok = r.from.map(|f| dist >= f).unwrap_or(true);
                                let hi_ok = r.to.map(|t| dist < t).unwrap_or(true);
                                if lo_ok && hi_ok {
                                    per_range[idx].push(d);
                                }
                            }
                        }
                    }
                }
            }
            let buckets = per_range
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
                            sec,
                        )
                    };
                    (cnt, sub)
                })
                .collect();
            AggState::Range {
                is_date: false,
                defs: ranges.clone(),
                buckets,
            }
        }
        AggSpec::GeohashGrid {
            field,
            precision,
            size,
            sub_aggs,
        } => {
            let mut grouped: HashMap<String, Vec<DocId>> = HashMap::new();
            let lat_col = seg.f64_column(&format!("{field}.__lat"));
            let lon_col = seg.f64_column(&format!("{field}.__lon"));
            if let (Some(lats), Some(lons)) = (lat_col, lon_col) {
                for &d in docs {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        if let Ok(pt) = GeoPoint::new(lat, lon) {
                            grouped.entry(pt.geohash(*precision)).or_default().push(d);
                        }
                    }
                }
            }
            let mut buckets = HashMap::new();
            for (gh, dlist) in grouped {
                let cnt = dlist.len() as u64;
                let sub = execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &dlist,
                    mapping,
                    now_ms,
                    eval_filter,
                    sec,
                );
                buckets.insert(gh, (cnt, sub));
            }
            AggState::GeohashGrid {
                size: *size,
                buckets,
            }
        }
        AggSpec::Global { sub_aggs } => {
            let all_live: Vec<DocId> = if let Some(dls) = sec.dls_bm {
                dls.iter().collect()
            } else {
                let del = seg.deleted_bitmap_clone();
                (0..seg.doc_count).filter(|d| !del.contains(*d)).collect()
            };
            let doc_count = all_live.len() as u64;
            let sub = if all_live.is_empty() {
                empty_agg_map(sub_aggs)
            } else {
                execute_segment_aggs(
                    index_name,
                    sub_aggs,
                    seg,
                    &all_live,
                    mapping,
                    now_ms,
                    eval_filter,
                    sec,
                )
            };
            AggState::Filter {
                doc_count,
                sub_aggs: sub,
            }
        }
        AggSpec::Nested { path, sub_aggs } => {
            // Collect exact `(parent_doc_id, elem_idx)` nested instances using columnar `{path}.__nested_len`
            // (zero `_source` decompression!) with automatic fallback for legacy segments.
            let mut elems: Vec<(DocId, u32)> = Vec::new();
            let len_col_name = format!("{path}.__nested_len");
            if let Some(len_col) = seg.i64_column(&len_col_name) {
                for &d in docs {
                    if let Some(n) = len_col.get_first(d) {
                        for ei in 0..(n.max(0) as u32) {
                            elems.push((d, ei));
                        }
                    }
                }
            } else {
                for &d in docs {
                    if let Ok(bytes) = seg.doc_source_bytes(d) {
                        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
                            if let Some(arr) =
                                rs_schema::get_dotted(&val, path).and_then(|v| v.as_array())
                            {
                                for ei in 0..(arr.len() as u32) {
                                    elems.push((d, ei));
                                }
                            }
                        }
                    }
                }
            }
            let nested_count = elems.len() as u64;
            let sub = if elems.is_empty() {
                empty_agg_map(sub_aggs)
            } else {
                execute_nested_element_aggs(
                    index_name,
                    path,
                    sub_aggs,
                    seg,
                    &elems,
                    mapping,
                    now_ms,
                    eval_filter,
                    sec,
                )
            };
            AggState::Filter {
                doc_count: nested_count,
                sub_aggs: sub,
            }
        }
        AggSpec::ReverseNested { sub_aggs } => {
            let doc_count = docs.len() as u64;
            let sub = execute_segment_aggs(
                index_name,
                sub_aggs,
                seg,
                docs,
                mapping,
                now_ms,
                eval_filter,
                sec,
            );
            AggState::Filter {
                doc_count,
                sub_aggs: sub,
            }
        }
        AggSpec::SignificantTerms {
            field,
            size,
            sub_aggs,
        } => {
            let del = seg.deleted_bitmap_clone();
            let bg_total = if let Some(dls) = sec.dls_bm {
                dls.len()
            } else {
                seg.doc_count.saturating_sub(del.len() as u32) as u64
            };
            let eff = mapping.resolve_alias(field);
            let fg_total = docs.len() as u64;
            let mut buckets = HashMap::new();
            if let Some(kw) = seg.keyword_column(eff) {
                let mut bg_counts = vec![0u64; kw.dict_count];
                if let Some(dls) = sec.dls_bm {
                    for d in dls.iter() {
                        kw.for_each_ord(d, |o| bg_counts[o as usize] += 1);
                    }
                } else {
                    for d in 0..seg.doc_count {
                        if !del.contains(d) {
                            kw.for_each_ord(d, |o| bg_counts[o as usize] += 1);
                        }
                    }
                }
                let mut fg_docs: Vec<Vec<DocId>> = vec![Vec::new(); kw.dict_count];
                for &d in docs {
                    kw.for_each_ord(d, |o| fg_docs[o as usize].push(d));
                }
                for (ord, dlist) in fg_docs.into_iter().enumerate() {
                    if !dlist.is_empty() {
                        let fg = dlist.len() as u64;
                        let bg = bg_counts[ord];
                        let sub = execute_segment_aggs(
                            index_name,
                            sub_aggs,
                            seg,
                            &dlist,
                            mapping,
                            now_ms,
                            eval_filter,
                            sec,
                        );
                        buckets.insert(kw.dict_str(ord as u32).to_string(), (fg, bg, sub));
                    }
                }
            }
            AggState::SignificantTerms {
                size: *size,
                fg_total,
                bg_total,
                buckets,
            }
        }
        AggSpec::Sampler {
            shard_size,
            sub_aggs,
        } => {
            let sampled = &docs[..docs.len().min(*shard_size)];
            let sub = execute_segment_aggs(
                index_name,
                sub_aggs,
                seg,
                sampled,
                mapping,
                now_ms,
                eval_filter,
                sec,
            );
            AggState::Filter {
                doc_count: sampled.len() as u64,
                sub_aggs: sub,
            }
        }
        AggSpec::GeoBounds { field } => {
            let eff = mapping.resolve_alias(field);
            let mut top = f64::NEG_INFINITY;
            let mut bottom = f64::INFINITY;
            let mut left = f64::INFINITY;
            let mut right = f64::NEG_INFINITY;
            let mut count = 0u64;
            if let (Some(lats), Some(lons)) = (
                seg.f64_column(&format!("{eff}.__lat")),
                seg.f64_column(&format!("{eff}.__lon")),
            ) {
                for &d in docs {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        count += 1;
                        if lat > top { top = lat; }
                        if lat < bottom { bottom = lat; }
                        if lon < left { left = lon; }
                        if lon > right { right = lon; }
                    }
                }
            }
            AggState::GeoBounds {
                top,
                bottom,
                left,
                right,
                count,
            }
        }
        AggSpec::GeoCentroid { field } => {
            let eff = mapping.resolve_alias(field);
            let mut sum_lat = 0.0;
            let mut sum_lon = 0.0;
            let mut count = 0u64;
            if let (Some(lats), Some(lons)) = (
                seg.f64_column(&format!("{eff}.__lat")),
                seg.f64_column(&format!("{eff}.__lon")),
            ) {
                for &d in docs {
                    if let (Some(lat), Some(lon)) = (lats.get_first(d), lons.get_first(d)) {
                        sum_lat += lat;
                        sum_lon += lon;
                        count += 1;
                    }
                }
            }
            AggState::GeoCentroid {
                sum_lat,
                sum_lon,
                count,
            }
        }
        AggSpec::MedianAbsoluteDeviation { field } => {
            let mut vals = Vec::new();
            for_each_numeric(seg, mapping.resolve_alias(field), docs, |_, v| {
                if vals.len() < 100_000 {
                    vals.push(v);
                }
            });
            AggState::MedianAbsoluteDeviation { values: vals }
        }
        AggSpec::StringStats { field } => {
            let eff = mapping.resolve_alias(field);
            let mut count = 0u64;
            let mut min_len = usize::MAX;
            let mut max_len = 0usize;
            let mut sum_len = 0usize;
            let mut char_counts: BTreeMap<char, u64> = BTreeMap::new();
            let mut total_chars = 0u64;
            if let Some(kw) = seg.keyword_column(eff) {
                for &d in docs {
                    kw.for_each_ord(d, |ord| {
                        let s = kw.dict_str(ord);
                        let clen = s.chars().count();
                        count += 1;
                        if clen < min_len { min_len = clen; }
                        if clen > max_len { max_len = clen; }
                        sum_len += clen;
                        for ch in s.chars() {
                            *char_counts.entry(ch).or_insert(0) += 1;
                            total_chars += 1;
                        }
                    });
                }
            }
            AggState::StringStats {
                count,
                min_len,
                max_len,
                sum_len,
                char_counts,
                total_chars,
            }
        }
        AggSpec::TopMetrics {
            size,
            sort,
            metrics,
        } => {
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
                let o = a.0.total_cmp(&b.0);
                if desc { o.reverse() } else { o }
            });
            scored.truncate(*size);
            let rows = scored
                .into_iter()
                .map(|(sc, d)| {
                    let mut m = Map::new();
                    for mf in metrics {
                        if let Some(num) = read_numeric_first(seg, mf, d) {
                            m.insert(mf.clone(), json!(num));
                        } else if let Some(sv) = read_column_string_val(seg, mf, d) {
                            m.insert(mf.clone(), json!(sv));
                        } else {
                            m.insert(mf.clone(), Value::Null);
                        }
                    }
                    (sc, vec![json!(sc)], m)
                })
                .collect();
            AggState::TopMetrics {
                size: *size,
                sort: sort.clone(),
                rows,
            }
        }
        AggSpec::ScriptedMetric { map_script, .. } => {
            let mut vals = Vec::new();
            for &d in docs {
                if let Ok(bytes) = seg.doc_source_bytes(d) {
                    if let Ok(mut doc_v) = serde_json::from_slice::<Value>(&bytes) {
                        if sec.has_fls() {
                            doc_v = crate::executor::filter_json_fields(
                                doc_v,
                                sec.fls_includes,
                                sec.fls_excludes,
                            );
                        }
                        if let Ok(res) = eval_script_value(map_script, &doc_v) {
                            if !res.is_null() {
                                vals.push(res);
                            }
                        }
                    }
                }
            }
            AggState::ScriptedMetric { values: vals }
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
                let o = a.0.total_cmp(&b.0);
                if desc { o.reverse() } else { o }
            });
            scored.truncate(*size);
            let hits = scored
                .into_iter()
                .filter_map(|(sc, d)| {
                    let id = seg.doc_id_str(d)?.to_string();
                    let mut src = seg
                        .doc_source_bytes(d)
                        .ok()
                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                        .unwrap_or(Value::Null);
                    if sec.has_fls() {
                        src = crate::executor::filter_json_fields(
                            src,
                            sec.fls_includes,
                            sec.fls_excludes,
                        );
                    }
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

fn median_sorted(sorted: &[f64]) -> f64 {
    let n = sorted.len();
    if n == 0 {
        return 0.0;
    }
    if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) * 0.5
    }
}

fn agg_spec_typed_key_prefix(spec: &AggSpec) -> Option<&'static str> {
    match spec {
        AggSpec::Terms { .. } => Some("sterms"),
        AggSpec::MultiTerms { .. } => Some("multi_terms"),
        AggSpec::DateHistogram { .. } => Some("date_histogram"),
        AggSpec::AutoDateHistogram { .. } => Some("auto_date_histogram"),
        AggSpec::Histogram { .. } => Some("histogram"),
        AggSpec::Range { .. } => Some("range"),
        AggSpec::DateRange { .. } => Some("date_range"),
        AggSpec::IpRange { .. } => Some("ip_range"),
        AggSpec::GeoDistance { .. } => Some("geo_distance"),
        AggSpec::GeohashGrid { .. } => Some("geohash_grid"),
        AggSpec::Global { .. } => Some("global"),
        AggSpec::Nested { .. } => Some("nested"),
        AggSpec::ReverseNested { .. } => Some("reverse_nested"),
        AggSpec::SignificantTerms { .. } => Some("sigsterms"),
        AggSpec::Sampler { .. } => Some("sampler"),
        AggSpec::Filter { .. } => Some("filter"),
        AggSpec::Filters { .. } => Some("filters"),
        AggSpec::Missing { .. } => Some("missing"),
        AggSpec::Composite { .. } => Some("composite"),
        AggSpec::Avg { .. } => Some("avg"),
        AggSpec::Sum { .. } => Some("sum"),
        AggSpec::Min { .. } => Some("min"),
        AggSpec::Max { .. } => Some("max"),
        AggSpec::ValueCount { .. } => Some("value_count"),
        AggSpec::Stats { .. } => Some("stats"),
        AggSpec::ExtendedStats { .. } => Some("extended_stats"),
        AggSpec::Cardinality { .. } => Some("cardinality"),
        AggSpec::Percentiles { .. } => Some("tdigest_percentiles"),
        AggSpec::PercentileRanks { .. } => Some("tdigest_percentile_ranks"),
        AggSpec::WeightedAvg { .. } => Some("weighted_avg"),
        AggSpec::MedianAbsoluteDeviation { .. } => Some("median_absolute_deviation"),
        AggSpec::StringStats { .. } => Some("string_stats"),
        AggSpec::GeoBounds { .. } => Some("geo_bounds"),
        AggSpec::GeoCentroid { .. } => Some("geo_centroid"),
        AggSpec::TopHits { .. } => Some("top_hits"),
        AggSpec::TopMetrics { .. } => Some("top_metrics"),
        AggSpec::ScriptedMetric { .. } => Some("scripted_metric"),
        AggSpec::Pipeline(p) => match p {
            PipelineAggSpec::SumBucket { .. }
            | PipelineAggSpec::AvgBucket { .. }
            | PipelineAggSpec::BucketScript { .. }
            | PipelineAggSpec::CumulativeSum { .. }
            | PipelineAggSpec::SerialDiff { .. }
            | PipelineAggSpec::MovingFn { .. } => Some("simple_value"),
            PipelineAggSpec::MinBucket { .. } | PipelineAggSpec::MaxBucket { .. } => {
                Some("bucket_metric_value")
            }
            PipelineAggSpec::StatsBucket { .. } => Some("stats_bucket"),
            PipelineAggSpec::ExtendedStatsBucket { .. } => Some("extended_stats_bucket"),
            PipelineAggSpec::PercentilesBucket { .. } => Some("percentiles_bucket"),
            PipelineAggSpec::Derivative { .. } => Some("derivative"),
            PipelineAggSpec::BucketSort { .. } | PipelineAggSpec::BucketSelector { .. } => None,
        },
    }
}

fn agg_spec_sub_aggs(spec: &AggSpec) -> Option<&BTreeMap<String, AggSpec>> {
    match spec {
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
        | AggSpec::Global { sub_aggs }
        | AggSpec::Nested { sub_aggs, .. }
        | AggSpec::ReverseNested { sub_aggs }
        | AggSpec::SignificantTerms { sub_aggs, .. }
        | AggSpec::Sampler { sub_aggs, .. }
        | AggSpec::Filter { sub_aggs, .. }
        | AggSpec::Filters { sub_aggs, .. }
        | AggSpec::Missing { sub_aggs, .. }
        | AggSpec::Composite { sub_aggs, .. } => Some(sub_aggs),
        _ => None,
    }
}

fn rewrite_sub_aggs_in_value(val: &mut Value, spec: &AggSpec) {
    let Some(sub_specs) = agg_spec_sub_aggs(spec) else {
        return;
    };
    if sub_specs.is_empty() {
        return;
    }
    let Some(obj) = val.as_object_mut() else {
        return;
    };
    if let Some(buckets) = obj.get_mut("buckets") {
        if let Some(arr) = buckets.as_array_mut() {
            for b in arr {
                if let Some(bm) = b.as_object_mut() {
                    rewrite_agg_object_map(bm, sub_specs);
                }
            }
        } else if let Some(bmap) = buckets.as_object_mut() {
            for b in bmap.values_mut() {
                if let Some(bm) = b.as_object_mut() {
                    rewrite_agg_object_map(bm, sub_specs);
                }
            }
        }
    } else {
        rewrite_agg_object_map(obj, sub_specs);
    }
}

fn rewrite_agg_object_map(obj: &mut Map<String, Value>, specs: &BTreeMap<String, AggSpec>) {
    let mut updates: Vec<(String, String, Value)> = Vec::new();
    for (name, spec) in specs {
        if let Some(mut v) = obj.remove(name) {
            rewrite_sub_aggs_in_value(&mut v, spec);
            let typed_key = match agg_spec_typed_key_prefix(spec) {
                Some(prefix) => format!("{prefix}#{name}"),
                None => name.clone(),
            };
            updates.push((name.clone(), typed_key, v));
        }
    }
    for (_, typed_key, v) in updates {
        obj.insert(typed_key, v);
    }
}

/// Applies ES 8.x `?typed_keys=true` prefixes (`<agg_type>#<agg_name>`) recursively across
/// top-level aggregations and all nested bucket sub-aggregations.
pub fn apply_typed_keys(aggs: &mut BTreeMap<String, Value>, specs: &BTreeMap<String, AggSpec>) {
    let old = std::mem::take(aggs);
    for (name, mut val) in old {
        if let Some(spec) = specs.get(&name) {
            rewrite_sub_aggs_in_value(&mut val, spec);
            let new_key = match agg_spec_typed_key_prefix(spec) {
                Some(prefix) => format!("{prefix}#{name}"),
                None => name,
            };
            aggs.insert(new_key, val);
        } else {
            aggs.insert(name, val);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_nested_element_aggs<F>(
    index_name: &str,
    nested_path: &str,
    specs: &BTreeMap<String, AggSpec>,
    seg: &SegmentReader,
    elems: &[(DocId, u32)],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
    sec: &AggSecurityCtx<'_>,
) -> BTreeMap<String, AggState>
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    let mut out = BTreeMap::new();
    for (name, spec) in specs {
        let state = if !agg_spec_fields_allowed(spec, mapping, sec) {
            AggState::empty_from_spec(spec)
        } else {
            execute_single_nested_agg(
                index_name,
                nested_path,
                spec,
                seg,
                elems,
                mapping,
                now_ms,
                eval_filter,
                sec,
            )
        };
        out.insert(name.clone(), state);
    }
    out
}

fn collect_nested_elem_f64s(
    seg: &SegmentReader,
    nested_path: &str,
    field: &str,
    doc_id: DocId,
    elem_idx: u32,
    out: &mut Vec<f64>,
) {
    let ni_name = format!("{field}.__ni");
    if let Some(ni_col) = seg.i64_column(&ni_name) {
        let mut nis = Vec::new();
        ni_col.for_each_value(doc_id, |i| nis.push(i));
        if let Some(icol) = seg.i64_column(field) {
            let mut k = 0usize;
            icol.for_each_value(doc_id, |v| {
                if nis.get(k).copied() == Some(elem_idx as i64) {
                    out.push(v as f64);
                }
                k += 1;
            });
            return;
        }
        if let Some(fcol) = seg.f64_column(field) {
            let mut k = 0usize;
            fcol.for_each_value(doc_id, |v| {
                if v.is_finite() && nis.get(k).copied() == Some(elem_idx as i64) {
                    out.push(v);
                }
                k += 1;
            });
            return;
        }
    }
    // Fallback for legacy segments lacking `.__ni` columns.
    if let Ok(bytes) = seg.doc_source_bytes(doc_id) {
        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
            if let Some(elem) = rs_schema::get_dotted(&val, nested_path)
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.get(elem_idx as usize))
            {
                let rel = field
                    .strip_prefix(nested_path)
                    .and_then(|s| s.strip_prefix('.'))
                    .unwrap_or(field);
                if let Some(fv) = rs_schema::get_dotted(elem, rel).and_then(|v| v.as_f64()) {
                    if fv.is_finite() {
                        out.push(fv);
                    }
                }
            }
        }
    }
}

fn collect_nested_elem_kws(
    seg: &SegmentReader,
    nested_path: &str,
    field: &str,
    doc_id: DocId,
    elem_idx: u32,
    out: &mut Vec<String>,
) {
    let ni_name = format!("{field}.__ni");
    if let (Some(kw_col), Some(ni_col)) = (seg.keyword_column(field), seg.i64_column(&ni_name)) {
        let mut nis = Vec::new();
        ni_col.for_each_value(doc_id, |i| nis.push(i));
        let mut k = 0usize;
        kw_col.for_each_ord(doc_id, |ord| {
            if nis.get(k).copied() == Some(elem_idx as i64) {
                out.push(kw_col.dict_str(ord).to_string());
            }
            k += 1;
        });
        return;
    }
    // Fallback for legacy segments lacking `.__ni` columns.
    if let Ok(bytes) = seg.doc_source_bytes(doc_id) {
        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
            if let Some(elem) = rs_schema::get_dotted(&val, nested_path)
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.get(elem_idx as usize))
            {
                let rel = field
                    .strip_prefix(nested_path)
                    .and_then(|s| s.strip_prefix('.'))
                    .unwrap_or(field);
                if let Some(v) = rs_schema::get_dotted(elem, rel) {
                    match v {
                        Value::String(s) => out.push(s.clone()),
                        Value::Array(arr) => {
                            for item in arr {
                                if let Some(s) = item.as_str() {
                                    out.push(s.to_string());
                                }
                            }
                        }
                        other if !other.is_null() => out.push(other.to_string()),
                        _ => {}
                    }
                }
            }
        }
    }
}

fn unique_parent_docs(elems: &[(DocId, u32)]) -> Vec<DocId> {
    let mut parents = Vec::with_capacity(elems.len());
    let mut prev: Option<DocId> = None;
    for &(d, _) in elems {
        if prev != Some(d) {
            parents.push(d);
            prev = Some(d);
        }
    }
    parents
}

#[allow(clippy::too_many_arguments)]
fn execute_single_nested_agg<F>(
    index_name: &str,
    nested_path: &str,
    spec: &AggSpec,
    seg: &SegmentReader,
    elems: &[(DocId, u32)],
    mapping: &IndexMapping,
    now_ms: i64,
    eval_filter: &F,
    sec: &AggSecurityCtx<'_>,
) -> AggState
where
    F: Fn(&crate::dsl::QueryNode, &SegmentReader, &IndexMapping, i64) -> RoaringBitmap,
{
    match spec {
        AggSpec::Pipeline(p) => AggState::Pipeline(p.clone()),
        AggSpec::ReverseNested { sub_aggs } => {
            let parents = unique_parent_docs(elems);
            let sub = execute_segment_aggs(
                index_name,
                sub_aggs,
                seg,
                &parents,
                mapping,
                now_ms,
                eval_filter,
                sec,
            );
            AggState::Filter {
                doc_count: parents.len() as u64,
                sub_aggs: sub,
            }
        }
        AggSpec::Terms {
            field,
            size,
            order,
            include,
            exclude,
            missing,
            sub_aggs,
        } => {
            let eff_field = mapping.resolve_alias(field);
            let inc_re = include.as_deref().and_then(|p| Regex::new(p).ok());
            let exc_re = exclude.as_deref().and_then(|p| Regex::new(p).ok());
            let has_non_pipe_subs = sub_aggs.values().any(|s| !matches!(s, AggSpec::Pipeline(_)));

            let mut grouped: HashMap<String, Vec<(DocId, u32)>> = HashMap::new();
            let mut kws = Vec::new();
            for &(d, ei) in elems {
                kws.clear();
                collect_nested_elem_kws(seg, nested_path, eff_field, d, ei, &mut kws);
                if kws.is_empty() {
                    if let Some(m) = missing {
                        grouped.entry(m.clone()).or_default().push((d, ei));
                    }
                    continue;
                }
                kws.sort();
                kws.dedup();
                for k in &kws {
                    if let Some(re) = &inc_re {
                        if !re.is_match(k) {
                            continue;
                        }
                    }
                    if let Some(re) = &exc_re {
                        if re.is_match(k) {
                            continue;
                        }
                    }
                    grouped.entry(k.clone()).or_default().push((d, ei));
                }
            }

            let mut buckets: HashMap<String, (u64, BTreeMap<String, AggState>)> =
                HashMap::with_capacity(grouped.len());
            for (k, sub_elems) in grouped {
                let cnt = sub_elems.len() as u64;
                let sub = if has_non_pipe_subs {
                    execute_nested_element_aggs(
                        index_name,
                        nested_path,
                        sub_aggs,
                        seg,
                        &sub_elems,
                        mapping,
                        now_ms,
                        eval_filter,
                        sec,
                    )
                } else {
                    empty_agg_map(sub_aggs)
                };
                buckets.insert(k, (cnt, sub));
            }
            AggState::Terms {
                size: *size,
                order: order.clone(),
                buckets,
            }
        }
        AggSpec::Avg { field }
        | AggSpec::Sum { field }
        | AggSpec::Min { field }
        | AggSpec::Max { field }
        | AggSpec::Stats { field }
        | AggSpec::ExtendedStats { field, .. }
        | AggSpec::ValueCount { field } => {
            let kind = match spec {
                AggSpec::Avg { .. } => MetricKind::Avg,
                AggSpec::Sum { .. } => MetricKind::Sum,
                AggSpec::Min { .. } => MetricKind::Min,
                AggSpec::Max { .. } => MetricKind::Max,
                AggSpec::Stats { .. } => MetricKind::Stats,
                AggSpec::ExtendedStats { .. } => MetricKind::ExtendedStats,
                _ => MetricKind::ValueCount,
            };
            let eff_field = mapping.resolve_alias(field);
            let mut vals = Vec::new();
            let mut count = 0u64;
            let mut sum = 0.0f64;
            let mut ssq = 0.0f64;
            let mut min = f64::INFINITY;
            let mut max = f64::NEG_INFINITY;
            let need_ssq = matches!(kind, MetricKind::ExtendedStats);
            for &(d, ei) in elems {
                vals.clear();
                collect_nested_elem_f64s(seg, nested_path, eff_field, d, ei, &mut vals);
                for &v in &vals {
                    count += 1;
                    sum += v;
                    if need_ssq {
                        ssq += v * v;
                    }
                    if v < min { min = v; }
                    if v > max { max = v; }
                }
            }
            AggState::MetricStats {
                kind,
                count,
                sum,
                sum_of_squares: ssq,
                min,
                max,
            }
        }
        AggSpec::Cardinality { field } => {
            let eff_field = mapping.resolve_alias(field);
            let mut hll = HllSketch::new();
            let mut kws = Vec::new();
            let mut nums = Vec::new();
            let is_kw = seg.keyword_column(eff_field).is_some();
            for &(d, ei) in elems {
                if is_kw {
                    kws.clear();
                    collect_nested_elem_kws(seg, nested_path, eff_field, d, ei, &mut kws);
                    for k in &kws {
                        hll.add_bytes(k.as_bytes());
                    }
                } else {
                    nums.clear();
                    collect_nested_elem_f64s(seg, nested_path, eff_field, d, ei, &mut nums);
                    for &v in &nums {
                        hll.add_bytes(&v.to_bits().to_le_bytes());
                    }
                }
            }
            AggState::Cardinality { hll }
        }
        AggSpec::Percentiles { field, percents } => {
            let eff_field = mapping.resolve_alias(field);
            let mut digest = QuantileDigest::new();
            let mut nums = Vec::new();
            for &(d, ei) in elems {
                nums.clear();
                collect_nested_elem_f64s(seg, nested_path, eff_field, d, ei, &mut nums);
                for &v in &nums {
                    digest.add(v);
                }
            }
            AggState::Percentiles {
                percents: percents.clone(),
                digest,
            }
        }
        AggSpec::PercentileRanks { field, values } => {
            let eff_field = mapping.resolve_alias(field);
            let mut digest = QuantileDigest::new();
            let mut nums = Vec::new();
            for &(d, ei) in elems {
                nums.clear();
                collect_nested_elem_f64s(seg, nested_path, eff_field, d, ei, &mut nums);
                for &v in &nums {
                    digest.add(v);
                }
            }
            AggState::PercentileRanks {
                values: values.clone(),
                digest,
            }
        }
        _ => {
            // Fallback for other exotic sub-aggs on parent doc set.
            let parents = unique_parent_docs(elems);
            eval_single_agg(
                index_name,
                spec,
                seg,
                &parents,
                mapping,
                now_ms,
                eval_filter,
                sec,
            )
        }
    }
}

#[cfg(test)]
#[path = "agg_tests.rs"]
mod agg_tests;
