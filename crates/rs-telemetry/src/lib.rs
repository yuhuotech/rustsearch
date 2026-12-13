use chrono::Utc;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const MAX_METRIC_POINTS: usize = 360; // 30 minutes at 5s interval
const MAX_SLOW_QUERIES: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricPoint {
    pub timestamp_ms: i64,
    pub search_qps: f64,
    pub index_docs_per_sec: f64,
    pub avg_search_ms: f64,
    pub max_search_ms: f64,
    pub total_docs: u64,
    pub disk_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlowQueryRecord {
    pub timestamp_ms: i64,
    pub index: String,
    pub took_ms: u64,
    pub total_hits: u64,
    pub pruned_segments: usize,
    pub total_segments: usize,
    pub query_json: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub uptime_secs: u64,
    pub total_searches: u64,
    pub total_indexed_docs: u64,
    pub total_bulk_requests: u64,
    pub total_errors: u64,
    pub history: Vec<MetricPoint>,
}

/// Built-in zero-dependency telemetry store for the Console Dashboard and Prometheus `/_metrics`.
pub struct Telemetry {
    started_at: Instant,
    slow_query_threshold_ms: u64,

    total_searches: AtomicU64,
    total_search_us: AtomicU64,
    total_indexed_docs: AtomicU64,
    total_bulk_requests: AtomicU64,
    total_errors: AtomicU64,

    // Windowed deltas reset on each tick
    win_searches: AtomicU64,
    win_search_us: AtomicU64,
    win_max_search_us: AtomicU64,
    win_indexed_docs: AtomicU64,

    history: Mutex<VecDeque<MetricPoint>>,
    slow_queries: Mutex<VecDeque<SlowQueryRecord>>,
}

impl Telemetry {
    pub fn new(slow_query_threshold_ms: u64) -> Self {
        Self {
            started_at: Instant::now(),
            slow_query_threshold_ms,
            total_searches: AtomicU64::new(0),
            total_search_us: AtomicU64::new(0),
            total_indexed_docs: AtomicU64::new(0),
            total_bulk_requests: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
            win_searches: AtomicU64::new(0),
            win_search_us: AtomicU64::new(0),
            win_max_search_us: AtomicU64::new(0),
            win_indexed_docs: AtomicU64::new(0),
            history: Mutex::new(VecDeque::with_capacity(MAX_METRIC_POINTS)),
            slow_queries: Mutex::new(VecDeque::with_capacity(MAX_SLOW_QUERIES)),
        }
    }

    pub fn record_search(
        &self,
        index: &str,
        took_us: u64,
        total_hits: u64,
        total_segments: usize,
        pruned_segments: usize,
        query_json: &serde_json::Value,
    ) {
        self.total_searches.fetch_add(1, Ordering::Relaxed);
        self.total_search_us.fetch_add(took_us, Ordering::Relaxed);
        self.win_searches.fetch_add(1, Ordering::Relaxed);
        self.win_search_us.fetch_add(took_us, Ordering::Relaxed);
        self.win_max_search_us.fetch_max(took_us, Ordering::Relaxed);

        let took_ms = took_us / 1000;
        if took_ms >= self.slow_query_threshold_ms {
            let mut sq = self.slow_queries.lock();
            if sq.len() >= MAX_SLOW_QUERIES {
                sq.pop_front();
            }
            sq.push_back(SlowQueryRecord {
                timestamp_ms: Utc::now().timestamp_millis(),
                index: index.to_string(),
                took_ms,
                total_hits,
                pruned_segments,
                total_segments,
                query_json: query_json.clone(),
            });
        }
    }

    pub fn record_indexed(&self, docs_count: u64, is_bulk: bool) {
        self.total_indexed_docs
            .fetch_add(docs_count, Ordering::Relaxed);
        self.win_indexed_docs
            .fetch_add(docs_count, Ordering::Relaxed);
        if is_bulk {
            self.total_bulk_requests.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_error(&self) {
        self.total_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// Captures a periodic time-series sample (called every `interval_secs` by background task).
    pub fn sample_tick(&self, interval_secs: f64, total_docs: u64, disk_bytes: u64) {
        let searches = self.win_searches.swap(0, Ordering::Relaxed);
        let search_us = self.win_search_us.swap(0, Ordering::Relaxed);
        let max_us = self.win_max_search_us.swap(0, Ordering::Relaxed);
        let docs = self.win_indexed_docs.swap(0, Ordering::Relaxed);

        let secs = interval_secs.max(0.1);
        let avg_ms = if searches > 0 {
            (search_us as f64 / searches as f64) / 1000.0
        } else {
            0.0
        };
        let point = MetricPoint {
            timestamp_ms: Utc::now().timestamp_millis(),
            search_qps: searches as f64 / secs,
            index_docs_per_sec: docs as f64 / secs,
            avg_search_ms: (avg_ms * 100.0).round() / 100.0,
            max_search_ms: ((max_us as f64 / 1000.0) * 100.0).round() / 100.0,
            total_docs,
            disk_bytes,
        };

        let mut h = self.history.lock();
        if h.len() >= MAX_METRIC_POINTS {
            h.pop_front();
        }
        h.push_back(point);
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            uptime_secs: self.started_at.elapsed().as_secs(),
            total_searches: self.total_searches.load(Ordering::Relaxed),
            total_indexed_docs: self.total_indexed_docs.load(Ordering::Relaxed),
            total_bulk_requests: self.total_bulk_requests.load(Ordering::Relaxed),
            total_errors: self.total_errors.load(Ordering::Relaxed),
            history: self.history.lock().iter().cloned().collect(),
        }
    }

    pub fn slow_queries(&self) -> Vec<SlowQueryRecord> {
        self.slow_queries.lock().iter().rev().cloned().collect()
    }

    pub fn render_prometheus(&self, total_docs: u64, total_indices: usize, disk_bytes: u64) -> String {
        let searches = self.total_searches.load(Ordering::Relaxed);
        let search_us = self.total_search_us.load(Ordering::Relaxed);
        let indexed = self.total_indexed_docs.load(Ordering::Relaxed);
        let bulks = self.total_bulk_requests.load(Ordering::Relaxed);
        let errors = self.total_errors.load(Ordering::Relaxed);
        let uptime = self.started_at.elapsed().as_secs();

        format!(
            "# HELP rustsearch_uptime_seconds Node uptime in seconds\n\
             # TYPE rustsearch_uptime_seconds gauge\n\
             rustsearch_uptime_seconds {uptime}\n\
             # HELP rustsearch_searches_total Total executed search requests\n\
             # TYPE rustsearch_searches_total counter\n\
             rustsearch_searches_total {searches}\n\
             # HELP rustsearch_search_duration_microseconds_total Cumulative search time in microseconds\n\
             # TYPE rustsearch_search_duration_microseconds_total counter\n\
             rustsearch_search_duration_microseconds_total {search_us}\n\
             # HELP rustsearch_indexed_docs_total Total indexed documents\n\
             # TYPE rustsearch_indexed_docs_total counter\n\
             rustsearch_indexed_docs_total {indexed}\n\
             # HELP rustsearch_bulk_requests_total Total bulk API requests\n\
             # TYPE rustsearch_bulk_requests_total counter\n\
             rustsearch_bulk_requests_total {bulks}\n\
             # HELP rustsearch_errors_total Total API errors\n\
             # TYPE rustsearch_errors_total counter\n\
             rustsearch_errors_total {errors}\n\
             # HELP rustsearch_live_docs Current live document count\n\
             # TYPE rustsearch_live_docs gauge\n\
             rustsearch_live_docs {total_docs}\n\
             # HELP rustsearch_indices_count Current index count\n\
             # TYPE rustsearch_indices_count gauge\n\
             rustsearch_indices_count {total_indices}\n\
             # HELP rustsearch_store_size_bytes Total segment disk footprint in bytes\n\
             # TYPE rustsearch_store_size_bytes gauge\n\
             rustsearch_store_size_bytes {disk_bytes}\n"
        )
    }
}

#[cfg(test)]
mod lib_tests;
