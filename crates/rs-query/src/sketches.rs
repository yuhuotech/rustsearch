use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;

const HLL_P: u32 = 12; // 4096 registers -> 4 KB fixed footprint, ~1.6% standard error, TB-safe!
const HLL_M: usize = 1 << HLL_P;

/// HyperLogLog++ cardinality estimator: O(1) fixed 4KB memory regardless of cardinality,
/// fully mergeable across segments & distributed shards.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HllSketch {
    registers: Vec<u8>,
}

impl Default for HllSketch {
    fn default() -> Self {
        Self::new()
    }
}

impl HllSketch {
    pub fn new() -> Self {
        Self {
            registers: vec![0u8; HLL_M],
        }
    }

    #[inline]
    pub fn add_bytes(&mut self, data: &[u8]) {
        if self.registers.len() != HLL_M {
            self.registers.resize(HLL_M, 0);
        }
        let hash = xxh3_64(data);
        let idx = (hash >> (64 - HLL_P)) as usize;
        let rem = (hash << HLL_P) | (1u64 << (HLL_P - 1));
        let rho = (rem.leading_zeros() + 1) as u8;
        if rho > self.registers[idx] {
            self.registers[idx] = rho;
        }
    }

    #[inline]
    pub fn add_i64(&mut self, v: i64) {
        self.add_bytes(&v.to_le_bytes());
    }

    pub fn merge_from(&mut self, other: &HllSketch) {
        if other.registers.len() != HLL_M {
            return;
        }
        if self.registers.len() != HLL_M {
            self.registers.resize(HLL_M, 0);
        }
        for (a, &b) in self.registers.iter_mut().zip(other.registers.iter()) {
            if b > *a {
                *a = b;
            }
        }
    }

    pub fn estimate(&self) -> u64 {
        if self.registers.len() != HLL_M {
            return 0;
        }
        let m = HLL_M as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let mut sum = 0.0f64;
        let mut zeros = 0usize;
        for &r in &self.registers {
            sum += 2.0f64.powi(-(r as i32));
            if r == 0 {
                zeros += 1;
            }
        }
        if sum <= 0.0 || !sum.is_finite() {
            return 0;
        }
        let raw = alpha * m * m / sum;
        let est = if raw <= 2.5 * m && zeros > 0 {
            // LinearCounting small-range correction (exact for small cardinalities)
            m * (m / zeros as f64).ln()
        } else {
            raw
        };
        if !est.is_finite() || est < 0.0 {
            0
        } else {
            est.round() as u64
        }
    }
}

const MAX_CENTROIDS: usize = 256;

/// Mergeable T-Digest style quantile estimator for `percentiles` and `percentile_ranks`.
/// Compresses arbitrarily many values into <= 256 weighted centroids while preserving tail accuracy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuantileDigest {
    /// Sorted weighted centroids `(mean, weight)`.
    centroids: Vec<(f64, f64)>,
    total_weight: f64,
    min: f64,
    max: f64,
}

impl Default for QuantileDigest {
    fn default() -> Self {
        Self::new()
    }
}

impl QuantileDigest {
    pub fn new() -> Self {
        Self {
            centroids: Vec::new(),
            total_weight: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    #[inline]
    pub fn add(&mut self, val: f64) {
        if !val.is_finite() {
            return;
        }
        if val < self.min {
            self.min = val;
        }
        if val > self.max {
            self.max = val;
        }
        self.centroids.push((val, 1.0));
        self.total_weight += 1.0;
        if self.centroids.len() >= MAX_CENTROIDS * 4 {
            self.compress();
        }
    }

    pub fn merge_from(&mut self, other: &QuantileDigest) {
        if other.total_weight == 0.0 {
            return;
        }
        if other.min < self.min {
            self.min = other.min;
        }
        if other.max > self.max {
            self.max = other.max;
        }
        self.centroids.extend_from_slice(&other.centroids);
        self.total_weight += other.total_weight;
        if self.centroids.len() >= MAX_CENTROIDS * 2 {
            self.compress();
        }
    }

    pub fn compress(&mut self) {
        if self.centroids.len() <= MAX_CENTROIDS {
            self.centroids.sort_by(|a, b| a.0.total_cmp(&b.0));
            return;
        }
        self.centroids.sort_by(|a, b| a.0.total_cmp(&b.0));

        let mut merged: Vec<(f64, f64)> = Vec::with_capacity(MAX_CENTROIDS + 4);
        let mut cur_mean = self.centroids[0].0;
        let mut cur_w = self.centroids[0].1;
        let mut w_so_far = 0.0;
        let total = self.total_weight.max(1.0);
        let compression = (MAX_CENTROIDS as f64) * 0.5;

        for &(mean, w) in &self.centroids[1..] {
            let q = (w_so_far + cur_w * 0.5) / total;
            // T-Digest scale limit: tighter centroids near p0 / p99 tails, wider in middle!
            let limit = (4.0 * total * q * (1.0 - q) / compression).max(1.0);
            if cur_w + w <= limit {
                let next_w = cur_w + w;
                cur_mean = (cur_mean * cur_w + mean * w) / next_w;
                cur_w = next_w;
            } else {
                merged.push((cur_mean, cur_w));
                w_so_far += cur_w;
                cur_mean = mean;
                cur_w = w;
            }
        }
        merged.push((cur_mean, cur_w));
        self.centroids = merged;
    }

    /// Returns estimated value at percentile `p` where `p` is in `0.0..=100.0`.
    pub fn percentile(&mut self, p: f64) -> Option<f64> {
        if self.total_weight == 0.0 {
            return None;
        }
        self.compress();
        let q = (p / 100.0).clamp(0.0, 1.0);
        if q == 0.0 {
            return Some(self.min);
        }
        if q == 1.0 {
            return Some(self.max);
        }
        let target = q * self.total_weight;
        let mut cum = 0.0;
        for (i, &(mean, w)) in self.centroids.iter().enumerate() {
            let mid = cum + w * 0.5;
            if mid >= target {
                if i == 0 {
                    return Some(mean);
                }
                let (prev_mean, prev_w) = self.centroids[i - 1];
                let prev_mid = cum - prev_w * 0.5;
                let frac = ((target - prev_mid) / (mid - prev_mid).max(1e-9)).clamp(0.0, 1.0);
                return Some(prev_mean + frac * (mean - prev_mean));
            }
            cum += w;
        }
        Some(self.max)
    }

    /// Returns percentage of values `<= value` in `0.0..=100.0`.
    pub fn percentile_rank(&mut self, value: f64) -> Option<f64> {
        if self.total_weight == 0.0 {
            return None;
        }
        self.compress();
        if value < self.min {
            return Some(0.0);
        }
        if value >= self.max {
            return Some(100.0);
        }
        let mut below = 0.0;
        for &(mean, w) in &self.centroids {
            if mean <= value {
                below += w;
            } else {
                break;
            }
        }
        Some((below / self.total_weight) * 100.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hll_and_quantile_digest_merge() {
        let mut h1 = HllSketch::new();
        let mut h2 = HllSketch::new();
        for i in 0..6000 {
            h1.add_i64(i);
        }
        for i in 4000..10000 {
            h2.add_i64(i);
        }
        h1.merge_from(&h2);
        let est = h1.estimate();
        assert!(est > 9200 && est < 10800, "HLL estimate out of range: {est}");

        let mut d1 = QuantileDigest::new();
        let mut d2 = QuantileDigest::new();
        for i in 1..=5000 {
            d1.add(i as f64);
        }
        for i in 5001..=10000 {
            d2.add(i as f64);
        }
        d1.merge_from(&d2);
        let p50 = d1.percentile(50.0).unwrap();
        let p99 = d1.percentile(99.0).unwrap();
        assert!((p50 - 5000.0).abs() < 150.0, "p50={p50}");
        assert!((p99 - 9900.0).abs() < 80.0, "p99={p99}");
    }

    #[test]
    fn test_quantile_digest_default_min_max_and_empty_hll() {
        // QuantileDigest::default() must start with INFINITY/NEG_INFINITY (not 0.0)
        let mut d = QuantileDigest::default();
        d.add(100.0);
        d.add(200.0);
        assert_eq!(d.percentile(0.0).unwrap(), 100.0, "QuantileDigest::default polluted min with 0.0");

        let mut d_neg = QuantileDigest::default();
        d_neg.add(-200.0);
        d_neg.add(-100.0);
        assert_eq!(d_neg.percentile(100.0).unwrap(), -100.0, "QuantileDigest::default polluted max with 0.0");

        // Deserialized empty/corrupted HllSketch must not panic or divide by zero
        let bad_hll: HllSketch = serde_json::from_str(r#"{"registers":[]}"#).unwrap();
        assert_eq!(bad_hll.estimate(), 0);
        let mut h = HllSketch::new();
        h.merge_from(&bad_hll);
        assert_eq!(h.estimate(), 0);
    }
}

#[cfg(test)]
#[path = "sketches_tests.rs"]
mod sketches_tests;
