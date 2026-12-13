use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_128;

/// Runtime CPU vector instruction set capabilities used for dispatch.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SimdCapabilities {
    pub arch: &'static str,
    pub avx2: bool,
    pub avx512f: bool,
    pub neon: bool,
}

impl SimdCapabilities {
    pub fn detect() -> Self {
        #[cfg(target_arch = "x86_64")]
        {
            Self {
                arch: "x86_64",
                avx2: std::is_x86_feature_detected!("avx2"),
                avx512f: std::is_x86_feature_detected!("avx512f"),
                neon: false,
            }
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self {
                arch: "aarch64",
                avx2: false,
                avx512f: false,
                neon: true,
            }
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            Self {
                arch: std::env::consts::ARCH,
                avx2: false,
                avx512f: false,
                neon: false,
            }
        }
    }
}

/// Computes minimal bit width required to represent `max_val`.
#[inline]
pub fn bits_needed(max_val: u32) -> u8 {
    if max_val == 0 {
        0
    } else {
        (32 - max_val.leading_zeros()) as u8
    }
}

/// Bit-packs arbitrary slice of u32 values using uniform `bit_width` bits per value.
/// Returns packed bytes prefixed by `[bit_width: u8]`.
pub fn encode_u32_bitpack(values: &[u32], out: &mut Vec<u8>) -> u8 {
    let max_val = values.iter().copied().max().unwrap_or(0);
    let bit_width = bits_needed(max_val);
    out.push(bit_width);
    if bit_width == 0 || values.is_empty() {
        return bit_width;
    }

    let total_bits = values.len() * (bit_width as usize);
    let total_bytes = total_bits.div_ceil(8);
    let start_len = out.len();
    out.resize(start_len + total_bytes, 0);
    let buf = &mut out[start_len..];

    let mut bit_pos: usize = 0;
    for &v in values {
        let mut remaining = bit_width as usize;
        let mut val = v as u64;
        while remaining > 0 {
            let byte_idx = bit_pos / 8;
            let bit_off = bit_pos % 8;
            let take = (8 - bit_off).min(remaining);
            let mask = ((1u64 << take) - 1) as u8;
            buf[byte_idx] |= ((val as u8) & mask) << bit_off;
            val >>= take;
            bit_pos += take;
            remaining -= take;
        }
    }
    bit_width
}

/// Decodes `count` bit-packed u32 values written by `encode_u32_bitpack`.
/// Returns number of bytes consumed from `input`.
pub fn decode_u32_bitpack(input: &[u8], count: usize, out: &mut Vec<u32>) -> usize {
    out.clear();
    if input.is_empty() || count == 0 {
        return if input.is_empty() { 0 } else { 1 };
    }
    let bit_width = input[0] as usize;
    if bit_width > 32 {
        return 0;
    }
    if bit_width == 0 {
        out.resize(count, 0);
        return 1;
    }

    let Some(total_bits) = count.checked_mul(bit_width) else {
        return 0;
    };
    let total_bytes = total_bits.div_ceil(8);
    let Some(end_off) = 1usize.checked_add(total_bytes) else {
        return 0;
    };
    if end_off > input.len() {
        return 0;
    }
    let buf = &input[1..end_off];
    out.reserve(count);

    // Fast unrolled byte-aligned lanes for common bit widths (8, 16, 32).
    match bit_width {
        8 => {
            for &b in &buf[..count] {
                out.push(b as u32);
            }
            return 1 + total_bytes;
        }
        16 => {
            for chunk in buf[..count * 2].chunks_exact(2) {
                out.push(u16::from_le_bytes([chunk[0], chunk[1]]) as u32);
            }
            return 1 + total_bytes;
        }
        32 => {
            for chunk in buf[..count * 4].chunks_exact(4) {
                out.push(u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            return 1 + total_bytes;
        }
        _ => {}
    }

    let mut bit_pos: usize = 0;
    for _ in 0..count {
        let mut remaining = bit_width;
        let mut val: u32 = 0;
        let mut shift: usize = 0;
        while remaining > 0 {
            let byte_idx = bit_pos / 8;
            let bit_off = bit_pos % 8;
            let take = (8 - bit_off).min(remaining);
            let mask = (1u16 << take) - 1;
            let chunk = ((buf[byte_idx] >> bit_off) as u16 & mask) as u32;
            val |= chunk << shift;
            shift += take;
            bit_pos += take;
            remaining -= take;
        }
        out.push(val);
    }
    1 + total_bytes
}

/// Delta + Bitpacking encoder for strictly increasing doc_id blocks (up to 128 docs per block).
pub fn encode_u32_delta_block(sorted_docs: &[u32], base_doc: u32, out: &mut Vec<u8>) {
    assert!(
        sorted_docs.len() <= 128,
        "encode_u32_delta_block supports at most 128 docs per block, got {}",
        sorted_docs.len()
    );
    let mut deltas = [0u32; 128];
    let mut prev = base_doc;
    for (i, &doc) in sorted_docs.iter().enumerate() {
        deltas[i] = if i == 0 && base_doc == 0 {
            doc
        } else {
            doc.saturating_sub(prev)
        };
        prev = doc;
    }
    encode_u32_bitpack(&deltas[..sorted_docs.len()], out);
}

/// Decodes a delta + bitpacked doc_id block with hardware-accelerated SIMD prefix sum (NEON / AVX2).
pub fn decode_u32_delta_block(
    input: &[u8],
    count: usize,
    base_doc: u32,
    out: &mut Vec<u32>,
) -> usize {
    let consumed = decode_u32_bitpack(input, count, out);
    if !out.is_empty() {
        simd_prefix_sum_u32(out, base_doc);
    }
    consumed
}

/// In-place SIMD prefix sum for delta-decoded doc_id blocks.
#[inline]
pub fn simd_prefix_sum_u32(vals: &mut [u32], base_doc: u32) {
    #[cfg(target_arch = "aarch64")]
    {
        // Safety: NEON is mandatory on aarch64.
        unsafe { neon_prefix_sum_u32(vals, base_doc) };
        return;
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") {
            // Safety: runtime detected AVX2.
            unsafe { avx2_prefix_sum_u32(vals, base_doc) };
            return;
        }
    }
    #[allow(unreachable_code)]
    scalar_prefix_sum_u32(vals, base_doc);
}

#[inline]
fn scalar_prefix_sum_u32(vals: &mut [u32], base_doc: u32) {
    let mut prev = base_doc;
    for (i, v) in vals.iter_mut().enumerate() {
        if i == 0 && base_doc == 0 {
            prev = *v;
        } else {
            prev = prev.wrapping_add(*v);
            *v = prev;
        }
    }
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon_prefix_sum_u32(vals: &mut [u32], base_doc: u32) {
    use std::arch::aarch64::*;
    unsafe {
        let zero = vdupq_n_u32(0);
        let mut carry = vdupq_n_u32(base_doc);
        let mut i = 0usize;
        let len = vals.len();
        while i + 4 <= len {
            let ptr = vals.as_mut_ptr().add(i);
            let v = vld1q_u32(ptr);
            let s1 = vextq_u32::<3>(zero, v);
            let t1 = vaddq_u32(v, s1);
            let s2 = vextq_u32::<2>(zero, t1);
            let t2 = vaddq_u32(t1, s2);
            let res = vaddq_u32(t2, carry);
            vst1q_u32(ptr, res);
            let last = vgetq_lane_u32::<3>(res);
            carry = vdupq_n_u32(last);
            i += 4;
        }
        let mut prev = vgetq_lane_u32::<0>(carry);
        while i < len {
            prev = prev.wrapping_add(vals[i]);
            vals[i] = prev;
            i += 1;
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_prefix_sum_u32(vals: &mut [u32], base_doc: u32) {
    use std::arch::x86_64::*;
    unsafe {
        let mut carry = base_doc;
        let mut i = 0usize;
        let len = vals.len();
        while i + 4 <= len {
            let ptr = vals.as_mut_ptr().add(i) as *mut __m128i;
            let v = _mm_loadu_si128(ptr);
            let t1 = _mm_add_epi32(v, _mm_slli_si128::<4>(v));
            let t2 = _mm_add_epi32(t1, _mm_slli_si128::<8>(t1));
            let res = _mm_add_epi32(t2, _mm_set1_epi32(carry as i32));
            _mm_storeu_si128(ptr, res);
            carry = _mm_extract_epi32::<3>(res) as u32;
            i += 4;
        }
        while i < len {
            carry = carry.wrapping_add(vals[i]);
            vals[i] = carry;
            i += 1;
        }
    }
}

/// Vectorized sum + min + max + sum_of_squares over f64 columnar batches (used by 4096-row aggs).
/// Ignores NaN elements consistently across scalar, NEON, and AVX2 paths.
pub fn simd_stats_f64(vals: &[f64], need_ssq: bool) -> (f64, f64, f64, f64) {
    if vals.is_empty() {
        return (0.0, 0.0, f64::INFINITY, f64::NEG_INFINITY);
    }
    #[cfg(target_arch = "aarch64")]
    {
        let res = unsafe { neon_stats_f64(vals, need_ssq) };
        if !res.0.is_nan() && !res.2.is_nan() && !res.3.is_nan() {
            return res;
        }
        return scalar_stats_f64(vals, need_ssq);
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") {
            let res = unsafe { avx2_stats_f64(vals, need_ssq) };
            if !res.0.is_nan() && !res.2.is_nan() && !res.3.is_nan() {
                return res;
            }
            return scalar_stats_f64(vals, need_ssq);
        }
    }
    #[allow(unreachable_code)]
    scalar_stats_f64(vals, need_ssq)
}

fn scalar_stats_f64(vals: &[f64], need_ssq: bool) -> (f64, f64, f64, f64) {
    let mut sum = 0.0;
    let mut ssq = 0.0;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    for &v in vals {
        if v.is_nan() {
            continue;
        }
        sum += v;
        if need_ssq {
            ssq += v * v;
        }
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    (sum, ssq, min, max)
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon_stats_f64(vals: &[f64], need_ssq: bool) -> (f64, f64, f64, f64) {
    use std::arch::aarch64::*;
    unsafe {
        let mut vsum = vdupq_n_f64(0.0);
        let mut vssq = vdupq_n_f64(0.0);
        let mut vmin = vdupq_n_f64(f64::INFINITY);
        let mut vmax = vdupq_n_f64(f64::NEG_INFINITY);

        let mut i = 0usize;
        let len = vals.len();
        while i + 2 <= len {
            let v = vld1q_f64(vals.as_ptr().add(i));
            vsum = vaddq_f64(vsum, v);
            if need_ssq {
                vssq = vfmaq_f64(vssq, v, v);
            }
            vmin = vminq_f64(vmin, v);
            vmax = vmaxq_f64(vmax, v);
            i += 2;
        }

        let mut sum = vgetq_lane_f64::<0>(vsum) + vgetq_lane_f64::<1>(vsum);
        let mut ssq = vgetq_lane_f64::<0>(vssq) + vgetq_lane_f64::<1>(vssq);
        let mut min = vgetq_lane_f64::<0>(vmin).min(vgetq_lane_f64::<1>(vmin));
        let mut max = vgetq_lane_f64::<0>(vmax).max(vgetq_lane_f64::<1>(vmax));

        while i < len {
            let v = *vals.get_unchecked(i);
            sum += v;
            if need_ssq {
                ssq += v * v;
            }
            if v < min {
                min = v;
            }
            if v > max {
                max = v;
            }
            i += 1;
        }
        (sum, ssq, min, max)
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_stats_f64(vals: &[f64], need_ssq: bool) -> (f64, f64, f64, f64) {
    use std::arch::x86_64::*;
    unsafe {
        let mut vsum = _mm256_setzero_pd();
        let mut vssq = _mm256_setzero_pd();
        let mut vmin = _mm256_set1_pd(f64::INFINITY);
        let mut vmax = _mm256_set1_pd(f64::NEG_INFINITY);

        let mut i = 0usize;
        let len = vals.len();
        while i + 4 <= len {
            let v = _mm256_loadu_pd(vals.as_ptr().add(i));
            vsum = _mm256_add_pd(vsum, v);
            if need_ssq {
                vssq = _mm256_add_pd(vssq, _mm256_mul_pd(v, v));
            }
            vmin = _mm256_min_pd(vmin, v);
            vmax = _mm256_max_pd(vmax, v);
            i += 4;
        }
        let mut sum_a = [0.0f64; 4];
        let mut ssq_a = [0.0f64; 4];
        let mut min_a = [0.0f64; 4];
        let mut max_a = [0.0f64; 4];
        _mm256_storeu_pd(sum_a.as_mut_ptr(), vsum);
        _mm256_storeu_pd(ssq_a.as_mut_ptr(), vssq);
        _mm256_storeu_pd(min_a.as_mut_ptr(), vmin);
        _mm256_storeu_pd(max_a.as_mut_ptr(), vmax);

        let mut sum = sum_a.iter().sum::<f64>();
        let mut ssq = ssq_a.iter().sum::<f64>();
        let mut min = min_a.into_iter().fold(f64::INFINITY, f64::min);
        let mut max = max_a.into_iter().fold(f64::NEG_INFINITY, f64::max);

        while i < len {
            let v = vals[i];
            sum += v;
            if need_ssq {
                ssq += v * v;
            }
            if v < min {
                min = v;
            }
            if v > max {
                max = v;
            }
            i += 1;
        }
        (sum, ssq, min, max)
    }
}

/// SIMD-accelerated dot product for dense float32 vectors (NEON / AVX2).
#[inline]
pub fn simd_dot_f32(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    {
        return unsafe { neon_dot_f32(a, b) };
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") {
            return unsafe { avx2_dot_f32(a, b) };
        }
    }
    #[allow(unreachable_code)]
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

/// SIMD-accelerated squared L2 Euclidean distance for dense float32 vectors.
#[inline]
pub fn simd_l2_sq_f32(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    {
        return unsafe { neon_l2_sq_f32(a, b) };
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") {
            return unsafe { avx2_l2_sq_f32(a, b) };
        }
    }
    #[allow(unreachable_code)]
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| {
            let d = x - y;
            d * d
        })
        .sum()
}

/// SIMD-accelerated cosine similarity in `[-1.0, 1.0]`.
/// Falls back to max-abs scaled f64 computation if f32 norms overflow or underflow.
#[inline]
pub fn simd_cosine_f32(a: &[f32], b: &[f32]) -> f32 {
    let dot = simd_dot_f32(a, b);
    let aa = simd_dot_f32(a, a);
    let bb = simd_dot_f32(b, b);
    if dot.is_finite() && aa.is_finite() && bb.is_finite() && aa > 0.0 && bb > 0.0 {
        return (dot / (aa.sqrt() * bb.sqrt())).clamp(-1.0, 1.0);
    }
    let len = a.len().min(b.len());
    let max_a = a[..len]
        .iter()
        .map(|v| (*v as f64).abs())
        .fold(0.0_f64, f64::max);
    let max_b = b[..len]
        .iter()
        .map(|v| (*v as f64).abs())
        .fold(0.0_f64, f64::max);
    if !max_a.is_finite() || !max_b.is_finite() || max_a == 0.0 || max_b == 0.0 {
        return 0.0;
    }
    let (mut s_dot, mut s_aa, mut s_bb) = (0.0_f64, 0.0_f64, 0.0_f64);
    for i in 0..len {
        let xa = (a[i] as f64) / max_a;
        let xb = (b[i] as f64) / max_b;
        s_dot += xa * xb;
        s_aa += xa * xa;
        s_bb += xb * xb;
    }
    let denom = s_aa.sqrt() * s_bb.sqrt();
    if denom == 0.0 || !denom.is_finite() {
        0.0
    } else {
        (s_dot / denom).clamp(-1.0, 1.0) as f32
    }
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon_dot_f32(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;
    unsafe {
        let mut acc = vdupq_n_f32(0.0);
        let mut i = 0usize;
        let len = a.len().min(b.len());
        while i + 4 <= len {
            let va = vld1q_f32(a.as_ptr().add(i));
            let vb = vld1q_f32(b.as_ptr().add(i));
            acc = vfmaq_f32(acc, va, vb);
            i += 4;
        }
        let mut sum = vaddvq_f32(acc);
        while i < len {
            sum += *a.get_unchecked(i) * *b.get_unchecked(i);
            i += 1;
        }
        sum
    }
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon_l2_sq_f32(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::aarch64::*;
    unsafe {
        let mut acc = vdupq_n_f32(0.0);
        let mut i = 0usize;
        let len = a.len().min(b.len());
        while i + 4 <= len {
            let va = vld1q_f32(a.as_ptr().add(i));
            let vb = vld1q_f32(b.as_ptr().add(i));
            let diff = vsubq_f32(va, vb);
            acc = vfmaq_f32(acc, diff, diff);
            i += 4;
        }
        let mut sum = vaddvq_f32(acc);
        while i < len {
            let d = *a.get_unchecked(i) - *b.get_unchecked(i);
            sum += d * d;
            i += 1;
        }
        sum
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_dot_f32(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;
    unsafe {
        let mut acc = _mm256_setzero_ps();
        let mut i = 0usize;
        let len = a.len().min(b.len());
        while i + 8 <= len {
            let va = _mm256_loadu_ps(a.as_ptr().add(i));
            let vb = _mm256_loadu_ps(b.as_ptr().add(i));
            acc = _mm256_add_ps(acc, _mm256_mul_ps(va, vb));
            i += 8;
        }
        let mut arr = [0.0f32; 8];
        _mm256_storeu_ps(arr.as_mut_ptr(), acc);
        let mut sum: f32 = arr.iter().sum();
        while i < len {
            sum += a[i] * b[i];
            i += 1;
        }
        sum
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2_l2_sq_f32(a: &[f32], b: &[f32]) -> f32 {
    use std::arch::x86_64::*;
    unsafe {
        let mut acc = _mm256_setzero_ps();
        let mut i = 0usize;
        let len = a.len().min(b.len());
        while i + 8 <= len {
            let va = _mm256_loadu_ps(a.as_ptr().add(i));
            let vb = _mm256_loadu_ps(b.as_ptr().add(i));
            let diff = _mm256_sub_ps(va, vb);
            acc = _mm256_add_ps(acc, _mm256_mul_ps(diff, diff));
            i += 8;
        }
        let mut arr = [0.0f32; 8];
        _mm256_storeu_ps(arr.as_mut_ptr(), acc);
        let mut sum: f32 = arr.iter().sum();
        while i < len {
            let d = a[i] - b[i];
            sum += d * d;
            i += 1;
        }
        sum
    }
}

/// Lightweight, serializable double-hashed Bloom Filter (xxHash3-128) for segment pruning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BloomFilter {
    bits: Vec<u64>,
    num_bits: u64,
    num_hashes: u32,
}

impl BloomFilter {
    pub fn with_capacity(expected_items: usize) -> Self {
        let items = expected_items.max(16);
        let num_bits = (items * 10).next_multiple_of(64) as u64;
        let words = (num_bits / 64) as usize;
        Self {
            bits: vec![0u64; words],
            num_bits,
            num_hashes: 7,
        }
    }

    /// Checks internal invariants so corrupted deserialized filters can never panic or DoS.
    #[inline]
    pub fn is_valid(&self) -> bool {
        if self.num_bits == 0 {
            return true;
        }
        self.num_hashes <= 64
            && !self.bits.is_empty()
            && (self.bits.len() as u64).saturating_mul(64) >= self.num_bits
    }

    #[inline]
    pub fn insert(&mut self, bytes: &[u8]) {
        if self.num_bits == 0 || !self.is_valid() {
            return;
        }
        let hash = xxh3_128(bytes);
        let h1 = hash as u64;
        let h2 = (hash >> 64) as u64;
        for i in 0..self.num_hashes.min(64) as u64 {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let bit_idx = (combined % self.num_bits) as usize;
            let word = bit_idx / 64;
            if word < self.bits.len() {
                self.bits[word] |= 1u64 << (bit_idx % 64);
            }
        }
    }

    #[inline]
    pub fn may_contain(&self, bytes: &[u8]) -> bool {
        if self.num_bits == 0 || !self.is_valid() {
            return true;
        }
        let hash = xxh3_128(bytes);
        let h1 = hash as u64;
        let h2 = (hash >> 64) as u64;
        for i in 0..self.num_hashes.min(64) as u64 {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let bit_idx = (combined % self.num_bits) as usize;
            let word = bit_idx / 64;
            if word >= self.bits.len() {
                return true;
            }
            if (self.bits[word] & (1u64 << (bit_idx % 64))) == 0 {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitpack_roundtrip() {
        let src: Vec<u32> = (0..128).map(|i| (i * 13) % 511).collect();
        let mut encoded = Vec::new();
        let bw = encode_u32_bitpack(&src, &mut encoded);
        assert_eq!(bw, 9);

        let mut decoded = Vec::new();
        let consumed = decode_u32_bitpack(&encoded, src.len(), &mut decoded);
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, src);
    }

    #[test]
    fn test_delta_block_roundtrip_simd() {
        let docs: Vec<u32> = (0..128).map(|i| 1000 + i * 7).collect();
        let mut encoded = Vec::new();
        encode_u32_delta_block(&docs, 995, &mut encoded);

        let mut decoded = Vec::new();
        let consumed = decode_u32_delta_block(&encoded, docs.len(), 995, &mut decoded);
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, docs);

        // Also test base_doc = 0 and non-multiple-of-4 tail
        let docs2: Vec<u32> = vec![0, 3, 10, 11, 25, 40, 100];
        encoded.clear();
        encode_u32_delta_block(&docs2, 0, &mut encoded);
        decode_u32_delta_block(&encoded, docs2.len(), 0, &mut decoded);
        assert_eq!(decoded, docs2);
    }

    #[test]
    fn test_simd_stats_and_vectors() {
        let vals: Vec<f64> = (1..=131).map(|x| x as f64 * 1.5).collect();
        let (sum, ssq, min, max) = simd_stats_f64(&vals, true);
        let (s2, q2, mn2, mx2) = scalar_stats_f64(&vals, true);
        assert!((sum - s2).abs() < 1e-6);
        assert!((ssq - q2).abs() < 1e-4);
        assert!((min - mn2).abs() < 1e-9);
        assert!((max - mx2).abs() < 1e-9);

        let a: Vec<f32> = (0..129).map(|i| (i as f32) * 0.1).collect();
        let b: Vec<f32> = (0..129).map(|i| ((129 - i) as f32) * 0.1).collect();
        let dot = simd_dot_f32(&a, &b);
        let dot_ref: f32 = a.iter().zip(b.iter()).map(|(x, y)| x * y).sum();
        assert!((dot - dot_ref).abs() < 1e-3);

        let l2 = simd_l2_sq_f32(&a, &b);
        let l2_ref: f32 = a.iter().zip(b.iter()).map(|(x, y)| (x - y) * (x - y)).sum();
        assert!((l2 - l2_ref).abs() < 1e-2);
        assert!((simd_cosine_f32(&a, &a) - 1.0).abs() < 1e-5);
    }

    #[test]
    fn test_bloom_filter() {
        let mut bf = BloomFilter::with_capacity(1000);
        for i in 0..500 {
            bf.insert(format!("key-{i}").as_bytes());
        }
        for i in 0..500 {
            assert!(bf.may_contain(format!("key-{i}").as_bytes()));
        }
        let mut fps = 0;
        for i in 500..1500 {
            if bf.may_contain(format!("key-{i}").as_bytes()) {
                fps += 1;
            }
        }
        assert!(fps < 40, "too many false positives: {fps}");
    }

    #[test]
    fn test_simd_safety_nan_overflow_corrupt_bitpack_and_bloom() {
        // 1. Corrupt bit_width > 32 or truncated input must not panic
        let mut out = Vec::new();
        assert_eq!(decode_u32_bitpack(&[64, 0, 0, 0], 4, &mut out), 0);
        assert!(out.is_empty());
        assert_eq!(decode_u32_bitpack(&[16, 1], 4, &mut out), 0);
        assert!(out.is_empty());

        // 2. simd_stats_f64 with NaN must ignore NaN and preserve finite min/max/sum consistently
        let with_nan = [10.0_f64, f64::NAN, -5.0, 20.0, f64::NAN, 3.0, 2.0, 1.0, 4.0];
        let (sum, ssq, min, max) = simd_stats_f64(&with_nan, true);
        assert!(sum.is_finite() && (sum - 35.0).abs() < 1e-9, "sum={sum}");
        assert!(ssq.is_finite(), "ssq={ssq}");
        assert_eq!(min, -5.0, "min corrupted by NaN");
        assert_eq!(max, 20.0, "max corrupted by NaN");

        // 3. simd_cosine_f32 must not overflow to NaN on large-magnitude vectors
        let big = [1e20_f32, 1e20, 1e20, 1e20];
        let cos = simd_cosine_f32(&big, &big);
        assert!(cos.is_finite() && (cos - 1.0).abs() < 1e-5, "big cosine={cos}");

        // 4. Malformed deserialized BloomFilter must not panic on lookup
        let bad_bf: BloomFilter = serde_json::from_str(
            r#"{"bits":[0],"num_bits":100000,"num_hashes":7}"#,
        )
        .unwrap();
        assert!(bad_bf.may_contain(b"anything"));
    }
}

#[cfg(test)]
#[path = "simd_tests.rs"]
mod simd_tests;
