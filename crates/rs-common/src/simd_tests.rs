use super::*;

#[test]
fn test_simd_capabilities_detect() {
    let caps = SimdCapabilities::detect();
    assert!(!caps.arch.is_empty());
    #[cfg(target_arch = "aarch64")]
    {
        assert_eq!(caps.arch, "aarch64");
        assert!(caps.neon);
        assert!(!caps.avx2);
        assert!(!caps.avx512f);
    }
    #[cfg(target_arch = "x86_64")]
    {
        assert_eq!(caps.arch, "x86_64");
        assert!(!caps.neon);
    }
}

#[test]
fn test_bitpack_all_fast_lanes_zero_empty_and_overflow() {
    let mut encoded = Vec::new();
    let mut decoded = Vec::new();

    // Empty input / zero count
    assert_eq!(encode_u32_bitpack(&[], &mut encoded), 0);
    assert_eq!(encoded, vec![0]);
    assert_eq!(decode_u32_bitpack(&[], 5, &mut decoded), 0);
    assert!(decoded.is_empty());
    assert_eq!(decode_u32_bitpack(&[8, 42], 0, &mut decoded), 1);
    assert!(decoded.is_empty());

    // All-zero values (bit_width == 0)
    encoded.clear();
    let zeros = vec![0u32; 17];
    assert_eq!(encode_u32_bitpack(&zeros, &mut encoded), 0);
    assert_eq!(encoded.len(), 1);
    assert_eq!(decode_u32_bitpack(&encoded, zeros.len(), &mut decoded), 1);
    assert_eq!(decoded, zeros);

    // Fast lane: bit_width == 8
    encoded.clear();
    let lane8: Vec<u32> = vec![0, 1, 42, 127, 128, 200, 255];
    assert_eq!(encode_u32_bitpack(&lane8, &mut encoded), 8);
    assert_eq!(
        decode_u32_bitpack(&encoded, lane8.len(), &mut decoded),
        encoded.len()
    );
    assert_eq!(decoded, lane8);

    // Fast lane: bit_width == 16
    encoded.clear();
    let lane16: Vec<u32> = vec![0, 256, 1024, 32768, 65535, 12345];
    assert_eq!(encode_u32_bitpack(&lane16, &mut encoded), 16);
    assert_eq!(
        decode_u32_bitpack(&encoded, lane16.len(), &mut decoded),
        encoded.len()
    );
    assert_eq!(decoded, lane16);

    // Fast lane: bit_width == 32
    encoded.clear();
    let lane32: Vec<u32> = vec![0, 1, 65536, 0x8000_0000, u32::MAX];
    assert_eq!(encode_u32_bitpack(&lane32, &mut encoded), 32);
    assert_eq!(
        decode_u32_bitpack(&encoded, lane32.len(), &mut decoded),
        encoded.len()
    );
    assert_eq!(decoded, lane32);

    // checked_mul overflow in count * bit_width must safely return 0
    assert_eq!(decode_u32_bitpack(&[32, 0, 0, 0, 0], usize::MAX, &mut decoded), 0);
    assert!(decoded.is_empty());
}

#[test]
#[should_panic(expected = "encode_u32_delta_block supports at most 128 docs per block")]
fn test_encode_u32_delta_block_panics_above_128() {
    let docs: Vec<u32> = (0..129).collect();
    let mut out = Vec::new();
    encode_u32_delta_block(&docs, 0, &mut out);
}

#[test]
fn test_scalar_and_simd_prefix_sum_equivalence() {
    // base_doc == 0
    let mut scalar_zero = vec![5, 3, 7, 1, 2, 10, 4];
    let mut simd_zero = scalar_zero.clone();
    scalar_prefix_sum_u32(&mut scalar_zero, 0);
    simd_prefix_sum_u32(&mut simd_zero, 0);
    assert_eq!(scalar_zero, vec![5, 8, 15, 16, 18, 28, 32]);
    assert_eq!(simd_zero, scalar_zero);

    // base_doc > 0
    let mut scalar_base = vec![2, 3, 5, 8, 13];
    let mut simd_base = scalar_base.clone();
    scalar_prefix_sum_u32(&mut scalar_base, 100);
    simd_prefix_sum_u32(&mut simd_base, 100);
    assert_eq!(scalar_base, vec![102, 105, 110, 118, 131]);
    assert_eq!(simd_base, scalar_base);

    // Empty delta block decode
    let mut out = Vec::new();
    assert_eq!(decode_u32_delta_block(&[0], 0, 10, &mut out), 1);
    assert!(out.is_empty());
}

#[test]
fn test_simd_stats_f64_empty_no_ssq_and_nan_variants() {
    let (sum, ssq, min, max) = simd_stats_f64(&[], true);
    assert_eq!(sum, 0.0);
    assert_eq!(ssq, 0.0);
    assert!(min.is_infinite() && min.is_sign_positive());
    assert!(max.is_infinite() && max.is_sign_negative());

    let vals = [1.0, 2.0, 3.0, 4.0, 5.0];
    let (sum, ssq, min, max) = simd_stats_f64(&vals, false);
    assert!((sum - 15.0).abs() < 1e-9);
    assert_eq!(ssq, 0.0);
    assert_eq!(min, 1.0);
    assert_eq!(max, 5.0);

    // All NaNs fall back to scalar cleanly
    let all_nan = [f64::NAN, f64::NAN, f64::NAN];
    let (sum, ssq, min, max) = simd_stats_f64(&all_nan, false);
    assert_eq!(sum, 0.0);
    assert_eq!(ssq, 0.0);
    assert!(min.is_infinite() && min.is_sign_positive());
    assert!(max.is_infinite() && max.is_sign_negative());
}

#[test]
fn test_simd_cosine_zero_infinite_underflow_and_nan_fallback() {
    // Zero vector -> max_a == 0.0 -> 0.0
    assert_eq!(simd_cosine_f32(&[0.0, 0.0, 0.0, 0.0], &[1.0, 2.0, 3.0, 4.0]), 0.0);
    assert_eq!(simd_cosine_f32(&[1.0, 2.0], &[0.0, 0.0]), 0.0);

    // Infinite component -> !max_a.is_finite() -> 0.0
    assert_eq!(simd_cosine_f32(&[f32::INFINITY, 1.0], &[1.0, 1.0]), 0.0);

    // NaN mixed with finite values -> max_a = 1.0, scaled denom becomes NaN -> 0.0
    assert_eq!(simd_cosine_f32(&[1.0, f32::NAN], &[1.0, 1.0]), 0.0);

    // Subnormal/underflow magnitudes where f32 dot underflows to 0 -> scaled f64 fallback recovers 1.0
    let tiny = [1e-25_f32, 1e-25, 1e-25, 1e-25];
    let cos_tiny = simd_cosine_f32(&tiny, &tiny);
    assert!((cos_tiny - 1.0).abs() < 1e-5, "cos_tiny={cos_tiny}");
}

#[test]
fn test_bloom_filter_empty_and_corrupted_invariants() {
    // num_bits == 0 is valid and acts as a pass-through
    let mut zero_bf: BloomFilter =
        serde_json::from_str(r#"{"bits":[],"num_bits":0,"num_hashes":7}"#).unwrap();
    assert!(zero_bf.is_valid());
    zero_bf.insert(b"ignored");
    assert!(zero_bf.may_contain(b"anything"));

    // Corrupted num_hashes > 64 fails is_valid, insert is a no-op, may_contain fails open (true)
    let mut bad_hashes: BloomFilter =
        serde_json::from_str(r#"{"bits":[0,0],"num_bits":128,"num_hashes":99}"#).unwrap();
    assert!(!bad_hashes.is_valid());
    bad_hashes.insert(b"safe-noop");
    assert!(bad_hashes.may_contain(b"safe-noop"));

    // Corrupted insufficient bit buffer
    let mut short_bits: BloomFilter =
        serde_json::from_str(r#"{"bits":[0],"num_bits":1000,"num_hashes":7}"#).unwrap();
    assert!(!short_bits.is_valid());
    short_bits.insert(b"safe-noop");
    assert!(short_bits.may_contain(b"safe-noop"));
}
