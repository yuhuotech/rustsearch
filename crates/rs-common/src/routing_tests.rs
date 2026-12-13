use super::*;

#[test]
fn test_murmur3_x86_32_all_tail_lengths_and_known_vectors() {
    // Standard MurmurHash3_x86_32 reference vectors (seed = 0) covering tail lengths 0, 1, 2, 3.
    assert_eq!(murmur3_x86_32(b"", 0), 0);
    assert_eq!(murmur3_x86_32(b"a", 0), 0x3c25_69b2_u32 as i32); // tail = 1
    assert_eq!(murmur3_x86_32(b"ab", 0), 0x9bbf_d75f_u32 as i32); // tail = 2
    assert_eq!(murmur3_x86_32(b"abc", 0), 0xb3dd_93fa_u32 as i32); // tail = 3
    assert_eq!(murmur3_x86_32(b"abcd", 0), 0x43ed_676a_u32 as i32); // 1 block, tail = 0
    assert_eq!(murmur3_x86_32(b"abcde", 0), 0xe89b_9af6_u32 as i32); // 1 block, tail = 1
    assert_eq!(murmur3_x86_32(b"abcdefg", 0), 0x883c_9b06_u32 as i32); // 1 block, tail = 3

    // Non-zero seed produces a distinct hash
    assert_ne!(murmur3_x86_32(b"abc", 0), murmur3_x86_32(b"abc", 0x9747_b28c));
}

#[test]
fn test_shard_for_routing_edge_cases_and_unicode() {
    assert_eq!(shard_for_routing("doc-1", 0), 0);
    assert_eq!(shard_for_routing("doc-1", 1), 0);
    assert_eq!(shard_for_routing("", 5), (murmur3_32("") as i64).rem_euclid(5) as u32);

    // Multi-byte / surrogate-pair UTF-16 routing key
    let shard = shard_for_routing("用户-🚀-42", 16);
    assert!(shard < 16);
    assert_eq!(shard, shard_for_routing("用户-🚀-42", 16));
}
