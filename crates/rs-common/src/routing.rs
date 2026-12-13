use crate::ShardId;

/// Elasticsearch-compatible Murmur3 32-bit hash over UTF-16LE code units
/// (matching ES `Murmur3HashFunction.java` exactly: 2 bytes per UTF-16 char, low byte then high byte).
pub fn murmur3_32(routing: &str) -> i32 {
    let mut bytes = Vec::with_capacity(routing.len() * 2);
    for unit in routing.encode_utf16() {
        bytes.extend_from_slice(&unit.to_le_bytes());
    }
    murmur3_x86_32(&bytes, 0)
}

fn murmur3_x86_32(data: &[u8], seed: u32) -> i32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;

    let mut h1 = seed;
    let nblocks = data.len() / 4;

    for i in 0..nblocks {
        let idx = i * 4;
        let mut k1 = u32::from_le_bytes([data[idx], data[idx + 1], data[idx + 2], data[idx + 3]]);
        k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }

    let tail = &data[nblocks * 4..];
    let mut k1: u32 = 0;
    match tail.len() {
        3 => {
            k1 ^= (tail[2] as u32) << 16;
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
            h1 ^= k1;
        }
        2 => {
            k1 ^= (tail[1] as u32) << 8;
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
            h1 ^= k1;
        }
        1 => {
            k1 ^= tail[0] as u32;
            k1 = k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
            h1 ^= k1;
        }
        _ => {}
    }

    h1 ^= data.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^= h1 >> 16;

    h1 as i32
}

/// Deterministic ES-style shard selection: `floorMod(murmur3(routing), num_shards)`.
pub fn shard_for_routing(routing: &str, num_shards: u32) -> ShardId {
    if num_shards <= 1 {
        return 0;
    }
    let hash = murmur3_32(routing);
    (hash as i64).rem_euclid(num_shards as i64) as ShardId
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shard_routing_deterministic() {
        let s1 = shard_for_routing("order-10001", 8);
        let s2 = shard_for_routing("order-10001", 8);
        assert_eq!(s1, s2);
        assert!(s1 < 8);
        assert_eq!(shard_for_routing("anything", 1), 0);
    }

    #[test]
    fn test_murmur3_known_vectors() {
        // Matches Elasticsearch's Murmur3HashFunction (UTF-16LE bytes -> MurmurHash3_x86_32, seed=0).
        assert_eq!(murmur3_32("hell"), 0x5a0c_b7c3_u32 as i32);
        assert_eq!(murmur3_32("hello"), 0xd7c3_1989_u32 as i32);
        assert_eq!(murmur3_32("hello w"), 0x22ab_2984_u32 as i32);
    }

    #[test]
    fn test_shard_for_routing_large_u32_num_shards() {
        // num_shards > i32::MAX (e.g. u32::MAX) used to cast to -1 as i32 and produce wrong results.
        let s = shard_for_routing("hello", u32::MAX);
        let expected = (murmur3_32("hello") as i64).rem_euclid(u32::MAX as i64) as u32;
        assert_eq!(s, expected);
    }
}

#[cfg(test)]
#[path = "routing_tests.rs"]
mod routing_tests;
