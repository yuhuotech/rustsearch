use super::*;
use byteorder::{LittleEndian, WriteBytesExt};
use std::io::Write;
use tempfile::tempdir;

#[test]
fn test_wal_sync_modes_single_append_empty_batch_and_truncate() {
    let dir = tempdir().unwrap();

    for (idx, mode) in [
        WalSyncMode::Always,
        WalSyncMode::GroupCommit,
        WalSyncMode::None,
    ]
    .into_iter()
    .enumerate()
    {
        let wal_path = dir.path().join(format!("wal_{idx}.log"));
        let (mut wal, recovered) = Wal::open(&wal_path, mode).unwrap();
        assert!(recovered.is_empty());
        assert_eq!(wal.size_bytes(), 0);

        // Empty batch must be a no-op.
        wal.append_batch(&[]).unwrap();
        assert_eq!(wal.size_bytes(), 0);

        let put = WalOp::Put {
            id: "doc-1".into(),
            seq_no: 10,
            primary_term: 2,
            version: 1,
            source: br#"{"k":"v"}"#.to_vec(),
        };
        assert_eq!(put.seq_no(), 10);
        assert_eq!(put.primary_term(), 2);
        wal.append(&put).unwrap();
        assert!(wal.size_bytes() > 0);

        let del = WalOp::Delete {
            id: "doc-1".into(),
            seq_no: 11,
            primary_term: 3,
            version: 2,
        };
        assert_eq!(del.seq_no(), 11);
        assert_eq!(del.primary_term(), 3);
        wal.append(&del).unwrap();

        let size_before_truncate = wal.size_bytes();
        assert!(size_before_truncate > 30);

        // Reopen without truncate: both ops must replay.
        drop(wal);
        let (mut wal2, recovered2) = Wal::open(&wal_path, mode).unwrap();
        assert_eq!(recovered2.len(), 2);
        assert_eq!(wal2.size_bytes(), size_before_truncate);
        match &recovered2[0] {
            WalOp::Put {
                id,
                seq_no,
                primary_term,
                version,
                source,
            } => {
                assert_eq!(id, "doc-1");
                assert_eq!(*seq_no, 10);
                assert_eq!(*primary_term, 2);
                assert_eq!(*version, 1);
                assert_eq!(source, br#"{"k":"v"}"#);
            }
            other => panic!("expected Put, got {other:?}"),
        }
        match &recovered2[1] {
            WalOp::Delete {
                id,
                seq_no,
                primary_term,
                version,
            } => {
                assert_eq!(id, "doc-1");
                assert_eq!(*seq_no, 11);
                assert_eq!(*primary_term, 3);
                assert_eq!(*version, 2);
            }
            other => panic!("expected Delete, got {other:?}"),
        }

        // Truncate resets WAL size and clears replayed entries.
        wal2.truncate_all().unwrap();
        assert_eq!(wal2.size_bytes(), 0);
        drop(wal2);

        let (_wal3, recovered3) = Wal::open(&wal_path, mode).unwrap();
        assert!(recovered3.is_empty());
    }
}

#[test]
fn test_wal_op_decode_corrupt_variants() {
    // 1. Empty payload fails op decode.
    assert!(matches!(WalOp::decode(&[]), Err(RsError::CorruptData(_))));

    // 2. Truncated id: id_len = 100 but only 2 bytes follow.
    let mut trunc_id = Vec::new();
    trunc_id.push(OP_PUT);
    trunc_id.write_u64::<LittleEndian>(1).unwrap();
    trunc_id.write_u64::<LittleEndian>(1).unwrap();
    trunc_id.write_u64::<LittleEndian>(1).unwrap();
    trunc_id.write_u32::<LittleEndian>(100).unwrap();
    trunc_id.extend_from_slice(b"ab");
    assert!(matches!(
        WalOp::decode(&trunc_id),
        Err(RsError::CorruptData(msg)) if msg.contains("truncated id")
    ));

    // 3. Invalid UTF-8 in id.
    let mut bad_utf8 = Vec::new();
    bad_utf8.push(OP_DELETE);
    bad_utf8.write_u64::<LittleEndian>(1).unwrap();
    bad_utf8.write_u64::<LittleEndian>(1).unwrap();
    bad_utf8.write_u64::<LittleEndian>(1).unwrap();
    bad_utf8.write_u32::<LittleEndian>(2).unwrap();
    bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
    assert!(matches!(
        WalOp::decode(&bad_utf8),
        Err(RsError::CorruptData(msg)) if msg.contains("utf8 id")
    ));

    // 4. Truncated source in OP_PUT.
    let mut trunc_src = Vec::new();
    trunc_src.push(OP_PUT);
    trunc_src.write_u64::<LittleEndian>(1).unwrap();
    trunc_src.write_u64::<LittleEndian>(1).unwrap();
    trunc_src.write_u64::<LittleEndian>(1).unwrap();
    trunc_src.write_u32::<LittleEndian>(1).unwrap();
    trunc_src.extend_from_slice(b"a");
    trunc_src.write_u32::<LittleEndian>(50).unwrap();
    trunc_src.extend_from_slice(b"{}");
    assert!(matches!(
        WalOp::decode(&trunc_src),
        Err(RsError::CorruptData(msg)) if msg.contains("truncated source")
    ));

    // 5. Unknown op code.
    let mut bad_op = Vec::new();
    bad_op.push(99u8);
    bad_op.write_u64::<LittleEndian>(1).unwrap();
    bad_op.write_u64::<LittleEndian>(1).unwrap();
    bad_op.write_u64::<LittleEndian>(1).unwrap();
    bad_op.write_u32::<LittleEndian>(1).unwrap();
    bad_op.extend_from_slice(b"x");
    assert!(matches!(
        WalOp::decode(&bad_op),
        Err(RsError::CorruptData(msg)) if msg.contains("unknown wal op")
    ));
}

#[test]
fn test_wal_recovery_stops_on_oversized_len_bad_crc_and_bad_payload() {
    let dir = tempdir().unwrap();

    // Case A: Frame header declares payload_len larger than remaining bytes (torn body).
    let path_a = dir.path().join("torn_len.wal");
    let valid_size = {
        let (mut wal, _) = Wal::open(&path_a, WalSyncMode::Always).unwrap();
        wal.append(&WalOp::Put {
            id: "ok".into(),
            seq_no: 1,
            primary_term: 1,
            version: 1,
            source: b"{}".to_vec(),
        })
        .unwrap();
        wal.size_bytes()
    };
    {
        let mut f = OpenOptions::new().append(true).open(&path_a).unwrap();
        f.write_u32::<LittleEndian>(1024).unwrap(); // claims 1024 bytes
        f.write_u32::<LittleEndian>(0xDEADBEEF).unwrap();
        f.write_all(&[1, 2, 3]).unwrap(); // only 3 bytes written
    }
    let (wal_a, ops_a) = Wal::open(&path_a, WalSyncMode::Always).unwrap();
    assert_eq!(ops_a.len(), 1);
    assert_eq!(wal_a.size_bytes(), valid_size);
    assert_eq!(std::fs::metadata(&path_a).unwrap().len(), valid_size);

    // Case B: Full frame present, but CRC32 does not match payload.
    let path_b = dir.path().join("bad_crc.wal");
    let valid_size_b = {
        let (mut wal, _) = Wal::open(&path_b, WalSyncMode::Always).unwrap();
        wal.append(&WalOp::Delete {
            id: "d1".into(),
            seq_no: 2,
            primary_term: 1,
            version: 1,
        })
        .unwrap();
        wal.size_bytes()
    };
    {
        let mut f = OpenOptions::new().append(true).open(&path_b).unwrap();
        let bad_payload = b"corrupted_payload";
        f.write_u32::<LittleEndian>(bad_payload.len() as u32)
            .unwrap();
        f.write_u32::<LittleEndian>(crc32fast::hash(bad_payload) ^ 0xFFFF_FFFF)
            .unwrap();
        f.write_all(bad_payload).unwrap();
    }
    let (wal_b, ops_b) = Wal::open(&path_b, WalSyncMode::Always).unwrap();
    assert_eq!(ops_b.len(), 1);
    assert_eq!(wal_b.size_bytes(), valid_size_b);
    assert_eq!(std::fs::metadata(&path_b).unwrap().len(), valid_size_b);

    // Case C: Valid CRC32 over an undecodable WalOp (unknown op tag).
    let path_c = dir.path().join("bad_decode.wal");
    let valid_size_c = {
        let (mut wal, _) = Wal::open(&path_c, WalSyncMode::Always).unwrap();
        wal.append(&WalOp::Put {
            id: "k1".into(),
            seq_no: 3,
            primary_term: 1,
            version: 1,
            source: br#"{"a":1}"#.to_vec(),
        })
        .unwrap();
        wal.size_bytes()
    };
    {
        let mut bad_op = Vec::new();
        bad_op.push(77u8); // invalid op tag
        bad_op.write_u64::<LittleEndian>(4).unwrap();
        bad_op.write_u64::<LittleEndian>(1).unwrap();
        bad_op.write_u64::<LittleEndian>(1).unwrap();
        bad_op.write_u32::<LittleEndian>(1).unwrap();
        bad_op.extend_from_slice(b"z");
        let crc = crc32fast::hash(&bad_op);

        let mut f = OpenOptions::new().append(true).open(&path_c).unwrap();
        f.write_u32::<LittleEndian>(bad_op.len() as u32).unwrap();
        f.write_u32::<LittleEndian>(crc).unwrap();
        f.write_all(&bad_op).unwrap();
    }
    let (wal_c, ops_c) = Wal::open(&path_c, WalSyncMode::Always).unwrap();
    assert_eq!(ops_c.len(), 1);
    assert_eq!(wal_c.size_bytes(), valid_size_c);
    assert_eq!(std::fs::metadata(&path_c).unwrap().len(), valid_size_c);
}
