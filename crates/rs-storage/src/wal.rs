use byteorder::{LittleEndian, ReadBytesExt, WriteBytesExt};
use rs_common::{PrimaryTerm, Result, RsError, SeqNo, WalSyncMode};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

#[derive(Debug, Clone)]
pub enum WalOp {
    Put {
        id: String,
        seq_no: SeqNo,
        primary_term: PrimaryTerm,
        version: u64,
        source: Vec<u8>,
    },
    Delete {
        id: String,
        seq_no: SeqNo,
        primary_term: PrimaryTerm,
        version: u64,
    },
}

impl WalOp {
    pub fn seq_no(&self) -> SeqNo {
        match self {
            WalOp::Put { seq_no, .. } | WalOp::Delete { seq_no, .. } => *seq_no,
        }
    }

    pub fn primary_term(&self) -> PrimaryTerm {
        match self {
            WalOp::Put { primary_term, .. } | WalOp::Delete { primary_term, .. } => *primary_term,
        }
    }

    fn encode(&self, buf: &mut Vec<u8>) {
        match self {
            WalOp::Put {
                id,
                seq_no,
                primary_term,
                version,
                source,
            } => {
                buf.push(OP_PUT);
                buf.write_u64::<LittleEndian>(*seq_no).unwrap();
                buf.write_u64::<LittleEndian>(*primary_term).unwrap();
                buf.write_u64::<LittleEndian>(*version).unwrap();
                buf.write_u32::<LittleEndian>(id.len() as u32).unwrap();
                buf.extend_from_slice(id.as_bytes());
                buf.write_u32::<LittleEndian>(source.len() as u32).unwrap();
                buf.extend_from_slice(source);
            }
            WalOp::Delete {
                id,
                seq_no,
                primary_term,
                version,
            } => {
                buf.push(OP_DELETE);
                buf.write_u64::<LittleEndian>(*seq_no).unwrap();
                buf.write_u64::<LittleEndian>(*primary_term).unwrap();
                buf.write_u64::<LittleEndian>(*version).unwrap();
                buf.write_u32::<LittleEndian>(id.len() as u32).unwrap();
                buf.extend_from_slice(id.as_bytes());
            }
        }
    }

    fn decode(mut bytes: &[u8]) -> Result<Self> {
        let op = bytes
            .read_u8()
            .map_err(|e| RsError::CorruptData(format!("wal op decode: {e}")))?;
        let seq_no = bytes
            .read_u64::<LittleEndian>()
            .map_err(|e| RsError::CorruptData(format!("wal seq_no decode: {e}")))?;
        let primary_term = bytes
            .read_u64::<LittleEndian>()
            .map_err(|e| RsError::CorruptData(format!("wal term decode: {e}")))?;
        let version = bytes
            .read_u64::<LittleEndian>()
            .map_err(|e| RsError::CorruptData(format!("wal version decode: {e}")))?;
        let id_len = bytes
            .read_u32::<LittleEndian>()
            .map_err(|e| RsError::CorruptData(format!("wal id_len decode: {e}")))?
            as usize;
        if bytes.len() < id_len {
            return Err(RsError::CorruptData("wal truncated id".into()));
        }
        let id = String::from_utf8(bytes[..id_len].to_vec())
            .map_err(|e| RsError::CorruptData(format!("wal utf8 id: {e}")))?;
        bytes = &bytes[id_len..];

        match op {
            OP_PUT => {
                let src_len = bytes
                    .read_u32::<LittleEndian>()
                    .map_err(|e| RsError::CorruptData(format!("wal src_len decode: {e}")))?
                    as usize;
                if bytes.len() < src_len {
                    return Err(RsError::CorruptData("wal truncated source".into()));
                }
                let source = bytes[..src_len].to_vec();
                Ok(WalOp::Put {
                    id,
                    seq_no,
                    primary_term,
                    version,
                    source,
                })
            }
            OP_DELETE => Ok(WalOp::Delete {
                id,
                seq_no,
                primary_term,
                version,
            }),
            other => Err(RsError::CorruptData(format!("unknown wal op {other}"))),
        }
    }
}

/// Crash-safe append-only Write-Ahead Log with CRC32 framing and torn-write truncation.
pub struct Wal {
    path: PathBuf,
    writer: BufWriter<File>,
    sync_mode: WalSyncMode,
    size_bytes: u64,
    scratch: Vec<u8>,
}

impl Wal {
    pub fn open(path: &Path, sync_mode: WalSyncMode) -> Result<(Self, Vec<WalOp>)> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?;

        let (ops, valid_offset) = recover_wal_entries(&mut file)?;
        let file_len = file.metadata()?.len();
        if valid_offset < file_len {
            tracing::warn!(
                path = %path.display(),
                valid_offset,
                file_len,
                "truncating torn tail in WAL during recovery"
            );
            file.set_len(valid_offset)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok((
            Self {
                path: path.to_path_buf(),
                writer: BufWriter::with_capacity(64 * 1024, file),
                sync_mode,
                size_bytes: valid_offset,
                scratch: Vec::with_capacity(4096),
            },
            ops,
        ))
    }

    /// Appends a batch of WAL records using a single write + group-commit sync.
    pub fn append_batch(&mut self, ops: &[WalOp]) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        for op in ops {
            self.scratch.clear();
            op.encode(&mut self.scratch);
            let crc = crc32fast::hash(&self.scratch);
            let len = self.scratch.len() as u32;
            self.writer.write_u32::<LittleEndian>(len)?;
            self.writer.write_u32::<LittleEndian>(crc)?;
            self.writer.write_all(&self.scratch)?;
            self.size_bytes += 8 + len as u64;
        }
        self.writer.flush()?;
        match self.sync_mode {
            WalSyncMode::Always | WalSyncMode::GroupCommit => {
                self.writer.get_ref().sync_data()?;
            }
            WalSyncMode::None => {}
        }
        Ok(())
    }

    pub fn append(&mut self, op: &WalOp) -> Result<()> {
        self.append_batch(std::slice::from_ref(op))
    }

    /// Truncates the WAL cleanly after all operations up to the current point are durably flushed to `.rseg`.
    pub fn truncate_all(&mut self) -> Result<()> {
        self.writer.flush()?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        file.sync_data()?;
        self.writer = BufWriter::with_capacity(64 * 1024, file);
        self.size_bytes = 0;
        Ok(())
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }
}

fn recover_wal_entries(file: &mut File) -> Result<(Vec<WalOp>, u64)> {
    file.seek(SeekFrom::Start(0))?;
    let total_len = file.metadata()?.len();
    let mut pos = 0u64;
    let mut ops = Vec::new();
    let mut header = [0u8; 8];

    while pos + 8 <= total_len {
        if file.read_exact(&mut header).is_err() {
            break;
        }
        let payload_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if pos + 8 + payload_len as u64 > total_len {
            // Torn tail frame.
            break;
        }
        let mut payload = vec![0u8; payload_len];
        if file.read_exact(&mut payload).is_err() {
            break;
        }
        let actual_crc = crc32fast::hash(&payload);
        if actual_crc != expected_crc {
            break;
        }
        match WalOp::decode(&payload) {
            Ok(op) => {
                ops.push(op);
                pos += 8 + payload_len as u64;
            }
            Err(_) => break,
        }
    }

    Ok((ops, pos))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::tempdir;

    #[test]
    fn test_wal_roundtrip_and_torn_tail_recovery() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("shard.wal");

        {
            let (mut wal, recovered) = Wal::open(&wal_path, WalSyncMode::Always).unwrap();
            assert!(recovered.is_empty());
            wal.append_batch(&[
                WalOp::Put {
                    id: "1".into(),
                    seq_no: 1,
                    primary_term: 1,
                    version: 1,
                    source: br#"{"title":"hello"}"#.to_vec(),
                },
                WalOp::Delete {
                    id: "2".into(),
                    seq_no: 2,
                    primary_term: 1,
                    version: 2,
                },
            ])
            .unwrap();
        }

        // Simulate crash leaving garbage/torn frame at EOF.
        {
            let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
            f.write_all(&[0xFF, 0x00, 0x12, 0x34, 0x56]).unwrap();
        }

        let (_wal, recovered) = Wal::open(&wal_path, WalSyncMode::Always).unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].seq_no(), 1);
        assert_eq!(recovered[1].seq_no(), 2);
    }
}

#[cfg(test)]
#[path = "wal_tests.rs"]
mod wal_tests;
