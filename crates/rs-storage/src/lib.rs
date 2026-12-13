pub mod engine;
pub mod segment;
pub mod shard;
pub mod wal;

/// Dedicated lock-free Rayon thread pool strictly for pure CPU compute inside `rs-storage`
/// (segment tokenization, inverted FST encoding, Zstd compression, direct segment merging,
/// and parallel batch JSON extraction). Tasks executed on this pool MUST NEVER acquire shard
/// mutexes (`flush_lock`, `merge_lock`, `write_state`), making Rayon work-stealing deadlocks
/// structurally impossible.
pub(crate) fn compute_pool() -> &'static rayon::ThreadPool {
    static POOL: std::sync::OnceLock<rayon::ThreadPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("rs-storage-cpu-{i}"))
            .build()
            .expect("failed to build rs-storage compute thread pool")
    })
}

pub use engine::{
    BulkAction, BulkItemResult, ComponentTemplate, DataStreamMeta, IndexHandle, IndexMetadata,
    IndexSettings, IndexStats, IndexTemplate, StorageEngine, wildcard_match,
};
pub use segment::{
    BoolColumnView, DocMeta, F64ColumnView, I64ColumnView, KeywordColumnView, NumericZone,
    POSTINGS_BLOCK_SIZE, PostingBlockHeader, PostingCursor, SegmentHeader, SegmentReader,
    SegmentZoneMap, StagedDoc, ZONEMAP_BLOCK_DOCS, build_segment, build_segment_with_analysis,
};
pub use shard::{
    ColdSegmentFetcher, RetrievedDoc, Shard, ShardStats, ShardWriteRequest, WriteOpType,
    WriteOutcome,
};
pub use wal::{Wal, WalOp};
