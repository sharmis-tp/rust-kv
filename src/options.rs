use crate::fs::{Fs, StdFs};
use std::sync::Arc;

/// When an acknowledged write is guaranteed to survive power loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// Before the write returns. Concurrent writers share one sync.
    Always,
    /// When the OS gets round to it, or at [`Db::sync`](crate::Db::sync).
    /// Survives a process crash; a power cut loses a suffix of recent writes.
    Os,
}

/// What to do about log damage that an interrupted write cannot explain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalRecovery {
    /// Refuse to open. A torn final append is still tolerated.
    Strict,
    /// Keep everything before the damage and **discard everything after it**.
    PointInTime,
}

/// Tuning knobs. The defaults suit a general workload on an SSD.
#[derive(Clone)]
pub struct Options {
    /// Durability of acknowledged writes. Default [`SyncMode::Always`].
    pub sync: SyncMode,
    /// Reaction to a damaged log. Default [`WalRecovery::Strict`].
    pub wal_recovery: WalRecovery,
    /// Memtable size that triggers a flush. Default 16 MiB.
    pub memtable_bytes: usize,
    /// Full memtables allowed to queue before writers wait. Default 2.
    pub max_immutable_memtables: usize,
    /// Target uncompressed data-block size. Default 4 KiB.
    pub block_size: usize,
    /// Bloom filter bits per key; 0 disables filters. Default 10 (≈1% false positives).
    pub bloom_bits_per_key: usize,
    /// Block cache capacity. Default 64 MiB.
    pub block_cache_bytes: usize,
    /// L0 file count that starts a compaction. Default 4.
    pub l0_compaction_trigger: usize,
    /// L0 file count at which writers wait for compaction. Default 12.
    pub l0_stall_trigger: usize,
    /// Target size of L1; each deeper level is ten times larger. Default 64 MiB.
    pub level_base_bytes: u64,
    /// Size at which compaction starts a new output table. Default 8 MiB.
    pub table_bytes: u64,
    /// File system to use. Default [`StdFs`].
    pub fs: Arc<dyn Fs>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            sync: SyncMode::Always,
            wal_recovery: WalRecovery::Strict,
            memtable_bytes: 16 << 20,
            max_immutable_memtables: 2,
            block_size: 4096,
            bloom_bits_per_key: 10,
            block_cache_bytes: 64 << 20,
            l0_compaction_trigger: 4,
            l0_stall_trigger: 12,
            level_base_bytes: 64 << 20,
            table_bytes: 8 << 20,
            fs: Arc::new(StdFs),
        }
    }
}

impl Options {
    pub(crate) fn validate(&self) -> crate::Result<()> {
        let bad = |m| Err(crate::Error::InvalidArgument(m));
        if self.max_immutable_memtables == 0 || self.l0_compaction_trigger == 0 {
            return bad("max_immutable_memtables and l0_compaction_trigger must be positive");
        }
        if self.l0_stall_trigger < self.l0_compaction_trigger {
            return bad("l0_stall_trigger must be at least l0_compaction_trigger");
        }
        if !(1..=16 << 20).contains(&self.block_size) {
            return bad("block_size must be between 1 byte and 16 MiB");
        }
        Ok(())
    }
}
