//! A persistent, crash-safe key-value storage engine built on an LSM-tree.
//!
//! ```
//! # fn main() -> rust_kv::Result<()> {
//! # let dir = tempfile::tempdir()?;
//! use rust_kv::{Db, WriteBatch};
//!
//! let db = Db::open(dir.path())?;
//! db.put("user:1", "ada")?;
//!
//! let mut batch = WriteBatch::new();
//! batch.put("user:2", "grace").delete("user:1");
//! db.write(batch)?; // atomic
//!
//! assert_eq!(db.get("user:1")?, None);
//! let start: &[u8] = b"user:";
//! for item in db.range(start..)? {
//!     let (key, value) = item?;
//!     println!("{key:?} = {value:?}");
//! }
//! # Ok(())
//! # }
//! ```
//!
//! See `docs/architecture.md` for the design and `docs/failure-modes.md` for
//! exactly what is guaranteed when things go wrong.

#[cfg(not(unix))]
compile_error!(
    "rust-kv relies on Unix file semantics (pread, unlink of open files, directory fsync)"
);

mod batch;
mod block;
mod bloom;
mod cache;
mod coding;
mod compaction;
mod db;
mod error;
pub mod fs;
mod iter;
mod manifest;
mod memtable;
mod options;
mod table;
mod wal;

pub use batch::WriteBatch;
pub use db::{Db, Snapshot, Stats};
pub use error::{Error, Result};
pub use iter::Range;
pub use options::{Options, SyncMode, WalRecovery};

/// Number of levels, L0 included.
pub(crate) const LEVELS: usize = 7;
