# rust-kv

A persistent, crash-safe key-value storage engine in Rust: an LSM-tree with a
write-ahead log, MVCC snapshots, range queries and background compaction.
No `unsafe`, two runtime dependencies.

```rust
use rust_kv::{Db, WriteBatch};

let db = Db::open("./data")?;
db.put("user:1", "ada")?;                       // durable when it returns

let mut batch = WriteBatch::new();
batch.put("user:2", "grace").delete("user:1");
db.write(batch)?;                               // all or nothing

let snapshot = db.snapshot();                   // consistent view
for item in snapshot.range(&b"user:"[..]..)? {
    let (key, value) = item?;
}
```

## Quick start

Needs Rust 1.89+ and a Unix-like system.

```sh
cargo run --example basic   # a short tour
cargo test                  # includes the crash tests
cargo bench                 # under a minute on the machine below
```

## How it works

```mermaid
flowchart LR
    W[Writers] -->|group commit| WAL[(Write-ahead log)]
    WAL --> M[Memtable<br/>skip list]
    M -->|full| I[Immutable memtables]
    I -->|flush| L0[(L0 tables)]
    L0 -->|compaction| L1[(L1)] --> L2[(L2 … L6)]
    R[Readers] -.newest first.-> M -.-> I -.-> L0 -.-> L1
    MF[(Manifest)] --- L0 & L1 & L2
```

A write is logged, synced, then inserted into an in-memory skip list. Full
memtables are written out as sorted, immutable tables, which background
compaction merges into levels. Reads check newest data first; Bloom filters
skip tables that cannot hold the key. See [architecture](docs/architecture.md).

## Tested by breaking it

All I/O goes through a small `Fs` trait, so the tests can run the real engine
on a simulated disk that forgets whatever was not synced.

| What is checked | How |
|---|---|
| No acknowledged write is lost, no batch is torn | Fail the disk after *every* I/O operation of a workload, cut the power, recover; half the time, crash again during recovery |
| Behaves like a sorted map | Random operations against a `BTreeMap`, with snapshots, compaction and reopens |
| Corruption is never returned as data | Corrupt every byte of a table in turn |
| Views stay consistent under load | Concurrent transfers with a constant total |
| It holds on a real kernel | `SIGKILL` a writer process repeatedly |

This found a real bug: a second power cut during recovery could leave a
database that refused to open. The benchmarks found another, in group commit.
Both are written up in the [decision records](docs/decisions/).

## Performance

One million 100-byte values on a KVM guest (AMD EPYC Milan, virtual disk).
The data fits in RAM, so reads measure the engine and not the disk.

| Workload | Threads | ops/s | p99 |
|---|---:|---:|---:|
| Durable write | 1 | 900 | 3.7 ms |
| Durable write | 64 | 28,650 | 4.2 ms |
| Random write, unsynced | 1 | 117,815 | 24 µs |
| Random read | 8 | 1,043,445 | 30 µs |
| Lookup of a missing key | 1 | 2,902,276 | 0.8 µs |

Full results and caveats: [performance](docs/performance.md).

## Limits

- Embedded, single process. No server, replication or multi-operation transactions.
- Unix only.
- No compression, and iteration is forward only.
- Table indexes and filters stay in memory (roughly 3 bytes per key with 16-byte keys and 100-byte values).
- The on-disk format may change before 1.0.

## Documentation

- [Architecture](docs/architecture.md): components, file formats, concurrency
- [Failure modes](docs/failure-modes.md): what is guaranteed, and what is not
- [Performance](docs/performance.md): method, results, how to reproduce
- [Decisions](docs/decisions/): choices made and alternatives rejected

## Licence

MIT
