# Architecture

## Components

| Module | Responsibility |
|---|---|
| `db` | Public API, group commit, recovery, background threads |
| `wal` | Log record framing and damage classification |
| `memtable` | Concurrent skip list of recent writes |
| `table`, `block`, `bloom` | Immutable sorted files |
| `compaction` | What to merge and which versions to keep |
| `iter` | Merging iterators and the public range iterator |
| `manifest` | The durable list of live tables |
| `cache` | Sharded LRU block cache |
| `fs` | File-system trait, real and simulated |

## Write path

```mermaid
sequenceDiagram
    participant A as Writer A (leader)
    participant B as Writer B
    participant L as Log
    participant M as Memtable
    A->>A: queue batch, become leader
    B->>B: queue batch, park
    A->>L: append all queued batches
    A->>L: one sync
    A->>M: insert
    A->>A: publish visible sequence
    A-->>B: result
```

Each operation gets a sequence number. The `visible` counter advances only
once a whole group is in the memtable, so no reader sees part of a batch.

When the memtable is full it is frozen, its log is synced, and a new log and
memtable replace them. If two frozen memtables are already waiting, or L0 has
12 files, writers wait. That bounds both memory use and read cost.

## Read path

Readers take an `Arc` of the current state (memtables plus table lists) and
then read `visible`. **That order matters.** Reversed, a flush and compaction
between the two steps could discard the version the reader needs.

A point lookup checks the memtable, frozen memtables, L0 tables newest first,
then one table in each deeper level, and stops at the first version found. A
range query merges all of those sources.

Replaced tables are deleted when the last reader drops its `Arc`, so iterators
never lose their files.

## Compaction

L0 tables may overlap; tables within any deeper level do not. The level
furthest over budget is compacted: L0 by file count, others by size (64 MiB,
then ten times more per level). L0 is always taken whole, because leaving an
older file behind while dropping a tombstone would bring deleted keys back.

A version is kept if it is the newest, or if some snapshot can see it. A
tombstone is dropped once no snapshot predates it and no deeper table's range
covers the key.

## Concurrency

There are two background threads: one flushes, one compacts. The locks are
always taken in the order `commit → compacting → manifest → control → state`.
Readers take only `state`, briefly, to clone an `Arc`.

## Files

| File | Contents |
|---|---|
| `NNNNNNNNNNNN.wal` | Writes not yet in a table |
| `NNNNNNNNNNNN.sst` | Sorted table |
| `MANIFEST` | Live tables, last sequence number, oldest needed log |
| `LOCK` | Prevents a second opener |

Byte layouts are documented at the top of `src/wal.rs`, `src/block.rs`,
`src/table.rs` and `src/manifest.rs`. Everything except `LOCK` is checksummed
with CRC-32, and tables and the manifest carry a format version.
