# Failure modes

## Durability

| | Process crash | Power loss |
|---|---|---|
| `SyncMode::Always` (default) | Nothing acknowledged is lost | Nothing acknowledged is lost |
| `SyncMode::Os` | Nothing acknowledged is lost | The most recent writes may be lost |

After any crash the database holds an exact prefix of the write history, and
batches are never split. This assumes that `fsync` really reaches stable
storage. Some consumer drives and virtual disks acknowledge it early, and no
software can compensate for that.

## What happens when…

| Event | Behaviour |
|---|---|
| Crash while appending to the log | The unfinished record is dropped on recovery |
| Crash during flush or compaction | Partial output is not in the manifest, and is deleted on open |
| Crash during recovery | Recovery can be repeated safely |
| Write, sync or background work fails | The database becomes read-only; reads still work. Reopen to recover |
| Disk full | Same as above |
| Damage in the middle of a log | Opening fails, unless `WalRecovery::PointInTime` is set, which discards everything after the damage |
| Damage in a table's metadata | Opening fails |
| Damage in a data block | Reads that need that block fail; others work. `Db::verify` finds it |
| Damaged or missing manifest | Opening fails and no files are touched |
| Second process opens the directory | `Error::Locked` |

## Why failures are sticky

After a failed `fsync`, Linux may mark the dirty pages clean. A retry can then
succeed without the data ever reaching disk. The engine therefore never
retries: it refuses further writes until reopened, when the log is read back
to see what is really there.

A write that returned `Error::ReadOnly` has an **unknown outcome**. It may be
present after reopening.

## Known gaps

- Bit rot confined to the *last* log record looks exactly like an interrupted
  write, so it is dropped rather than reported.
- With `SyncMode::Os`, a power cut can persist later log pages before earlier
  ones. That looks like corruption, so strict recovery refuses to open.
  `WalRecovery::PointInTime` is the right setting if you accept that loss.
- A damaged block cannot be repaired. There is one copy; restore from backup.

## What the crash tests do and do not prove

They cover every I/O operation of a workload that includes flushes and
compactions, using several random survivals of unsynced state per crash point.
The simulated disk may drop, truncate or zero-fill unsynced file data and
lose any subset of unsynced directory operations.

It does not simulate reordered pages within one file, or a disk that ignores
`fsync`. The `SIGKILL` test uses a real kernel, but the page cache survives a
killed process, so that test cannot detect a missing `fsync`.
