# 2. All I/O behind a trait, tested on a simulated disk

**Context.** A missing `fsync` is invisible to ordinary tests. Even killing
the process does not expose it, because the kernel still writes the page cache.

**Decision.** The engine reaches files only through the `Fs` trait. `SimFs`
implements it in memory and tracks which bytes and directory entries have been
synced. Tests fail the disk after each I/O operation in turn, discard a random
part of the unsynced state, and check recovery.

**Alternatives.**

- *Fail points in the code.* These cover only the places someone thought of.
- *`dm-log-writes` or LazyFS.* More realistic, but they need root or FUSE, and
  are too slow to try every crash point on every run.

**Consequences.** Each I/O call costs a virtual dispatch, which is negligible
beside a system call. The matrix runs in seconds, so it is an ordinary
`cargo test`. Its limits are listed in [failure modes](../failure-modes.md).

An early version assumed directory operations persist in order. That hid the
need for two directory syncs in the manifest code, so the simulator now lets
any subset survive.
