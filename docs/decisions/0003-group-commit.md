# 3. Group commit with explicit leader hand-off

**Context.** `fsync` takes about a millisecond. One per write caps durable
throughput near 1,000 per second however many threads are writing.

**First attempt.** Writers queued their batch and then took the commit mutex.
Whoever got it committed the whole queue; the rest found their result ready
when they acquired the mutex in turn. This looked correct and passed its test.

The benchmark showed otherwise: **1.0 writes per sync at 64 threads, and a
p99.9 latency of 15 seconds.** `std::sync::Mutex` is not fair. The leader
finished, queued its next write and re-took the mutex before any parked
follower woke, so finished writers could not even collect their results.

**Decision.** Followers park and are handed their result directly. A leader
commits one group, then passes leadership to the oldest waiting writer.

| 64 threads | Before | After |
|---|---:|---:|
| Writes per sync | 1.0 | 58.4 |
| ops/s | 962 | 28,650 |
| p99.9 | 15,326 ms | 5.2 ms |

**Alternatives.**

- *A fair mutex.* Fixes starvation, but followers still queue for a lock only
  to read a result.
- *A dedicated log thread.* Simple, but adds two context switches to every
  uncontended write.

**Consequences.** The original test only required fewer syncs than writes,
which was too weak. It now requires at least four writes per sync on a disk
with a fixed sync time, and fails if any write takes over a second.
