# Performance

## Results

Measured 2026-12-23 with `cargo bench`, rustc 1.100.1, on a KVM guest (AMD
EPYC Milan, 34 vCPUs, 62 GiB RAM, ext4 on a virtual disk). One run; the guest shares
its host, so expect variation of 10–20% between runs.

1,000,000 keys, 16-byte keys, 100-byte values, default options:

| Workload | Threads | ops/s | p50 µs | p99 µs | p99.9 µs |
|---|---:|---:|---:|---:|---:|
| Sequential write, unsynced | 1 | 199,373 | 3.6 | 17.7 | 37.0 |
| Random write, unsynced | 1 | 117,815 | 6.9 | 24.0 | 48.3 |
| Durable write (fsync) | 1 | 900 | 1016.4 | 3714.7 | 6102.9 |
| Durable write (fsync) | 4 | 2,324 | 1871.6 | 2919.8 | 3532.2 |
| Durable write (fsync) | 16 | 9,777 | 1388.6 | 3504.0 | 9109.7 |
| Durable write (fsync) | 64 | 28,650 | 2026.5 | 4238.4 | 5194.2 |
| Random read, cold block cache | 1 | 204,120 | 4.5 | 12.0 | 34.4 |
| Random read, hit | 1 | 242,611 | 3.6 | 8.8 | 26.5 |
| Random read, hit | 8 | 1,043,445 | 5.6 | 30.3 | 66.9 |
| Random read, miss, Bloom on | 1 | 2,902,276 | 0.2 | 0.8 | 11.5 |
| Random read, miss, Bloom off | 1 | 242,423 | 3.5 | 10.0 | 29.4 |
| Range scan of 100 entries | 1 | 54,182 | 17.0 | 35.3 | 59.7 |
| Random read during writes | 4 | 471,226 | 7.2 | 21.4 | 48.0 |

Write amplification for the random load was 2.9, log included.

## What the numbers say

- **Durable writes are limited by `fsync`**, about 1 ms here. Group commit is
  what makes them scale: 64 threads averaged 58 writes per sync and 32 times
  the single-thread throughput.
- **Bloom filters make misses about 12 times faster**, for 1.25 bytes per key.

## What they do not say

- The data set (about 130 MB) fits in the page cache. Reads never wait for the
  disk, so these are not larger-than-memory results.
- The load is short and fills only the upper levels. Write amplification rises
  as deeper levels fill.
- There is no comparison with RocksDB or similar engines. A fair one needs
  matched settings and larger data, and has not been done.

## Reproducing

```sh
cargo bench                                       # as above
KV_BENCH_N=20000000 cargo bench                   # more data
KV_BENCH_DIR=/mnt/disk-under-test cargo bench     # another disk
```

Keys and operation order are deterministic. If `/tmp` is a `tmpfs`, set
`KV_BENCH_DIR`, or the `fsync` figures will be meaningless.

## Profiling

Release builds keep line tables, so `perf` works directly:

```sh
cargo bench --no-run      # prints the path of the binary
perf record -g <path> && perf report
```

`Db::stats()` reports write amplification, stalls, cache hits, Bloom filter
skips and the shape of the tree.
