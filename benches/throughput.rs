//! Reproducible throughput and latency measurements.
//!
//! `cargo bench` runs everything; `KV_BENCH_N=5000000 cargo bench` scales it.
//! Set `KV_BENCH_DIR` to choose the disk under test.
#![allow(missing_docs)]

use rust_kv::{Db, Options, SyncMode};
use std::{
    hint::black_box,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    thread,
    time::{Duration, Instant},
};

const VALUE: usize = 100;

/// Deterministic, so every run performs the same operations.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

fn key(i: u64) -> [u8; 16] {
    let mut k = *b"key-000000000000";
    let mut i = i;
    for d in k[4..].iter_mut().rev() {
        *d = b'0' + (i % 10) as u8;
        i /= 10;
    }
    k
}

/// Half random, half repeated: roughly what 2:1-compressible data looks like.
fn value(rng: &mut Rng) -> [u8; VALUE] {
    let mut v = [b'x'; VALUE];
    for c in v[..VALUE / 2].chunks_mut(8) {
        c.copy_from_slice(&rng.next().to_le_bytes()[..c.len()]);
    }
    v
}

/// Runs `op` `n` times on each of `threads` threads and prints one table row.
fn measure(name: &str, threads: u64, n: u64, op: impl Fn(&mut Rng, u64) + Sync) {
    let start = Instant::now();
    let mut lat: Vec<Duration> = thread::scope(|s| {
        let run = |t: u64| {
            let op = &op;
            s.spawn(move || {
                let mut rng = Rng(t + 1);
                let each = |i| {
                    let t0 = Instant::now();
                    op(&mut rng, t * n + i);
                    t0.elapsed()
                };
                (0..n).map(each).collect::<Vec<_>>()
            })
        };
        let handles: Vec<_> = (0..threads).map(run).collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    let rate = lat.len() as f64 / start.elapsed().as_secs_f64();
    lat.sort_unstable();
    let p = |q: f64| lat[((lat.len() - 1) as f64 * q) as usize].as_nanos() as f64 / 1e3;
    println!(
        "| {name} | {threads} | {rate:.0} | {:.1} | {:.1} | {:.1} |",
        p(0.5),
        p(0.99),
        p(0.999)
    );
}

fn open(dir: &Path, sync: SyncMode, bloom: usize) -> Db {
    let opts = Options {
        sync,
        bloom_bits_per_key: bloom,
        ..Options::default()
    };
    Db::open_with(dir, opts).unwrap()
}

fn load(db: &Db, n: u64) {
    let mut rng = Rng(0);
    // Even keys only; odd keys are used for lookups that miss.
    for i in 0..n {
        let k = i.wrapping_mul(7_368_787) % n;
        db.put(key(k * 2), value(&mut rng)).unwrap();
    }
}

fn main() {
    let n: u64 = std::env::var("KV_BENCH_N").map_or(1_000_000, |v| v.parse().unwrap());
    let base = std::env::var_os("KV_BENCH_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
    let tmp = tempfile::tempdir_in(base).unwrap();
    let dir = |name: &str| tmp.path().join(name);
    println!("{n} keys, 16-byte keys, {VALUE}-byte values, default options\n");
    println!("| Workload | Threads | ops/s | p50 µs | p99 µs | p99.9 µs |");
    println!("|---|---:|---:|---:|---:|---:|");

    let v = value(&mut Rng(9));
    {
        let db = open(&dir("seq"), SyncMode::Os, 10);
        measure("Sequential write, unsynced", 1, n, |_, i| {
            db.put(key(i), v).unwrap()
        });
    }
    let db = open(&dir("main"), SyncMode::Os, 10);
    measure("Random write, unsynced", 1, n, |_, i| {
        db.put(key(i.wrapping_mul(7_368_787) % n * 2), v).unwrap()
    });
    db.flush().unwrap();
    let loaded = db.stats();

    for (threads, each) in [(1, 1_000), (4, 1_000), (16, 1_000), (64, 500)] {
        let db = open(&dir(&format!("sync{threads}")), SyncMode::Always, 10);
        measure("Durable write (fsync)", threads, each, |_, i| {
            db.put(key(i), v).unwrap()
        });
        let s = db.stats();
        let per = (threads * each) as f64 / s.wal_syncs as f64;
        eprintln!("  {threads} threads: {per:.1} writes per fsync");
    }

    db.compact().unwrap();
    let get = |db: &Db, i: u64| black_box(db.get(key(i)).unwrap()).is_some();
    let reads = n / 2;
    measure("Random read, warm-up", 1, reads, |r, _| {
        assert!(get(&db, r.next() % n * 2))
    });
    measure("Random read, hit", 1, reads, |r, _| {
        assert!(get(&db, r.next() % n * 2))
    });
    measure("Random read, hit", 8, reads, |r, _| {
        assert!(get(&db, r.next() % n * 2))
    });
    measure("Random read, miss, Bloom on", 1, reads, |r, _| {
        assert!(!get(&db, r.next() % n * 2 + 1))
    });
    {
        let plain = open(&dir("nobloom"), SyncMode::Os, 0);
        load(&plain, n);
        plain.compact().unwrap();
        measure("Random read, miss, Bloom off", 1, reads, |r, _| {
            assert!(!get(&plain, r.next() % n * 2 + 1))
        });
    }
    measure("Range scan of 100", 1, n / 50, |r, _| {
        let start = key(r.next() % (n - 100) * 2);
        let it = db.range(&start[..]..).unwrap().take(100);
        assert_eq!(black_box(it.map(Result::unwrap).count()), 100);
    });

    let stop = AtomicBool::new(false);
    thread::scope(|s| {
        s.spawn(|| {
            let mut r = Rng(77);
            while !stop.load(Relaxed) {
                db.put(key(r.next() % n * 2), v).unwrap();
            }
        });
        measure("Random read during writes", 4, reads / 4, |r, _| {
            assert!(get(&db, r.next() % n * 2))
        });
        stop.store(true, Relaxed);
    });

    println!(
        "\nRandom load: write amplification {:.1}, {} flushes, {} compactions, {} stalls",
        loaded.write_amplification(),
        loaded.flushes,
        loaded.compactions,
        loaded.stalls
    );
}
