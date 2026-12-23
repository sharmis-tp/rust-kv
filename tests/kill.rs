//! SIGKILLs a real writer process and checks what it had acknowledged.
#![allow(missing_docs)]

use rust_kv::{Db, Options};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

const DIR: &str = "RUST_KV_KILL_TEST_DIR";

fn open(dir: &Path) -> Db {
    let opts = Options {
        memtable_bytes: 16 << 10,
        level_base_bytes: 32 << 10,
        table_bytes: 8 << 10,
        l0_compaction_trigger: 2,
        ..Options::default()
    };
    Db::open_with(dir, opts).unwrap()
}

/// Not a test by itself: the parent below runs it as the victim process.
#[test]
fn child_writer() {
    let Some(dir) = std::env::var_os(DIR) else {
        return;
    };
    let db = open(Path::new(&dir));
    let start = db.range(..).unwrap().count();
    let mut out = std::io::stderr();
    for i in start..usize::MAX {
        db.put(format!("{i:08}"), format!("value {i}")).unwrap();
        writeln!(out, "{i}").unwrap();
    }
}

#[test]
fn acknowledged_writes_survive_sigkill() {
    let dir = tempfile::tempdir().unwrap();
    let mut acked = 0;
    for round in 0..15u64 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["child_writer", "--exact", "--nocapture"])
            .env(DIR, dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let reader = std::thread::spawn(move || {
            let nums = lines
                .map_while(Result::ok)
                .filter_map(|l| l.parse::<usize>().ok());
            nums.last()
        });
        std::thread::sleep(Duration::from_millis(100 + round * 23));
        child.kill().unwrap();
        child.wait().unwrap();
        if let Some(last) = reader.join().unwrap() {
            acked = last + 1;
        }
        let db = open(dir.path());
        db.verify().unwrap();
        let n = db.range(..).unwrap().map(Result::unwrap).enumerate();
        let n = n
            .map(|(i, (k, v))| {
                assert_eq!(k, format!("{i:08}").into_bytes());
                assert_eq!(v, format!("value {i}").into_bytes());
            })
            .count();
        assert!(n == acked || n == acked + 1, "acked {acked}, found {n}");
        acked = n;
    }
    assert!(acked > 100, "child made no progress: {acked}");
}
