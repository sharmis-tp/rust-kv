//! A short tour: writes, batches, snapshots, ranges and reopening.

use rust_kv::{Db, WriteBatch};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Db::open(dir.path())?;

    db.put("city:paris", "2.1M")?;
    db.put("city:tokyo", "14M")?;

    // A snapshot keeps seeing the past.
    let before = db.snapshot();

    // Both changes happen, or neither does.
    let mut batch = WriteBatch::new();
    batch.put("city:lagos", "15M").delete("city:paris");
    db.write(batch)?;

    println!("paris now:     {:?}", text(db.get("city:paris")?));
    println!("paris earlier: {:?}", text(before.get("city:paris")?));
    drop(before);

    // Move everything to tables, then reopen from disk.
    db.compact()?;
    drop(db);
    let db = Db::open(dir.path())?;

    println!("after reopening:");
    for item in db.range(&b"city:"[..]..&b"city;"[..])? {
        let (key, value) = item?;
        println!(
            "  {} = {}",
            String::from_utf8(key)?,
            String::from_utf8(value)?
        );
    }
    Ok(())
}

fn text(v: Option<Vec<u8>>) -> Option<String> {
    v.map(|v| String::from_utf8_lossy(&v).into_owned())
}
