//! The manifest names the live tables. It is replaced whole, atomically.
//!
//! ```text
//! manifest := crc(body):u32 | body
//! body     := magic:u64 | version:u32 | next_file:u64 | last_seq:u64
//!             | first_log:u64 | (count:u32 table_id:u64*) per level
//! ```

use crate::{coding::Reader, fs::Fs, Error, Result, LEVELS};
use std::{io, path::Path};

const NAME: &str = "MANIFEST";
pub(crate) const TEMP: &str = "MANIFEST.tmp";
const MAGIC: u64 = u64::from_le_bytes(*b"RUSTKVM1");
const VERSION: u32 = 1;

#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Manifest {
    pub next_file: u64,
    pub last_seq: u64,
    /// Logs with smaller ids are already contained in tables.
    pub first_log: u64,
    pub levels: Vec<Vec<u64>>,
}

impl Manifest {
    fn encode(&self) -> Vec<u8> {
        let mut b = vec![0; 4];
        b.extend_from_slice(&MAGIC.to_le_bytes());
        b.extend_from_slice(&VERSION.to_le_bytes());
        for v in [self.next_file, self.last_seq, self.first_log] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        for level in &self.levels {
            b.extend_from_slice(&(level.len() as u32).to_le_bytes());
            level
                .iter()
                .for_each(|id| b.extend_from_slice(&id.to_le_bytes()));
        }
        let crc = crc32fast::hash(&b[4..]);
        b[..4].copy_from_slice(&crc.to_le_bytes());
        b
    }

    fn decode(data: &[u8]) -> Option<Self> {
        let mut r = Reader::new(data);
        if r.u32()? != crc32fast::hash(data.get(4..)?) || r.u64()? != MAGIC || r.u32()? != VERSION {
            return None;
        }
        let (next_file, last_seq, first_log) = (r.u64()?, r.u64()?, r.u64()?);
        let levels = (0..LEVELS)
            .map(|_| (0..r.u32()?).map(|_| r.u64()).collect())
            .collect::<Option<_>>()?;
        r.is_empty().then_some(Self {
            next_file,
            last_seq,
            first_log,
            levels,
        })
    }

    pub fn load(fs: &dyn Fs, dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(NAME);
        let data = match read_all(fs, &path) {
            Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            other => other?,
        };
        Self::decode(&data)
            .map(Some)
            .ok_or_else(|| Error::corrupt(path.display().to_string(), "invalid manifest"))
    }

    /// Durable on return. Also makes earlier file creations in `dir` durable
    /// *before* the rename, so the manifest never names a missing table.
    pub fn store(&self, fs: &dyn Fs, dir: &Path) -> Result<()> {
        let tmp = dir.join(TEMP);
        let mut f = fs.create(&tmp)?;
        f.append(&self.encode())?;
        f.sync()?;
        fs.sync_dir(dir)?;
        fs.rename(&tmp, &dir.join(NAME))?;
        fs.sync_dir(dir)?;
        Ok(())
    }
}

pub(crate) fn read_all(fs: &dyn Fs, path: &Path) -> Result<Vec<u8>> {
    let f = fs.open(path)?;
    let mut buf = vec![0; f.size()? as usize];
    f.read_exact_at(&mut buf, 0)?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_detects_every_single_byte_change() {
        let mut m = Manifest {
            next_file: 9,
            last_seq: 100,
            first_log: 7,
            levels: vec![Vec::new(); LEVELS],
        };
        m.levels[0] = vec![5, 6];
        m.levels[2] = vec![1];
        let good = m.encode();
        assert_eq!(Manifest::decode(&good), Some(m));
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x10;
            assert_eq!(Manifest::decode(&bad), None, "byte {i}");
            assert_eq!(Manifest::decode(&good[..i]), None);
        }
    }
}
