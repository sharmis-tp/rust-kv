use crate::{
    coding::{put_bytes, Reader},
    Error, Result,
};

pub(crate) const MAX_KEY: usize = 64 * 1024;
pub(crate) const MAX_VALUE: usize = 256 * 1024 * 1024;
const HEADER: usize = 12;

/// A group of writes applied atomically.
///
/// After a crash either all of a batch is visible or none of it is. Later
/// operations in a batch override earlier ones on the same key.
#[derive(Clone, Debug)]
pub struct WriteBatch {
    /// `seq: u64 | count: u32 | ops`; the same bytes go to the log.
    rep: Vec<u8>,
    count: u32,
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteBatch {
    /// An empty batch.
    pub fn new() -> Self {
        Self {
            rep: vec![0; HEADER],
            count: 0,
        }
    }

    /// Queues an insert or overwrite.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> &mut Self {
        self.push(key.as_ref(), Some(value.as_ref()))
    }

    /// Queues a deletion.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> &mut Self {
        self.push(key.as_ref(), None)
    }

    fn push(&mut self, key: &[u8], value: Option<&[u8]>) -> &mut Self {
        self.rep.push(value.is_some() as u8);
        put_bytes(&mut self.rep, key);
        if let Some(v) = value {
            put_bytes(&mut self.rep, v);
        }
        self.count += 1;
        self
    }

    /// Number of queued operations.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// True if nothing is queued.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn validate(&self) -> Result<()> {
        // The log frames a batch with a 32-bit length.
        if self.rep.len() > u32::MAX as usize {
            return Err(Error::InvalidArgument("batch exceeds 4 GiB"));
        }
        for (k, v) in decode(&self.rep).into_iter().flat_map(|d| d.ops) {
            if k.len() > MAX_KEY {
                return Err(Error::InvalidArgument("key exceeds 64 KiB"));
            }
            if v.is_some_and(|v| v.len() > MAX_VALUE) {
                return Err(Error::InvalidArgument("value exceeds 256 MiB"));
            }
        }
        Ok(())
    }

    pub(crate) fn seal(&mut self, first_seq: u64) -> &[u8] {
        self.rep[..8].copy_from_slice(&first_seq.to_le_bytes());
        self.rep[8..HEADER].copy_from_slice(&self.count.to_le_bytes());
        &self.rep
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.rep
    }

    pub(crate) fn encoded_len(&self) -> usize {
        self.rep.len()
    }
}

pub(crate) type Op<'a> = (&'a [u8], Option<&'a [u8]>);

pub(crate) struct Decoded<'a> {
    pub first_seq: u64,
    /// Count from the header; only meaningful once sealed.
    pub count: u32,
    pub ops: Vec<Op<'a>>,
}

pub(crate) fn decode(rep: &[u8]) -> Option<Decoded<'_>> {
    let mut r = Reader::new(rep);
    let first_seq = r.u64()?;
    let count = r.u32()?;
    let mut ops = Vec::new();
    while !r.is_empty() {
        let kind = r.u8()?;
        let key = r.bytes()?;
        let value = match kind {
            0 => None,
            1 => Some(r.bytes()?),
            _ => return None,
        };
        ops.push((key, value));
    }
    Some(Decoded {
        first_seq,
        count,
        ops,
    })
}
