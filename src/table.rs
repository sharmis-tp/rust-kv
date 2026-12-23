//! Immutable sorted tables (SSTables).
//!
//! ```text
//! table  := block* | meta | footer
//! meta   := entries:u64 | smallest:bytes | filter:bytes
//!           | count:u32 | (last_key:bytes last_seq:u64 offset:u64 len:u32)*
//! footer := meta_offset:u64 | meta_len:u64 | crc(meta):u32 | version:u32 | magic:u64
//! ```

use crate::{
    block::{Block, BlockBuilder, BlockIter},
    bloom,
    cache::BlockCache,
    coding::{cmp_internal, put_bytes, Reader},
    fs::{Fs, ReadableFile, WritableFile},
    iter::{Entry, InternalIter},
    Error, Options, Result,
};
use std::{
    cmp::Ordering,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc,
    },
};

const MAGIC: u64 = u64::from_le_bytes(*b"RUSTKVT1");
const VERSION: u32 = 1;
const FOOTER: usize = 32;
const WRITE_CHUNK: usize = 256 * 1024;

pub(crate) fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:012}.sst"))
}

struct IndexEntry {
    last_key: Vec<u8>,
    last_seq: u64,
    offset: u64,
    len: u32,
}

pub(crate) struct TableBuilder {
    file: Box<dyn WritableFile>,
    pending: Vec<u8>,
    written: u64,
    block: BlockBuilder,
    block_size: usize,
    bits_per_key: usize,
    index: Vec<IndexEntry>,
    hashes: Vec<u64>,
    smallest: Vec<u8>,
    last: (Vec<u8>, u64),
    entries: u64,
}

impl TableBuilder {
    pub fn new(fs: &dyn Fs, path: &Path, opts: &Options) -> Result<Self> {
        Ok(Self {
            file: fs.create(path)?,
            pending: Vec::new(),
            written: 0,
            block: BlockBuilder::new(16),
            block_size: opts.block_size,
            bits_per_key: opts.bloom_bits_per_key,
            index: Vec::new(),
            hashes: Vec::new(),
            smallest: Vec::new(),
            last: (Vec::new(), 0),
            entries: 0,
        })
    }

    /// Entries must arrive in internal order.
    pub fn add(&mut self, e: Entry<'_>) -> Result<()> {
        if self.entries == 0 {
            self.smallest = e.key.to_vec();
        }
        if self.entries == 0 || self.last.0 != e.key {
            self.hashes.push(bloom::hash(e.key));
        }
        self.block.add(e.key, e.seq, e.value);
        self.last.0.clear();
        self.last.0.extend_from_slice(e.key);
        self.last.1 = e.seq;
        self.entries += 1;
        if self.block.size() >= self.block_size {
            self.finish_block()?;
        }
        Ok(())
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let data = self.block.finish();
        self.index.push(IndexEntry {
            last_key: self.last.0.clone(),
            last_seq: self.last.1,
            offset: self.size(),
            len: data.len() as u32,
        });
        self.write(&data)
    }

    fn write(&mut self, data: &[u8]) -> Result<()> {
        self.pending.extend_from_slice(data);
        if self.pending.len() >= WRITE_CHUNK {
            self.drain()?;
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<()> {
        self.file.append(&self.pending)?;
        self.written += self.pending.len() as u64;
        self.pending.clear();
        Ok(())
    }

    /// Bytes of finished blocks so far.
    pub fn size(&self) -> u64 {
        self.written + self.pending.len() as u64
    }

    /// Writes the metadata and syncs. The caller must sync the directory.
    pub fn finish(mut self) -> Result<u64> {
        self.finish_block()?;
        let mut meta = Vec::new();
        meta.extend_from_slice(&self.entries.to_le_bytes());
        put_bytes(&mut meta, &self.smallest);
        put_bytes(&mut meta, &bloom::build(&self.hashes, self.bits_per_key));
        meta.extend_from_slice(&(self.index.len() as u32).to_le_bytes());
        for e in &self.index {
            put_bytes(&mut meta, &e.last_key);
            meta.extend_from_slice(&e.last_seq.to_le_bytes());
            meta.extend_from_slice(&e.offset.to_le_bytes());
            meta.extend_from_slice(&e.len.to_le_bytes());
        }
        let offset = self.size();
        let (len, crc) = (meta.len() as u64, crc32fast::hash(&meta));
        meta.extend_from_slice(&offset.to_le_bytes());
        meta.extend_from_slice(&len.to_le_bytes());
        meta.extend_from_slice(&crc.to_le_bytes());
        meta.extend_from_slice(&VERSION.to_le_bytes());
        meta.extend_from_slice(&MAGIC.to_le_bytes());
        self.write(&meta)?;
        self.drain()?;
        self.file.sync()?;
        Ok(self.written)
    }
}

pub(crate) struct Table {
    pub id: u64,
    pub size: u64,
    pub entries: u64,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
    file: Box<dyn ReadableFile>,
    name: Arc<str>,
    index: Vec<IndexEntry>,
    filter: Vec<u8>,
    cache: Arc<BlockCache>,
    bloom_skips: Arc<AtomicU64>,
    fs: Arc<dyn Fs>,
    path: PathBuf,
    obsolete: AtomicBool,
}

impl Table {
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: &Path,
        id: u64,
        cache: Arc<BlockCache>,
        bloom_skips: Arc<AtomicU64>,
    ) -> Result<Self> {
        let path = path(dir, id);
        let name: Arc<str> = path.display().to_string().into();
        let bad = |d: &str| Error::corrupt(&*name, d);
        let file = fs.open(&path)?;
        let size = file.size()?;
        let footer_at = size
            .checked_sub(FOOTER as u64)
            .ok_or_else(|| bad("file too short"))?;
        let mut footer = [0; FOOTER];
        file.read_exact_at(&mut footer, footer_at)?;
        let mut r = Reader::new(&footer);
        let fields = (|| Some((r.u64()?, r.u64()?, r.u32()?, r.u32()?, r.u64()?)))();
        let Some((offset, len, crc, version, MAGIC)) = fields else {
            return Err(bad("bad magic number"));
        };
        if version != VERSION {
            return Err(bad("unsupported format version"));
        }
        if offset.checked_add(len) != Some(footer_at) {
            return Err(bad("bad metadata location"));
        }
        let mut meta = vec![0; len as usize];
        file.read_exact_at(&mut meta, offset)?;
        if crc32fast::hash(&meta) != crc {
            return Err(bad("metadata checksum mismatch"));
        }
        let mut r = Reader::new(&meta);
        let parsed = (|| {
            let entries = r.u64()?;
            let smallest = r.bytes()?.to_vec();
            let filter = r.bytes()?.to_vec();
            let index = (0..r.u32()?)
                .map(|_| {
                    let e = IndexEntry {
                        last_key: r.bytes()?.to_vec(),
                        last_seq: r.u64()?,
                        offset: r.u64()?,
                        len: r.u32()?,
                    };
                    (e.offset.checked_add(u64::from(e.len))? <= offset).then_some(e)
                })
                .collect::<Option<Vec<_>>>()?;
            let largest = index.last()?.last_key.clone();
            Some((entries, smallest, largest, filter, index))
        })();
        let (entries, smallest, largest, filter, index) =
            parsed.ok_or_else(|| bad("malformed metadata"))?;
        Ok(Self {
            id,
            size,
            entries,
            smallest,
            largest,
            file,
            index,
            filter,
            cache,
            bloom_skips,
            fs,
            path,
            obsolete: AtomicBool::new(false),
            name,
        })
    }

    /// Deletes the file once the last reader lets go.
    pub fn mark_obsolete(&self) {
        self.obsolete.store(true, Relaxed);
    }

    pub fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        &self.smallest[..] <= hi && lo <= &self.largest[..]
    }

    fn block(&self, i: usize, fill_cache: bool) -> Result<Arc<Block>> {
        let key = (self.id, i as u32);
        if let Some(b) = self.cache.get(key) {
            return Ok(b);
        }
        let e = &self.index[i];
        let mut buf = vec![0; e.len as usize];
        self.file.read_exact_at(&mut buf, e.offset)?;
        let block = Arc::new(Block::decode(buf, self.name.clone())?);
        if fill_cache {
            self.cache.insert(key, block.clone());
        }
        Ok(block)
    }

    fn find_block(&self, key: &[u8], seq: u64) -> usize {
        self.index.partition_point(|e| {
            cmp_internal((&e.last_key, e.last_seq), (key, seq)) == Ordering::Less
        })
    }

    /// Newest version at or below `seq`: `Some(None)` is a tombstone.
    pub fn get(&self, key: &[u8], hash: u64, seq: u64) -> Result<Option<Option<Vec<u8>>>> {
        if !self.overlaps(key, key) {
            return Ok(None);
        }
        if !bloom::may_contain(&self.filter, hash) {
            self.bloom_skips.fetch_add(1, Relaxed);
            return Ok(None);
        }
        let i = self.find_block(key, seq);
        if i == self.index.len() {
            return Ok(None);
        }
        let it = BlockIter::seek(self.block(i, true)?, key, seq)?;
        Ok(it
            .current()
            .filter(|e| e.key == key)
            .map(|e| e.value.map(<[u8]>::to_vec)))
    }

    /// Re-reads every block from disk, checking checksums and ordering.
    pub fn verify(self: &Arc<Self>) -> Result<()> {
        let mut last: Option<(Vec<u8>, u64)> = None;
        let mut seen = 0;
        for e in &self.index {
            let mut buf = vec![0; e.len as usize];
            self.file.read_exact_at(&mut buf, e.offset)?;
            let mut it = BlockIter::new(Arc::new(Block::decode(buf, self.name.clone())?))?;
            while let Some(e) = it.current() {
                if last
                    .as_ref()
                    .is_some_and(|(k, s)| cmp_internal((k, *s), (e.key, e.seq)) != Ordering::Less)
                {
                    return Err(Error::corrupt(&*self.name, "entries out of order"));
                }
                last = Some((e.key.to_vec(), e.seq));
                seen += 1;
                it.advance()?;
            }
        }
        if seen != self.entries {
            return Err(Error::corrupt(&*self.name, "entry count mismatch"));
        }
        Ok(())
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if *self.obsolete.get_mut() {
            // Failure is harmless: the next open sweeps unreferenced files.
            let _ = self.fs.remove(&self.path);
        }
    }
}

/// Iterates a run of tables whose key ranges are disjoint and ascending.
pub(crate) struct RunIter {
    tables: Vec<Arc<Table>>,
    table: usize,
    block: usize,
    cur: Option<BlockIter>,
}

impl RunIter {
    /// Positions at the first version of the first key at or after `key`.
    pub fn seek(tables: Vec<Arc<Table>>, key: &[u8]) -> Result<Self> {
        let table = tables.partition_point(|t| &t.largest[..] < key);
        let mut it = Self {
            table,
            block: 0,
            cur: None,
            tables,
        };
        if let Some(t) = it.tables.get(table) {
            it.block = t.find_block(key, u64::MAX);
            it.cur = Some(BlockIter::seek(t.block(it.block, false)?, key, u64::MAX)?);
            it.settle()?;
        }
        Ok(it)
    }

    fn settle(&mut self) -> Result<()> {
        while self.cur.as_ref().is_some_and(|c| c.current().is_none()) {
            self.block += 1;
            if self.block >= self.tables[self.table].index.len() {
                self.table += 1;
                self.block = 0;
            }
            self.cur = match self.tables.get(self.table) {
                Some(t) => Some(BlockIter::new(t.block(self.block, false)?)?),
                None => None,
            };
        }
        Ok(())
    }
}

impl InternalIter for RunIter {
    fn current(&self) -> Option<Entry<'_>> {
        self.cur.as_ref()?.current()
    }
    fn advance(&mut self) -> Result<()> {
        if let Some(c) = &mut self.cur {
            c.advance()?;
            self.settle()?;
        }
        Ok(())
    }
}
