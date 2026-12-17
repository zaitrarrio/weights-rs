//! Where a [`fetch`](crate::fetch)'s bytes go besides `DEST.part`.
//!
//! A [`Sink`] receives every block a worker writes, at its offset in its
//! file, from the worker's own thread ([`Options::sink`](crate::Options::sink)).
//! With [`Options::disk`](crate::Options::disk) off it is the only
//! destination: nothing is written under `DEST`. Either way the sink ends up
//! holding every byte of every item: a destination already complete on disk,
//! and the ranges an earlier run recorded in `DEST.part`, are read from disk
//! into it through the same worker pool.
//!
//! [`MemSink`] keeps the files in host memory; [`CudaSink`](crate::cuda::CudaSink)
//! copies them into GPU memory as they arrive.

use anyhow::{Result, bail};
use std::sync::Mutex;

/// A destination for a fetch's bytes. Calls come from the worker threads,
/// concurrently; two calls for the same item never overlap in bytes, except
/// that a source without ranges may send a file again from its start, which
/// writes its bytes again.
pub trait Sink: Send + Sync {
    /// Called once per item and pass, before any [`write`](Sink::write) for
    /// it, with its size (`None` when the source did not say: an unsized
    /// stream, read to its end).
    fn begin(&self, item: usize, size: Option<u64>) -> Result<()> {
        let _ = (item, size);
        Ok(())
    }

    /// `data` belongs at `offset` of `item`.
    fn write(&self, item: usize, offset: u64, data: &[u8]) -> Result<()>;

    /// Every byte of `item` is written (and, with disk off, its SHA-256
    /// checked through [`read`](Sink::read)). For a sink that copies
    /// asynchronously, this is where they must have landed.
    fn complete(&self, item: usize) -> Result<()> {
        let _ = item;
        Ok(())
    }

    /// Read `buf.len()` bytes of `item` at `offset` back, as written. Needed
    /// only to check an [`Item::sha256`](crate::Item::sha256) with disk off.
    fn read(&self, item: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        let _ = (item, offset, buf);
        bail!("this sink cannot be read back to check a sha256")
    }
}

/// Every item in host memory, by its index in the fetched slice.
#[derive(Default)]
pub struct MemSink {
    files: Mutex<Vec<Option<Vec<u8>>>>,
    completed: Mutex<Vec<usize>>,
}

impl MemSink {
    pub fn new() -> Self {
        Self::default()
    }

    /// Item `item`'s bytes (`None`: never begun).
    pub fn get(&self, item: usize) -> Option<Vec<u8>> {
        self.files.lock().unwrap().get(item).cloned().flatten()
    }

    /// Items reported complete, in order.
    pub fn completed(&self) -> Vec<usize> {
        self.completed.lock().unwrap().clone()
    }
}

impl Sink for MemSink {
    fn begin(&self, item: usize, size: Option<u64>) -> Result<()> {
        let mut f = self.files.lock().unwrap();
        if f.len() <= item {
            f.resize(item + 1, None);
        }
        let want = size.unwrap_or(0) as usize;
        match &mut f[item] {
            Some(v) if v.len() == want => {}
            slot => *slot = Some(vec![0; want]),
        }
        Ok(())
    }

    fn write(&self, item: usize, offset: u64, data: &[u8]) -> Result<()> {
        let mut f = self.files.lock().unwrap();
        let Some(Some(v)) = f.get_mut(item) else {
            bail!("item {item} written before it began");
        };
        let end = offset as usize + data.len();
        if v.len() < end {
            v.resize(end, 0);
        }
        v[offset as usize..end].copy_from_slice(data);
        Ok(())
    }

    fn complete(&self, item: usize) -> Result<()> {
        self.completed.lock().unwrap().push(item);
        Ok(())
    }

    fn read(&self, item: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        let f = self.files.lock().unwrap();
        let Some(Some(v)) = f.get(item) else {
            bail!("item {item} was never written");
        };
        let o = offset as usize;
        if o + buf.len() > v.len() {
            bail!("item {item}: read past its {} bytes", v.len());
        }
        buf.copy_from_slice(&v[o..o + buf.len()]);
        Ok(())
    }
}
