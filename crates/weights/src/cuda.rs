//! [`CudaSink`]: a fetch straight into GPU memory.
//!
//! Each item lands in one device allocation (the sink's own, or one the
//! caller gives with [`CudaSink::target`]). A block a worker writes is copied
//! into a pinned staging buffer and sent with an asynchronous host-to-device
//! copy on that buffer's own stream, so the copies overlap the network; a
//! buffer is reused once its copy is done. [`Sink::complete`] waits for the
//! item's copies. The driver API is loaded at run time (`libcuda.so.1`):
//! nothing CUDA is needed to build, and a box without a driver fails at
//! [`CudaSink::new`]. A static musl build (the released
//! `weights-x86_64-linux`) cannot `dlopen` the driver: the GPU sink needs a
//! glibc build.
//!
//! Everything runs on the device's primary context, the one the CUDA runtime
//! and most driver-API users share, so the device pointers are valid to them.

use crate::sink::Sink;
use anyhow::{Result, anyhow, bail};
use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::sync::{Condvar, Mutex};

type CuResult = c_int;
type CuDevice = c_int;
type CuContext = *mut c_void;
type CuStream = *mut c_void;
/// A device address.
pub type DevicePtr = u64;

struct Api {
    _lib: *mut c_void,
    init: unsafe extern "C" fn(c_uint) -> CuResult,
    device_get: unsafe extern "C" fn(*mut CuDevice, c_int) -> CuResult,
    primary_retain: unsafe extern "C" fn(*mut CuContext, CuDevice) -> CuResult,
    primary_release: unsafe extern "C" fn(CuDevice) -> CuResult,
    ctx_set_current: unsafe extern "C" fn(CuContext) -> CuResult,
    mem_alloc: unsafe extern "C" fn(*mut DevicePtr, usize) -> CuResult,
    mem_free: unsafe extern "C" fn(DevicePtr) -> CuResult,
    mem_alloc_host: unsafe extern "C" fn(*mut *mut c_void, usize) -> CuResult,
    mem_free_host: unsafe extern "C" fn(*mut c_void) -> CuResult,
    memcpy_htod_async: unsafe extern "C" fn(DevicePtr, *const c_void, usize, CuStream) -> CuResult,
    memcpy_dtoh: unsafe extern "C" fn(*mut c_void, DevicePtr, usize) -> CuResult,
    stream_create: unsafe extern "C" fn(*mut CuStream, c_uint) -> CuResult,
    stream_destroy: unsafe extern "C" fn(CuStream) -> CuResult,
    stream_synchronize: unsafe extern "C" fn(CuStream) -> CuResult,
    mem_get_info: unsafe extern "C" fn(*mut usize, *mut usize) -> CuResult,
    error_string: unsafe extern "C" fn(CuResult, *mut *const c_char) -> CuResult,
}

impl Api {
    // Each symbol is cast to its field's type, which the struct spells out.
    #[allow(clippy::missing_transmute_annotations)]
    fn load() -> Result<Api> {
        if cfg!(all(target_env = "musl", target_feature = "crt-static")) {
            bail!(
                "a static musl build cannot load the CUDA driver (libcuda.so.1); \
                 use a glibc build of weights"
            );
        }
        // SAFETY: dlopen / dlsym with NUL-terminated names; every symbol is
        // a driver-API entry point of the type it is cast to.
        unsafe {
            let lib = libc::dlopen(c"libcuda.so.1".as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL);
            if lib.is_null() {
                bail!("no CUDA driver: libcuda.so.1 not found");
            }
            macro_rules! sym {
                ($name:literal) => {{
                    let p = libc::dlsym(lib, concat!($name, "\0").as_ptr().cast());
                    if p.is_null() {
                        bail!("libcuda.so.1 has no {}", $name);
                    }
                    std::mem::transmute::<*mut c_void, _>(p)
                }};
            }
            Ok(Api {
                _lib: lib,
                init: sym!("cuInit"),
                device_get: sym!("cuDeviceGet"),
                primary_retain: sym!("cuDevicePrimaryCtxRetain"),
                primary_release: sym!("cuDevicePrimaryCtxRelease_v2"),
                ctx_set_current: sym!("cuCtxSetCurrent"),
                mem_alloc: sym!("cuMemAlloc_v2"),
                mem_free: sym!("cuMemFree_v2"),
                mem_alloc_host: sym!("cuMemAllocHost_v2"),
                mem_free_host: sym!("cuMemFreeHost"),
                memcpy_htod_async: sym!("cuMemcpyHtoDAsync_v2"),
                memcpy_dtoh: sym!("cuMemcpyDtoH_v2"),
                stream_create: sym!("cuStreamCreate"),
                stream_destroy: sym!("cuStreamDestroy_v2"),
                stream_synchronize: sym!("cuStreamSynchronize"),
                mem_get_info: sym!("cuMemGetInfo_v2"),
                error_string: sym!("cuGetErrorString"),
            })
        }
    }

    fn check(&self, r: CuResult, what: &str) -> Result<()> {
        if r == 0 {
            return Ok(());
        }
        let mut s: *const c_char = std::ptr::null();
        // SAFETY: cuGetErrorString writes a pointer to a static string.
        let msg = unsafe {
            (self.error_string)(r, &mut s);
            if s.is_null() {
                format!("CUDA error {r}")
            } else {
                CStr::from_ptr(s).to_string_lossy().into_owned()
            }
        };
        Err(anyhow!("{what}: {msg}"))
    }
}

/// One item's device memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceBuffer {
    pub ptr: DevicePtr,
    pub len: u64,
    /// The sink allocated it (and frees it unless [`CudaSink::take`] hands it on).
    pub owned: bool,
}

struct Slot {
    host: *mut u8,
    stream: CuStream,
    /// The item whose copy last went out on this slot's stream.
    item: Option<usize>,
}

/// Fetched bytes straight into GPU memory; see the module docs.
pub struct CudaSink {
    api: Api,
    dev: CuDevice,
    ctx: CuContext,
    slot_len: usize,
    slots: Vec<Mutex<Slot>>,
    free: Mutex<Vec<usize>>,
    freed: Condvar,
    bufs: Mutex<Vec<Option<DeviceBuffer>>>,
}

// SAFETY: the raw pointers are a driver context, streams and pinned host
// buffers, used under the slots' mutexes; the driver API is thread-safe.
unsafe impl Send for CudaSink {}
unsafe impl Sync for CudaSink {}

impl CudaSink {
    /// A sink on device `ordinal` with `slots` pinned staging buffers of
    /// `slot_len` bytes each (one per worker is enough: e.g. 64 × 4 MiB for
    /// `-j 32` at the default chunk).
    pub fn new(ordinal: i32, slots: usize, slot_len: usize) -> Result<CudaSink> {
        let api = Api::load()?;
        let mut dev: CuDevice = 0;
        let mut ctx: CuContext = std::ptr::null_mut();
        // SAFETY: driver calls with valid out-pointers.
        unsafe {
            api.check((api.init)(0), "cuInit")?;
            api.check((api.device_get)(&mut dev, ordinal), "cuDeviceGet")?;
            api.check(
                (api.primary_retain)(&mut ctx, dev),
                "cuDevicePrimaryCtxRetain",
            )?;
            api.check((api.ctx_set_current)(ctx), "cuCtxSetCurrent")?;
        }
        let mut sink = CudaSink {
            api,
            dev,
            ctx,
            slot_len: slot_len.max(1),
            slots: Vec::new(),
            free: Mutex::new(Vec::new()),
            freed: Condvar::new(),
            bufs: Mutex::new(Vec::new()),
        };
        for i in 0..slots.max(1) {
            let mut host: *mut c_void = std::ptr::null_mut();
            let mut stream: CuStream = std::ptr::null_mut();
            // SAFETY: as above; CU_STREAM_NON_BLOCKING = 1.
            unsafe {
                sink.api.check(
                    (sink.api.mem_alloc_host)(&mut host, sink.slot_len),
                    "cuMemAllocHost",
                )?;
                sink.api
                    .check((sink.api.stream_create)(&mut stream, 1), "cuStreamCreate")?;
            }
            sink.slots.push(Mutex::new(Slot {
                host: host.cast(),
                stream,
                item: None,
            }));
            sink.free.lock().unwrap().push(i);
        }
        Ok(sink)
    }

    fn current(&self) -> Result<()> {
        // SAFETY: the primary context retained in `new`.
        unsafe {
            self.api
                .check((self.api.ctx_set_current)(self.ctx), "cuCtxSetCurrent")
        }
    }

    /// Free and total device memory, in bytes.
    pub fn mem_info(&self) -> Result<(u64, u64)> {
        self.current()?;
        let (mut free, mut total) = (0usize, 0usize);
        // SAFETY: valid out-pointers.
        unsafe {
            self.api.check(
                (self.api.mem_get_info)(&mut free, &mut total),
                "cuMemGetInfo",
            )?;
        }
        Ok((free as u64, total as u64))
    }

    /// Put `item` at `ptr` (`len` bytes, on this device) instead of an
    /// allocation of the sink's own. Call before the fetch.
    pub fn target(&self, item: usize, ptr: DevicePtr, len: u64) {
        let mut b = self.bufs.lock().unwrap();
        if b.len() <= item {
            b.resize(item + 1, None);
        }
        b[item] = Some(DeviceBuffer {
            ptr,
            len,
            owned: false,
        });
    }

    /// Item `item`'s device memory, once begun.
    pub fn buffer(&self, item: usize) -> Option<DeviceBuffer> {
        self.bufs.lock().unwrap().get(item).copied().flatten()
    }

    /// Every item's device memory, handed on: the sink no longer frees it
    /// (free with `cuMemFree` on the device's primary context).
    pub fn take(&self) -> Vec<Option<DeviceBuffer>> {
        std::mem::take(&mut *self.bufs.lock().unwrap())
    }

    /// Wait for every copy that went out for `item` (all copies when `None`).
    fn drain(&self, item: Option<usize>) -> Result<()> {
        for s in &self.slots {
            let mut s = s.lock().unwrap();
            if s.item.is_some() && (item.is_none() || s.item == item) {
                // SAFETY: the slot's own stream.
                unsafe {
                    self.api.check(
                        (self.api.stream_synchronize)(s.stream),
                        "cuStreamSynchronize",
                    )?;
                }
                s.item = None;
            }
        }
        Ok(())
    }
}

impl Sink for CudaSink {
    fn begin(&self, item: usize, size: Option<u64>) -> Result<()> {
        let Some(size) = size else {
            bail!("item {item}: GPU memory needs the file's size up front");
        };
        let mut b = self.bufs.lock().unwrap();
        if b.len() <= item {
            b.resize(item + 1, None);
        }
        match b[item] {
            Some(d) if d.len == size => return Ok(()),
            Some(d) if !d.owned => {
                bail!(
                    "item {item}: its target holds {} bytes, the file {size}",
                    d.len
                )
            }
            _ => {}
        }
        self.current()?;
        if let Some(d) = b[item].take() {
            // SAFETY: an allocation of ours, no copy in flight (begin precedes writes).
            unsafe { (self.api.mem_free)(d.ptr) };
        }
        let mut ptr: DevicePtr = 0;
        // SAFETY: a valid out-pointer; a zero-byte file gets one byte.
        unsafe {
            self.api.check(
                (self.api.mem_alloc)(&mut ptr, (size as usize).max(1)),
                &format!("cuMemAlloc of {size} bytes for item {item}"),
            )?;
        }
        b[item] = Some(DeviceBuffer {
            ptr,
            len: size,
            owned: true,
        });
        Ok(())
    }

    fn write(&self, item: usize, offset: u64, data: &[u8]) -> Result<()> {
        let dst = self
            .buffer(item)
            .ok_or_else(|| anyhow!("item {item} written before it began"))?;
        if offset + data.len() as u64 > dst.len {
            bail!("item {item}: a write past its {} bytes", dst.len);
        }
        self.current()?;
        for (k, part) in data.chunks(self.slot_len).enumerate() {
            let at = offset + (k * self.slot_len) as u64;
            let i = {
                let mut free = self.free.lock().unwrap();
                loop {
                    if let Some(i) = free.pop() {
                        break i;
                    }
                    free = self.freed.wait(free).unwrap();
                }
            };
            let r = (|| -> Result<()> {
                let mut s = self.slots[i].lock().unwrap();
                // SAFETY: the slot's buffer is ours alone once its last copy is
                // done; `part` fits in it; the copy reads it asynchronously
                // until the stream passes it, which the next use waits for.
                unsafe {
                    self.api.check(
                        (self.api.stream_synchronize)(s.stream),
                        "cuStreamSynchronize",
                    )?;
                    std::ptr::copy_nonoverlapping(part.as_ptr(), s.host, part.len());
                    self.api.check(
                        (self.api.memcpy_htod_async)(
                            dst.ptr + at,
                            s.host.cast(),
                            part.len(),
                            s.stream,
                        ),
                        "cuMemcpyHtoDAsync",
                    )?;
                }
                s.item = Some(item);
                Ok(())
            })();
            self.free.lock().unwrap().push(i);
            self.freed.notify_one();
            r?;
        }
        Ok(())
    }

    fn complete(&self, item: usize) -> Result<()> {
        self.current()?;
        self.drain(Some(item))
    }

    fn read(&self, item: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        let src = self
            .buffer(item)
            .ok_or_else(|| anyhow!("item {item} was never written"))?;
        if offset + buf.len() as u64 > src.len {
            bail!("item {item}: a read past its {} bytes", src.len);
        }
        self.current()?;
        self.drain(Some(item))?;
        // SAFETY: a synchronous copy into `buf`, within the allocation.
        unsafe {
            self.api.check(
                (self.api.memcpy_dtoh)(buf.as_mut_ptr().cast(), src.ptr + offset, buf.len()),
                "cuMemcpyDtoH",
            )
        }
    }
}

impl Drop for CudaSink {
    fn drop(&mut self) {
        let _ = self.current();
        let _ = self.drain(None);
        // SAFETY: our own streams, pinned buffers and allocations, idle now.
        unsafe {
            for s in &self.slots {
                let s = s.lock().unwrap();
                (self.api.stream_destroy)(s.stream);
                (self.api.mem_free_host)(s.host.cast());
            }
            for d in self.bufs.lock().unwrap().iter().flatten() {
                if d.owned {
                    (self.api.mem_free)(d.ptr);
                }
            }
            (self.api.primary_release)(self.dev);
        }
    }
}
