//! Parallel, resumable transfers of model weight trees.
//!
//! Every transfer is cut into byte ranges ([`Options::chunk`], 64 MiB by
//! default) and the ranges of *all* files share one pool of worker threads
//! ([`Options::jobs`]), so one 10 GB shard is fetched over many connections at
//! once instead of one, and a tree of many small files keeps every worker
//! busy; once no range is left to start, idle workers take the back part of
//! the slowest range in flight ([`Options::split_tail`]). Each range is read
//! into a per-worker buffer and written in place in blocks of up to 4 MiB
//! (`pwrite`, never one call per TLS record) into `DEST.part`, which is
//! renamed to `DEST` once every range is in; finished ranges are recorded in
//! `DEST.part.done`, so an interrupted transfer resumes with only the missing
//! ranges. A destination that already exists at the expected size is skipped.
//!
//! Sources:
//! - HTTP(S) URLs, e.g. presigned R2 / S3 GETs or Hugging Face `resolve`
//!   URLs, fetched with `Range` requests. A presigned GET cannot be HEADed
//!   (the signature covers the method), so an unknown size is probed with a
//!   `Range: bytes=0-0` GET; a server that ignores ranges is read in one
//!   stream.
//! - Local paths (a network volume onto local disk), read with `pread`.
//!
//! An item may carry the file's SHA-256 ([`Item::sha256`]): the file is then
//! hashed once all its ranges are in, before the rename, and a mismatch
//! removes `DEST.part` and its record and fails the item. HTTP requests can
//! carry extra headers ([`Options::headers`], e.g. `Authorization: Bearer …`),
//! which, like presigned query strings, never appear in logs or errors.
//!
//! [`fetch`] runs a list of [`Item`]s; [`plan_items`] parses the plain plan
//! format `SOURCE [SIZE] DEST [sha256=HEX] [fallback=SOURCE]` (one per line) and [`tree_items`]
//! lists a local directory tree; [`hf::items`] lists a Hugging Face repo.
//! [`local_state`] and [`check_space`] report what a fetch would do without
//! touching the network.
//!
//! A [`Sink`] ([`Options::sink`]) receives every block as it is written, e.g.
//! [`cuda::CudaSink`] into GPU memory; with [`Options::disk`] off nothing is
//! written under `DEST` at all.

use anyhow::{Context, Result, anyhow, bail};
use sha2::{Digest, Sha256};
use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub mod cuda;
pub mod hf;
pub mod sink;
pub mod trees;

pub use sink::{MemSink, Sink};

/// Where an item's bytes come from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    Url(String),
    Path(PathBuf),
}

impl Source {
    pub fn parse(s: &str) -> Source {
        if s.starts_with("http://") || s.starts_with("https://") {
            Source::Url(s.to_string())
        } else {
            Source::Path(PathBuf::from(s))
        }
    }
}

/// One file to transfer. `size` is optional: it is probed when absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub src: Source,
    pub dest: PathBuf,
    pub size: Option<u64>,
    /// The file's SHA-256 (64 hex digits). When given, the file is hashed
    /// after its last range and before the rename; on a mismatch `DEST.part`
    /// and `DEST.part.done` are removed and the item fails. A destination
    /// already at its size is skipped without hashing.
    pub sha256: Option<String>,
    /// Another source of the same bytes, e.g. the R2 presigned GET behind a
    /// cache. When a [`fetch`] fails (a range out of retries, a probe, a
    /// SHA-256 mismatch) the items not yet complete that have a fallback are
    /// fetched again from it, keeping the ranges already recorded; `src` then
    /// gets at most 3 attempts per range instead of [`Options::retries`].
    pub fallback: Option<Source>,
}

impl Item {
    pub fn new(src: Source, dest: impl Into<PathBuf>, size: Option<u64>) -> Self {
        Self {
            src,
            dest: dest.into(),
            size,
            sha256: None,
            fallback: None,
        }
    }

    pub fn with_sha256(mut self, hex: impl Into<String>) -> Self {
        self.sha256 = Some(hex.into());
        self
    }

    pub fn with_fallback(mut self, src: Source) -> Self {
        self.fallback = Some(src);
        self
    }
}

/// Whether `s` is a SHA-256 in hex (64 digits, either case).
pub fn is_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The SHA-256 of a file, lowercase hex.
pub fn sha256_file(path: &Path) -> Result<String> {
    let mut f = File::open(path).with_context(|| format!("{}", path.display()))?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 8 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// Extra request headers for HTTP(S) sources (probes included), e.g.
/// `Authorization: Bearer …`. Values are treated as secrets: `Debug` prints
/// only the names, and no error or log line carries a value. ureq does not
/// forward `Authorization` across a redirect; other headers it does.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add `name: value`. Refuses a name that is not an HTTP token, a value
    /// with control characters (CR / LF would split the request) and `Range`
    /// (set per request). The error names the header, never its value.
    pub fn add(&mut self, name: &str, value: &str) -> Result<()> {
        let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
        if name.is_empty() || !name.chars().all(token) {
            bail!("header name `{name}` is not an HTTP token");
        }
        if name.eq_ignore_ascii_case("range") {
            bail!("header `{name}` is set per request");
        }
        if value.chars().any(|c| c.is_control() && c != '\t') {
            bail!("header `{name}`: the value has control characters");
        }
        self.0.push((name.to_string(), value.trim().to_string()));
        Ok(())
    }

    /// Add a `Name: value` line.
    pub fn add_line(&mut self, line: &str) -> Result<()> {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| anyhow!("a header is `Name: value`"))?;
        self.add(name.trim(), value)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(n, _)| n.as_str())
    }
}

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.iter().map(|(n, _)| (n, "<redacted>")))
            .finish()
    }
}

/// What a running [`fetch`] reports to [`Options::on_event`], from its worker
/// threads. `item` is the index into the slice given to [`fetch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// A range of `bytes` is written and recorded (the bytes of a failed or
    /// cut attempt are not reported).
    Range { item: usize, bytes: u64 },
    /// Every range of `item` is in; its SHA-256 is being computed.
    Verifying { item: usize },
    /// `item` is complete and renamed into place by this call (items
    /// already complete at their destination are not reported).
    Done { item: usize },
    /// The transfer failed and `item` is fetched again from its
    /// [`Item::fallback`]; its recorded ranges are kept.
    Fallback { item: usize },
}

/// A callback for [`Event`]s.
pub type Observer = Arc<dyn Fn(Event) + Send + Sync>;

#[derive(Clone)]
pub struct Options {
    /// Worker threads (concurrent ranges across all files).
    pub jobs: usize,
    /// Range size in bytes.
    pub chunk: u64,
    /// Attempts per range before the transfer fails.
    pub retries: u32,
    /// Seconds between progress lines on stderr (0: none).
    pub progress_s: u64,
    /// Seconds a connection may stall before the range is retried.
    pub read_timeout_s: u64,
    /// Straggler watchdog (0: off). A ranged GET that has run this long and
    /// at under 1 MB/s after 20 s, or over 3× the time the recent ranges took
    /// at under a third of their median rate, is cut and its unwritten rest
    /// requested again on a new connection (at most 4 cuts per piece and attempt; cuts are
    /// not retries). R2 now and then serves one GET at 1-3 MB/s for minutes;
    /// fastvideo-rs's `r2-fetch.py` measured 0.16-0.42 GB/s without such a
    /// watchdog and 1.2-1.6 GB/s with it.
    pub slow_after_s: f64,
    /// Tail splits: once no range is left to start, an idle worker takes the
    /// back part of the in-flight range expected to finish last, when a new
    /// GET would end well before the one in flight (from the recent GETs'
    /// first-byte wait and body rate), at the point where both should finish
    /// together. A trickling or stalled GET then holds only its front part,
    /// and every worker stays busy to the end.
    pub split_tail: bool,
    /// Extra headers on every HTTP request (never logged).
    pub headers: Headers,
    /// Set to stop the transfer: the ranges in flight stop at their next
    /// read and stay unrecorded, finished ranges stay recorded, no file is
    /// renamed, and [`fetch`] fails with "cancelled".
    pub cancel: Option<Arc<AtomicBool>>,
    /// Called for every [`Event`].
    pub on_event: Option<Observer>,
    /// Refuse to start when a filesystem lacks the room for the bytes still
    /// missing ([`check_space`]), instead of failing with ENOSPC midway.
    pub space_check: bool,
    /// Every block also goes to this sink, at its offset in its file. Files
    /// already complete at their destination, and ranges an earlier run
    /// recorded, are read from disk into it, so it ends up holding every byte
    /// of every item.
    pub sink: Option<Arc<dyn Sink>>,
    /// Write `DEST.part` and rename it (the default). Off (only with a sink):
    /// nothing is written under `DEST`, no range is recorded (a rerun fetches
    /// everything again), and an item's SHA-256 is checked by reading the
    /// sink back.
    pub disk: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            jobs: 32,
            chunk: 64 << 20,
            retries: 8,
            progress_s: 10,
            read_timeout_s: 20,
            slow_after_s: 4.0,
            split_tail: true,
            headers: Headers::default(),
            cancel: None,
            on_event: None,
            space_check: true,
            sink: None,
            disk: true,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("jobs", &self.jobs)
            .field("chunk", &self.chunk)
            .field("retries", &self.retries)
            .field("progress_s", &self.progress_s)
            .field("read_timeout_s", &self.read_timeout_s)
            .field("slow_after_s", &self.slow_after_s)
            .field("split_tail", &self.split_tail)
            .field("headers", &self.headers)
            .field("cancel", &self.cancel)
            .field("on_event", &self.on_event.as_ref().map(|_| "Fn"))
            .field("space_check", &self.space_check)
            .field("sink", &self.sink.as_ref().map(|_| "Sink"))
            .field("disk", &self.disk)
            .finish()
    }
}

impl Options {
    fn cancelled(&self) -> bool {
        self.cancel
            .as_ref()
            .is_some_and(|c| c.load(Ordering::Relaxed))
    }

    fn emit(&self, e: Event) {
        if let Some(f) = &self.on_event {
            f(e);
        }
    }
}

/// What a [`fetch`] did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stats {
    /// Files listed.
    pub files: usize,
    /// Files already complete at the destination (skipped).
    pub skipped: usize,
    /// Bytes of every listed file.
    pub total_bytes: u64,
    /// Bytes moved by this call (resumed ranges excluded).
    pub moved_bytes: u64,
    /// Bytes read from disk into [`Options::sink`]: files already complete
    /// and ranges an earlier run recorded.
    pub fed_bytes: u64,
    pub seconds: f64,
    /// GETs the straggler watchdog cut.
    pub slow_restarts: u64,
    /// Tail splits: ranges in flight whose back part an idle worker took
    /// ([`Options::split_tail`]).
    pub splits: u64,
    /// Items fetched again from their [`Item::fallback`].
    pub fallbacks: usize,
}

impl Stats {
    pub fn rate_gbps(&self) -> f64 {
        self.moved_bytes as f64 / 1e9 / self.seconds.max(1e-9)
    }
}

/// Parse a plan: one item per line, `SOURCE DEST` or `SOURCE SIZE DEST`,
/// optionally followed by `sha256=<64 hex>` and `fallback=<SOURCE>` (either
/// order, [`Item::fallback`]); blank lines and `#` comments are
/// ignored. A relative DEST is joined to `dest_root` when given.
/// (`fetch_plan.py` in h3-rs prints this format.)
pub fn plan_items(text: &str, dest_root: Option<&Path>) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut f: Vec<&str> = line.split_whitespace().collect();
        let mut sha256 = None;
        let mut fallback = None;
        while f.len() > 2 {
            let t = f[f.len() - 1];
            if let Some(h) = t.strip_prefix("sha256=") {
                if !is_sha256(h) || sha256.is_some() {
                    bail!("plan line {}: `sha256=` takes 64 hex digits, once", n + 1);
                }
                sha256 = Some(h.to_ascii_lowercase());
            } else if let Some(u) = t.strip_prefix("fallback=") {
                if u.is_empty() || fallback.is_some() {
                    bail!("plan line {}: `fallback=` takes one source", n + 1);
                }
                fallback = Some(Source::parse(u));
            } else {
                break;
            }
            f.pop();
        }
        let (src, size, dest) = match f.as_slice() {
            [s, d] => (s, None, d),
            [s, z, d] => (
                s,
                Some(
                    z.parse::<u64>()
                        .with_context(|| format!("plan line {}: size `{z}`", n + 1))?,
                ),
                d,
            ),
            _ => bail!(
                "plan line {}: expected `SOURCE [SIZE] DEST [sha256=HEX] [fallback=SOURCE]`",
                n + 1
            ),
        };
        let dest = PathBuf::from(dest);
        let dest = match dest_root {
            Some(r) if dest.is_relative() => r.join(dest),
            _ => dest,
        };
        items.push(Item {
            src: Source::parse(src),
            dest,
            size,
            sha256,
            fallback,
        });
    }
    Ok(items)
}

/// Every file under each of `paths` (files or directories, which must lie
/// under `root`, symlinks followed), mapped to the same relative path under
/// `dest`. Paths outside `root`, `..` included, are refused.
pub fn tree_items(paths: &[PathBuf], root: &Path, dest: &Path) -> Result<Vec<Item>> {
    let root = root
        .canonicalize()
        .with_context(|| format!("root {}", root.display()))?;
    let mut out = Vec::new();
    fn walk(p: &Path, root: &Path, dest: &Path, out: &mut Vec<Item>) -> Result<()> {
        let m = std::fs::metadata(p).with_context(|| format!("{}", p.display()))?;
        if m.is_dir() {
            let mut entries: Vec<_> = std::fs::read_dir(p)?.collect::<std::io::Result<_>>()?;
            entries.sort_by_key(|e| e.path());
            for e in entries {
                walk(&e.path(), root, dest, out)?;
            }
        } else if m.is_file() {
            let rel = p.strip_prefix(root).unwrap_or(p);
            out.push(Item {
                src: Source::Path(p.to_path_buf()),
                dest: dest.join(rel),
                size: Some(m.len()),
                sha256: None,
                fallback: None,
            });
        }
        Ok(())
    }
    for p in paths {
        let abs = p
            .canonicalize()
            .with_context(|| format!("{}", p.display()))?;
        if !abs.starts_with(&root) {
            bail!("{}: not under {}", p.display(), root.display());
        }
        walk(&abs, &root, dest, &mut out)?;
    }
    Ok(out)
}

/// HTTP agents: through the environment's proxy (`HTTPS_PROXY` / `HTTP_PROXY`
/// / `ALL_PROXY`) and direct, picked per URL by `NO_PROXY` (ureq 2 reads the
/// proxy variables but not `NO_PROXY`).
#[derive(Clone)]
pub struct Http {
    proxied: ureq::Agent,
    direct: ureq::Agent,
    no_proxy: Vec<String>,
    headers: Headers,
}

impl Http {
    pub fn from_env(read_timeout: Duration) -> Self {
        let base = || {
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(30))
                .timeout_read(read_timeout)
        };
        let no_proxy = std::env::var("NO_PROXY")
            .or_else(|_| std::env::var("no_proxy"))
            .unwrap_or_default()
            .split(',')
            .map(|e| e.trim().to_ascii_lowercase())
            .filter(|e| !e.is_empty())
            .collect();
        Self {
            proxied: base().try_proxy_from_env(true).build(),
            direct: base().build(),
            no_proxy,
            headers: Headers::default(),
        }
    }

    /// Send `headers` with every request.
    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    /// The extra headers this client sends.
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    fn agent(&self, url: &str) -> &ureq::Agent {
        if bypass(&self.no_proxy, host_of(url)) {
            &self.direct
        } else {
            &self.proxied
        }
    }

    /// A GET with the extra headers and an optional `Range: bytes=a-b`;
    /// errors name the URL without its query and never a header value (no
    /// presigned signatures or tokens in logs).
    pub fn get(&self, url: &str, range: Option<(u64, u64)>) -> Result<ureq::Response> {
        let mut req = self.agent(url).get(url);
        for (k, v) in &self.headers.0 {
            req = req.set(k, v);
        }
        if let Some((a, b)) = range {
            req = req.set("Range", &format!("bytes={a}-{b}"));
        }
        req.call().map_err(|e| match e {
            ureq::Error::Status(code, _) => anyhow!("GET {}: status {code}", redact(url)),
            ureq::Error::Transport(t) => anyhow!("GET {}: {:?}", redact(url), t.kind()),
        })
    }
}

/// The host of an http(s) URL, lowercase, without port or brackets.
pub fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let auth = rest.split(['/', '?', '#']).next().unwrap_or("");
    let auth = auth.rsplit('@').next().unwrap_or(auth);
    let host = if let Some(v6) = auth.strip_prefix('[') {
        v6.split(']').next().unwrap_or("")
    } else {
        auth.split(':').next().unwrap_or("")
    };
    host.to_ascii_lowercase()
}

/// Whether `NO_PROXY` entries cover `host`: `*`, an exact name or address, a
/// domain suffix (`example.com` or `.example.com`), or an IP range
/// (`127.0.0.0/8`).
pub fn bypass(entries: &[String], host: String) -> bool {
    let ip: Option<std::net::IpAddr> = host.parse().ok();
    entries.iter().any(|e| {
        if e == "*" || *e == host {
            return true;
        }
        if let (Some(ip), Some((net, bits))) = (ip, e.split_once('/'))
            && let (Ok(net), Ok(bits)) = (net.parse::<std::net::IpAddr>(), bits.parse::<u32>())
        {
            return match (ip, net) {
                (std::net::IpAddr::V4(a), std::net::IpAddr::V4(n)) if bits <= 32 => {
                    let m = if bits == 0 {
                        0
                    } else {
                        u32::MAX << (32 - bits)
                    };
                    u32::from(a) & m == u32::from(n) & m
                }
                (std::net::IpAddr::V6(a), std::net::IpAddr::V6(n)) if bits <= 128 => {
                    let m = if bits == 0 {
                        0
                    } else {
                        u128::MAX << (128 - bits)
                    };
                    u128::from(a) & m == u128::from(n) & m
                }
                _ => false,
            };
        }
        let d = e.trim_start_matches('.');
        ip.is_none() && !d.is_empty() && host.ends_with(&format!(".{d}"))
    })
}

/// The size of `src`: the file's length, or for a URL the total of a
/// `Range: bytes=0-0` probe (`Content-Range: bytes 0-0/TOTAL`), else the
/// response's `Content-Length`.
/// `(size, ranges)`: `size` is `None` for a server that ignores ranges and
/// sends no `Content-Length` (the file is then read in one stream to its end).
pub fn probe_size(http: &Http, src: &Source) -> Result<(Option<u64>, bool)> {
    match src {
        Source::Path(p) => Ok((
            Some(
                std::fs::metadata(p)
                    .with_context(|| format!("{}", p.display()))?
                    .len(),
            ),
            true,
        )),
        Source::Url(u) => {
            let r = http.get(u, Some((0, 0)))?;
            if r.status() == 206 {
                let cr = r.header("Content-Range").unwrap_or("");
                let total = cr.rsplit('/').next().and_then(|t| t.parse().ok());
                return total
                    .map(|t| (Some(t), true))
                    .ok_or_else(|| anyhow!("probe {}: no total in `{cr}`", redact(u)));
            }
            Ok((
                r.header("Content-Length").and_then(|v| v.parse().ok()),
                false,
            ))
        }
    }
}

/// A probe's answer: the size, if the source told it, and whether it serves ranges.
type Probe = (Option<u64>, bool);

/// The size probes a plan needs, run `jobs` at a time: every item without a
/// size, and every URL of more than one range that is not already at its
/// destination (a server that ignores `Range` answers each range with the
/// whole body, so such a file must be read as one stream). `None`: no probe.
fn probe_all(http: &Http, items: &[Item], chunk: u64, jobs: usize) -> Result<Vec<Option<Probe>>> {
    let need: Vec<usize> = (0..items.len())
        .filter(|&i| {
            let it = &items[i];
            match it.size {
                None => true,
                Some(s) => {
                    matches!(it.src, Source::Url(_))
                        && s > chunk
                        && !std::fs::metadata(&it.dest).is_ok_and(|m| m.is_file() && m.len() == s)
                }
            }
        })
        .collect();
    let out: Vec<Mutex<Option<Probe>>> = (0..items.len()).map(|_| Mutex::new(None)).collect();
    let next = AtomicU64::new(0);
    let err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
    std::thread::scope(|sc| {
        for _ in 0..jobs.clamp(1, 32).min(need.len()) {
            sc.spawn(|| {
                loop {
                    let k = next.fetch_add(1, Ordering::SeqCst) as usize;
                    let Some(&i) = need.get(k) else { return };
                    if err.lock().unwrap().is_some() {
                        return;
                    }
                    match probe_size(http, &items[i].src) {
                        Ok(p) => *out[i].lock().unwrap() = Some(p),
                        Err(e) => {
                            err.lock().unwrap().get_or_insert(e);
                            return;
                        }
                    }
                }
            });
        }
    });
    if let Some(e) = err.into_inner().unwrap() {
        return Err(e);
    }
    Ok(out.into_iter().map(|m| m.into_inner().unwrap()).collect())
}

/// A URL without its query string (presigned signatures stay out of logs).
pub fn redact(u: &str) -> &str {
    u.split('?').next().unwrap_or(u)
}

struct FileState {
    /// The item's index in `fetch`'s slice.
    index: usize,
    item: Item,
    /// `u64::MAX`: unknown, read to the end of one stream.
    size: u64,
    ranges: bool,
    /// A ranged source has answered 206 (or the probe said it serves
    /// ranges). A small planned file is not probed: until its first GET
    /// answers 206, its piece is not split, and a 200 for its whole body
    /// is read as a server that ignores ranges.
    ranges_seen: AtomicBool,
    /// That 200 came: every later GET of this file reads it from its start.
    ranges_ignored: AtomicBool,
    part: PathBuf,
    done_path: PathBuf,
    /// `DEST.part`, open for writing (`None`: disk off, or the item is
    /// already complete at its destination and only fed to the sink).
    file: Option<File>,
    done_log: Option<Mutex<File>>,
    /// The item was complete at `DEST`: its ranges are read from there into
    /// the sink; nothing is written, hashed or renamed.
    present: bool,
    /// Ranges (incomplete pieces included) not yet in.
    remaining: AtomicU64,
}

impl FileState {
    /// Where ranges marked `local` are read from.
    fn local_src(&self) -> &Path {
        if self.present {
            &self.item.dest
        } else {
            &self.part
        }
    }
}

struct Job {
    file: usize,
    index: u64,
    offset: u64,
    len: u64,
    /// Already on disk: read from it into the sink only.
    local: bool,
}

/// `DEST.part` and `DEST.part.done`.
pub fn part_paths(dest: &Path) -> (PathBuf, PathBuf) {
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    (
        dest.with_file_name(format!("{name}.part")),
        dest.with_file_name(format!("{name}.part.done")),
    )
}

/// Transfer every item; see the crate docs. Fails if any range fails after
/// its retries (finished ranges stay recorded for the next attempt). When it
/// fails and items not yet complete have an [`Item::fallback`], those are
/// fetched again from it (once) and the call fails only if that does.
pub fn fetch(items: &[Item], opts: &Options) -> Result<Stats> {
    let t0 = Instant::now();
    let first = fetch_pass(items, opts);
    let e = match first {
        Ok(s) => return Ok(s),
        Err(e) => e,
    };
    if opts.cancelled() {
        return Err(e);
    }
    let chunk = opts.chunk.max(1);
    let mut again: Vec<Item> = items.to_vec();
    let mut switched = 0;
    for (i, it) in again.iter_mut().enumerate() {
        let Some(fb) = it.fallback.take() else {
            continue;
        };
        if local_state(it, chunk) == Local::Present {
            continue;
        }
        it.src = fb;
        switched += 1;
        opts.emit(Event::Fallback { item: i });
    }
    if switched == 0 {
        return Err(e);
    }
    eprintln!("weights: {e:#}; fetching {switched} file(s) again from their fallback");
    let mut s =
        fetch_pass(&again, opts).with_context(|| format!("after a fallback from: {e:#}"))?;
    s.fallbacks = switched;
    s.seconds = t0.elapsed().as_secs_f64();
    Ok(s)
}

fn fetch_pass(items: &[Item], opts: &Options) -> Result<Stats> {
    let t0 = Instant::now();
    for it in items {
        if let Some(h) = &it.sha256
            && !is_sha256(h)
        {
            bail!("{}: the sha256 is not 64 hex digits", it.dest.display());
        }
    }
    let agent = Http::from_env(Duration::from_secs(opts.read_timeout_s.max(1)))
        .with_headers(opts.headers.clone());
    let chunk = opts.chunk.max(1);
    let mut stats = Stats {
        files: items.len(),
        ..Default::default()
    };
    let mut files: Vec<FileState> = Vec::new();
    let mut jobs: VecDeque<Job> = VecDeque::new();
    let mut todo_bytes = 0u64;
    let probes = probe_all(&agent, items, chunk, opts.jobs)?;
    let mut sized = Vec::with_capacity(items.len());
    for (item, probe) in items.iter().zip(probes) {
        sized.push(match (item.size, probe) {
            (Some(s), None) => (Some(s), true, false),
            (Some(s), Some((Some(p), _))) if p != s => bail!(
                "{}: the plan says {s} bytes, the source has {p}",
                item.dest.display()
            ),
            (Some(s), Some((_, r))) => (Some(s), r, true),
            (None, Some((p, r))) => (p, r, true),
            (None, None) => unreachable!("probe_all probes every item without a size"),
        });
    }
    let sink = opts.sink.clone();
    let disk = opts.disk;
    if !disk && sink.is_none() {
        bail!("disk off needs a sink");
    }
    if opts.space_check && disk {
        let known: Vec<Item> = items
            .iter()
            .zip(&sized)
            .map(|(it, (s, _, _))| Item {
                size: *s,
                ..it.clone()
            })
            .collect();
        check_space(&known, chunk, 0)?;
    }
    for (index, (item, (size, ranges, probed))) in items.iter().zip(sized).enumerate() {
        stats.total_bytes += size.unwrap_or(0);
        let size = size.unwrap_or(u64::MAX);
        let present = size != u64::MAX
            && std::fs::metadata(&item.dest).is_ok_and(|m| m.is_file() && m.len() == size);
        if present {
            stats.skipped += 1;
            if sink.is_none() {
                continue;
            }
        }
        let (part, done_path) = part_paths(&item.dest);
        // A complete destination is read in `chunk` ranges into the sink.
        let ranges = ranges || present;
        let n_chunks = if ranges {
            size.div_ceil(chunk).max(1)
        } else {
            1
        };
        // Ranges recorded by an earlier attempt, if its .part is still the right size.
        let done = if present {
            (0..n_chunks).collect()
        } else if ranges && disk {
            recorded_ranges(&item.dest, size, chunk)
        } else {
            HashSet::new()
        };
        let (file, done_log) = if disk && !present {
            if let Some(d) = item.dest.parent() {
                std::fs::create_dir_all(d).with_context(|| format!("{}", d.display()))?;
            }
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&part)
                .with_context(|| format!("{}", part.display()))?;
            file.set_len(if size == u64::MAX { 0 } else { size })?;
            if done.is_empty() {
                let _ = std::fs::remove_file(&done_path);
            }
            let done_log = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&done_path)?;
            (Some(file), Some(Mutex::new(done_log)))
        } else {
            (None, None)
        };
        if let Some(k) = &sink {
            k.begin(index, (size != u64::MAX).then_some(size))?;
        }
        let idx = files.len();
        let mut missing = 0u64;
        for i in 0..n_chunks {
            let local = done.contains(&i);
            if local && sink.is_none() {
                continue;
            }
            let offset = i * chunk;
            let len = if ranges {
                chunk.min(size - offset)
            } else {
                size
            };
            jobs.push_back(Job {
                file: idx,
                index: i,
                offset,
                len,
                local,
            });
            if !local {
                todo_bytes += if len == u64::MAX { 0 } else { len };
            }
            missing += 1;
        }
        files.push(FileState {
            index,
            item: item.clone(),
            size,
            ranges,
            ranges_seen: AtomicBool::new(probed || present),
            ranges_ignored: AtomicBool::new(false),
            part,
            done_path,
            file,
            done_log,
            present,
            remaining: AtomicU64::new(missing),
        });
    }
    // Files whose every range was already recorded: finish them now.
    for f in &files {
        if f.remaining.load(Ordering::SeqCst) == 0 {
            finish(f, opts)?;
        }
    }
    let files = Arc::new(files);
    let queue = Arc::new(Mutex::new(jobs));
    let moved = Arc::new(AtomicU64::new(0));
    let fed = Arc::new(AtomicU64::new(0));
    let pace = Arc::new(Pace::new(opts.slow_after_s));
    let inflight: Arc<Mutex<Vec<Arc<Piece>>>> = Arc::new(Mutex::new(Vec::new()));
    let splits = Arc::new(AtomicU64::new(0));
    let buf_len = write_buf(chunk);
    let failed: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let stop = Arc::new(AtomicBool::new(false));
    let reporter = (opts.progress_s > 0 && todo_bytes > 0).then(|| {
        let (moved, stop, every) = (moved.clone(), stop.clone(), opts.progress_s);
        std::thread::spawn(move || {
            let mut last = Instant::now();
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(200));
                if last.elapsed().as_secs() >= every {
                    last = Instant::now();
                    let m = moved.load(Ordering::SeqCst);
                    eprintln!(
                        "weights: {:.1} / {:.1} GB, {:.2} GB/s",
                        m as f64 / 1e9,
                        todo_bytes as f64 / 1e9,
                        m as f64 / 1e9 / t0.elapsed().as_secs_f64()
                    );
                }
            }
        })
    });
    let workers: Vec<_> = (0..opts.jobs.max(1))
        .map(|_| {
            let (files, queue, moved, fed, failed, agent, pace, inflight, splits, opts) = (
                files.clone(),
                queue.clone(),
                moved.clone(),
                fed.clone(),
                failed.clone(),
                agent.clone(),
                pace.clone(),
                inflight.clone(),
                splits.clone(),
                opts.clone(),
            );
            let retries = opts.retries.max(1);
            std::thread::spawn(move || {
                // A source with a fallback gives up sooner: the fallback is
                // the retry.
                let retries_for = |f: &FileState| {
                    if f.item.fallback.is_some() {
                        retries.min(3)
                    } else {
                        retries
                    }
                };
                // One write buffer per worker: a range is written in blocks
                // of up to `buf_len`, not one `pwrite` per TLS record.
                let mut buf = vec![0u8; buf_len];
                loop {
                    if failed.lock().unwrap().is_some() || opts.cancelled() {
                        return;
                    }
                    // A whole range from the queue; once it is empty, the back
                    // part of the slowest range still in flight.
                    let next = queue.lock().unwrap().pop_front();
                    let piece = match next {
                        Some(job) => Arc::new(Piece::whole(&files[job.file], &job)),
                        None if !opts.split_tail => return,
                        None => match steal(&inflight, &pace, buf_len) {
                            Some(p) => {
                                splits.fetch_add(1, Ordering::Relaxed);
                                p
                            }
                            None if inflight.lock().unwrap().is_empty() => return,
                            None => {
                                std::thread::sleep(Duration::from_millis(50));
                                continue;
                            }
                        },
                    };
                    let f = &files[piece.range.file];
                    inflight.lock().unwrap().push(piece.clone());
                    let mut attempt = 0;
                    let r = loop {
                        attempt += 1;
                        let counter = if piece.range.local { &fed } else { &moved };
                        match transfer(&agent, f, &piece, &mut buf, counter, &pace, &opts) {
                            Ok(()) => break Ok(()),
                            Err(_) if opts.cancelled() => break Err(None),
                            Err(e) if attempt < retries_for(f) => {
                                eprintln!(
                                    "weights: {} range {} attempt {attempt}: {e:#}",
                                    f.item.dest.display(),
                                    piece.range.index
                                );
                                std::thread::sleep(Duration::from_millis(250 << attempt.min(6)));
                            }
                            Err(e) => break Err(Some(e)),
                        }
                    };
                    inflight.lock().unwrap().retain(|p| !Arc::ptr_eq(p, &piece));
                    let r = match r {
                        Ok(()) => piece.range.piece_done(f, &opts),
                        Err(None) => return,
                        Err(Some(e)) => Err(e),
                    };
                    if let Err(e) = r {
                        failed
                            .lock()
                            .unwrap()
                            .get_or_insert(format!("{}: {e:#}", f.item.dest.display()));
                        return;
                    }
                }
            })
        })
        .collect();
    for w in workers {
        let _ = w.join();
    }
    stop.store(true, Ordering::SeqCst);
    if let Some(r) = reporter {
        let _ = r.join();
    }
    if let Some(e) = failed.lock().unwrap().take() {
        bail!("transfer failed: {e}");
    }
    if opts.cancelled() {
        bail!("transfer cancelled");
    }
    stats.moved_bytes = moved.load(Ordering::SeqCst);
    stats.fed_bytes = fed.load(Ordering::SeqCst);
    stats.slow_restarts = pace.cuts.load(Ordering::SeqCst);
    stats.splits = splits.load(Ordering::SeqCst);
    stats.seconds = t0.elapsed().as_secs_f64();
    Ok(stats)
}

/// The write block for `chunk`-byte ranges: a range is read into a buffer of
/// this size and written with one `pwrite` per block (4 MiB for 64 MiB
/// ranges, never under 64 KiB).
fn write_buf(chunk: u64) -> usize {
    (chunk / 16).clamp(64 << 10, 4 << 20) as usize
}

/// One range (`index` of a file), fetched as one piece or, once an idle worker
/// splits its rest, as several; recorded when the last piece is in.
struct RangeState {
    file: usize,
    index: u64,
    /// Read from disk into the sink: not recorded or reported again.
    local: bool,
    /// Pieces not yet complete.
    pending: AtomicU64,
    /// Bytes the pieces wrote (an unsized stream's length).
    written: AtomicU64,
}

impl RangeState {
    /// A piece is complete: the last one records the range and may finish the file.
    fn piece_done(&self, f: &FileState, opts: &Options) -> Result<()> {
        if self.pending.fetch_sub(1, Ordering::SeqCst) != 1 {
            return Ok(());
        }
        if !self.local {
            if let Some(log) = &f.done_log {
                writeln!(log.lock().unwrap(), "{}", self.index)?;
            }
            opts.emit(Event::Range {
                item: f.index,
                bytes: self.written.load(Ordering::SeqCst),
            });
        }
        // A cancelled run leaves a fully recorded file to the next one.
        if f.remaining.fetch_sub(1, Ordering::SeqCst) == 1 && !opts.cancelled() {
            finish(f, opts)?;
        }
        Ok(())
    }
}

/// The bytes `[pos, end)` of a range that one worker fetches. `end` shrinks
/// when an idle worker takes the back part; `pos` is what is written.
struct Piece {
    range: Arc<RangeState>,
    span: Mutex<Span>,
}

struct Span {
    pos: u64,
    /// `u64::MAX`: an unsized stream, read to its end.
    end: u64,
    /// Whether the rest may be split (a ranged source of known size).
    splittable: bool,
    /// The current GET: when it was sent, when its first byte came, the
    /// body bytes received so far.
    get_start: Instant,
    first_byte: Option<Instant>,
    got: u64,
}

impl Piece {
    fn whole(f: &FileState, job: &Job) -> Self {
        let end = if job.len == u64::MAX {
            u64::MAX
        } else {
            job.offset + job.len
        };
        Piece {
            range: Arc::new(RangeState {
                file: job.file,
                index: job.index,
                local: job.local,
                pending: AtomicU64::new(1),
                written: AtomicU64::new(0),
            }),
            span: Mutex::new(Span {
                pos: job.offset,
                end,
                splittable: !job.local
                    && f.ranges
                    && f.ranges_seen.load(Ordering::Relaxed)
                    && end != u64::MAX,
                get_start: Instant::now(),
                first_byte: None,
                got: 0,
            }),
        }
    }
}

/// Take the back part of the in-flight piece that would finish last, when a
/// new GET for it (first byte after the typical wait, then the rate of the
/// other GETs in flight) would end well before its owner does. The split point lets both finish
/// together; the owner keeps at least the block it may be reading into.
fn steal(inflight: &Mutex<Vec<Arc<Piece>>>, pace: &Pace, buf_len: usize) -> Option<Arc<Piece>> {
    let (done_rate, ttfb) = pace.typical()?;
    let min_piece = buf_len as u64;
    let now = Instant::now();
    let inflight: Vec<Arc<Piece>> = inflight.lock().unwrap().clone();
    // Each piece's body rate so far (those 0.5 s past their first byte).
    let live: Vec<Option<f64>> = inflight
        .iter()
        .map(|p| {
            let s = p.span.lock().unwrap();
            let el = now.duration_since(s.first_byte?).as_secs_f64();
            (el >= 0.5).then(|| s.got as f64 / el)
        })
        .collect();
    // A new GET's rate, against piece `i`: the median of the *other* GETs in
    // flight, never above the finished GETs' median (which leans to the fast
    // ones); the finished median alone when no other GET is running.
    let rate_for = |i: usize| -> f64 {
        let mut v: Vec<f64> = live
            .iter()
            .enumerate()
            .filter(|&(j, r)| j != i && r.is_some_and(|r| r > 0.0))
            .map(|(_, r)| r.unwrap())
            .collect();
        v.sort_by(f64::total_cmp);
        v.get(v.len() / 2).map_or(done_rate, |&r| r.min(done_rate))
    };
    // The owner's expected seconds to its end and its current body rate
    // (0: stalled), when a GET runs at `rate` after a `ttfb` wait.
    let eta = |s: &Span, rate: f64| -> (f64, f64) {
        let rem = (s.end - s.pos) as f64;
        match s.first_byte {
            None => {
                let waited = now.duration_since(s.get_start).as_secs_f64();
                if waited > 3.0 * ttfb + 1.0 {
                    (f64::INFINITY, 0.0)
                } else {
                    ((ttfb - waited).max(0.0) + rem / rate, rate)
                }
            }
            Some(fb) => {
                let el = now.duration_since(fb).as_secs_f64();
                let own = if el < 0.5 { rate } else { s.got as f64 / el };
                if own <= 0.0 {
                    (f64::INFINITY, 0.0)
                } else {
                    (rem / own, own)
                }
            }
        }
    };
    let mut best: Option<(f64, f64, Arc<Piece>)> = None;
    for (i, p) in inflight.iter().enumerate() {
        let s = p.span.lock().unwrap();
        if !s.splittable || s.end - s.pos < buf_len as u64 + min_piece {
            continue;
        }
        let rate = rate_for(i);
        let (owner, _) = eta(&s, rate);
        let thief = ttfb + (s.end - s.pos) as f64 / 2.0 / rate;
        if owner > 2.0 * thief && owner - thief > 0.2 && best.as_ref().is_none_or(|b| owner > b.0) {
            best = Some((owner, rate, p.clone()));
        }
    }
    let (_, rate, p) = best?;
    let mut s = p.span.lock().unwrap();
    if s.end - s.pos < buf_len as u64 + min_piece {
        return None;
    }
    let (_, own) = eta(&s, rate);
    let rem = (s.end - s.pos) as f64;
    // Owner keeps x bytes at its rate, the thief the rest after its wait:
    // x / own = ttfb + (rem - x) / rate.
    let x = if own <= 0.0 {
        0.0
    } else {
        (ttfb + rem / rate) / (1.0 / own + 1.0 / rate)
    };
    let keep = (x as u64).clamp(buf_len as u64, s.end - s.pos - min_piece);
    let mid = s.pos + keep;
    let old_end = s.end;
    s.end = mid;
    p.range.pending.fetch_add(1, Ordering::SeqCst);
    Some(Arc::new(Piece {
        range: p.range.clone(),
        span: Mutex::new(Span {
            pos: mid,
            end: old_end,
            splittable: true,
            get_start: Instant::now(),
            first_byte: None,
            got: 0,
        }),
    }))
}

/// Recent ranged GETs, for the straggler watchdog and the tail splits: the
/// wait for the first byte and the body rate after it.
struct Pace {
    slow_after: f64,
    /// `(body bytes / s, seconds to the first byte)` of recent GETs.
    gets: Mutex<VecDeque<(f64, f64)>>,
    cuts: AtomicU64,
}

impl Pace {
    fn new(slow_after: f64) -> Self {
        Self {
            slow_after,
            gets: Mutex::new(VecDeque::new()),
            cuts: AtomicU64::new(0),
        }
    }

    /// A finished GET: `bytes` of body in `body_s` after `ttfb_s` waiting.
    fn record(&self, bytes: u64, ttfb_s: f64, body_s: f64) {
        if bytes < 1 << 16 || body_s <= 0.0 {
            return;
        }
        let mut g = self.gets.lock().unwrap();
        g.push_back((bytes as f64 / body_s, ttfb_s));
        if g.len() > 64 {
            g.pop_front();
        }
    }

    /// The medians of the recent body rates and first-byte waits, once there
    /// are 8 GETs.
    fn typical(&self) -> Option<(f64, f64)> {
        let g = self.gets.lock().unwrap();
        if g.len() < 8 {
            return None;
        }
        let med = |mut v: Vec<f64>| {
            v.sort_by(f64::total_cmp);
            v[v.len() / 2]
        };
        Some((
            med(g.iter().map(|x| x.0).collect()),
            med(g.iter().map(|x| x.1).collect()),
        ))
    }

    /// Why a GET for `size` bytes that has run `el` seconds and received `n`
    /// should be cut: under 1 MB/s after 20 s, or past 3× the typical GET's
    /// time (first byte + body) at under a third of the typical rate.
    fn verdict(&self, el: f64, n: u64, size: u64) -> Option<String> {
        if self.slow_after <= 0.0 || el < self.slow_after {
            return None;
        }
        let rate = n as f64 / el;
        let typical = self.typical();
        let slow = (el >= 20.0 && rate < 1e6)
            || typical.is_some_and(|(r, w)| el > 3.0 * (w + size as f64 / r) && rate < r / 3.0);
        slow.then(|| {
            format!("{:.2} MB/s after {el:.1} s", rate / 1e6)
                + &typical
                    .map(|(r, _)| format!(" (recent ranges {:.0} MB/s)", r / 1e6))
                    .unwrap_or_default()
        })
    }
}

/// Read `want` bytes (fewer only at the end of the stream) into `buf`,
/// calling `tick(bytes read so far)` after each read; it may stop early.
fn fill(
    r: &mut dyn Read,
    buf: &mut [u8],
    opts: &Options,
    tick: &mut dyn FnMut(usize) -> Option<String>,
) -> Result<(usize, Option<String>)> {
    let mut n = 0;
    while n < buf.len() {
        if opts.cancelled() {
            bail!("cancelled");
        }
        let k = r.read(&mut buf[n..])?;
        if k == 0 {
            break;
        }
        n += k;
        if let Some(why) = tick(n) {
            return Ok((n, Some(why)));
        }
    }
    Ok((n, None))
}

/// Fetch a piece: its bytes `[pos, end)` written at their offsets in blocks of
/// `buf`. Every written block stays written, so a retry, a cut or a later run
/// asks only for the rest. The range is recorded by the caller.
fn transfer(
    agent: &Http,
    f: &FileState,
    piece: &Piece,
    buf: &mut [u8],
    moved: &AtomicU64,
    pace: &Pace,
    opts: &Options,
) -> Result<()> {
    // Write `n` bytes of `buf` at the piece's position (clipped to its end,
    // which a split may have moved). Returns whether the piece is complete.
    let write = |buf: &[u8], n: usize| -> Result<bool> {
        let (at, w) = {
            let s = piece.span.lock().unwrap();
            (s.pos, (n as u64).min(s.end - s.pos) as usize)
        };
        if !piece.range.local
            && let Some(file) = &f.file
        {
            file.write_all_at(&buf[..w], at)?;
        }
        if let Some(k) = &opts.sink {
            k.write(f.index, at, &buf[..w])?;
        }
        moved.fetch_add(w as u64, Ordering::Relaxed);
        piece.range.written.fetch_add(w as u64, Ordering::Relaxed);
        let mut s = piece.span.lock().unwrap();
        s.pos += w as u64;
        Ok(s.pos >= s.end)
    };
    // The next block: up to the buffer, never past the piece's end.
    let block = |buf_len: usize| -> Option<usize> {
        let s = piece.span.lock().unwrap();
        (s.pos < s.end).then(|| (s.end - s.pos).min(buf_len as u64) as usize)
    };
    let local = piece
        .range
        .local
        .then(|| Source::Path(f.local_src().to_path_buf()));
    match local.as_ref().unwrap_or(&f.item.src) {
        Source::Path(p) => {
            let src = File::open(p).with_context(|| format!("{}", p.display()))?;
            while let Some(want) = block(buf.len()) {
                let at = piece.span.lock().unwrap().pos;
                let mut rd = ReadAt { f: &src, pos: at };
                let (n, _) = fill(&mut rd, &mut buf[..want], opts, &mut |_| None)?;
                if n < want {
                    bail!("{}: short read at {}", p.display(), at + n as u64);
                }
                write(buf, n)?;
            }
            Ok(())
        }
        Source::Url(u) => {
            let mut ranged = f.ranges
                && !f.ranges_ignored.load(Ordering::Relaxed)
                && f.size > 0
                && f.size != u64::MAX;
            let mut cuts = 0u32;
            loop {
                let (start, end) = {
                    let mut s = piece.span.lock().unwrap();
                    if !ranged && s.pos > 0 {
                        // Without ranges a new GET sends the body from its
                        // start: write it again from there.
                        moved.fetch_sub(s.pos, Ordering::Relaxed);
                        piece.range.written.fetch_sub(s.pos, Ordering::Relaxed);
                        s.pos = 0;
                    }
                    if s.pos >= s.end {
                        return Ok(());
                    }
                    s.get_start = Instant::now();
                    s.first_byte = None;
                    s.got = 0;
                    (s.pos, s.end)
                };
                let range = ranged.then(|| (start, end - 1));
                let t = Instant::now();
                let resp = agent.get(u, range)?;
                let ttfb = t.elapsed().as_secs_f64();
                let t_body = Instant::now();
                piece.span.lock().unwrap().first_byte = Some(t_body);
                if ranged && resp.status() == 206 {
                    if !f.ranges_seen.swap(true, Ordering::Relaxed) {
                        piece.span.lock().unwrap().splittable = true;
                    }
                } else if ranged {
                    if !(start == 0 && end == f.size) {
                        bail!("GET {}: status {} for a range", redact(u), resp.status());
                    }
                    // The whole body for an unprobed file: the server ignores
                    // ranges, so a retry starts again from 0.
                    ranged = false;
                    f.ranges_ignored.store(true, Ordering::Relaxed);
                }
                let mut reader = resp.into_reader();
                let watch = ranged && cuts < 4;
                let size = end - start;
                let mut got = 0u64;
                let mut last_check = 0.0f64;
                let slow = loop {
                    let Some(want) = block(buf.len()) else {
                        break None; // a split left the rest to another worker
                    };
                    let (n, why) = fill(&mut reader, &mut buf[..want], opts, &mut |k| {
                        let el = t.elapsed().as_secs_f64();
                        let g = got + k as u64;
                        piece.span.lock().unwrap().got = g;
                        if watch && el - last_check >= 0.25 {
                            last_check = el;
                            return pace.verdict(el, g, size);
                        }
                        None
                    })?;
                    got += n as u64;
                    let complete = n > 0 && write(buf, n)?;
                    if why.is_some() {
                        break why;
                    }
                    if n < want {
                        if end == u64::MAX {
                            // An unsized stream: its end is where it stops.
                            let mut s = piece.span.lock().unwrap();
                            s.end = s.pos;
                            break None;
                        }
                        let s = piece.span.lock().unwrap();
                        bail!("short read: {} of {} bytes", s.pos - start, s.end - start);
                    }
                    if complete {
                        pace.record(got, ttfb, t_body.elapsed().as_secs_f64());
                        break None;
                    }
                };
                match slow {
                    None => return Ok(()),
                    Some(why) => {
                        // Dropping the reader closes the connection; the rest
                        // of the piece goes out on a fresh one.
                        cuts += 1;
                        pace.cuts.fetch_add(1, Ordering::Relaxed);
                        let s = piece.span.lock().unwrap();
                        eprintln!(
                            "weights: {} range {}: cut a slow GET ({why}), {} bytes in, {} to go; \
                             fetching the rest again",
                            f.item.dest.display(),
                            piece.range.index,
                            s.pos - start,
                            s.end - s.pos
                        );
                    }
                }
            }
        }
    }
}

struct ReadAt<'a> {
    f: &'a File,
    pos: u64,
}

impl Read for ReadAt<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.f.read_at(buf, self.pos)?;
        self.pos += n as u64;
        Ok(n)
    }
}

/// Every range is in: check the SHA-256 when the item has one, then rename.
/// A mismatch removes the part file and its record (the next run starts the
/// file over) and fails the item.
fn finish(f: &FileState, opts: &Options) -> Result<()> {
    if f.present {
        // Complete on disk before this call: only the sink is new.
        if let Some(k) = &opts.sink {
            k.complete(f.index)?;
        }
        return Ok(());
    }
    if let Some(file) = &f.file {
        file.sync_all()?;
    }
    if let Some(want) = &f.item.sha256 {
        opts.emit(Event::Verifying { item: f.index });
        let got = match (&f.file, &opts.sink) {
            (Some(_), _) => sha256_file(&f.part)?,
            (None, Some(k)) => sha256_sink(k.as_ref(), f.index, f.size)?,
            (None, None) => unreachable!("disk off needs a sink"),
        };
        if !got.eq_ignore_ascii_case(want) {
            if f.file.is_some() {
                let _ = std::fs::remove_file(&f.part);
                let _ = std::fs::remove_file(&f.done_path);
            }
            bail!(
                "sha256 {got}, expected {}; the download was removed",
                want.to_ascii_lowercase()
            );
        }
    }
    if let Some(k) = &opts.sink {
        k.complete(f.index)?;
    }
    if f.file.is_some() {
        std::fs::rename(&f.part, &f.item.dest)
            .with_context(|| format!("{}", f.item.dest.display()))?;
        let _ = std::fs::remove_file(&f.done_path);
    }
    opts.emit(Event::Done { item: f.index });
    Ok(())
}

/// The SHA-256 of `size` bytes of `item`, read back from a sink in 4 MiB blocks.
pub fn sha256_sink(sink: &dyn Sink, item: usize, size: u64) -> Result<String> {
    if size == u64::MAX {
        bail!("an unsized stream cannot be hashed from its sink");
    }
    let mut h = Sha256::new();
    let mut buf = vec![0u8; (4 << 20).min(size as usize).max(1)];
    let mut at = 0u64;
    while at < size {
        let n = (size - at).min(buf.len() as u64) as usize;
        sink.read(item, at, &mut buf[..n])?;
        h.update(&buf[..n]);
        at += n as u64;
    }
    Ok(format!("{:x}", h.finalize()))
}

/// The range indexes an earlier [`fetch`] recorded for `dest` (a file of
/// `size` bytes cut into `chunk`-byte ranges), if its `.part` is still that
/// size; otherwise none.
pub fn recorded_ranges(dest: &Path, size: u64, chunk: u64) -> HashSet<u64> {
    let (part, done_path) = part_paths(dest);
    let n_chunks = size.div_ceil(chunk.max(1)).max(1);
    match (
        std::fs::metadata(&part),
        std::fs::read_to_string(&done_path),
    ) {
        (Ok(m), Ok(t)) if m.len() == size => t
            .lines()
            .filter_map(|l| l.trim().parse().ok())
            .filter(|i| *i < n_chunks)
            .collect(),
        _ => HashSet::new(),
    }
}

/// What is at an item's destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Local {
    /// The destination exists at the item's size (or, size unknown, exists).
    Present,
    /// A `.part` with `bytes` recorded: a [`fetch`] resumes it.
    Partial {
        bytes: u64,
    },
    /// The destination exists at another size; a [`fetch`] fetches it again.
    WrongSize {
        bytes: u64,
    },
    Missing,
}

impl Local {
    /// Bytes already in place towards the item.
    pub fn have(&self) -> u64 {
        match *self {
            Local::Partial { bytes } => bytes,
            _ => 0,
        }
    }
}

/// The state of `item` at its destination, for `chunk`-byte ranges, without
/// touching the network.
pub fn local_state(item: &Item, chunk: u64) -> Local {
    let chunk = chunk.max(1);
    match (std::fs::metadata(&item.dest), item.size) {
        (Ok(m), Some(s)) if m.is_file() && m.len() == s => return Local::Present,
        (Ok(m), None) if m.is_file() => return Local::Present,
        (Ok(m), Some(_)) if m.is_file() => return Local::WrongSize { bytes: m.len() },
        _ => {}
    }
    let Some(size) = item.size else {
        return Local::Missing;
    };
    let done = recorded_ranges(&item.dest, size, chunk);
    if done.is_empty() {
        return Local::Missing;
    }
    let bytes = done
        .iter()
        .map(|i| chunk.min(size - (i * chunk).min(size)))
        .sum();
    Local::Partial { bytes }
}

/// Free bytes for an unprivileged user on the filesystem holding `path` (or
/// its nearest existing ancestor).
pub fn free_space(path: &Path) -> Result<u64> {
    let dir = existing_ancestor(path);
    let c = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes())?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: a NUL-terminated path and a zeroed out-struct.
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        bail!(
            "statvfs {}: {}",
            dir.display(),
            std::io::Error::last_os_error()
        );
    }
    Ok(st.f_bavail as u64 * st.f_frsize as u64)
}

fn existing_ancestor(path: &Path) -> PathBuf {
    let mut p = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    while std::fs::metadata(&p).is_err() {
        if !p.pop() {
            return PathBuf::from("/");
        }
    }
    p
}

/// The bytes `items` still need at their destinations (sizes unknown count
/// as 0), per filesystem: `(a directory on it, needed, free)`.
pub fn space_needed(items: &[Item], chunk: u64) -> Result<Vec<(PathBuf, u64, u64)>> {
    use std::os::unix::fs::MetadataExt;
    let mut out: Vec<(u64, PathBuf, u64, u64)> = Vec::new();
    for it in items {
        let Some(size) = it.size else { continue };
        let need = match local_state(it, chunk) {
            Local::Present => 0,
            l => size - l.have().min(size),
        };
        let dir = existing_ancestor(it.dest.parent().unwrap_or(Path::new(".")));
        let dev = std::fs::metadata(&dir)?.dev();
        match out.iter_mut().find(|e| e.0 == dev) {
            Some(e) => e.2 += need,
            None => {
                let free = free_space(&dir)?;
                out.push((dev, dir, need, free));
            }
        }
    }
    Ok(out.into_iter().map(|(_, d, n, f)| (d, n, f)).collect())
}

/// Fail when a filesystem has less than the missing bytes of `items` plus
/// `margin` free. (A `.part` is a sparse file: its unrecorded ranges take no
/// room yet, so a resumed fetch needs only what is missing.)
pub fn check_space(items: &[Item], chunk: u64, margin: u64) -> Result<()> {
    for (dir, need, free) in space_needed(items, chunk)? {
        if need > 0 && need.saturating_add(margin) > free {
            bail!(
                "{}: {:.2} GB still to fetch, {:.2} GB free",
                dir.display(),
                need as f64 / 1e9,
                free as f64 / 1e9
            );
        }
    }
    Ok(())
}

/// Read a plan file (or `-` for stdin).
pub fn read_plan(path: &Path, dest_root: Option<&Path>) -> Result<Vec<Item>> {
    let mut text = String::new();
    if path.as_os_str() == "-" {
        BufReader::new(std::io::stdin()).read_to_string(&mut text)?;
    } else {
        File::open(path)
            .with_context(|| format!("{}", path.display()))?
            .read_to_string(&mut text)?;
    }
    plan_items(&text, dest_root)
}
