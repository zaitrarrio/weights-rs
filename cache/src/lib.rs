//! weights-cache: a read-through cache in front of an R2 bucket, in Rust
//! (the JS Worker it replaces: `docs/runs/2026-12-16-runpod-weights-kv-cache`).
//!
//!   GET /o/<key>?exp=<unix s>&size=<bytes>&etag=<etag>&sig=<hex>[&store=kv|do|r2]   [Range: bytes=a-b]
//!
//! `sig` is HMAC-SHA256(SIGN_KEY, "GET\n<key>\n<exp>\n<size>\n<etag>") in hex
//! (`logic::sign`, `scripts/cache/plan.py`): a signed URL is its own
//! authorization, like an R2 presigned GET, so boxes hold no key, and it names
//! the object's version, so the Worker reads no head. Without `size` / `etag`
//! the signature covers "GET\n<key>\n<exp>" and the Worker heads the object.
//!
//! The object is served in CHUNK_MIB pieces, keyed by its key and etag (a
//! replaced object never serves an older one's pieces), from one of:
//!
//! - `kv` (default): Workers KV, a piece a value. A missing piece is read
//!   from R2 for this response and written to KV after it (`waitUntil`,
//!   expiring after TTL_DAYS, at most FILLS writes in flight per isolate).
//! - `do`: SHARDS SQLite Durable Objects (`shard::Shard`), a piece on the
//!   shard its hash names, so one file's pieces spread over every shard. The
//!   shard reads a missing piece from R2 itself, forwards and stores it.
//! - `r2`: the range straight from R2 through the Worker, nothing stored
//!   (`kv=0` too; for measurements).
//!
//! The store is not signed: it picks where the cache keeps the bytes, never
//! which bytes. Each response logs `cache <store> <from the store>/<pieces>`.

mod js;
pub mod logic;
mod shard;

use std::cell::RefCell;
use std::collections::HashSet;

use wasm_bindgen::{JsCast, JsValue};
use web_sys::{ReadableStream, WritableStream};
use worker::{Context, Env, Headers, Method, Request, Response, Result, event};

use js::{Bucket, FixedLength, Kv, Res};
use logic::{Piece, Range};

pub use shard::Shard;

thread_local! {
    /// Pieces this isolate is writing to KV (one writer per piece).
    static FILLING: RefCell<HashSet<String>> = RefCell::new(HashSet::new());
}

fn var(env: &Env, name: &str, default: u64) -> u64 {
    env.var(name)
        .ok()
        .and_then(|v| v.to_string().parse().ok())
        .unwrap_or(default)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Store {
    Kv,
    Do,
    R2,
}

#[event(fetch)]
async fn fetch(req: Request, env: Env, ctx: Context) -> Result<Response> {
    let head = match req.method() {
        Method::Get => false,
        Method::Head => true,
        _ => return Response::error("method", 405),
    };
    let url = req.url()?;
    let Some(raw) = url.path().strip_prefix("/o/") else {
        return Response::error("not found", 404);
    };
    let key = percent_decode(raw);
    let q = |k: &str| {
        url.query_pairs()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default()
    };
    let (exp, sig, qsize, qetag) = (q("exp"), q("sig"), q("size"), q("etag"));
    let now = js_sys::Date::now() / 1000.0;
    if exp.is_empty()
        || !exp.bytes().all(|c| c.is_ascii_digit())
        || exp.parse::<f64>().unwrap_or(0.0) < now
    {
        return Response::error("expired", 403);
    }
    let signed = !qsize.is_empty() || !qetag.is_empty();
    if signed && (qsize.is_empty() || !qsize.bytes().all(|c| c.is_ascii_digit())) {
        return Response::error("bad size", 403);
    }
    let secret = match env.secret("SIGN_KEY") {
        Ok(s) => s.to_string(),
        Err(_) => return Response::error("bad signature", 403),
    };
    let version = signed.then_some((qsize.as_str(), qetag.as_str()));
    if !logic::verify(&secret, &sig, &key, &exp, version) {
        return Response::error("bad signature", 403);
    }
    let store = match q("store").as_str() {
        _ if q("kv") == "0" => Store::R2,
        "" | "kv" => Store::Kv,
        "do" => Store::Do,
        "r2" => Store::R2,
        _ => return Response::error("store: kv, do or r2", 400),
    };

    let bucket: Bucket = js::get(env.as_ref(), "BUCKET").unchecked_into();
    let (size, etag) = if signed {
        (
            qsize
                .parse::<u64>()
                .map_err(|e| worker::Error::RustError(e.to_string()))?,
            qetag,
        )
    } else {
        match env.bucket("BUCKET")?.head(&key).await? {
            Some(o) => (o.size(), o.etag()),
            None => return Response::error("missing", 404),
        }
    };
    let range = req.headers().get("range")?;
    let (a, b, partial) = match logic::parse_range(range.as_deref(), size) {
        Range::Bad => {
            let h = Headers::new();
            h.set("content-range", &format!("bytes */{size}"))?;
            return Ok(Response::error("range", 416)?.with_headers(h));
        }
        Range::All => (0, size.saturating_sub(1), false),
        Range::Bytes(a, b) => (a, b, true),
    };
    let len = if size == 0 { 0 } else { b - a + 1 };
    let h = Headers::new();
    h.set("content-type", "application/octet-stream")?;
    h.set("content-length", &len.to_string())?;
    h.set("accept-ranges", "bytes")?;
    h.set("etag", &etag)?;
    if partial {
        h.set("content-range", &format!("bytes {a}-{b}/{size}"))?;
    }
    let status = if partial { 206 } else { 200 };
    if head || len == 0 {
        return Ok(Response::builder()
            .with_status(status)
            .with_headers(h)
            .empty());
    }
    if store == Store::R2 {
        let body = bucket
            .stream(&key, &etag, a, len)
            .await
            .map_err(worker::Error::from)?;
        return Ok(Response::builder()
            .with_status(status)
            .with_headers(h)
            .stream(body));
    }

    let chunk = var(&env, "CHUNK_MIB", 16) << 20;
    let job = Job {
        object: logic::object_id(&key, &etag),
        key,
        etag,
        pieces: logic::pieces(a, b, size, chunk),
        store,
        env,
    };
    let out = FixedLength::new(len as f64);
    let readable = out.readable();
    let writable = out.writable();
    let ctx = std::rc::Rc::new(ctx);
    let c2 = ctx.clone();
    ctx.wait_until(async move {
        let (hits, r) = job.serve(&c2, &writable).await;
        match r {
            Ok(()) => {
                let _ = js::wait(writable.close()).await;
            }
            Err(e) => {
                worker::console_log!("serve {}: {:?}", job.key, e);
                let _ = js::wait(writable.abort_with_reason(&e)).await;
            }
        }
        let name = match job.store {
            Store::Kv => "kv",
            Store::Do => "do",
            Store::R2 => "r2",
        };
        worker::console_log!(
            "cache {name} {hits}/{} {} {a}-{b}",
            job.pieces.len(),
            job.key
        );
    });
    Ok(Response::builder()
        .with_status(status)
        .with_headers(h)
        .stream(readable))
}

struct Job {
    key: String,
    object: String,
    etag: String,
    pieces: Vec<Piece>,
    store: Store,
    env: Env,
}

/// A piece's bytes on their way: a stream of the whole piece (a KV hit), of
/// just the range's part of it (a shard's answer; whether the shard had it),
/// or neither (read it from R2).
enum Got {
    Whole(ReadableStream),
    Part(ReadableStream, bool),
    Miss,
}

impl Job {
    /// Every piece into `w` in order, one lookup ahead of the piece being
    /// sent (never more: an open stream holds its bytes, and an isolate has
    /// 128 MB for every response it serves). Returns the pieces the store had.
    async fn serve(&self, ctx: &Context, w: &WritableStream) -> (usize, Res<()>) {
        let mut hits = 0;
        let mut next = Some(Box::pin(self.lookup(ctx, 0)));
        for n in 0..self.pieces.len() {
            let got = next.take().unwrap().await;
            if n + 1 < self.pieces.len() {
                next = Some(Box::pin(self.lookup(ctx, n + 1)));
            }
            let p = self.pieces[n];
            let r = async {
                match got? {
                    Got::Whole(s) => {
                        hits += 1;
                        if p.whole() {
                            js::pipe_whole(&s, w).await
                        } else {
                            js::pipe_slice(&s, p.skip, p.take, w).await
                        }
                    }
                    Got::Part(s, hit) => {
                        hits += usize::from(hit);
                        js::pipe_whole(&s, w).await
                    }
                    Got::Miss => {
                        let bucket: Bucket = js::get(self.env.as_ref(), "BUCKET").unchecked_into();
                        let s = bucket
                            .stream(&self.key, &self.etag, p.off + p.skip, p.take)
                            .await?;
                        js::pipe_whole(&s, w).await
                    }
                }
            }
            .await;
            if let Err(e) = r {
                if let Some(f) = next.take()
                    && let Ok(Got::Whole(s) | Got::Part(s, _)) = f.await
                {
                    let _ = s.cancel();
                }
                return (hits, Err(e));
            }
        }
        (hits, Ok(()))
    }

    async fn lookup(&self, ctx: &Context, n: usize) -> Res<Got> {
        let p = self.pieces[n];
        match self.store {
            Store::Kv => {
                let kv: Kv = js::get(self.env.as_ref(), "CACHE").unchecked_into();
                let kk = logic::kv_key(&self.object, p.index);
                match kv.piece(&kk, p.len).await {
                    Ok(Some(s)) => return Ok(Got::Whole(s)),
                    Ok(None) => {}
                    Err(e) => worker::console_log!("kv {kk}: {e:?}"),
                }
                self.fill_later(ctx, kv, kk, p);
                Ok(Got::Miss)
            }
            Store::Do => {
                let shards = var(&self.env, "SHARDS", 64);
                let s = logic::shard(&self.object, p.index, shards);
                let ns = self.env.durable_object("SHARD").map_err(to_js)?;
                let stub = ns
                    .id_from_name(&format!("s{s}"))
                    .map_err(to_js)?
                    .get_stub()
                    .map_err(to_js)?;
                let u = format!(
                    "https://shard/p?key={}&etag={}&o={}&i={}&off={}&len={}&skip={}&take={}",
                    enc(&self.key),
                    enc(&self.etag),
                    self.object,
                    p.index,
                    p.off,
                    p.len,
                    p.skip,
                    p.take
                );
                let mut r = stub.fetch_with_str(&u).await.map_err(to_js)?;
                if r.status_code() != 200 {
                    let t = r.text().await.unwrap_or_default();
                    return Err(js::err(format!("shard s{s}: {} {t}", r.status_code())));
                }
                let hit = r.headers().get("x-shard").ok().flatten().as_deref() == Some("hit");
                match r.body() {
                    worker::ResponseBody::Stream(s) => Ok(Got::Part(s.clone(), hit)),
                    _ => Err(js::err("shard: no body")),
                }
            }
            Store::R2 => Ok(Got::Miss),
        }
    }

    /// Write piece `p` to KV from R2 after this response, unless this isolate
    /// is writing it or FILLS other pieces already (each write holds its
    /// piece in memory until stored; a piece skipped now is filled by a later
    /// read).
    fn fill_later(&self, ctx: &Context, kv: Kv, kk: String, p: Piece) {
        let fills = var(&self.env, "FILLS", 2) as usize;
        let start = FILLING.with(|f| {
            let mut f = f.borrow_mut();
            if f.contains(&kk) || f.len() >= fills {
                return false;
            }
            f.insert(kk.clone());
            true
        });
        if !start {
            return;
        }
        let ttl = var(&self.env, "TTL_DAYS", 7) * 86400;
        let bucket: Bucket = js::get(self.env.as_ref(), "BUCKET").unchecked_into();
        let (key, etag) = (self.key.clone(), self.etag.clone());
        ctx.wait_until(async move {
            let r = async {
                let s = bucket.stream(&key, &etag, p.off, p.len).await?;
                kv.put(&kk, &s.into(), p.len, ttl).await
            }
            .await;
            if let Err(e) = r {
                worker::console_log!("fill {kk}: {e:?}");
            }
            FILLING.with(|f| f.borrow_mut().remove(&kk));
        });
    }
}

fn to_js(e: worker::Error) -> JsValue {
    js::err(e.to_string())
}

fn enc(s: &str) -> String {
    js_sys::encode_uri_component(s).into()
}

fn percent_decode(s: &str) -> String {
    js_sys::decode_uri_component(s)
        .map(String::from)
        .unwrap_or_else(|_| s.to_string())
}
