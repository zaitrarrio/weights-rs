//! `Shard`: a SQLite Durable Object holding some of the pieces (`store=do`).
//!
//!   GET /p?key=&etag=&o=&i=&off=&len=&skip=&take=
//!
//! answers `take` bytes from `skip` of piece `i` (`len` bytes at `off` of R2
//! object `key` at `etag`; `o` its object id). A stored piece is read from
//! `rows` (ROW-byte blobs: SQLite rows are capped at 2 MB) and is whole only
//! once `pieces` has its line. A missing piece is read from R2 as one stream,
//! forwarded and written into rows as it arrives (a ROW of memory, not a
//! piece), then marked whole; a second request for a piece being written
//! reads its own bytes from R2 and stores nothing.
//!
//! Eviction: `pieces.at` is when a piece was last read (stamped at most once
//! per `logic::touch_ms`). An alarm, set by the first request after the
//! object starts and re-set while anything is stored, runs every
//! `logic::sweep_ms` and deletes the pieces unread for EVICT_S seconds (7
//! days) with their rows, and rows no piece claims that no fill of this
//! instance is writing (a fill that failed or was cut short).

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;

use js_sys::{Array, Uint8Array};
use wasm_bindgen::{JsCast, JsValue};
use web_sys::{ReadableStreamDefaultReader, WritableStreamDefaultWriter};
use worker::{DurableObject, Env, Request, Response, Result, State, durable_object};

use crate::js::{self, Bucket, Identity, Res, Sql};
use crate::logic;

const ROW: u64 = 1 << 20;

#[durable_object]
pub struct Shard {
    state: State,
    env: Env,
    filling: Rc<RefCell<HashSet<String>>>,
    /// Whether this instance knows an alarm is set.
    alarm_set: Cell<bool>,
}

fn sql(state: &State) -> Sql {
    state.storage().sql().as_ref().clone().unchecked_into()
}

fn args(v: &[JsValue]) -> Array {
    v.iter().collect()
}

impl DurableObject for Shard {
    fn new(state: State, env: Env) -> Self {
        let s = sql(&state);
        s.exec(
            "CREATE TABLE IF NOT EXISTS rows (k TEXT NOT NULL, j INTEGER NOT NULL, b BLOB NOT NULL, PRIMARY KEY (k, j))",
            &Array::new(),
        );
        s.exec(
            "CREATE TABLE IF NOT EXISTS pieces (k TEXT PRIMARY KEY, len INTEGER NOT NULL, at INTEGER NOT NULL)",
            &Array::new(),
        );
        Self {
            state,
            env,
            filling: Rc::default(),
            alarm_set: Cell::new(false),
        }
    }

    async fn fetch(&self, req: Request) -> Result<Response> {
        let url = req.url()?;
        let q = |k: &str| {
            url.query_pairs()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.into_owned())
                .unwrap_or_default()
        };
        let n = |k: &str| q(k).parse::<u64>().unwrap_or(0);
        let (key, etag, o, i) = (q("key"), q("etag"), q("o"), n("i"));
        let (off, len, skip, take) = (n("off"), n("len"), n("skip"), n("take"));
        if key.is_empty() || len == 0 || take == 0 || skip + take > len {
            return Response::error("bad piece request", 400);
        }
        let pk = format!("{o}/{i}");
        self.ensure_alarm().await?;
        let s = sql(&self.state);
        let have = s
            .exec(
                "SELECT len FROM pieces WHERE k = ?",
                &args(&[pk.as_str().into()]),
            )
            .to_array();
        let stored = have.length() > 0 && js::get(&have.get(0), "len").as_f64() == Some(len as f64);

        let pipe = Identity::new();
        let readable = pipe.readable();
        let w: WritableStreamDefaultWriter = pipe.writable().get_writer().map_err(js_err)?;
        let bucket: Bucket = js::get(self.env.as_ref(), "BUCKET").unchecked_into();
        let mode;
        if stored {
            mode = "hit";
            // Stamped before the rows are read: a sweep never takes a piece
            // being served.
            let now = js_sys::Date::now();
            s.exec(
                "UPDATE pieces SET at = ? WHERE k = ? AND at < ?",
                &args(&[
                    now.into(),
                    pk.as_str().into(),
                    (now - logic::touch_ms(self.evict_s()) as f64).into(),
                ]),
            );
            self.state.wait_until(async move {
                finish(&w, serve_rows(&s, &pk, skip, take, &w).await).await;
            });
        } else if self.filling.borrow().contains(&pk) {
            mode = "pass";
            self.state.wait_until(async move {
                let r = async {
                    let body = bucket.stream(&key, &etag, off + skip, take).await?;
                    forward(&body, &w, 0, take).await
                }
                .await;
                finish(&w, r).await;
            });
        } else {
            mode = "fill";
            self.filling.borrow_mut().insert(pk.clone());
            let filling = self.filling.clone();
            self.state.wait_until(async move {
                let r = fill(&s, &bucket, &key, &etag, &pk, off, len, skip, take, &w).await;
                filling.borrow_mut().remove(&pk);
                if let Err(e) = &r {
                    worker::console_log!("shard fill {pk}: {e:?}");
                }
                finish(&w, r).await;
            });
        }
        let mut res = Response::builder().with_status(200).stream(readable);
        res.headers_mut().set("x-shard", mode)?;
        Ok(res)
    }

    async fn alarm(&self) -> Result<Response> {
        self.alarm_set.set(false);
        let s = sql(&self.state);
        let cutoff = js_sys::Date::now() - (self.evict_s() * 1000) as f64;
        let old = args(&[cutoff.into()]);
        let pieces = s
            .exec("SELECT COUNT(*) AS n FROM pieces WHERE at < ?", &old)
            .to_array();
        let n = js::get(&pieces.get(0), "n").as_f64().unwrap_or(0.0);
        s.exec(
            "DELETE FROM rows WHERE k IN (SELECT k FROM pieces WHERE at < ?)",
            &old,
        );
        s.exec("DELETE FROM pieces WHERE at < ?", &old);
        let orphans = s
            .exec(
                "SELECT DISTINCT k FROM rows WHERE k NOT IN (SELECT k FROM pieces)",
                &Array::new(),
            )
            .to_array();
        let mut dropped = 0;
        for r in orphans.iter() {
            let k = js::get(&r, "k").as_string().unwrap_or_default();
            if !self.filling.borrow().contains(&k) {
                s.exec("DELETE FROM rows WHERE k = ?", &args(&[k.as_str().into()]));
                dropped += 1;
            }
        }
        let left = s
            .exec("SELECT COUNT(*) AS n FROM rows", &Array::new())
            .to_array();
        let left = js::get(&left.get(0), "n").as_f64().unwrap_or(0.0);
        if n > 0.0 || dropped > 0 {
            worker::console_log!(
                "shard sweep: {n} pieces unread, {dropped} unfinished, {left} rows left"
            );
        }
        // Set here, not through `ensure_alarm`: while this handler runs,
        // `getAlarm` may still name the alarm being handled.
        if left > 0.0 {
            self.state
                .storage()
                .set_alarm(logic::sweep_ms(self.evict_s()) as i64)
                .await?;
            self.alarm_set.set(true);
        }
        Response::ok("")
    }
}

impl Shard {
    fn evict_s(&self) -> u64 {
        self.env
            .var("EVICT_S")
            .ok()
            .and_then(|v| v.to_string().parse().ok())
            .unwrap_or(7 * 86_400)
    }

    /// Set the sweep's alarm unless one is set.
    async fn ensure_alarm(&self) -> Result<()> {
        if self.alarm_set.get() {
            return Ok(());
        }
        let storage = self.state.storage();
        if storage.get_alarm().await?.is_none() {
            storage
                .set_alarm(logic::sweep_ms(self.evict_s()) as i64)
                .await?;
        }
        self.alarm_set.set(true);
        Ok(())
    }
}

fn js_err(e: JsValue) -> worker::Error {
    worker::Error::from(e)
}

async fn finish(w: &WritableStreamDefaultWriter, r: Res<()>) {
    match r {
        Ok(()) => {
            let _ = js::wait(w.close()).await;
        }
        Err(e) => {
            let _ = js::wait(w.abort_with_reason(&e)).await;
        }
    }
}

/// The stored rows `[skip, skip + take)` of piece `pk` into `w`, one row read
/// at a time.
async fn serve_rows(
    s: &Sql,
    pk: &str,
    skip: u64,
    take: u64,
    w: &WritableStreamDefaultWriter,
) -> Res<()> {
    let end = skip + take; // exclusive
    for j in skip / ROW..=(end - 1) / ROW {
        let rows = s
            .exec(
                "SELECT b FROM rows WHERE k = ? AND j = ?",
                &args(&[pk.into(), (j as f64).into()]),
            )
            .to_array();
        if rows.length() == 0 {
            return Err(js::err(format!("{pk}: row {j} missing")));
        }
        let b = Uint8Array::new(&js::get(&rows.get(0), "b"));
        let r0 = j * ROW;
        let a = skip.max(r0) - r0;
        let e = end.min(r0 + b.byte_length() as u64) - r0;
        js::write(w, &b.subarray(a as u32, e as u32)).await?;
    }
    Ok(())
}

/// `[skip, skip + take)` of `body`'s bytes into `w`.
async fn forward(
    body: &web_sys::ReadableStream,
    w: &WritableStreamDefaultWriter,
    skip: u64,
    take: u64,
) -> Res<()> {
    let r: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    let mut pos = 0u64;
    while pos < skip + take {
        let c = js::wait(r.read()).await?;
        if js::get(&c, "done").as_bool() == Some(true) {
            return Err(js::err("short R2 body"));
        }
        let v: Uint8Array = js::get(&c, "value").unchecked_into();
        let n = v.byte_length() as u64;
        let (a, e) = (skip.max(pos), (skip + take).min(pos + n));
        if a < e {
            js::write(w, &v.subarray((a - pos) as u32, (e - pos) as u32)).await?;
        }
        pos += n;
    }
    Ok(())
}

/// Read piece `pk` (`len` bytes at `off`) from R2, forward its
/// `[skip, skip + take)` to `w` and store it in rows; the piece is marked
/// whole after its last row. A reader that goes away does not stop the fill.
#[allow(clippy::too_many_arguments)]
async fn fill(
    s: &Sql,
    bucket: &Bucket,
    key: &str,
    etag: &str,
    pk: &str,
    off: u64,
    len: u64,
    skip: u64,
    take: u64,
    w: &WritableStreamDefaultWriter,
) -> Res<()> {
    let body = bucket.stream(key, etag, off, len).await?;
    let r: ReadableStreamDefaultReader = body.get_reader().unchecked_into();
    let mut pos = 0u64; // bytes of the piece read
    let mut row = Uint8Array::new_with_length(ROW.min(len) as u32);
    let mut row_fill = 0u64;
    let mut reader_gone = false;
    while pos < len {
        let c = js::wait(r.read()).await?;
        if js::get(&c, "done").as_bool() == Some(true) {
            return Err(js::err("short R2 body"));
        }
        let v: Uint8Array = js::get(&c, "value").unchecked_into();
        let n = v.byte_length() as u64;
        let (a, e) = (skip.max(pos), (skip + take).min(pos + n));
        if a < e
            && !reader_gone
            && js::write(w, &v.subarray((a - pos) as u32, (e - pos) as u32))
                .await
                .is_err()
        {
            reader_gone = true;
        }
        let mut k = 0u64;
        while k < n {
            let room = row.byte_length() as u64 - row_fill;
            let m = room.min(n - k);
            row.set(&v.subarray(k as u32, (k + m) as u32), row_fill as u32);
            row_fill += m;
            k += m;
            if row_fill == row.byte_length() as u64 {
                let j = (pos + k - 1) / ROW;
                s.exec(
                    "INSERT OR REPLACE INTO rows (k, j, b) VALUES (?, ?, ?)",
                    &args(&[pk.into(), (j as f64).into(), row.buffer().into()]),
                );
                let next = if (j + 1) * ROW >= len {
                    0
                } else {
                    ROW.min(len - (j + 1) * ROW)
                };
                if next > 0 {
                    row = Uint8Array::new_with_length(next as u32);
                }
                row_fill = 0;
            }
        }
        pos += n;
    }
    let _ = r.cancel();
    s.exec(
        "INSERT OR REPLACE INTO pieces (k, len, at) VALUES (?, ?, ?)",
        &args(&[pk.into(), (len as f64).into(), js_sys::Date::now().into()]),
    );
    if reader_gone {
        return Err(js::err("reader went away (piece stored)"));
    }
    Ok(())
}
