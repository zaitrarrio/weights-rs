//! Raw bindings to KV, R2, SQLite storage and streams. Every byte of an
//! object stays in the JS heap (streams, `Uint8Array` views): copying pieces
//! into wasm memory, which never shrinks, would spend the isolate's 128 MB.

use js_sys::{Object, Promise, Reflect, Uint8Array};
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    ReadableStream, ReadableStreamDefaultReader, WritableStream, WritableStreamDefaultWriter,
};

#[wasm_bindgen]
extern "C" {
    /// A KV namespace binding.
    #[wasm_bindgen(extends = Object)]
    pub type Kv;
    #[wasm_bindgen(method, js_name = getWithMetadata)]
    fn get_with_metadata(this: &Kv, key: &str, opts: &JsValue) -> Promise;
    #[wasm_bindgen(method, js_name = put)]
    fn put_js(this: &Kv, key: &str, value: &JsValue, opts: &JsValue) -> Promise;

    /// An R2 bucket binding.
    #[wasm_bindgen(extends = Object)]
    pub type Bucket;
    #[wasm_bindgen(method, js_name = get)]
    fn get_js(this: &Bucket, key: &str, opts: &JsValue) -> Promise;

    #[wasm_bindgen(js_name = FixedLengthStream)]
    pub type FixedLength;
    #[wasm_bindgen(constructor, js_class = "FixedLengthStream")]
    pub fn new(len: f64) -> FixedLength;
    #[wasm_bindgen(method, getter)]
    pub fn readable(this: &FixedLength) -> ReadableStream;
    #[wasm_bindgen(method, getter)]
    pub fn writable(this: &FixedLength) -> WritableStream;

    #[wasm_bindgen(js_name = TransformStream)]
    pub type Identity;
    #[wasm_bindgen(constructor, js_class = "TransformStream")]
    pub fn new() -> Identity;
    #[wasm_bindgen(method, getter)]
    pub fn readable(this: &Identity) -> ReadableStream;
    #[wasm_bindgen(method, getter)]
    pub fn writable(this: &Identity) -> WritableStream;

    /// `ctx.storage.sql` of a Durable Object.
    #[wasm_bindgen(extends = Object)]
    pub type Sql;
    #[wasm_bindgen(method, variadic, js_name = exec)]
    pub fn exec(this: &Sql, query: &str, args: &js_sys::Array) -> Cursor;
    #[wasm_bindgen(extends = Object)]
    pub type Cursor;
    #[wasm_bindgen(method, js_name = toArray)]
    pub fn to_array(this: &Cursor) -> js_sys::Array;
    #[wasm_bindgen(method, js_name = next)]
    pub fn next_row(this: &Cursor) -> JsValue;
}

pub type Res<T> = Result<T, JsValue>;

pub fn err(msg: impl AsRef<str>) -> JsValue {
    js_sys::Error::new(msg.as_ref()).into()
}

pub fn get(o: &JsValue, k: &str) -> JsValue {
    Reflect::get(o, &k.into()).unwrap_or(JsValue::UNDEFINED)
}

fn obj(pairs: &[(&str, JsValue)]) -> JsValue {
    let o = Object::new();
    for (k, v) in pairs {
        let _ = Reflect::set(&o, &(*k).into(), v);
    }
    o.into()
}

pub async fn wait(p: Promise) -> Res<JsValue> {
    JsFuture::from(p).await
}

impl Kv {
    /// The piece stored under `key` as a stream, when its metadata says it
    /// holds `len` bytes (a write cut short never serves).
    pub async fn piece(&self, key: &str, len: u64) -> Res<Option<ReadableStream>> {
        let opts = obj(&[("type", "stream".into()), ("cacheTtl", 3600.into())]);
        let r = wait(self.get_with_metadata(key, &opts)).await?;
        let value = get(&r, "value");
        if value.is_null() || value.is_undefined() {
            return Ok(None);
        }
        let s: ReadableStream = value.unchecked_into();
        let meta_len = get(&get(&r, "metadata"), "len").as_f64();
        if meta_len == Some(len as f64) {
            Ok(Some(s))
        } else {
            let _ = s.cancel();
            Ok(None)
        }
    }

    pub async fn put(&self, key: &str, body: &JsValue, len: u64, ttl_s: u64) -> Res<()> {
        let opts = obj(&[
            ("expirationTtl", (ttl_s as f64).into()),
            ("metadata", obj(&[("len", (len as f64).into())])),
        ]);
        wait(self.put_js(key, body, &opts)).await.map(|_| ())
    }
}

impl Bucket {
    /// `len` bytes at `off` of `key`'s version `etag` as an R2 object body
    /// (`.body` a stream, `.arrayBuffer()`); None when the object is gone or
    /// changed.
    pub async fn range(&self, key: &str, etag: &str, off: u64, len: u64) -> Res<Option<JsValue>> {
        let opts = obj(&[
            (
                "range",
                obj(&[
                    ("offset", (off as f64).into()),
                    ("length", (len as f64).into()),
                ]),
            ),
            ("onlyIf", obj(&[("etagMatches", etag.into())])),
        ]);
        let o = wait(self.get_js(key, &opts)).await?;
        // A failed `onlyIf` gives an object without a body.
        if o.is_null() || o.is_undefined() || get(&o, "body").is_undefined() {
            return Ok(None);
        }
        Ok(Some(o))
    }

    pub async fn stream(&self, key: &str, etag: &str, off: u64, len: u64) -> Res<ReadableStream> {
        match self.range(key, etag, off, len).await? {
            Some(o) => Ok(get(&o, "body").unchecked_into()),
            None => Err(err(format!("{key}: changed or gone in R2"))),
        }
    }
}

/// Pipe all of `s` into `w` through the runtime (no JS or wasm per byte),
/// leaving `w` open.
pub async fn pipe_whole(s: &ReadableStream, w: &WritableStream) -> Res<()> {
    let opts = web_sys::StreamPipeOptions::new();
    opts.set_prevent_close(true);
    wait(s.pipe_to_with_options(w, &opts)).await.map(|_| ())
}

/// Write `take` bytes of `s` after skipping `skip` into `w`.
pub async fn pipe_slice(
    s: &ReadableStream,
    mut skip: u64,
    mut take: u64,
    w: &WritableStream,
) -> Res<()> {
    let r: ReadableStreamDefaultReader = s.get_reader().unchecked_into();
    let wr = w.get_writer()?;
    let out = async {
        while take > 0 {
            let c = wait(r.read()).await?;
            if get(&c, "done").as_bool() == Some(true) {
                return Err(err("short piece"));
            }
            let mut v: Uint8Array = get(&c, "value").unchecked_into();
            let n = v.byte_length() as u64;
            if skip >= n {
                skip -= n;
                continue;
            }
            if skip > 0 {
                v = v.subarray(skip as u32, n as u32);
                skip = 0;
            }
            let n = v.byte_length() as u64;
            if n > take {
                v = v.subarray(0, take as u32);
            }
            take -= (v.byte_length() as u64).min(take);
            wait(wr.write_with_chunk(&v)).await?;
        }
        Ok(())
    }
    .await;
    wr.release_lock();
    let _ = r.cancel();
    out
}

pub async fn write(wr: &WritableStreamDefaultWriter, v: &Uint8Array) -> Res<()> {
    wait(wr.write_with_chunk(v)).await.map(|_| ())
}
