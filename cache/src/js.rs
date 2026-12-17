//! Raw bindings to R2, SQLite storage and streams. Every byte of an
//! object stays in the JS heap (streams, `Uint8Array` views): copying pieces
//! into wasm memory, which never shrinks, would spend the isolate's 128 MB.

use js_sys::{Object, Promise, Reflect, Uint8Array};
use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use web_sys::{ReadableStream, WritableStream, WritableStreamDefaultWriter};

#[wasm_bindgen]
extern "C" {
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

pub async fn write(wr: &WritableStreamDefaultWriter, v: &Uint8Array) -> Res<()> {
    wait(wr.write_with_chunk(v)).await.map(|_| ())
}
