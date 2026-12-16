// weights-cache: a read-through Cloudflare KV cache in front of an R2 bucket.
//
//   GET /o/<key>?exp=<unix s>&size=<bytes>&etag=<etag>&sig=<hex>   [Range: bytes=a-b]
//
// `sig` is HMAC-SHA256(SIGN_KEY, "GET\n<key>\n<exp>\n<size>\n<etag>") in hex
// (`sign` below, `scripts/cache/plan.py`): a signed URL is its own
// authorization, like an R2 presigned GET, so boxes hold no key, and it names
// the object's version, so the Worker reads no head. Without `size` / `etag`
// the signature covers "GET\n<key>\n<exp>" and the Worker heads the object. The object is served in CHUNK-byte
// pieces: each piece comes from KV when it is there; a missing piece is read
// from R2 for this response and written to KV after it (`ctx.waitUntil`,
// expiring after TTL_S), so the next reader of that piece gets it from KV.
// Pieces are keyed by the object's key and etag: a changed object never mixes
// with an older one's pieces. Each response logs `cache <from KV>/<pieces>`.
//
// Bindings: BUCKET (R2), CACHE (KV), secret SIGN_KEY; vars CHUNK_MIB (16; KV
// values are capped at 25 MiB), TTL_DAYS (7).

const enc = new TextEncoder();

export function hex(buf) {
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

async function hmacKey(secret) {
  return crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, [
    "sign",
  ]);
}

/// The signature of a GET of `key` until `exp` (unix seconds); with
/// `{size, etag}`, of that version of the object.
export async function sign(secret, key, exp, obj = null) {
  const msg = obj ? `GET\n${key}\n${exp}\n${obj.size}\n${obj.etag}` : `GET\n${key}\n${exp}`;
  return hex(await crypto.subtle.sign("HMAC", await hmacKey(secret), enc.encode(msg)));
}

function eq(a, b) {
  if (a.length !== b.length) return false;
  let d = 0;
  for (let i = 0; i < a.length; i++) d |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return d === 0;
}

/// `[start, end]` (inclusive) of a `Range: bytes=…` header for a `size`-byte
/// object; null for no header, "bad" for one that cannot be served.
export function parseRange(h, size) {
  if (!h) return null;
  const m = /^bytes=(\d*)-(\d*)$/.exec(h.trim());
  if (!m || (m[1] === "" && m[2] === "")) return "bad";
  let a, b;
  if (m[1] === "") {
    const n = Number(m[2]);
    if (n === 0) return "bad";
    a = Math.max(0, size - n);
    b = size - 1;
  } else {
    a = Number(m[1]);
    b = m[2] === "" ? size - 1 : Math.min(Number(m[2]), size - 1);
  }
  if (a > b || a >= size) return "bad";
  return [a, b];
}

// The object's size and etag, read for every request: pieces are keyed by
// the etag, so a replaced object never serves an older one's pieces.
async function head(env, key) {
  const o = await env.BUCKET.head(key);
  return o ? { size: o.size, etag: o.etag } : null;
}

async function pieceKey(key, etag, i) {
  const d = hex(await crypto.subtle.digest("SHA-256", enc.encode(`${key}\n${etag}`)));
  return `c/${d}/${i}`;
}

// Pieces being written to KV by this isolate (one writer per piece), at
// most FILLS (2) at once: a KV write holds its 16 MiB until it is stored, and
// an isolate has 128 MB for everything it serves (64 cold GETs at once ran it
// out of memory). A piece skipped now is filled by a later read.
const filling = new Set();

/// Write piece `i` (`len` bytes at `off`) of `key` to KV from R2.
async function fill(env, key, etag, kvKey, off, len, ttl) {
  if (filling.has(kvKey) || filling.size >= Number(env.FILLS || 2)) return;
  filling.add(kvKey);
  try {
    const o = await env.BUCKET.get(key, { range: { offset: off, length: len }, onlyIf: { etagMatches: etag } });
    if (!o || !o.body) return;
    await env.CACHE.put(kvKey, o.body, { expirationTtl: ttl, metadata: { len } });
  } catch (e) {
    console.log(`fill ${kvKey}: ${e}`);
  } finally {
    filling.delete(kvKey);
  }
}

/// Write `take` bytes of `stream` after skipping `skip` into `writer`.
async function pipeSlice(stream, skip, take, writer) {
  const r = stream.getReader();
  try {
    while (take > 0) {
      const { done, value } = await r.read();
      if (done) throw new Error("short piece");
      let v = value;
      if (skip > 0) {
        if (v.byteLength <= skip) {
          skip -= v.byteLength;
          continue;
        }
        v = v.subarray(skip);
        skip = 0;
      }
      if (v.byteLength > take) v = v.subarray(0, take);
      await writer.write(v);
      take -= v.byteLength;
    }
  } finally {
    r.cancel().catch(() => {});
  }
}

export default {
  async fetch(req, env, ctx) {
    if (req.method !== "GET" && req.method !== "HEAD") return new Response("method", { status: 405 });
    const u = new URL(req.url);
    if (!u.pathname.startsWith("/o/")) return new Response("not found", { status: 404 });
    const key = decodeURIComponent(u.pathname.slice(3));
    const q = (k) => u.searchParams.get(k) || "";
    const [exp, sig, qsize, qetag] = [q("exp"), q("sig"), q("size"), q("etag")];
    if (!/^\d+$/.test(exp) || Number(exp) < Date.now() / 1000) return new Response("expired", { status: 403 });
    // With `size` and `etag` signed into the URL (plan.py) the Worker reads
    // no head from R2: the object's identity comes with the request.
    const signed = qsize || qetag ? { size: qsize, etag: qetag } : null;
    if (signed && !/^\d+$/.test(qsize)) return new Response("bad size", { status: 403 });
    if (!env.SIGN_KEY || !eq(sig, await sign(env.SIGN_KEY, key, exp, signed)))
      return new Response("bad signature", { status: 403 });

    const h = signed ? { size: Number(qsize), etag: qetag } : await head(env, key);
    if (!h) return new Response("missing", { status: 404 });
    const size = h.size;
    const range = parseRange(req.headers.get("range"), size);
    if (range === "bad")
      return new Response("range", { status: 416, headers: { "content-range": `bytes */${size}` } });
    const [a, b] = range || [0, size - 1];
    const len = size === 0 ? 0 : b - a + 1;
    const headers = {
      "content-type": "application/octet-stream",
      "content-length": String(len),
      "accept-ranges": "bytes",
      etag: h.etag,
    };
    if (range) headers["content-range"] = `bytes ${a}-${b}/${size}`;
    const status = range ? 206 : 200;
    if (req.method === "HEAD" || len === 0) return new Response(null, { status, headers });

    // `kv=0`: the range straight from R2 through this Worker, KV untouched
    // (unsigned: it only gives up the cache; for measurements and debugging).
    if (u.searchParams.get("kv") === "0") {
      const o = await env.BUCKET.get(key, { range: { offset: a, length: len }, onlyIf: { etagMatches: h.etag } });
      if (!o || !o.body) return new Response("changed or gone in R2", { status: 409 });
      return new Response(o.body, { status, headers });
    }

    const chunk = Number(env.CHUNK_MIB || 16) * 1024 * 1024;
    const ttl = Number(env.TTL_DAYS || 7) * 86400;
    const first = Math.floor(a / chunk);
    const last = Math.floor(b / chunk);
    // A piece's KV lookup starts while the one before it is sent (one ahead,
    // never more: an open KV stream holds its bytes, and an isolate has 128 MB
    // for every response it serves). The response starts on the first piece's
    // lookup; a missing piece is read from R2 and written to KV after it.
    const pieces = Array.from({ length: last - first + 1 }, (_, j) => {
      const i = first + j;
      const off = i * chunk;
      const plen = Math.min(chunk, size - off);
      const lookup = async () => {
        const kvKey = await pieceKey(key, h.etag, i);
        try {
          const r = await env.CACHE.getWithMetadata(kvKey, { type: "stream", cacheTtl: 3600 });
          if (r.value && r.metadata && r.metadata.len === plen) return r.value;
          if (r.value) r.value.cancel().catch(() => {});
        } catch (e) {
          console.log(`kv ${kvKey}: ${e}`);
        }
        ctx.waitUntil(fill(env, key, h.etag, kvKey, off, plen, ttl));
        return null;
      };
      const p = {
        off,
        plen,
        hit: null, // the lookup's promise, once started
        start: () => (p.hit ??= lookup()),
      };
      return p;
    });
    pieces[0].start();

    const { readable, writable } = new FixedLengthStream(len);
    // A whole stream goes through the runtime's pipe (no JS per byte); only
    // the partial first and last pieces of a range are sliced here.
    const whole = (stream) => stream.pipeTo(writable, { preventClose: true });
    const slice = async (stream, skip, take) => {
      const w = writable.getWriter();
      try {
        await pipeSlice(stream, skip, take, w);
      } finally {
        w.releaseLock();
      }
    };
    ctx.waitUntil(
      (async () => {
        let hits = 0;
        try {
          for (const [n, p] of pieces.entries()) {
            const s = Math.max(a, p.off); // first byte of this piece to send
            const e = Math.min(b, p.off + p.plen - 1); // last
            const hit = await p.start();
            if (n + 1 < pieces.length) pieces[n + 1].start();
            if (hit) {
              hits++;
              if (s === p.off && e === p.off + p.plen - 1) await whole(hit);
              else await slice(hit, s - p.off, e - s + 1);
            } else {
              const o = await env.BUCKET.get(key, {
                range: { offset: s, length: e - s + 1 },
                onlyIf: { etagMatches: h.etag },
              });
              if (!o || !o.body) throw new Error("changed or gone in R2");
              await whole(o.body);
            }
          }
          await writable.close();
        } catch (e) {
          console.log(`serve ${key}: ${e}`);
          for (const p of pieces) if (p.hit) p.hit.then((h) => h && h.cancel().catch(() => {}));
          await writable.abort(e).catch(() => {});
        }
        console.log(`cache ${hits}/${pieces.length} ${key} ${a}-${b}`);
      })(),
    );
    return new Response(readable, { status, headers });
  },
};
