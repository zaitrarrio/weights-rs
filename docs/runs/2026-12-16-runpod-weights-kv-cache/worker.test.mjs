// node --test cache/: the cache Worker against fake R2 / KV bindings.
import { test } from "node:test";
import assert from "node:assert/strict";
import worker, { sign, parseRange } from "./worker.js";

// Workers' FixedLengthStream: a pass-through here.
globalThis.FixedLengthStream ??= class {
  constructor() {
    const t = new TransformStream();
    this.readable = t.readable;
    this.writable = t.writable;
  }
};

const MIB = 1024 * 1024;
const streamOf = (bytes) =>
  new ReadableStream({
    start(c) {
      // Odd-sized chunks, so slicing crosses chunk boundaries.
      for (let i = 0; i < bytes.length; i += 300_001) c.enqueue(bytes.subarray(i, i + 300_001));
      c.close();
    },
  });

function env(objects, { chunkMib = 1, putDelayMs = 0 } = {}) {
  const kv = new Map();
  const calls = { r2get: 0, put: 0 };
  return {
    kv,
    calls,
    env: {
      calls,
      SIGN_KEY: "k".repeat(32),
      CHUNK_MIB: String(chunkMib),
      FILLS: "8",
      TTL_DAYS: "7",
      BUCKET: {
        async head(k) {
          calls.head = (calls.head || 0) + 1;
          const o = objects[k];
          return o ? { size: o.length, etag: `e-${o.length}` } : null;
        },
        async get(k, { range, onlyIf }) {
          calls.r2get++;
          const o = objects[k];
          if (!o) return null;
          if (onlyIf && onlyIf.etagMatches !== `e-${o.length}`) return { size: o.length };
          return { body: streamOf(o.subarray(range.offset, range.offset + range.length)) };
        },
      },
      CACHE: {
        async getWithMetadata(k) {
          const v = kv.get(k);
          return v ? { value: streamOf(v.bytes), metadata: v.meta } : { value: null, metadata: null };
        },
        async put(k, stream, opts) {
          calls.put++;
          if (putDelayMs) await new Promise((r) => setTimeout(r, putDelayMs));
          const bytes = new Uint8Array(await new Response(stream).arrayBuffer());
          kv.set(k, { bytes, meta: opts.metadata, ttl: opts.expirationTtl });
        },
      },
    },
  };
}

async function get(e, key, range, { exp = Math.floor(Date.now() / 1000) + 3600, sig, obj, kv0 } = {}) {
  sig ??= await sign(e.SIGN_KEY, key, exp, obj);
  const waits = [];
  const ctx = { waitUntil: (p) => waits.push(p) };
  const v = obj ? `&size=${obj.size}&etag=${encodeURIComponent(obj.etag)}` : "";
  const url = `https://cache.test/o/${encodeURIComponent(key)}?exp=${exp}${v}&sig=${sig}${kv0 ? "&kv=0" : ""}`;
  const headers = range ? { range } : {};
  const r2 = e.calls.r2get;
  const r = await worker.fetch(new Request(url, { headers }), e, ctx);
  const body = r.body ? new Uint8Array(await new Response(r.body).arrayBuffer()) : new Uint8Array();
  // Settle the fills too (they may add more).
  for (let n = 0; n < waits.length; n++) await waits[n];
  return { r, body, r2reads: e.calls.r2get - r2 };
}

const object = (n) => {
  const b = new Uint8Array(n);
  for (let i = 0; i < n; i++) b[i] = (i * 2654435761) >>> 24;
  return b;
};

test("a range is served from R2, then from KV, byte for byte", async () => {
  const obj = object(5 * MIB + 12345);
  const { env: e, calls, kv } = env({ "weights/t/r/a.bin": obj });
  const a = 700_000;
  const b = 3 * MIB + 99;
  const cold = await get(e, "weights/t/r/a.bin", `bytes=${a}-${b}`);
  assert.equal(cold.r.status, 206);
  assert.equal(cold.r.headers.get("content-range"), `bytes ${a}-${b}/${obj.length}`);
  assert.equal(cold.r2reads, 8, "four pieces served from R2, four filled");
  assert.deepEqual(cold.body, obj.subarray(a, b + 1));
  assert.equal(kv.size, 4, "every piece the range touched is filled");
  for (const v of kv.values()) assert.equal(v.ttl, 7 * 86400);
  const warm = await get(e, "weights/t/r/a.bin", `bytes=${a}-${b}`);
  assert.deepEqual(warm.body, obj.subarray(a, b + 1));
  assert.equal(warm.r2reads, 0, "a warm range reads nothing from R2");
  void calls;
});

test("the whole object, the last piece short, and the probe", async () => {
  const obj = object(2 * MIB + 7);
  const { env: e } = env({ w: obj });
  const all = await get(e, "w");
  assert.equal(all.r.status, 200);
  assert.deepEqual(all.body, obj);
  const again = await get(e, "w");
  assert.equal(again.r2reads, 0);
  assert.deepEqual(again.body, obj);
  const probe = await get(e, "w", "bytes=0-0");
  assert.equal(probe.r.status, 206);
  assert.equal(probe.r.headers.get("content-range"), `bytes 0-0/${obj.length}`);
  assert.deepEqual(probe.body, obj.subarray(0, 1));
  const tail = await get(e, "w", "bytes=-5");
  assert.deepEqual(tail.body, obj.subarray(obj.length - 5));
});

test("a piece in KV with the wrong length is read from R2 and written again", async () => {
  const obj = object(MIB + 10);
  const { env: e, kv } = env({ v: obj });
  await get(e, "v");
  const k = [...kv.keys()].find((k) => kv.get(k).bytes.length === MIB);
  kv.set(k, { bytes: new Uint8Array(5), meta: { len: 5 } });
  const r = await get(e, "v");
  assert.equal(r.r2reads, 2, "the bad piece is read from R2 and filled again");
  assert.deepEqual(r.body, obj);
  assert.equal(kv.get(k).bytes.length, MIB);
});

test("a changed object never reads the older one's pieces", async () => {
  const objects = { u: object(MIB) };
  const { env: e } = env(objects);
  await get(e, "u");
  objects.u = new Uint8Array(MIB + 3).fill(7); // same key, a new etag
  const r = await get(e, "u");
  assert.equal(r.r2reads, 4, "nothing of the old object's pieces");
  assert.deepEqual(r.body, objects.u);
});

test("signatures, expiry, missing objects and bad ranges", async () => {
  const { env: e } = env({ x: object(100) });
  assert.equal((await get(e, "x")).r.status, 200);
  assert.equal((await get(e, "x", null, { sig: "0".repeat(64) })).r.status, 403);
  assert.equal((await get(e, "x", null, { exp: 1000 })).r.status, 403);
  // A signature for another key does not open this one.
  const exp = Math.floor(Date.now() / 1000) + 60;
  assert.equal((await get(e, "x", null, { exp, sig: await sign(e.SIGN_KEY, "y", exp) })).r.status, 403);
  assert.equal((await get(e, "nope")).r.status, 404);
  assert.equal((await get(e, "x", "bytes=200-300")).r.status, 416);
  const r = await worker.fetch(new Request("https://c/o/x", { method: "PUT" }), e, { waitUntil() {} });
  assert.equal(r.status, 405);
});

test("parseRange", () => {
  assert.equal(parseRange(null, 10), null);
  assert.deepEqual(parseRange("bytes=0-0", 10), [0, 0]);
  assert.deepEqual(parseRange("bytes=3-", 10), [3, 9]);
  assert.deepEqual(parseRange("bytes=3-100", 10), [3, 9]);
  assert.deepEqual(parseRange("bytes=-4", 10), [6, 9]);
  assert.equal(parseRange("bytes=10-11", 10), "bad");
  assert.equal(parseRange("bytes=5-2", 10), "bad");
  assert.equal(parseRange("items=1-2", 10), "bad");
});

test("the signature matches scripts/cache/plan.py's", async () => {
  // plan.cache_url("https://c.test/", "weights/a b/x.bin", 1900000000, "k" * 32)
  assert.equal(
    await sign("k".repeat(32), "weights/a b/x.bin", 1900000000),
    "990aaa596b15d09f1a879603ec51b0ffec612aac1c7a5dbb237071a98c7a7566",
  );
  // The Worker decodes the path plan.py quotes.
  const { env: e } = env({ "weights/a b/x.bin": object(10) });
  const exp = Math.floor(Date.now() / 1000) + 60;
  const sig = await sign(e.SIGN_KEY, "weights/a b/x.bin", exp);
  const r = await worker.fetch(new Request(`https://c/o/weights/a%20b/x.bin?exp=${exp}&sig=${sig}`), e, {
    waitUntil() {},
  });
  assert.equal(r.status, 200);
});

test("a URL that signs the object's size and etag reads no head", async () => {
  const obj = object(MIB + 77);
  const { env: e, calls } = env({ s: obj });
  const v = { size: obj.length, etag: `e-${obj.length}` };
  const cold = await get(e, "s", "bytes=10-1048700", { obj: v });
  assert.equal(cold.r.status, 206);
  assert.deepEqual(cold.body, obj.subarray(10, 1048701));
  const warm = await get(e, "s", null, { obj: v });
  assert.deepEqual(warm.body, obj);
  assert.equal(warm.r2reads, 0);
  assert.equal(calls.head || 0, 0);
  // Another size or etag than the one signed is refused.
  const exp = Math.floor(Date.now() / 1000) + 60;
  const sig = await sign(e.SIGN_KEY, "s", exp, v);
  const r = await worker.fetch(new Request(`https://c/o/s?exp=${exp}&size=5&etag=${v.etag}&sig=${sig}`), e, {
    waitUntil() {},
  });
  assert.equal(r.status, 403);
  // An etag that is not R2's: the misses fail rather than mixing objects.
  const stale = { size: obj.length, etag: "old" };
  const { env: e2 } = env({ s: obj });
  const bad = await get(e2, "s", "bytes=0-9", { obj: stale }).catch((err) => err);
  assert.ok(bad instanceof Error || bad.body.length < 10);
});

test("fills in flight are capped per isolate; a later read fills the rest", async () => {
  const obj = object(6 * MIB);
  // KV writes take a while (about 3 s per 16 MiB value in 2026-12-15's run).
  const { env: e, kv } = env({ f: obj }, { putDelayMs: 50 });
  e.FILLS = "1";
  const ranges = Array.from({ length: 6 }, (_, i) => `bytes=${i * MIB}-${(i + 1) * MIB - 1}`);
  // Six cold GETs at once: every one is served, but one piece is written at a time.
  const rs = await Promise.all(ranges.map((r) => get(e, "f", r)));
  rs.forEach((r, i) => assert.deepEqual(r.body, obj.subarray(i * MIB, (i + 1) * MIB)));
  assert.ok(kv.size >= 1 && kv.size < 6, `${kv.size} pieces filled at once`);
  for (const r of ranges) await get(e, "f", r);
  assert.equal(kv.size, 6, "later reads fill the pieces skipped");
});

test("kv=0 reads the range from R2 and leaves KV alone", async () => {
  const obj = object(3 * MIB + 5);
  const { env: e, kv } = env({ k: obj });
  const r = await get(e, "k", "bytes=100-2097251", { kv0: true });
  assert.equal(r.r.status, 206);
  assert.deepEqual(r.body, obj.subarray(100, 2097252));
  assert.equal(r.r2reads, 1);
  assert.equal(kv.size, 0);
});
