// node cache/e2e.mjs: the built Worker (`worker-build --release`) under
// `wrangler dev` with local R2 and Durable Objects (CHUNK_MIB 1). Through R2 and
// the shards: whole and ranged GETs (pieces cut at both ends, one byte, the last
// short piece) byte for byte against the object; reads repeated until every
// piece is stored; then the object is deleted from R2 and every range must
// still come back whole from the shards alone. Bad signatures, expired
// URLs, bad ranges and HEAD answer as they should. Then eviction, on a second
// `wrangler dev` whose pieces live 4 s (EVICT_S): a piece read every 2 s
// outlives that, from the shards alone once R2 has lost the object; left
// unread, the sweep deletes it and the object can no longer be served.
import { spawn, execFileSync } from "node:child_process";
import { createHmac, randomBytes } from "node:crypto";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";

const here = dirname(fileURLToPath(import.meta.url));
const PORT = 8787 + Math.floor(Math.random() * 1000);
const PORT2 = PORT + 1000;
const KEY = "secret-for-tests";
const MIB = 1 << 20;
const state = mkdtempSync(join(tmpdir(), "weights-cache-e2e-"));
const state2 = mkdtempSync(join(tmpdir(), "weights-cache-e2e-evict-"));
const wrangler = ["--yes", "wrangler@4"];
const config = ["--config", join(here, "wrangler.toml")];
let common = [...config, "--persist-to", state];

function sh(args) {
  return execFileSync("npx", [...wrangler, ...args, ...common], { cwd: here, stdio: ["ignore", "pipe", "pipe"] }).toString();
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

writeFileSync(join(here, ".dev.vars"), `SIGN_KEY=${KEY}\n`);
const size = 5 * MIB + 12345; // 6 pieces, the last short
const data = randomBytes(size);
const file = join(state, "obj.bin");
writeFileSync(file, data);
const objKey = `e2e/${Date.now()}/w.safetensors`;
sh(["r2", "object", "put", `fv-weights/${objKey}`, "--file", file, "--local"]);

let log = "";
let base;
function startDev(port, vars) {
  const v = Object.entries(vars).flatMap(([k, x]) => ["--var", `${k}:${x}`]);
  const d = spawn("npx", [...wrangler, "dev", "--port", String(port), ...v, ...common], {
    cwd: here,
    stdio: ["ignore", "pipe", "pipe"],
  });
  d.stdout.on("data", (x) => (log += x));
  d.stderr.on("data", (x) => (log += x));
  base = `http://127.0.0.1:${port}`;
  return d;
}
async function ready() {
  for (let i = 0; ; i++) {
    try {
      if ((await fetch(`${base}/`)).status === 404) return;
    } catch {}
    if (i > 240) throw new Error(`wrangler dev did not start:\n${log}`);
    await sleep(500);
  }
}
let dev = startDev(PORT, { CHUNK_MIB: 1, SHARDS: 4 });

function url(key, { exp = Math.floor(Date.now() / 1000) + 600, size: sz, etag, store, sig } = {}) {
  const msg = sz === undefined ? `GET\n${key}\n${exp}` : `GET\n${key}\n${exp}\n${sz}\n${etag}`;
  const s = sig ?? createHmac("sha256", KEY).update(msg).digest("hex");
  let u = `${base}/o/${encodeURI(key)}?exp=${exp}&sig=${s}`;
  if (sz !== undefined) u += `&size=${sz}&etag=${encodeURIComponent(etag)}`;
  if (store) u += `&store=${store}`;
  return u;
}

async function get(u, range) {
  const r = await fetch(u, { headers: range ? { range } : {} });
  return { status: r.status, headers: r.headers, body: Buffer.from(await r.arrayBuffer()) };
}

/// Whether the whole object comes back right (false for an error, a cut
/// body or other bytes).
async function served(u, bytes) {
  try {
    const r = await get(u);
    return r.status === 200 && r.body.equals(bytes);
  } catch {
    return false;
  }
}

const ranges = [
  [0, size - 1],
  [0, 0],
  [123, MIB + 7], // cut at both ends
  [MIB, 2 * MIB - 1], // one whole piece
  [3 * MIB - 5, 5 * MIB + 100], // three pieces
  [5 * MIB, size - 1], // the short last piece
  [size - 1, size - 1],
];

try {
  await ready();

  if (process.env.E2E_DEBUG) console.error("ready");
  // The version through the bare signature (the Worker heads R2).
  const h = await get(url(objKey), "bytes=0-0");
  assert.equal(h.status, 206);
  assert.equal(h.headers.get("content-range"), `bytes 0-0/${size}`);
  const etag = h.headers.get("etag");
  assert.ok(etag);
  const v = (store) => url(objKey, { size, etag, store });

  // Refusals.
  assert.equal((await get(url(objKey, { size, etag, sig: "00".repeat(32) }))).status, 403);
  assert.equal((await get(url(objKey, { size: size + 1, etag, sig: undefined }).replace(`size=${size + 1}`, `size=${size}`))).status, 403);
  assert.equal((await get(url(objKey, { exp: 1000, size, etag }))).status, 403);
  assert.equal((await get(v("do"), `bytes=${size}-`)).status, 416);
  assert.equal((await get(v("nope"))).status, 400);
  const hd = await fetch(v("do"), { method: "HEAD" });
  assert.equal(hd.status, 200);
  assert.equal(hd.headers.get("content-length"), String(size));

  const check = async (store, label) => {
    if (process.env.E2E_DEBUG) console.error(`check ${store} ${label}`);
    for (const [a, b] of ranges) {
      const r = await get(v(store), `bytes=${a}-${b}`);
      assert.equal(r.status, 206, `${label} ${store} ${a}-${b}: ${r.status} ${r.body.slice(0, 200)}`);
      assert.equal(r.headers.get("content-range"), `bytes ${a}-${b}/${size}`);
      assert.ok(r.body.equals(data.subarray(a, b + 1)), `${label} ${store} ${a}-${b}: bytes differ`);
    }
    const whole = await get(v(store));
    assert.equal(whole.status, 200);
    assert.ok(whole.body.equals(data), `${label} ${store}: whole object differs`);
  };

  for (const store of ["r2", "do"]) await check(store, "cold");
  // Once more: pieces a cut or second request passed through are stored now.
  await check("do", "fill");

  sh(["r2", "object", "delete", `fv-weights/${objKey}`, "--local"]);
  const gone = await get(v("r2"), "bytes=0-9");
  assert.notEqual(gone.status === 206 && gone.body.equals(data.subarray(0, 10)), true, "R2 still serves the object");
  const mark = log.length;
  await check("do", "from the store alone");
  await new Promise((r) => setTimeout(r, 500));
  const misses = log
    .slice(mark)
    .split("\n")
    .filter((l) => /cache do /.test(l))
    .filter((l) => {
      const [h, n] = l.split(" ")[2].split("/");
      return h !== n;
    });
  assert.deepEqual(misses, [], "a store missed a piece after the fills");

  const lines = log.split("\n").filter((l) => l.includes("cache "));
  console.log(lines.slice(-6).join("\n"));
  console.log(`e2e: ok (${size} bytes, r2 / do, ${lines.length} responses)`);

  // Eviction: a fresh store whose pieces live 4 s.
  dev.kill("SIGINT");
  common = [...config, "--persist-to", state2];
  const small = randomBytes(3 * MIB + 7);
  const file2 = join(state2, "obj2.bin");
  writeFileSync(file2, small);
  const key2 = `e2e/${Date.now()}/evict.safetensors`;
  sh(["r2", "object", "put", `fv-weights/${key2}`, "--file", file2, "--local"]);
  dev = startDev(PORT2, { CHUNK_MIB: 1, SHARDS: 2, EVICT_S: 4 });
  await ready();
  const e = (await get(url(key2), "bytes=0-0")).headers.get("etag");
  const u2 = url(key2, { size: small.length, etag: e, store: "do" });
  assert.ok(await served(u2, small), "evict: cold read");
  assert.ok(await served(u2, small), "evict: second read");
  sh(["r2", "object", "delete", `fv-weights/${key2}`, "--local"]);
  // Read every 2 s for 10 s, past the 4 s lifetime and two sweeps: each read
  // stamps the pieces, so they stay.
  const t0 = Date.now();
  while (Date.now() - t0 < 10_000) {
    assert.ok(await served(u2, small), `evict: a piece read every 2 s went at ${Date.now() - t0} ms`);
    await sleep(2000);
  }
  // Unread, they go at the first sweep after 4 s; any read would stamp them
  // again, so none until 12 s (4 s of life and a 4 s sweep, with room).
  const t1 = Date.now();
  await sleep(12_000);
  assert.ok(!(await served(u2, small)), "evict: pieces unread for 12 s are still served");
  assert.match(log, /shard sweep: \d+ pieces unread/);
  console.log(`e2e: eviction ok (gone within ${Math.round((Date.now() - t1) / 1000)} s of the last read)`);
} catch (e) {
  console.error(log.split("\n").slice(-60).join("\n"));
  console.error(e);
  process.exitCode = 1;
} finally {
  dev.kill("SIGINT");
  rmSync(state, { recursive: true, force: true });
  rmSync(state2, { recursive: true, force: true });
  rmSync(join(here, ".dev.vars"), { force: true });
  // wrangler's pipes would keep node waiting for it to exit.
  process.exit();
}
