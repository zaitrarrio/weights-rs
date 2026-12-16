// node cache/e2e.mjs: the built Worker (`worker-build --release`) under
// `wrangler dev` with local R2, KV and Durable Objects (CHUNK_MIB 1). For each
// store: whole and ranged GETs (pieces cut at both ends, one byte, the last
// short piece) byte for byte against the object; reads repeated until every
// piece is stored; then the object is deleted from R2 and every range must
// still come back whole from KV / the shards alone. Bad signatures, expired
// URLs, bad ranges and HEAD answer as they should.
import { spawn, execFileSync } from "node:child_process";
import { createHmac, randomBytes } from "node:crypto";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";

const here = dirname(fileURLToPath(import.meta.url));
const PORT = 8787 + Math.floor(Math.random() * 1000);
const KEY = "secret-for-tests";
const MIB = 1 << 20;
const state = mkdtempSync(join(tmpdir(), "weights-cache-e2e-"));
const wrangler = ["--yes", "wrangler@4"];
const common = ["--config", join(here, "wrangler.toml"), "--persist-to", state];

function sh(args) {
  return execFileSync("npx", [...wrangler, ...args, ...common], { cwd: here, stdio: ["ignore", "pipe", "pipe"] }).toString();
}

writeFileSync(join(here, ".dev.vars"), `SIGN_KEY=${KEY}\n`);
const size = 5 * MIB + 12345; // 6 pieces, the last short
const data = randomBytes(size);
const file = join(state, "obj.bin");
writeFileSync(file, data);
const objKey = `e2e/${Date.now()}/w.safetensors`;
sh(["r2", "object", "put", `fv-weights/${objKey}`, "--file", file, "--local"]);

const dev = spawn(
  "npx",
  [...wrangler, "dev", "--port", String(PORT), "--var", "CHUNK_MIB:1", "--var", "SHARDS:4", "--var", "FILLS:8", ...common],
  { cwd: here, stdio: ["ignore", "pipe", "pipe"] },
);
let log = "";
dev.stdout.on("data", (d) => (log += d));
dev.stderr.on("data", (d) => (log += d));
const base = `http://127.0.0.1:${PORT}`;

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
  for (let i = 0; ; i++) {
    try {
      if ((await fetch(`${base}/`)).status === 404) break;
    } catch {}
    if (i > 240) throw new Error(`wrangler dev did not start:\n${log}`);
    await new Promise((r) => setTimeout(r, 500));
  }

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
  assert.equal((await get(v("kv"), `bytes=${size}-`)).status, 416);
  assert.equal((await get(v("nope"))).status, 400);
  const hd = await fetch(v("kv"), { method: "HEAD" });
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

  for (const store of ["r2", "kv", "do"]) await check(store, "cold");
  // KV writes run after their response, a few at a time: read until stored.
  for (let i = 0; i < 6; i++) {
    for (const store of ["kv", "do"]) await check(store, `fill ${i}`);
    await new Promise((r) => setTimeout(r, 500));
  }

  sh(["r2", "object", "delete", `fv-weights/${objKey}`, "--local"]);
  const gone = await get(v("r2"), "bytes=0-9");
  assert.notEqual(gone.status === 206 && gone.body.equals(data.subarray(0, 10)), true, "R2 still serves the object");
  const mark = log.length;
  for (const store of ["kv", "do"]) await check(store, "from the store alone");
  await new Promise((r) => setTimeout(r, 500));
  const misses = log
    .slice(mark)
    .split("\n")
    .filter((l) => /cache (kv|do) /.test(l))
    .filter((l) => {
      const [h, n] = l.split(" ")[2].split("/");
      return h !== n;
    });
  assert.deepEqual(misses, [], "a store missed a piece after the fills");

  const lines = log.split("\n").filter((l) => l.includes("cache "));
  console.log(lines.slice(-6).join("\n"));
  console.log(`e2e: ok (${size} bytes, r2 / kv / do, ${lines.length} responses)`);
} catch (e) {
  console.error(log.split("\n").slice(-60).join("\n"));
  console.error(e);
  process.exitCode = 1;
} finally {
  dev.kill("SIGINT");
  rmSync(state, { recursive: true, force: true });
  rmSync(join(here, ".dev.vars"), { force: true });
  // wrangler's pipes would keep node waiting for it to exit.
  process.exit();
}
