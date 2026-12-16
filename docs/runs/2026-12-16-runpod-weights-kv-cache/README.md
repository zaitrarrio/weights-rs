# 2026-12-16: a read-through Cloudflare KV cache in front of R2 (parked)

A Cloudflare Worker in front of `fv-weights` (`worker.js`, `wrangler.toml`, `plan.py` here). It
answered signed ranged GETs (an HMAC of key, expiry, size and etag; no keys on boxes). Each GET was
served in 16 MiB KV pieces, and a missing piece was read from R2 and written to KV with a 7-day
expiry. `weights` fetched through it with the R2 presigned GET as each file's fallback
(`Item::fallback`, which stays in the crate). The owner parked the approach on 2026-12-16 to try a
RunPod serverless Redis cache first, and may come back to it. The deployed Worker, the KV namespace
and the signing key are deleted; the code and its tests are kept here.

To bring it back: copy `worker.js`, `worker.test.mjs`, `package.json`, `wrangler.toml` into
`cache/` (`plan.py` into `scripts/cache/`), `node --test cache/worker.test.mjs`, create a KV
namespace and put its id in `wrangler.toml`, `wrangler secret put SIGN_KEY`, `wrangler deploy`.

## Runs

All runs used RunPod secure RTX 4090 pods in EU-RO-1 (driver 595.112.07 / .13, 32 or 48 vCPUs, one
pod per pass) and the `weights` branch build, static musl. Times are each run's wall time. Every run
exited 0, and every file passed its SHA-256 check before the rename (pass 4: `sha256sum` equal to the
R2 download). No run fell back to R2.

**Warm**: `fastwan21-1.3b` transformer, 5.96 GB, 96% of its pieces in KV, 5 interleaved rounds.

| pass | Worker | R2 `-j 32` | cache `-j 32` | R2 `-j 64` | cache `-j 64` |
|---|---|---|---|---|---|
| 1 | R2 head per request; response after all 4 lookups | 17.9 | 19.0 | 16.3 | 14.1 |
| 2 | size / etag signed (no head); response on the first lookup | 17.7 | **7.9** | 15.0 | 10.4 |
| 3 | + one piece looked up ahead (memory) | 16.4 | **7.9** | 13.3 | **9.5** |

Medians in seconds. Pass 2 also ran 16 MiB ranges at `-j 128` (10.2 s). Pass 3's spreads: cache
7.8-8.4 s and 8.9-9.8 s; R2 15.9-19.2 s and 12.1-19.0 s.

**Cold**: files never read through the cache, R2 direct then reads through it, `-j 64` unless noted.

| pass | file | R2 | 1st | 2nd | 3rd |
|---|---|---|---|---|---|
| 1 | 4 × fastwan21 text-encoder shards, 4.9-5.0 GB (`-j 32`, `-j 32`, `-j 64`, `-j 64`) | 11.5, 8.1, 8.4, 23.8 | 13.7, 14.1, 11.4, 23.8 | 12.6, 12.9, 10.5, 23.3 | |
| 2 | longlive-1.3b, 5.68 GB | 14.6 | 48.5 | 26.6 | |
| 2 | fastwan21 shard 5, 2.89 GB, `-j 32` | 21.6 | 8.0 | 6.2 | |
| 3 | longlive2-5b, 10.0 GB | 19.6 | 27.5 | 15.5 | |
| 4 | fastwan22 text-encoder shard, 4.94 GB (at most 2 KV writes per isolate) | 34.4 | 5.8 | 5.6 | 5.2 |
| 4 | fastwan22 transformer, 10.0 GB (same) | 14.5 | 39.7 | 34.0 | 21.6 |

## What this says

- **Warm, the Worker was 2× R2 direct at `-j 32`.** It ran at 7.9 s against 16.4-17.7 s, but only
  after two changes. The first signed the object's version into the URL, so the Worker reads no R2
  head. The second started the response on the first piece's lookup. Before them (pass 1), a 64 MiB
  range waited 0.9-2.3 s for its first byte and the cache was no faster than R2.
- **Where the gain came from is not settled.** In pass 4, three reads of the shard all took
  5.2-5.8 s. After the third, only 125 of its 295 pieces were in KV (the 10 GB file: 276 of 597).
  Reads mostly served from R2 *through the Worker* were as fast as warm ones. The run that
  compared the Worker with and without KV on the same file (pass 5) was stopped before any result.
- **An isolate has 128 MB.** Looking up every piece of a range at once, and writing every missing
  piece to KV at once, ran isolates out of memory under 64 concurrent GETs. Responses in flight
  were cut, and the crate retried them. Pass 3 saw about 540 failed KV writes in its cold run. With
  one piece looked up ahead and at most 2 writes in flight per isolate, pass 4 logged no memory
  errors and no failed writes. Pieces then fill over several reads.
- **The cold first read through the Worker varied from 6 to 50 s.** R2 direct varied from 8 to
  34 s on the same pods.

Limits: one data centre, one pod per pass, R2's rate moved within passes (8-34 s for ~5 GB).

## Files

`worker.js`, `worker.test.mjs` + `package.json` (`node --test worker.test.mjs`), `wrangler.toml` (namespace id removed), `plan.py` (signs cache URLs, presigns
fallbacks), `driver-pass{1..4}.py`, `start.sh`, `results-pass{1..4}.jsonl`, `log-pass{1..4}.txt`.
URLs are scrubbed.
