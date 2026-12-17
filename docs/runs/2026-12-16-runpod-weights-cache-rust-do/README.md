# 2026-12-16: the cache Worker in Rust; KV against sharded Durable Objects

The cache Worker (`cache/`, workers-rs 0.9, wasm) replaces the JS one parked in
`../2026-12-16-runpod-weights-kv-cache/`. It keeps the JS Worker's URLs, signatures and
16 MiB pieces. Every byte stays in the JS heap (runtime pipes, `Uint8Array` views), never in
wasm memory. Each URL picks one of three stores (`store=`):

- `kv`: Workers KV. A missing piece is read from R2 for the response and written to KV
  afterwards, at most 2 writes in flight per isolate (`FILLS`).
- `do`: 64 SQLite Durable Objects (`SHARDS`). A piece goes to the shard its hash names, so one
  file's pieces spread over every shard. On a miss the shard reads the whole piece from R2 as
  one stream, forwards the requested part and stores the piece as 1 MiB rows (DO rows are
  capped at 2 MB). A piece counts as stored only once its last row is in.
- `r2`: the range from R2 through the Worker, nothing stored.

`weights plan -j 64` (the branch's build, with `fallback=` the R2 presigned GET) ran on a
RunPod secure RTX 4090 pod in EU-RO-1 (driver 595.112.13, 32 vCPUs, 124 GB). The two files
had never been read through this KV namespace or these shards:

- `tr`: the fastwan21-1.3b transformer, 5.96 GB, 356 pieces.
- `l2`: longlive2-5b, 10.00 GB, 596 pieces.

`driver.py` ran each file cold in this order: R2 direct, the Worker without a store, KV three
times, the shards three times, R2 direct again. Then it ran two warm rounds, interleaved.

All 30 reads matched R2 byte for byte (one SHA-256 per file), and none needed the R2
fallback.

## Wall time, seconds

| file | R2 direct | Worker, `r2` | KV reads 1 / 2 / 3 / 4 / 5 | DO reads 1 / 2 / 3 / 4 / 5 |
|---|---|---|---|---|
| tr, 5.96 GB | 12.0, 12.7, 13.6, 11.2 (median 12.4) | 12.4 | 17.9 / 19.8 / 11.6 / 18.4 / 6.1 | 18.1 / 5.7 / 5.4 / 4.7 / 4.8 |
| l2, 10.00 GB | 8.6, 8.6, 7.8, 8.3 (median 8.5) | 7.8 | 23.9 / 10.5 / 10.7 / 10.7 / 10.8 | 23.7 / 6.7 / 6.3 / 6.9 / 6.2 |

Reads 4 and 5 are the warm rounds. Once a file was in the shards:

- `tr` came in 4.7-5.7 s (1.05-1.28 GB/s) against R2's 11.2-13.6 s, 2.4× faster at the
  median.
- `l2` came in 6.2-6.9 s (1.46-1.61 GB/s) against R2's 7.8-8.6 s, 1.3× faster.

The first read through a shard costs about 2× an R2 read (18-24 s): the shard waits for R2
and writes every row as the bytes go by.

## Pieces served from the store

Counted from `wrangler tail` (`hits.txt`). Tail can drop events under load, so read these as
fractions. They count GETs, not pieces: tail splits and watchdog cuts ask for some pieces
twice.

| file | KV reads 1 / 2 / 3 / 4 / 5 | DO reads 1 / 2 / 3 / 4 / 5 |
|---|---|---|
| tr | 1% / 22% / 39% / 52% / 63% | 3% / 92% / 95% / 94% / 94% |
| l2 | 0% / 16% / 29% / 43% / 56% | 3% / 97% / 96% / 96% / 97% |

- **Shards fill in one read**, because each shard stores whatever it forwards.
- **KV fills slowly**: a few pieces per read, because of the 2-writes-per-isolate cap that keeps
  an isolate under 128 MB (the JS Worker's runs: 64 cold GETs at once ran it out of memory).
  At 63% stored, `tr` came in 6.1 s; at 52%, 18.4 s.
- **Shard misses after the first read (3-8%)** are almost all pieces the watchdog or a tail
  split asked for a second time while the first request was still writing them. A shard
  passes those through from R2 without storing them.

The Worker without a store matched R2 direct (12.4 against 12.4 s, 7.8 against 8.5 s). So,
unlike what the JS runs left open, the speed comes from the store, not from reading R2 inside
Cloudflare.

## Errors

None reached a file. The tail recorded:

- 833 canceled responses and 778 `Network connection lost` logs: GETs the client dropped
  (watchdog cuts, tail splits, the end of a file).
- 12 shard fills whose reader had gone away. The piece was stored anyway.
- No isolate memory errors in either store.

## Cost and limits

- The run stored about 16 GB in the shards.
- DO storage costs $0.20/GB-month against KV's $0.50, so a 144 GB H3 tree in shards is about
  $29/month.
- A SQLite Durable Object holds up to 10 GB, so 64 shards hold about 640 GB.
- During this run the shards had no eviction. Since 2026-12-17 a shard drops pieces unread for
  7 days, in a daily alarm. KV pieces expired after 7 days.
- Limits of this run: one pod, one data centre, two files, and the hit counts from a sampled
  tail.

## Afterwards

- On the owner's request, the deployed Worker was deleted, and with it the `Shard` namespace
  and the ~16 GB in it. The KV namespace and the signing key were deleted too.
- The owner then chose to keep the Durable Object cache and drop KV. The KV store left the
  Worker (`store=do` is now the default; `kv` is refused).
- The Worker was redeployed with the shards only and a new signing key. Its shards start
  empty.

## Files

- `driver.py`, `start.sh`: the pod side.
- `results.jsonl`, `log.txt`: URLs scrubbed.
- `hits.txt`: the tail's per-run piece counts, and the error log lines grouped.
