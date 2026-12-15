# 2026-12-15: write blocks and tail splits, against weights v0.3.0 and r2-fetch.py

The fix for what `../2026-12-15-runpod-r2-kv-redis-gpu` found: `weights` v0.3.0 took 1.7×
r2-fetch.py's time for one 6 GB file from R2 and spent 35-83 s of **kernel** time on it (user 2-5 s;
r2-fetch.py 9-13 s kernel).

## The change

- **Write blocks.** v0.3.0 wrote every read on its own: one `pwrite` per TLS record (≤ 16 KB), so
  32 threads made ~370k writes into one file. Each worker now fills a buffer of up to 4 MiB
  (`write_buf`: chunk / 16, 64 KiB to 4 MiB) and writes it in one call, as r2-fetch.py does.
  The watchdog still looks at every read. A written block stays written: a retry or a cut asks
  only for the rest of the piece. (v0.3.0 started a failed range over.)
- **Tail splits** (`Options::split_tail`, on; CLI `--no-split`). Once the queue is empty, an idle
  worker takes the back part of the in-flight piece expected to finish last. It does so only when a
  new GET would end well before that piece's owner (owner's time > 2 × the new GET's, and 0.2 s
  less). The new GET's time is R2's median wait for the first byte (~1.8 s from EU-RO-1) plus the
  rest at the **other** in-flight GETs' median rate, capped by the finished GETs' median. The split
  point lets both finish together, and the owner keeps the block it may be reading into. A range
  is recorded, and its `Event::Range` sent, once all its pieces are in.
- **Pace** keeps the first-byte wait and the body rate apart. A GET is cut when it is past
  3 × (median first-byte wait + size / median body rate) at under a third of that rate, or under
  1 MB/s after 20 s.
- **Default `-j` 16 → 32**, what the boot scripts already pass.

The first version of the splits compared an owner with the finished GETs' median rate. That median
leans to the fast GETs (~23 MB/s here, while a GET on the shared link ran at ~11 MB/s), so it split
25-76 times a run and gained nothing (pass 3, `-j 32`: 17.5 s with splits, 17.0 s without). Pass 4
runs the rule above.

## Runs

One file, as in the earlier run: `fastwan21-1.3b/transformer/diffusion_pytorch_model.safetensors`
(5.96 GB, 89 × 64 MiB) from `fv-weights` through a presigned plan, with `sha256=`. Each pass on
a fresh RunPod secure pod in EU-RO-1: RTX 4090, driver 595.112.13, container disk, static musl
builds of both binaries. The methods run interleaved in every round. **The two passes landed on
hosts that behaved differently:** on pass 4's every method, r2-fetch.py included, was slower and
used about 3× the CPU. Compare within a pass. "cpu" is the process's user + kernel seconds.

### Pass 3 (4 rounds), first split rule

| method | runs (s) | median | GB/s | kernel s (median) | user s | splits / cuts per run |
|---|---|---|---|---|---|---|
| r2-fetch.py (64 × 128 MiB GETs) | 7.5, 12.8, 12.9, 5.5 | 10.1 | 0.59 | 8.3 | 7.5 | 0 / 0-2 |
| `weights` v0.3.0 `-j 32` | 18.1, 17.5, 15.5, 17.5 | 17.5 | 0.34 | **25.9** | 5.3 | 0 / 1-4 |
| new `-j 32` | 24.3, 15.6, 18.0, 17.1 | 17.5 | 0.34 | **11.6** | 6.3 | 25-55 / 0-2 |
| new `-j 32 --no-split` | 20.0, 16.4, 14.4, 17.7 | 17.0 | 0.35 | 11.4 | 6.3 | 0 / 1-3 |
| new `-j 64` | 13.5, 24.6, 11.2, 10.6 | **12.4** | 0.48 | 15.7 | 6.6 | 51-76 / 0-1 |

### Pass 4 (5 rounds), the split rule above

| method | runs (s) | median | GB/s | kernel s (median) | user s | splits / cuts per run |
|---|---|---|---|---|---|---|
| r2-fetch.py | 13.4, 21.2, 20.6, 20.8, 14.4 | 20.6 | 0.29 | 27.8 | 23.4 | 0 / 0-3 |
| new `-j 32` | 22.2, 15.6, 17.9, 16.0, 20.9 | 17.9 | 0.33 | 36.7 | 14.7 | 18-34 / 0-3 |
| new `-j 64` | 17.6, 14.7, 18.7, 16.2, 19.9 | **17.6** | 0.34 | 78.9 | 11.7 | 29-48 / 0-1 |
| new `-j 64 --no-split` | 21.8, 22.9, 21.7, 25.9, 19.2 | 21.8 | 0.27 | 77.8 | 11.6 | 0 / 1-3 |
| new `-j 64 --chunk-mb 128` | 15.1, 24.3, 14.0, 18.3, 21.9 | 18.3 | 0.33 | 117.0 | 12.1 | 2-12 / 0-1 |

Every run's file matched its SHA-256 (`weights` checks it before the rename; r2-fetch.py checks
every part).

## What this says

- **CPU:** on the same host, kernel time at `-j 32` fell from 25.9 s to 11.6 s per 6 GB (−55 %),
  close to r2-fetch.py's 8.3 s. (The earlier run's v0.3.0 figure was 35-83 s.) The rest is the
  network: on pass 4's host r2-fetch.py also spent 28 s in the kernel, and every method's kernel
  time grew with the number of connections.
- **Tail splits:** with the live-rate rule, `-j 64` took 17.6 s against 21.8 s without splits, on
  the same host, and every run with splits beat every run without. The first rule gained nothing
  at `-j 32` (pass 3).
- **Concurrency:** `-j 64` beat `-j 32` on pass 3's host (12.4 vs 17.5 s), tied on pass 4's
  (17.6 vs 17.9 s) at about twice the kernel time, and was slower in 2026-11-25's Vast run. The
  default stays at the boot's 32. `-j 64` is worth passing on a RunPod box fetching from R2.
- **Against r2-fetch.py:** `weights -j 32` was faster on pass 4's host (17.9 vs 20.6 s) and slower
  on pass 3's (17.5 vs 10.1 s). r2-fetch.py's 64 GETs of 128 MiB pay R2's ~1.8 s first-byte wait
  once per 128 MiB. 128 MiB ranges in `weights` (`--chunk-mb 128`) did not close the gap on pass
  4's host.

Limits: two pods, one data centre, 4-5 rounds each. R2's per-connection rate moved a lot between
and within passes.

## Files

`driver.py` (`pass3`, `pass4`; the rest of the harness is in `../2026-12-15-runpod-r2-kv-redis-gpu`),
`start.sh`, `results-pass{3,4}.jsonl` (one record per run, tool output tails), `log-pass{3,4}.txt`.
URLs scrubbed. The pods and the scratch bucket that carried the bundle were deleted.
