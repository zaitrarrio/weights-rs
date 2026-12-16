# 2026-12-16: the v0.4.0 release against v0.3.0 and r2-fetch.py

The same setup as `../2026-12-15-runpod-weights-write-blocks-tail-splits`, but with the
published v0.4.0 binary (the release's `weights-x86_64-linux`, SHA-256 checked against its
`.sha256`) in place of a branch build.

## Run

One file, `fastwan21-1.3b/transformer/diffusion_pytorch_model.safetensors` (5.96 GB, 89 × 64 MiB),
from `fv-weights` through a presigned plan with `sha256=`. One RunPod secure pod in EU-RO-1: RTX
4090, driver 595.112.13, 48 vCPUs, 251 GB RAM, container disk. 5 rounds, with the methods
interleaved in each round. "kernel s" is the process's system CPU seconds. Every run exited 0,
and `weights` checked the SHA-256 before each rename.

| method | runs (s) | median | GB/s | kernel s (median, range) | user s | tail splits per run |
|---|---|---|---|---|---|---|
| r2-fetch.py (64 × 128 MiB GETs) | 16.4, 20.4, 14.6, 27.2, 23.6 | 20.4 | 0.29 | 25.4 (23.9-61.5) | 21.7 | – |
| `weights` v0.3.0 `-j 32` | 37.4, 32.1, 27.5, 30.1, 36.2 | 32.1 | 0.19 | **211.7** (179.9-267.9) | 9.7 | – |
| v0.4.0 `-j 32` (the default) | 17.8, 18.5, 22.6, 18.7, 21.1 | 18.7 | 0.32 | **29.2** (28.0-33.9) | 14.0 | 28-57 |
| v0.4.0 `-j 32 --no-split` | 16.7, 20.0, 17.8, 19.6, 18.9 | 18.9 | 0.32 | 31.6 (23.1-34.9) | 14.1 | 0 |
| v0.4.0 `-j 64` | 17.1, 16.1, 15.0, 16.1, 16.0 | **16.1** | 0.37 | 44.5 (42.7-52.7) | 11.1 | 29-87 |

## What this says

- **v0.4.0 against v0.3.0, same host:** 1.7× faster (18.7 vs 32.1 s) at a seventh of the kernel
  time (29 vs 212 s). On this 48-vCPU host v0.3.0's one-`pwrite`-per-TLS-record cost far more
  than on the earlier pods (26-83 s), and so did its wall time.
- **Against r2-fetch.py:** v0.4.0 at `-j 32` beat it (18.7 vs 20.4 s median), and `-j 64` more
  so (16.1 s). Both used about as much kernel time as r2-fetch.py or a little more (29 / 45 vs
  25 s), and less user time (14 / 11 vs 22 s).
- **Tail splits:** no gain at `-j 32` (18.7 vs 18.9 s, 28-57 splits a run). In pass 4 they took
  `-j 64` from 21.8 to 17.6 s. `-j 64` with splits had the tightest spread here (15.0-17.1 s).
- **`-j 64` vs 32:** `-j 64` was faster on all three RunPod EU-RO-1 hosts so far (12.4 vs 17.5,
  17.6 vs 17.9, 16.1 vs 18.7 s), at about 1.5× the kernel time. It was slower in 2026-11-25's
  Vast run, so the default stays at 32.

Limits: one pod, 5 rounds. R2's per-connection rate moves between and within rounds (r2-fetch.py
14.6-27.2 s on this host).

## Files

`driver.py` (`pass5`; the harness is in `../2026-12-15-runpod-r2-kv-redis-gpu`), `start.sh`,
`results.jsonl` (one record per run, tool output tails), `log.txt`. URLs scrubbed. The pod and
the scratch bucket that carried the bundle were deleted.
