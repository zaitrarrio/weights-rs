# 2026-12-15: one 6 GB file from R2, Cloudflare KV and Redis, to disk and to GPU memory

One RunPod box downloaded the same file many times, by every method, in interleaved rounds:

- **Payload:** `fastwan21-1.3b/transformer/diffusion_pytorch_model.safetensors` from `fv-weights`
  (rev `25e7ed7f…`): 5,959,377,056 bytes, 89 manifest parts of 64 MiB, each with its own SHA-256
  (`parts/…` record, the tree's manifest).
- **GPU box:** RunPod secure cloud, EU-RO-1, RTX 4090 (driver 595.112.07, PCIe gen 4 ×16),
  32 vCPUs, 201 GB RAM, container disk, image `runpod/pytorch:2.4.0-py3.11-cuda12.4.1-devel-ubuntu22.04`
  (Python 3.11.10, torch 2.4.1+cu124), $0.89/h.
- **Redis box:** RunPod secure CPU pod `cpu3g`, 8 vCPUs, 32 GB, in the **same data centre**, `redis:7.4`
  (`--io-threads 4`, no persistence, a password), reached over its public TCP port; $0.32/h.
- **KV:** a fresh namespace behind a bench Worker (`kv-worker.js`: `GET`/`PUT /k/<key>` behind a bearer
  secret, reads with `cacheTtl: 3600`) on the account's workers.dev subdomain. KV values are capped at
  25 MiB, so each 64 MiB part is four 16 MiB values.
- **Upload target in R2:** a scratch bucket (`weights-bench-scratch`), never `fv-weights` (add-only).
- Total cost about $1.15 (both pods, ~30 min). Pods, Worker, namespace and scratch bucket were
  deleted afterwards.

## Methods

| name | what |
|---|---|
| `r2-fetch` | fastvideo-rs `scripts/gpu/r2-fetch.py` (its defaults: 64 GETs of 2 × 64 MiB parts in flight, per-part SHA-256 as each part lands, watchdog at 4 s), a one-file plan |
| `weights` | weights-rs **v0.3.0** release binary, `weights plan -j 32` (64 MiB ranges, `--slow-after 4`), with and without `sha256=` |
| `xb` | `xbench.py` (this folder): one pool of `-j` threads over the 89 parts, any source (R2 presigned ranged GET, KV through the Worker, Redis `GET` with a hand-rolled RESP reader into the buffer), per-part SHA-256 against the manifest on every part, then a **disk sink** (pwrite at the part's offset into a preallocated `.part`, rename) or a **GPU sink** (the part lands in a per-thread pinned buffer, is hashed there, then one async H2D copy on the thread's own CUDA stream into one 5.96 GB device allocation; nothing touches disk). Pass 1 had no watchdog; pass 2 cut a part running past max(4 s, 3 × the median part), at most 4 cuts per part |

Times below are the transfer: for `xb` its own `total_s` (first request → last part written or copied,
plus rename / final `cudaDeviceSynchronize`); the process start-up is listed apart as *setup* (for the GPU
sink 1.5–2.5 s: torch import, CUDA init, the 6 GB device allocation, 32 pinned 64 MiB buffers). For
`r2-fetch` and `weights` the whole process. GB/s = 5.96 GB / time. "cpu" is the process's user + system
seconds. Pass 1 (13:22–13:40 UTC) and pass 2 (13:40–13:49) ran on the same box, a container restart apart.

## Download, R2 → box

| method | pass | runs (s) | median | GB/s (median) | cpu (median) | notes |
|---|---|---|---|---|---|---|
| `r2-fetch` | 1 | 8.9, 10.7, 11.5 | 10.7 | **0.55** | 18 | |
| `r2-fetch` | 2 | 15.3, 10.3, 12.5 | 12.5 | 0.48 | 16 | 5, 1, 3 slow restarts |
| `r2-fetch --full-hash` | 1 | 17.0, 7.7, 11.5 | 11.5 | 0.52 | 19 | |
| `weights -j 32` (sha256) | 1 | 15.4, 29.5, 18.7 | 18.7 | 0.32 | **64** | 1–2 GETs cut per run |
| `weights -j 32` (sha256) | 2 | 27.1, 22.1, 17.0 | 22.1 | 0.27 | 52 | 16, 2, 4 GETs cut |
| `weights -j 32` (no hash) | 1 | 17.3, 14.6, 23.9 | 17.3 | 0.34 | 53 | |
| `xb` r2 → disk, no watchdog | 1 | 68.1, 18.5, 92.7 | 68.1 | 0.09 | 18 | one part took 66 s, 18 s, 87 s (median part 2.5 s) |
| `xb` r2 → GPU, no watchdog | 1 | 156.3, 10.9, 9.2 | 10.9 | 0.55 | 18 | one part took 152 s in round 0 |
| `xb` r2 → disk, watchdog | 2 | 15.3, 12.6, 12.1 | 12.6 | 0.47 | 19 | 3, 2, 6 cuts |
| `xb` r2 → GPU, watchdog | 2 | 8.7, 15.6, 14.8 | 14.8 | 0.40 | 18 | 0, 5, 1 cuts |
| `xb` r2 → GPU `-j 16` / `-j 64` | 1 | 39.7 / **6.5** | | 0.15 / **0.92** | 16 / 19 | no watchdog |

R2 served each connection at about 23–27 MB/s here (a 64 MiB part in ~2.5 s at `-j 32`, the
same in `weights`' own "recent ranges" figure), so the aggregate rate is set by how many GETs are in
flight and by the stragglers: `r2-fetch`'s 64 × 128 MiB beat everything at 32, and `xb -j 64` was the
fastest R2 run of the day (6.5 s). Without a watchdog a single trickling GET decided the run (68 s,
93 s, 156 s): the rule in CLAUDE.md holds here too.

## Download, KV and Redis → box (after the uploads below)

| method | pass | runs (s) | median | GB/s (median) | cpu (median) |
|---|---|---|---|---|---|
| `xb` kv → disk `-j 32` | 1 | **11.9 (cold)**, 8.1, 4.8 | 8.1 | 0.74 | 19 |
| `xb` kv → GPU `-j 32` | 1 | 5.7, 5.6, 5.5 | 5.6 | 1.06 | 17 |
| `xb` kv → disk `-j 32` | 2 | 4.7, 4.9, 5.0 | 4.9 | 1.22 | 17 |
| `xb` kv → GPU `-j 32` | 2 | 4.6, 5.2, 4.9 | 4.9 | 1.20 | 16 |
| `xb` kv → disk `-j 16` / `-j 64` | 2 | 6.0 / 4.4 | | 0.99 / 1.37 | 12 / 18 |
| `xb` kv → disk, just after a rewrite | 2 | 7.1 | | 0.84 | 14 |
| `xb` redis → disk `-j 8` | 1 | 3.2, 3.4, 3.4 | 3.4 | 1.77 | 11 |
| `xb` redis → GPU `-j 8` | 1 | 3.3, 3.4, 3.2 | 3.3 | **1.82** | 10 |
| `xb` redis → disk `-j 8` | 2 | 3.8, 3.7, 3.5 | 3.7 | 1.61 | 10 |
| `xb` redis → GPU `-j 8` | 2 | 3.4, 3.4, 3.5 | 3.4 | 1.74 | 9 |
| `xb` redis → disk `-j 4` / `-j 16` / `-j 32` | 1 | 5.9 / 3.4 / 3.4 | | 1.01 / 1.78 / 1.75 | 7 / 9 / 10 |

No KV or Redis read was cut or retried. The first KV read after the upload was the slowest (11.9 s, the
values not yet cached near the box); every later one was 4.4–8.1 s. Redis on the next CPU pod
filled what looks like the pods' network path (~1.8 GB/s ≈ 14 Gb/s) from `-j 8` up.

## Upload, box → store (from the file on the box's disk, page cache warm)

| store | runs (s) | median | GB/s | notes |
|---|---|---|---|---|
| R2 multipart, presigned `UploadPart`, `-j 16` | 18.9, 18.8, 18.8 | 18.8 | 0.32 | complete 0.6 s; same ~25 MB/s per connection as reads |
| KV through the Worker, `-j 32` | 72.5, 61.2, 57.7 | 61.2 | **0.10** | 84, 68, 67 retried PUTs (pass 1 did not record why; pass 2's were all Worker 500s) |
| KV, `-j 16` / `-j 8` | 78.4 / 153.2 | | 0.08 / 0.04 | 7 / 5 Worker 500s |
| Redis `SET`, `-j 8` | 3.1, 2.9, 2.9 | 2.9 | **2.05** | |

A 16 MiB `KV.put` took about 3 s whatever the concurrency (a 64 MiB part, four puts, ~12.5 s), so KV
writes scale only with the number of puts in flight, and fail now and then.

## Hashing and assembly

| stage | time for 5.96 GB | notes |
|---|---|---|
| per-part SHA-256 (89 × 64 MiB, inside the transfer) | **2.3 CPU-s** in every `xb` run | spread over the pool's threads, off the critical path: `xb` time did not change with it |
| whole-file SHA-256 after the download, one pass from the page cache | 2.6–2.7 s (2.2 GB/s) | the `hashfile` / `--whole-hash` stage; serial, on the critical path if done after the last byte |
| `r2-fetch --full-hash` (in order, as parts arrive) | no change in the median (11.5 vs 10.7 s) | |
| `weights` with vs without `sha256=` | 18.7 vs 17.3 s median | inside the straggler noise |
| disk sink: close + rename | < 1 ms | |
| GPU sink: final synchronize | 2 ms | the last H2D copies; every earlier copy overlapped the network |
| disk → VRAM afterwards (`gpuload`: 64 MiB reads into 2 pinned buffers, async copies; file in page cache) | 0.8–0.9 s (7.0–7.4 GB/s) + 1.1 s setup | the cost the GPU sink saves, *with a warm page cache*; a cold disk read would cost more |
| GPU copy check (`--verify-gpu`: device → host, whole-file SHA-256) | matched the manifest's SHA-256 for R2 (both passes), KV and Redis | |

Every disk-sink run with `--whole-hash` (21) ended with the whole-file SHA-256 equal to the manifest's.

## What this says

- **Download to GPU memory directly works and is never slower than to disk; it saves the load
  afterwards, not network time.** H2D (~25 GB/s on gen 4 ×16) is hidden behind any network source
  here. Against disk-then-load it saves ~0.9 s of copy per 6 GB with the file in page cache (more from a
  cold disk) and costs 1.5–2.5 s of CUDA / torch start-up that a serving process pays anyway. The
  per-part SHA-256 on the CPU while the part sits in a pinned buffer was cheap (2.3 CPU-s per 6 GB),
  so hashing on the GPU was not needed.
- **KV is a fast reader and a poor writer.** Reads through a Worker ran at 1.0–1.4 GB/s once cached near
  the box (2–3× this box's R2 rate at the same concurrency), but writing 6 GB took a minute, at
  0.04–0.10 GB/s with Worker 500s, and every value is capped at 25 MiB. Storage is $0.50/GB-month.
- **Self-hosted Redis next to the GPU is the fastest tier** (1.6–1.8 GB/s down, 2 GB/s up, no stragglers,
  no retries), but it holds the weights in RAM: 6 GB here on a 32 GB box at $0.32/h, i.e. a cache that
  must be filled from R2 and kept running, not an origin.
- **`r2-fetch.py` beat `weights` v0.3.0 by about 1.7× on this box** (median 10.7–12.5 s vs 18.7–22.1 s),
  with 3–4× less CPU (16–19 vs 52–87 CPU-s for 6 GB, Python against Rust). The differences: 64 GETs
  in flight against 32 (R2 here is ~25 MB/s per connection), and a watchdog that restarts sooner
  (`weights`' cuts came after 7–10 s on a GET, at 0.4–5 MB/s). `weights`' CPU use is a defect to look
  into on its own.

Limits: one box, one data centre (EU-RO-1), one afternoon; R2's speed depends on where the box is
relative to the bucket. The Redis numbers are pod-to-pod over public IPs in one data centre. KV's
first read was cold, the rest warm (`cacheTtl` 3600). The R2 upload's objects were completed but not
read back; the KV and Redis uploads were checked by the later reads (per-part SHA-256).

## Files

- `xbench.py`: the harness (sources, sinks, uploads, `gpuload`, `hashfile`); `driver.py`: the rounds
  (pass 1 = `main`, pass 2 = `XB_PASS=2`); `start.sh`: the pod's start; `make_cfg.py` / `r2.py`: the
  presigned config and plans (R2's S3 keys derived from the Cloudflare token; never on the box);
  `kv-worker.js`: the bench Worker.
- `results-pass{1,2}.jsonl`: one record per run (the tool's own JSON for `xb`; the last lines of output
  for the tools); `log-pass{1,2}.txt`: the pod's log. URLs scrubbed; no secrets.
