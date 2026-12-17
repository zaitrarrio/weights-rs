# 2026-12-17: the CUDA sink on an RTX PRO 6000: R2 straight into GPU memory

The CUDA sink is `weights plan --gpu 0`. This run checked it on a real GPU:
- the bytes in device memory are right;
- the sink costs nothing against a download to disk;
- it measured the step it removes: disk to device memory.

## Box

RunPod pod, RTX PRO 6000 Blackwell Server Edition:
- driver 595.112.07, 600 W, 97887 MiB, PCIe gen 5 ×16;
- data centre US-NC-3, 128 vCPUs, 1511 GB RAM, no volume.

The binary was a glibc build of this branch (`cargo build --release`), because a static musl
build cannot load `libcuda.so.1`.

## What was fetched

The `ltx25` tree without Gemma: 26 files, 90.47 GB. These are ltx-rs's `plan-service.txt`
presigned R2 GETs from `fv-weights`.

Every round ran `-j 64`, a fresh process, and its own destination. SHA-256s came from the first
round's disk copy (`sha256sum`), added to the plan as `sha256=`.

## Results

| round | what | wall | rate | notes |
|---|---|---|---|---|
| disk | R2 → disk (today's path) | 578.8 s | 0.16 GB/s | 14 GETs cut |
| gpu | R2 → VRAM, `--no-disk` | 480.8 s | 0.19 GB/s | nothing written under the destination |
| gpu-sha | R2 → VRAM, `--no-disk`, plan with SHA-256s | 473.2 s | 0.19 GB/s | each file hashed by reading it back from the GPU as it completed: 26 / 26 matched |
| gpu-disk | R2 → VRAM and disk, `--verify-gpu` | 514.0 s | 0.19 GB/s | 464.6 s fetch, then 26 / 26 read back from the GPU and matched in 48.7 s |
| disk-to-gpu | files already on disk → VRAM, `--verify-gpu` | 64.4 s | **8.5 GB/s** | 90.47 GB fed from disk in 10.6 s (page cache warm), then 48.7–53.2 s of read-back and hashing |

- **Correct.** Every file that reached device memory hashed to its disk copy's SHA-256, in every
  round: in the fetch path with the disk off, and read back afterwards.
  - With `--no-disk`, nothing was written under the destination.
  - 90.47 GB stayed resident: 10.8 of 102.0 GB free while the process held it, all freed at exit.
- **No cost against disk.** The GPU rounds were as fast as the disk round or faster (473–481 s
  against 579 s). The network set the pace here: R2 to US-NC-3 gave 0.16–0.19 GB/s. EU pods
  measured 0.93–1.3 GB/s the same day (ltx-rs `docs/runs/2026-12-17-runpod-pro6000-text-service`).
  So this run does not show the sink at a full 1 GB/s link; it shows it adds nothing over disk.
- **Disk → VRAM is cheap here: 10.6 s for 90.47 GB** (8.5 GB/s, 64 threads, pinned staging,
  page cache warm).
  - ltx-rs's own loader took 90–126 s for the 76 GB DiT on the same card type that day: about
    10× slower than these copies.
  - So for ltx-rs, most of the load cost is the loader's own work, not the bytes' path. Streaming
    into the GPU removes the load step entirely, and a faster loader would recover most of it
    even from disk.
- **Read-back for `--verify-gpu`** (synchronous device-to-host copies, one SHA-256 thread):
  about 1.7–1.9 GB/s.

## Not measured

- The sink on a fast link (an EU data centre, ~1 GB/s).
- A cold page cache for disk → VRAM.
- Copies from more than one process, or into caller-owned memory (`CudaSink::target`).

Files: `cmd1.sh`, the run with its `@GET:…@` / `@PUT:…@` placeholders (filled with presigned
links at run time, never committed); `log.txt`, its output (URLs scrubbed).
