# CLAUDE.md: weights-rs

State and invariants only.

- One crate (`crates/weights`) and one CLI (`crates/weights-cli`, binary
  `weights`). Consumers: h3-rs and fastwan-rs (their Vast boots download
  the static binary from the run's R2 folder) and longlive-studio (its
  `studio-host` links the crate as a git dependency pinned by rev, for
  every file not on a mounted RunPod volume: ranged GETs through the Studio
  Worker with the host token as a header, SHA-256 from the catalog,
  `Options::on_event` feeding its `/info` progress, `Options::cancel` on a
  variant switch). Every repo downloads weights through this crate or
  binary whenever no RunPod network volume is mounted. fastvideo-rs keeps its own
  `scripts/gpu/r2-fetch.py` (per-part SHA-256 against a pinned manifest,
  serving while the weights arrive), which this crate does not replace.
- Every transfer is ranges over one shared worker pool (`-j`, 32); ranges are
  written in place (`pwrite`) into `DEST.part`, recorded in `DEST.part.done`,
  and the file is renamed when complete. A destination already at its size is
  skipped. Keep a rerun's cost to the missing ranges.
- Writes go out in blocks of up to 4 MiB (`write_buf`: chunk / 16, 64 KiB to
  4 MiB) from a per-worker buffer, never one `pwrite` per read: v0.3.0 wrote
  each TLS record (≤ 16 KB) on its own and spent 35-83 s of kernel time per
  6 GB on 32 threads writing one file (`docs/runs/2026-12-15-runpod-r2-kv-redis-gpu`).
- Tail splits (`Options::split_tail`, CLI `--no-split` off): once the queue is
  empty, an idle worker takes the back part of the in-flight piece expected
  to finish last, when a new GET would end well before it (`steal`: `Pace`'s
  median first-byte wait, then the *other* in-flight GETs' median rate,
  capped by the finished GETs' median, which leans fast and made a first
  version split 25-76 times a run for nothing), at the point where both
  should finish together, never inside the block its owner may be reading. A
  range is recorded (and its `Event::Range` sent) once every piece is in;
  `an_idle_worker_takes_the_rest_of_a_trickling_range` holds it. Measured
  (`docs/runs/2026-12-15-runpod-weights-write-blocks-tail-splits`, R2 →
  RunPod RTX 4090 EU-RO-1, 6 GB): kernel time at `-j 32` 25.9 → 11.6 s; `-j 64`
  with splits 17.6 s against 21.8 s without on the same host; `-j 64` beat 32
  on one host and tied on another, so the default stays 32. The v0.4.0
  release (`docs/runs/2026-12-16-runpod-weights-v0.4.0`, same route, a
  48-vCPU host): `-j 32` 18.7 s against v0.3.0's 32.1 s and r2-fetch.py's
  20.4 s, kernel time 29 s against 212 s; `-j 64` 16.1 s; splits gained
  nothing at `-j 32` there.
- Straggler watchdog (`Pace`, `--slow-after`): a slow GET is cut and the
  unwritten rest of its range is requested again, at most 4 cuts per piece
  and attempt; "slow" against `Pace`'s median first-byte wait + size / median body rate.
  Cuts are not retries. The rule is fastvideo-rs's `r2-fetch.py` one
  (`docs/ops/r2-weights.md` there: 0.16-0.42 → 1.2-1.6 GB/s on R2).
  `a_trickling_get_is_cut_and_its_rest_fetched_again` holds it.
- Optional fallback source per item (`Item::fallback`, plan token
  `fallback=SOURCE`, a `trees` plan value `{"url", "fallback"}`, CLI
  `--fallback`): when a fetch fails (a range out of retries, a probe, a
  SHA-256 mismatch), the items not yet complete that have one are fetched
  again from it, once, keeping their recorded ranges; the first source then
  gets 3 attempts per range. For a cache with R2 behind it.
- The cache Worker (`cache/`, Rust on workers-rs, its own crate outside the
  workspace; deployed as `weights-cache`; `scripts/cache/plan.py` signs its
  URLs with the R2 presigned GET as each file's fallback): HMAC-signed URLs
  naming the object's version (no keys on boxes), 16 MiB pieces keyed by
  key + etag, bytes only in the JS heap (wasm memory never shrinks and an
  isolate has 128 MB). The store is `SHARDS` (64) SQLite Durable Objects by
  piece hash (`store=do`, the default): 1 MiB rows, a piece whole only once
  marked, the shard reads R2 on a miss and stores what it forwards;
  `store=r2` passes R2 through, nothing stored. `cargo test` (pure parts)
  and `node e2e.mjs` (wrangler dev, local R2 / DOs: every range again from
  the shards alone after R2 loses the object). Measured
  (`docs/runs/2026-12-16-runpod-weights-cache-rust-do`, RTX 4090 EU-RO-1,
  `-j 64`): the shards ~95% filled after one read, then 6 GB in 4.7-5.7 s
  against R2's 11.2-13.6, 10 GB in 6.2-6.9 against 7.8-8.6; the first read
  ~2× R2; the Worker without a store = R2 direct. A KV store (owner
  decision 2026-12-16: dropped, the shards kept) filled 52-63% after five
  reads (2 writes per isolate). Eviction: a shard drops a piece unread for
  `EVICT_S` (7 days) with its rows, and rows of fills that never finished,
  in an alarm every `logic::sweep_ms` (a day); a read stamps the piece
  first (at most once per `logic::touch_ms`, an hour), so a sweep never
  takes a piece being served; the e2e holds it at a 4 s life. The JS KV
  Worker before it: `docs/runs/2026-12-16-runpod-weights-kv-cache`.
- Optional SHA-256 per item (`Item::sha256`, plan token `sha256=<64 hex>`
  after `SOURCE [SIZE] DEST`): the file is hashed after its last range and
  before the rename; a mismatch removes `DEST.part` and `DEST.part.done` and
  fails the item (no retry). A destination already at its size is skipped
  unhashed.
- `trees` is the engines' `weights` command (`trees::run`, a table per
  engine: `tree NAME HUB REV R2REV GLOBS…`, `note`, `variant NAME TREE[:SUB]…`).
  Trees land at `DIR/<tree>/` with a `.weights.tsv` record; R2 comes only
  through a presigned plan (key → URL JSON), never keys on a box; the plan's
  URLs are never printed or recorded.
- Extra request headers (`Options::headers`, CLI `-H`) go on every HTTP
  request, probes included. Their values are secrets like presigned query
  strings: `Headers`' `Debug` prints names only, no error or log line
  carries a value (`errors_and_debug_never_carry_a_header_value`).
- `Options::cancel` stops ranges at their next read, leaves finished ranges
  recorded and renames nothing; `Options::on_event` reports recorded ranges
  (each once, with its bytes, however many pieces or attempts wrote them),
  hashing and renames. A written block stays written: a retry or a cut asks
  for the rest of its piece only.
- Sinks (`Options::sink`, `sink.rs`): every written block also goes to the
  sink at its file offset (fetched blocks and tail-split pieces alike). With a
  sink, a destination already complete and the ranges recorded in
  `DEST.part.done` are read from disk into it (`Stats::fed_bytes`, no
  `Event::Range`), so a sink always ends up holding every byte.
  `Options::disk` off (sink required): nothing under `DEST`, nothing
  recorded, the SHA-256 read back through `Sink::read`. `CudaSink`
  (`cuda.rs`): `libcuda.so.1` loaded with `dlopen` (no CUDA to build; a
  static musl binary cannot load it, so GPU use needs a glibc build), the
  primary context, one device allocation per item (or the caller's
  `target`), pinned staging slots with one stream each (a slot is reused
  after its stream syncs), `complete` waits for the item's copies. CLI
  `--gpu N [--no-disk] [--verify-gpu]`. `tests/cuda.rs` runs only where a
  driver is installed. Run on an RTX PRO 6000 Server Edition
  (`docs/runs/2026-12-17-runpod-pro6000-gpu-sink`): 90.47 GB from R2 into
  VRAM byte-exact (26 / 26 SHA-256s from the GPU), no slower than disk on a
  0.19 GB/s route; files on disk into VRAM at 8.5 GB/s (warm page cache).
- Presigned GETs cannot be HEADed: sizes come from a `Range: bytes=0-0` GET
  (`Content-Range` total). A server that ignores ranges is read in one
  stream; with no `Content-Length`, to its end. A planned file within one
  chunk is not probed: its piece is split only after a 206, and a 200 for
  its whole body marks the file as ignoring ranges, so a retry reads it from
  0 (`a_small_unprobed_file_on_a_server_without_ranges_is_read_again_from_its_start`).
- Never log a URL's query string (`redact`, `Http::get`'s errors): presigned
  signatures are credentials. `errors_never_carry_a_presigned_signature`
  holds it.
- ureq 2 reads proxy variables but not `NO_PROXY`: `Http` keeps a direct
  agent for hosts `NO_PROXY` matches (names, domain suffixes, CIDRs).
- No speed claim without a measurement on named hardware and network, in
  `docs/runs/`.
- Measured (`docs/runs/2026-11-25-vast-r2-curl-vs-weights`, R2 → Vast, 55 GB
  incl. one 26 GB file): `-j 32` filled a 5.4 Gb/s Japan host (0.72 GB/s vs
  curl-per-file's 0.19-0.24, 2.8-3.7×); a Utah host capped every method at
  ~0.2 GB/s. `-j 64` was slower than 32 (the watchdog cut 339 GETs on a full
  link). Byte-identical to curl (SHA-256, 18 files).
- Tests: `cargo test` (a local tiny_http server with ranges, failures,
  truncation, no ranges; resume; local trees; plans).
- Releases: semantic-release (`.releaserc.json`, tooling pinned in
  `package.json`) runs on every push to `main` (`release.yml`). Conventional
  Commits decide the version (`feat` minor, `fix` / `perf` / `revert` patch,
  `!` or a `BREAKING CHANGE:` footer minor while the major is 0, everything
  else releases nothing); the repo squash-merges, so the **PR title** is the
  commit and the `pr-title` check enforces the form. It tags `vX.Y.Z` and
  writes the notes into a draft GitHub release; the binaries are then built
  from the tag with the version stamped into the checkout
  (`scripts/release/stamp-version.sh`: Cargo.toml / Cargo.lock in git stay at
  0.1.0, nothing is pushed back to `main`, `weights --version` is the tag)
  and attached, and the draft is published only when every asset is there.
  Assets: `weights-<version>-<target>.tar.gz` for x86_64 / aarch64 Linux (static musl) and aarch64 macOS, plus the bare `weights-x86_64-linux` the boot scripts download (`H3_WEIGHTS_URL`), each with a `.sha256`. A failed build job is
  re-run from the Actions tab; a new releasing push would release the next
  version and strand the draft. A re-run keeps the run's workflow file, so a
  cause in the file is fixed by a commit that releases nothing (`ci:`): a
  run with no new version finishes the newest tag's release while it is a
  draft (v0.2.0's macOS job failed on the retired `macos-14` runner;
  `macos-15` now). A repo with no `vX.Y.Z` tag makes the workflow stop
  rather than release 1.0.0: tag the current version once. Untested until
  the first release runs; the first one is the test.
