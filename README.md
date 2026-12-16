# weights-rs

Parallel, resumable, ranged transfers of model weight trees: R2 / S3
presigned URLs, Hugging Face `resolve` URLs, and local copies (a network
volume onto local disk). Shared by h3-rs, fastwan-rs and fastvideo-rs; the
longlive-studio host links the crate.

Every file is cut into ranges (64 MiB by default) and the ranges of *all*
files share one pool of workers, so a single 10 GB shard comes down over many
connections at once instead of one, and a tree of many small files keeps
every worker busy. Ranges are written in place into `DEST.part`, which is
renamed when complete; finished ranges are recorded in `DEST.part.done`, so a
rerun fetches only what is missing, and a file already at its size is skipped.
A file given with its SHA-256 is hashed once all its ranges are in, before the
rename; on a mismatch the part file and its record are removed and the file
fails (the next run starts it over).

## An engine's `weights` command

`weights::trees` is the `weights` subcommand of h3-rs, ltx-rs and
longlive-rs (`h3 weights`, `ltx weights`, `longlive weights`). Each engine
embeds a table of its trees (Hugging Face repo and pinned revision, R2
revision folder, the files it reads) and of the trees each variant needs, and
passes its arguments to `trees::run`:

```text
ENGINE weights [status] [--variant V]… [--tree TREE[:SUB,…]]… [--dir DIR] [--online]
ENGINE weights fetch    [--variant V]… [--tree …]… [--dir DIR] [--plan FILE|URL] [-j N] [--dry-run]
ENGINE weights verify   [--variant V]… [--tree …]… [--dir DIR]
ENGINE weights list
```

A tree lands at `DIR/<tree>/` (`--dir`, else `$WEIGHTS_DIR`, else
`weights`), the layout of the RunPod volume and the boxes' `/w`. `fetch`
takes the Hub at the pinned revision (`HF_TOKEN` as a header for gated
repos), or R2 with `--plan`: a JSON object of `fv-weights` keys
(`weights/<tree>/<rev>/<path>`) to presigned GET URLs, the only way to trees
that live in R2 alone (converted checkpoints, tables); a tree's
`sha256.txt` / `SHA256SUMS` in the plan gives the hashes. Every fetched tree
gets `DIR/<tree>/.weights.tsv` (origin, revision, each file's size and
SHA-256 when known), so `status` and `verify` work offline; `status --online`
lists the source instead. The disk check runs before any byte moves.

## CLI

```bash
cargo install --git https://github.com/zaitrarrio/weights-rs weights-cli
```

```bash
weights get URL_OR_PATH DEST [--size N] [--sha256 HEX] [--fallback URL_OR_PATH]
weights plan PLAN [--root DIR]          # lines: SOURCE [SIZE] DEST [sha256=HEX] [fallback=SOURCE]; "-" reads stdin
weights copy PATH... --from ROOT --to DIR
```

A plan line is `SOURCE DEST` or `SOURCE SIZE DEST`, optionally followed by
`sha256=` and the file's 64 hex digits:

```text
https://r2.example/w/model.safetensors?X-Amz-Signature=… 26843545600 w/model.safetensors sha256=9f86d0…
/runpod-volume/w/config.json w/config.json
```

`fallback=SOURCE` names a second source of the same bytes (e.g. the R2 GET
behind the KV cache below). When the transfer fails (a range out of retries,
a probe, a SHA-256 mismatch), files not yet complete that have one are
fetched again from it, keeping the ranges already recorded. The first source
then gets 3 attempts per range, not `--retries`.

Options for every subcommand:
- `-j` concurrent ranges (32);
- `--chunk-mb` (64);
- `--retries` per range (8);
- `--read-timeout` seconds before a stalled range is retried (20);
- `--slow-after` seconds before the straggler watchdog may cut a GET (4; 0
  turns it off). A GET that has run at under 1 MB/s for 20 s, or longer than
  3× the recent ranges' time at under a third of their median rate, is cut.
  The part of its range not yet written is requested again on a new
  connection. R2 now and then serves one GET at 1-3 MB/s for minutes. "The
  recent ranges' time" is their median wait for the first byte plus their
  size at the median body rate.
- `--no-split` turns the tail splits off. Once no range is left to start, an
  idle worker takes the back part of the range in flight expected to finish
  last, when a new GET (the recent first-byte wait, then the recent rate)
  would end well before it, split where both should finish together; the
  range is recorded once both parts are in. A trickling or stalled GET then
  holds only its front part, and no worker idles while one range is left.
- `--progress` seconds between progress lines (10);
- `-H 'Name: value'` an extra header on every HTTP request, size probes
  included (repeatable), e.g. `-H "Authorization: Bearer $TOKEN"`. Values
  are never logged; ureq does not forward `Authorization` across a redirect.

On a fresh GPU box (no Rust toolchain), boot scripts download the prebuilt
static binary instead of building it.

Releases carry the binary for x86_64 and aarch64 Linux (static musl) and aarch64 macOS as
`weights-<version>-<target>.tar.gz` with a `.sha256`, plus the bare `weights-x86_64-linux` the boot
scripts download. Versions and release notes come from Conventional Commit PR titles
(`feat:`, `fix:`, `perf:`, `!` for breaking) through semantic-release.

## KV cache (`cache/`)

`cache/worker.js` is a Cloudflare Worker in front of `fv-weights`. It serves
`GET /o/<key>?exp=…&size=…&etag=…&sig=…` with ranges. `sig` is an HMAC of the
key, the expiry and the object's size and etag under the Worker's `SIGN_KEY`.
A URL is therefore its own authorization, like a presigned one, so boxes hold
no key. It also names the object's version, so the Worker reads no R2 head.

The object is served in 16 MiB pieces keyed by its etag. Each piece is read
from KV when it is there. A missing piece is read from R2 for the response,
then written to KV (7-day expiry), so the next reader gets it from KV. Every
piece's lookup starts at once, and the response starts on the first one's.
The Worker's log line `cache <from KV>/<pieces>` says which were hits.

`scripts/cache/plan.py PREFIX…` writes plans for every key under the
prefixes, each with the cache's signed GET and the R2 presigned GET as its
fallback. It needs `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ACCOUNT_ID`,
`WEIGHTS_CACHE_URL` and `WEIGHTS_CACHE_SIGN_KEY`, and runs where the keys
live, never on a box:
- `--json` writes the `trees` plan (`{"key": {"url": …, "fallback": …}}`);
- `--lines` writes `weights plan` lines.

The crate's SHA-256 check covers the cache: a wrong piece fails the hash, and
the file is fetched again from R2.

Deploy: `cd cache && npx wrangler@4 deploy` (bindings in `wrangler.toml`),
`npx wrangler@4 secret put SIGN_KEY`. Tests: `node --test cache/*.test.mjs`.

## Library

```rust
let items = weights::read_plan(Path::new("plan.txt"), Some(Path::new("/w")))?;
let stats = weights::fetch(&items, &weights::Options::default())?;

// One file with its hash, a bearer token, progress and a cancel switch.
let item = weights::Item::new(weights::Source::parse(url), dest, Some(size)).with_sha256(hex);
let mut opts = weights::Options::default();
opts.headers.add("Authorization", &format!("Bearer {token}"))?;
opts.cancel = Some(cancel.clone()); // Arc<AtomicBool>
opts.on_event = Some(Arc::new(|e| match e {
    weights::Event::Range { item, bytes } => { /* a range of `bytes` recorded */ }
    weights::Event::Verifying { item } => { /* hashing */ }
    weights::Event::Done { item } => { /* renamed into place */ }
    _ => {}
}));
weights::fetch(&[item], &opts)?;
```

- **Plans:** `weights::tree_items` lists a local tree under a root (paths
  outside it are refused), and `weights::plan_items` parses the plan format.
- **Presigned URLs:** probed with a one-byte range GET, since their signature
  does not allow a HEAD.
- **Verification:** `Item::sha256`; a destination already at its size is
  skipped without hashing.
- **Fallbacks:** `Item::fallback` (`with_fallback`); `Stats::fallbacks` counts
  the files fetched again from theirs, and `Event::Fallback` reports each.
- **Headers:** `Options::headers` (`Headers::add` / `add_line`); `Debug`
  prints the names only.
- **Progress and cancel:** `Options::on_event` gets an `Event` per recorded
  range, per hash and per renamed file; `Options::cancel` stops the ranges in
  flight at their next read (finished ranges stay recorded) and `fetch` fails
  with "cancelled".
- **Errors:** never contain a URL's query string or a header value, so
  signatures and tokens stay out of logs.
- **Proxies:** HTTP(S) goes through the environment's proxy unless
  `NO_PROXY` matches the host.
