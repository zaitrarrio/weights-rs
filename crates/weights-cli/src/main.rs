//! `weights`: parallel, resumable, ranged transfers of model weight trees.
//!
//! ```text
//! weights get URL_OR_PATH DEST [--size N] [--sha256 HEX] [--fallback URL_OR_PATH]
//! weights plan PLAN [--root DIR]        # lines: SOURCE [SIZE] DEST [sha256=HEX] [fallback=SOURCE] ("-" reads stdin)
//! weights copy PATH... --from ROOT --to DIR
//! ```
//!
//! Every file is cut into ranges shared by one pool of workers (`-j`), written
//! in place into `DEST.part` and renamed when complete (after its SHA-256 is
//! checked, when one is given); a rerun resumes the missing ranges and skips
//! finished files. Once no range is left to start, idle workers split the
//! slowest ranges in flight (`--no-split`: off). `-H 'Name: value'` adds a header to every HTTP request.
//! A fallback source (e.g. the R2 presigned GET behind the KV cache in
//! `cache/`) takes over a file the first source failed.

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use weights::{Headers, Item, Options, Source, Stats};

#[derive(Parser)]
#[command(
    name = "weights",
    version,
    about = "Parallel ranged downloads and copies of model weight trees"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
    #[command(flatten)]
    opts: Opts,
}

#[derive(Args)]
struct Opts {
    /// Concurrent ranges across all files.
    #[arg(short = 'j', long, default_value_t = 32, global = true)]
    jobs: usize,
    /// Range size in MiB.
    #[arg(long, default_value_t = 64, global = true)]
    chunk_mb: u64,
    /// Attempts per range.
    #[arg(long, default_value_t = 8, global = true)]
    retries: u32,
    /// Seconds between progress lines (0: none).
    #[arg(long, default_value_t = 10, global = true)]
    progress: u64,
    /// Seconds a connection may stall before its range is retried.
    #[arg(long, default_value_t = 20, global = true)]
    read_timeout: u64,
    /// Straggler watchdog: a GET running this many seconds far behind the
    /// recent ranges' pace is cut and its rest fetched again (0: off).
    #[arg(long, default_value_t = 4.0, global = true)]
    slow_after: f64,
    /// No tail splits: once the queue is empty, idle workers stop instead of
    /// taking the back part of the slowest range in flight.
    #[arg(long, global = true)]
    no_split: bool,
    /// An extra HTTP request header, `Name: value` (repeatable; never logged).
    #[arg(short = 'H', long = "header", global = true)]
    headers: Vec<String>,
}

#[derive(Subcommand)]
enum Cmd {
    /// One URL (or local file) to DEST.
    Get {
        src: String,
        dest: PathBuf,
        /// The size, when known (otherwise probed with a one-byte range GET).
        #[arg(long)]
        size: Option<u64>,
        /// The file's SHA-256: checked before the rename.
        #[arg(long)]
        sha256: Option<String>,
        /// Another source of the same bytes, used when the first fails.
        #[arg(long)]
        fallback: Option<String>,
    },
    /// Every line of a plan: `SOURCE [SIZE] DEST [sha256=HEX] [fallback=SOURCE]`.
    Plan {
        plan: PathBuf,
        /// Directory that relative destinations are under.
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Files or directories under ROOT to the same relative paths under DIR.
    Copy {
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        to: PathBuf,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut headers = Headers::new();
    for h in &cli.opts.headers {
        headers.add_line(h)?;
    }
    let opts = Options {
        jobs: cli.opts.jobs,
        chunk: cli.opts.chunk_mb.max(1) << 20,
        retries: cli.opts.retries,
        progress_s: cli.opts.progress,
        read_timeout_s: cli.opts.read_timeout,
        slow_after_s: cli.opts.slow_after,
        split_tail: !cli.opts.no_split,
        headers,
        ..Options::default()
    };
    let items: Vec<Item> = match cli.cmd {
        Cmd::Get {
            src,
            dest,
            size,
            sha256,
            fallback,
        } => vec![Item {
            src: Source::parse(&src),
            dest,
            size,
            sha256,
            fallback: fallback.as_deref().map(Source::parse),
        }],
        Cmd::Plan { plan, root } => weights::read_plan(&plan, root.as_deref())?,
        Cmd::Copy { paths, from, to } => weights::tree_items(&paths, &from, &to)?,
    };
    let s: Stats = weights::fetch(&items, &opts)?;
    eprintln!(
        "weights: {} files ({} already complete), {:.2} GB moved of {:.2} GB in {:.1} s ({:.2} GB/s){}",
        s.files,
        s.skipped,
        s.moved_bytes as f64 / 1e9,
        s.total_bytes as f64 / 1e9,
        s.seconds,
        s.rate_gbps(),
        [
            (s.slow_restarts, "slow GETs cut"),
            (s.splits, "tail splits"),
            (s.fallbacks as u64, "files from their fallback")
        ]
        .iter()
        .filter(|(n, _)| *n > 0)
        .map(|(n, w)| format!(", {n} {w}"))
        .collect::<String>()
    );
    Ok(())
}
