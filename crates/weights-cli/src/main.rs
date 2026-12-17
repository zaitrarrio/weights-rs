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
//! A fallback source (e.g. the R2 presigned GET behind a cache) takes over a
//! file the first source failed.
//!
//! `--gpu N` also copies every file into device N's memory as it arrives
//! (pinned staging, asynchronous copies; files already on disk are read into
//! it); `--no-disk` then writes nothing under DEST, and `--verify-gpu` reads
//! each file with a SHA-256 back from the GPU and checks it.

use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use weights::cuda::CudaSink;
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
    /// Also copy every file into this CUDA device's memory as it arrives.
    #[arg(long, global = true)]
    gpu: Option<i32>,
    /// With --gpu: write nothing to disk (no .part, no resume).
    #[arg(long, global = true, requires = "gpu")]
    no_disk: bool,
    /// With --gpu: read every file that has a SHA-256 back from the GPU and check it.
    #[arg(long, global = true, requires = "gpu")]
    verify_gpu: bool,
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
        disk: !cli.opts.no_disk,
        ..Options::default()
    };
    let gpu = match cli.opts.gpu {
        Some(dev) => {
            // One 4 MiB pinned slot per worker, and as many again for the
            // copies still in flight.
            let block = ((opts.chunk / 16).clamp(64 << 10, 4 << 20)) as usize;
            Some(Arc::new(CudaSink::new(dev, 2 * opts.jobs.max(1), block)?))
        }
        None => None,
    };
    let mut opts = opts;
    if let Some(g) = &gpu {
        opts.sink = Some(g.clone());
    }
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
    if let Some(g) = &gpu {
        let t = Instant::now();
        let mut held = 0u64;
        let mut checked = 0usize;
        for (i, it) in items.iter().enumerate() {
            let Some(b) = g.buffer(i) else { continue };
            held += b.len;
            if let (true, Some(want)) = (cli.opts.verify_gpu, &it.sha256) {
                let got = weights::sha256_sink(g.as_ref(), i, b.len)?;
                if !got.eq_ignore_ascii_case(want) {
                    bail!(
                        "{}: sha256 on the GPU {got}, expected {want}",
                        it.dest.display()
                    );
                }
                checked += 1;
            }
        }
        let (free, total) = g.mem_info()?;
        eprintln!(
            "weights: GPU {}: {:.2} GB of files in device memory ({} fed from disk: {:.2} GB){}; \
             {:.1} of {:.1} GB free",
            cli.opts.gpu.unwrap_or(0),
            held as f64 / 1e9,
            s.skipped,
            s.fed_bytes as f64 / 1e9,
            if cli.opts.verify_gpu {
                format!(
                    ", {checked} SHA-256 read back and matched in {:.1} s",
                    t.elapsed().as_secs_f64()
                )
            } else {
                String::new()
            },
            free as f64 / 1e9,
            total as f64 / 1e9
        );
    }
    Ok(())
}
