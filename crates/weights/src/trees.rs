//! An engine's weight trees and the `ENGINE weights` command over them.
//!
//! An engine (h3-rs, ltx-rs, longlive-rs, …) embeds a [`Table`]: the trees
//! it reads, each with its Hugging Face repo and pinned revision and its
//! revision folder in the R2 weights store (`fv-weights/weights/<tree>/<rev>/`),
//! the files it takes (globs), and which trees each of its variants needs.
//! [`run`] is the whole `weights` subcommand: the engine passes its
//! arguments through.
//!
//! ```text
//! ENGINE weights [status] [--variant V]… [--tree T]… [--dir D] [--online]
//! ENGINE weights fetch    [--variant V]… [--tree T]… [--dir D] [--plan FILE|URL] [-j N] [--dry-run]
//! ENGINE weights verify   [--variant V]… [--tree T]… [--dir D]
//! ENGINE weights list
//! ```
//!
//! A tree lands at `DIR/<tree>/<path>` (`DIR`: `--dir`, else `$WEIGHTS_DIR`,
//! else `weights`), the layout of the RunPod volume (`/workspace/weights`)
//! and of the boxes' `/w`. `fetch` takes the Hub by default (`HF_TOKEN` as a
//! header for gated repos); with `--plan` it takes R2 through a presigned
//! plan, a JSON object of R2 keys to GET URLs (the boxes get no keys), which
//! is also the only way to trees that live in R2 alone. Each fetched tree
//! gets a record, `DIR/<tree>/.weights.tsv` (origin, revision, every file's
//! size and SHA-256 when known), so `status` and `verify` need no network;
//! `status --online` lists the source instead.

use crate::{
    Http, Item, Local, Options, Source, check_space, fetch, hf, is_sha256, local_state, redact,
    sha256_file,
};
use anyhow::{Context, Result, anyhow, bail};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// One tree of the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tree {
    /// The tree's name: its folder under the weights directory and in R2.
    pub name: String,
    /// `owner/name` on the Hub; `None` for trees that live in R2 alone.
    pub hub: Option<String>,
    /// The pinned Hub revision.
    pub revision: Option<String>,
    /// The revision folder in R2 (`weights/<tree>/<r2>/`); `None`: the plan's
    /// only folder for the tree.
    pub r2: Option<String>,
    /// The files the engine reads (all when empty).
    pub globs: Vec<String>,
    /// Shown by `status` and `list` (e.g. a conversion the files need).
    pub note: Option<String>,
}

/// A tree a variant needs, or a part of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Want {
    pub tree: String,
    /// Narrower globs within the tree's own (none: the whole tree).
    pub only: Vec<String>,
}

impl Want {
    /// `TREE[:GLOB,GLOB…]`; a bare folder name `text_encoder` means
    /// `text_encoder/*`.
    pub fn parse(s: &str) -> Result<Want> {
        let (tree, only) = match s.split_once(':') {
            Some((t, o)) => (
                t,
                o.split(',')
                    .filter(|g| !g.is_empty())
                    .map(folder_glob)
                    .collect(),
            ),
            None => (s, vec![]),
        };
        if tree.is_empty() {
            bail!("{s}: empty tree name");
        }
        Ok(Want {
            tree: tree.to_string(),
            only,
        })
    }

    fn takes(&self, path: &str) -> bool {
        self.only.is_empty() || self.only.iter().any(|g| hf::glob(g, path))
    }
}

fn folder_glob(g: &str) -> String {
    if g.contains(['*', '?', '.']) || g.ends_with('/') {
        g.to_string()
    } else {
        format!("{g}/*")
    }
}

/// An engine's trees and variants.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    pub trees: Vec<Tree>,
    /// Variant name → the trees it needs, in order.
    pub variants: Vec<(String, Vec<Want>)>,
}

impl Table {
    /// Parse the table format, one entry per line (`#` comments):
    ///
    /// ```text
    /// tree    NAME HUB|- HUB_REV|- R2_REV|- [GLOB…]
    /// note    NAME TEXT…
    /// variant NAME TREE[:GLOB,…] …
    /// ```
    pub fn parse(text: &str) -> Result<Table> {
        let mut t = Table::default();
        for (n, line) in text.lines().enumerate() {
            let line = line.split(" #").next().unwrap_or("").trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let f: Vec<&str> = line.split_whitespace().collect();
            let dash = |s: &str| (s != "-").then(|| s.to_string());
            match f[0] {
                "tree" if f.len() >= 5 => {
                    if t.tree(f[1]).is_some() {
                        bail!("line {}: tree {} twice", n + 1, f[1]);
                    }
                    t.trees.push(Tree {
                        name: f[1].into(),
                        hub: dash(f[2]),
                        revision: dash(f[3]),
                        r2: dash(f[4]),
                        globs: f[5..].iter().map(|g| g.to_string()).collect(),
                        note: None,
                    });
                }
                "note" if f.len() >= 3 => {
                    let i =
                        t.trees.iter().position(|x| x.name == f[1]).ok_or_else(|| {
                            anyhow!("line {}: note for unknown tree {}", n + 1, f[1])
                        })?;
                    let text = line
                        .splitn(3, char::is_whitespace)
                        .nth(2)
                        .unwrap_or("")
                        .trim();
                    let note = &mut t.trees[i].note;
                    *note = Some(match note.take() {
                        Some(a) => format!("{a} {text}"),
                        None => text.to_string(),
                    });
                }
                "variant" if f.len() >= 3 => {
                    let wants = f[2..]
                        .iter()
                        .map(|w| Want::parse(w))
                        .collect::<Result<Vec<_>>>()?;
                    t.variants.push((f[1].into(), wants));
                }
                _ => bail!("line {}: cannot read {line:?}", n + 1),
            }
        }
        for (v, wants) in &t.variants {
            for w in wants {
                if t.tree(&w.tree).is_none() {
                    bail!("variant {v}: unknown tree {}", w.tree);
                }
            }
        }
        Ok(t)
    }

    pub fn tree(&self, name: &str) -> Option<&Tree> {
        self.trees.iter().find(|t| t.name == name)
    }

    /// The wants of `variants` and `trees`, merged per tree in order (a
    /// whole tree absorbs its parts).
    pub fn wants(&self, variants: &[String], trees: &[String]) -> Result<Vec<Want>> {
        let mut out: Vec<Want> = Vec::new();
        let mut add = |w: Want| match out.iter_mut().find(|o| o.tree == w.tree) {
            Some(o) if o.only.is_empty() => {}
            Some(o) if w.only.is_empty() => o.only.clear(),
            Some(o) => o.only.extend(
                w.only
                    .into_iter()
                    .filter(|g| !o.only.contains(g))
                    .collect::<Vec<_>>(),
            ),
            None => out.push(w),
        };
        for v in variants {
            let (_, ws) = self.variants.iter().find(|(n, _)| n == v).ok_or_else(|| {
                let names: Vec<&str> = self.variants.iter().map(|(n, _)| n.as_str()).collect();
                anyhow!("unknown variant {v}; one of: {}", names.join(", "))
            })?;
            ws.iter().cloned().for_each(&mut add);
        }
        for s in trees {
            let w = Want::parse(s)?;
            if self.tree(&w.tree).is_none() {
                let names: Vec<&str> = self.trees.iter().map(|t| t.name.as_str()).collect();
                bail!("unknown tree {}; one of: {}", w.tree, names.join(", "));
            }
            add(w);
        }
        Ok(out)
    }
}

/// Where `fetch` (and `status --online`) takes the files from.
pub enum Origin {
    /// The Hub at each tree's pinned revision.
    Hub,
    /// R2 through presigned GETs: key → URL (and its fallback).
    Plan(BTreeMap<String, PlanUrl>),
}

/// A plan's URL for one key: `url`, and `fallback` when the plan gives one
/// (`{"url": …, "fallback": …}`, e.g. the KV cache's signed GET with the R2
/// presigned GET behind it; [`Item::fallback`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanUrl {
    pub url: String,
    pub fallback: Option<String>,
}

impl From<&str> for PlanUrl {
    fn from(u: &str) -> Self {
        Self {
            url: u.to_string(),
            fallback: None,
        }
    }
}

/// A file as recorded in a tree's `.weights.tsv`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recorded {
    pub path: String,
    pub size: u64,
    pub sha256: Option<String>,
}

/// A tree's record: where it came from and its files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub origin: String,
    pub revision: String,
    pub files: Vec<Recorded>,
}

pub const RECORD: &str = ".weights.tsv";

impl Record {
    pub fn read(tree_dir: &Path) -> Result<Option<Record>> {
        let p = tree_dir.join(RECORD);
        let text = match std::fs::read_to_string(&p) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| p.display().to_string()),
        };
        let mut r = Record {
            origin: String::new(),
            revision: String::new(),
            files: vec![],
        };
        for line in text.lines() {
            if let Some(h) = line.strip_prefix("# origin ") {
                let mut f = h.split_whitespace();
                r.origin = f.next().unwrap_or("").into();
                r.revision = f.nth(1).unwrap_or("").into(); // "# origin O revision R"
                continue;
            }
            if line.starts_with('#') || line.trim().is_empty() {
                continue;
            }
            let f: Vec<&str> = line.split('\t').collect();
            if f.len() != 3 {
                bail!("{}: cannot read {line:?}", p.display());
            }
            r.files.push(Recorded {
                path: f[0].into(),
                size: f[1]
                    .parse()
                    .with_context(|| format!("{}: {line:?}", p.display()))?,
                sha256: is_sha256(f[2]).then(|| f[2].to_ascii_lowercase()),
            });
        }
        Ok(Some(r))
    }

    /// Merge `files` into the record at `tree_dir` (a path listed again
    /// replaces its entry) and write it.
    pub fn write(tree_dir: &Path, origin: &str, revision: &str, files: &[Recorded]) -> Result<()> {
        let mut all: BTreeMap<String, Recorded> = Record::read(tree_dir)?
            .map(|r| r.files.into_iter().map(|f| (f.path.clone(), f)).collect())
            .unwrap_or_default();
        for f in files {
            all.insert(f.path.clone(), f.clone());
        }
        let mut s = format!("# origin {origin} revision {revision}\n# path\tsize\tsha256\n");
        for f in all.values() {
            let _ = writeln!(
                s,
                "{}\t{}\t{}",
                f.path,
                f.size,
                f.sha256.as_deref().unwrap_or("-")
            );
        }
        std::fs::create_dir_all(tree_dir)?;
        let p = tree_dir.join(RECORD);
        let tmp = tree_dir.join(format!("{RECORD}.tmp"));
        std::fs::write(&tmp, s)?;
        std::fs::rename(&tmp, &p).with_context(|| p.display().to_string())
    }
}

/// The files of one wanted tree from `origin`, as items under `dir`.
pub fn resolve(
    table: &Table,
    want: &Want,
    origin: &Origin,
    dir: &Path,
    http: &Http,
) -> Result<(String, Vec<Item>)> {
    let tree = table
        .tree(&want.tree)
        .ok_or_else(|| anyhow!("unknown tree {}", want.tree))?;
    let dest = dir.join(&tree.name);
    let in_tree = |p: &str| {
        (tree.globs.is_empty() || tree.globs.iter().any(|g| hf::glob(g, p)))
            && want.takes(p)
            && !p.ends_with(RECORD)
    };
    match origin {
        Origin::Hub => {
            let (Some(hub), Some(rev)) = (&tree.hub, &tree.revision) else {
                bail!(
                    "{}: in R2 only; fetch it with --plan (a presigned plan of its R2 keys)",
                    tree.name
                );
            };
            let repo = hf::Repo::parse(&format!("{hub}@{rev}"))?;
            let ep = hf::endpoint();
            let files = hf::list(http, &ep, &repo)
                .with_context(|| format!("{}: listing {hub}@{rev}", tree.name))?;
            let files: Vec<hf::File> = files.into_iter().filter(|f| in_tree(&f.path)).collect();
            Ok((rev.clone(), hf::items(&ep, &repo, &files, &dest, &[], &[])))
        }
        Origin::Plan(plan) => {
            let base = format!("weights/{}/", tree.name);
            let mut revs: BTreeMap<&str, Vec<(&str, &PlanUrl)>> = BTreeMap::new();
            for (k, u) in plan {
                if let Some(rest) = k.strip_prefix(&base)
                    && let Some((rev, path)) = rest.split_once('/')
                {
                    revs.entry(rev).or_default().push((path, u));
                }
            }
            let rev = match &tree.r2 {
                Some(r) => r.as_str(),
                None if revs.len() == 1 => *revs.keys().next().unwrap(),
                None if revs.is_empty() => bail!("{}: the plan has no key under {base}", tree.name),
                None => bail!(
                    "{}: the plan has several revisions under {base}: {:?}",
                    tree.name,
                    revs.keys()
                ),
            };
            let files = revs
                .remove(rev)
                .ok_or_else(|| anyhow!("{}: the plan has no key under {base}{rev}/", tree.name))?;
            let sums = files
                .iter()
                .filter(|(p, _)| matches!(*p, "sha256.txt" | "SHA256SUMS" | "SHA256SUMS.txt"))
                .map(|(_, u)| {
                    read_sums(http, &u.url).or_else(|e| match &u.fallback {
                        Some(f) => read_sums(http, f),
                        None => Err(e),
                    })
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect::<BTreeMap<String, String>>();
            let items = files
                .into_iter()
                .filter(|(p, _)| in_tree(p))
                .map(|(p, u)| {
                    let mut it = Item::new(Source::Url(u.url.clone()), dest.join(p), None);
                    if let Some(f) = &u.fallback {
                        it = it.with_fallback(Source::Url(f.clone()));
                    }
                    match sums.get(p) {
                        Some(h) => it.with_sha256(h.clone()),
                        None => it,
                    }
                })
                .collect();
            Ok((rev.to_string(), items))
        }
    }
}

/// `sha256sum` lines (`HEX  path`, `HEX *path`).
fn read_sums(http: &Http, url: &str) -> Result<Vec<(String, String)>> {
    let mut s = String::new();
    http.get(url, None)?
        .into_reader()
        .take(16 << 20)
        .read_to_string(&mut s)
        .with_context(|| redact(url).to_string())?;
    Ok(parse_sums(&s))
}

pub fn parse_sums(s: &str) -> Vec<(String, String)> {
    s.lines()
        .filter_map(|l| {
            let (h, p) = l.trim().split_once(char::is_whitespace)?;
            let p = p
                .trim_start()
                .trim_start_matches('*')
                .trim_start_matches("./");
            is_sha256(h).then(|| (p.to_string(), h.to_ascii_lowercase()))
        })
        .collect()
}

/// Read a plan from a file, `-` or an http(s) URL: a JSON object of R2 keys
/// to presigned GET URLs, or to `{"url": URL, "fallback": URL}`. Its URLs
/// are credentials: nothing prints them.
pub fn read_plan_map(src: &str, http: &Http) -> Result<BTreeMap<String, PlanUrl>> {
    let text = if src.starts_with("http://") || src.starts_with("https://") {
        let mut s = String::new();
        http.get(src, None)?
            .into_reader()
            .take(64 << 20)
            .read_to_string(&mut s)
            .with_context(|| format!("plan {}", redact(src)))?;
        s
    } else if src == "-" {
        let mut s = String::new();
        std::io::stdin().read_to_string(&mut s)?;
        s
    } else {
        std::fs::read_to_string(src).with_context(|| format!("plan {src}"))?
    };
    let v: serde_json::Value = serde_json::from_str(&text).context("plan: not JSON")?;
    let obj = v
        .as_object()
        .ok_or_else(|| anyhow!("plan: expected an object of R2 keys to URLs"))?;
    obj.iter()
        .map(|(k, u)| {
            let s = |v: Option<&serde_json::Value>| v.and_then(|v| v.as_str()).map(str::to_string);
            let p = match u {
                serde_json::Value::String(u) => PlanUrl::from(u.as_str()),
                serde_json::Value::Object(o) => PlanUrl {
                    url: s(o.get("url"))
                        .ok_or_else(|| anyhow!("plan: {k}: `url` is not a string"))?,
                    fallback: match o.get("fallback") {
                        None | Some(serde_json::Value::Null) => None,
                        f => Some(
                            s(f).ok_or_else(|| anyhow!("plan: {k}: `fallback` is not a string"))?,
                        ),
                    },
                },
                _ => bail!("plan: {k}: expected a URL string or {{\"url\", \"fallback\"}}"),
            };
            Ok((k.clone(), p))
        })
        .collect()
}

fn gb(b: u64) -> String {
    format!("{:.2} GB", b as f64 / 1e9)
}

/// The arguments of [`run`].
#[derive(Debug, Default)]
struct Args {
    cmd: String,
    variants: Vec<String>,
    trees: Vec<String>,
    dir: Option<PathBuf>,
    plan: Option<String>,
    online: bool,
    jobs: Option<usize>,
    dry_run: bool,
    progress: Option<u64>,
}

fn usage(prog: &str) -> String {
    format!(
        "usage:
  {prog} weights [status] [--variant V]… [--tree TREE[:SUB,…]]… [--dir DIR] [--online]
  {prog} weights fetch    [--variant V]… [--tree …]… [--dir DIR] [--plan FILE|URL] [-j N] [--dry-run]
  {prog} weights verify   [--variant V]… [--tree …]… [--dir DIR]
  {prog} weights list

status reads the trees' records (no network; --online lists the source);
fetch takes the Hub (HF_TOKEN for gated repos) or, with --plan, R2 through a
presigned plan (a JSON object of R2 keys to URLs); verify checks every
recorded file's size and SHA-256. DIR: --dir, else $WEIGHTS_DIR, else weights."
    )
}

fn parse_args(prog: &str, args: &[String]) -> Result<Args> {
    let mut a = Args {
        cmd: "status".into(),
        ..Default::default()
    };
    let mut it = args.iter().peekable();
    if let Some(c) = it.peek()
        && !c.starts_with('-')
    {
        a.cmd = c.to_string();
        it.next();
    }
    while let Some(arg) = it.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f, Some(v.to_string())),
            _ => (arg.as_str(), None),
        };
        let mut val = |name: &str| -> Result<String> {
            inline
                .clone()
                .or_else(|| it.next().cloned())
                .ok_or_else(|| anyhow!("{name} needs a value\n{}", usage(prog)))
        };
        match flag {
            "--variant" | "-v" => a.variants.push(val(flag)?),
            "--tree" | "-t" => a.trees.push(val(flag)?),
            "--dir" | "-d" => a.dir = Some(val(flag)?.into()),
            "--plan" => a.plan = Some(val(flag)?),
            "--jobs" | "-j" => a.jobs = Some(val(flag)?.parse().context("-j")?),
            "--progress" => a.progress = Some(val(flag)?.parse().context("--progress")?),
            "--online" => a.online = true,
            "--dry-run" | "-n" => a.dry_run = true,
            "--help" | "-h" => a.cmd = "help".into(),
            _ => bail!("{prog} weights: unknown argument {arg}\n{}", usage(prog)),
        }
    }
    Ok(a)
}

/// The `ENGINE weights` subcommand. `prog` names the engine in messages;
/// `args` are the arguments after `weights`. Returns the process exit code
/// (1: `verify` found a bad file or `status` a missing one).
pub fn run(prog: &str, args: &[String], table: &Table) -> Result<i32> {
    let a = parse_args(prog, args)?;
    let dir = a
        .dir
        .clone()
        .or_else(|| {
            std::env::var_os("WEIGHTS_DIR")
                .filter(|d| !d.is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| PathBuf::from("weights"));
    let wants = table.wants(&a.variants, &a.trees)?;
    match a.cmd.as_str() {
        "help" => {
            println!("{}", usage(prog));
            Ok(0)
        }
        "list" => {
            print!("{}", list(table));
            Ok(0)
        }
        "status" => {
            let wants = if wants.is_empty() {
                fetched(table, &dir)
            } else {
                wants
            };
            if wants.is_empty() {
                println!(
                    "{}: no tree fetched yet; name one with --variant or --tree ({prog} weights list)",
                    dir.display()
                );
                return Ok(0);
            }
            let src = if a.online {
                Some(Sources::new(&a)?)
            } else {
                None
            };
            let (text, missing) = status(table, &wants, &dir, src.as_ref())?;
            print!("{text}");
            Ok(i32::from(missing))
        }
        "fetch" => {
            if wants.is_empty() {
                bail!(
                    "{prog} weights fetch: name what to fetch with --variant or --tree ({prog} weights list)"
                );
            }
            fetch_trees(table, &wants, &dir, &Sources::new(&a)?, &a)?;
            Ok(0)
        }
        "verify" => {
            let wants = if wants.is_empty() {
                fetched(table, &dir)
            } else {
                wants
            };
            let (text, bad) = verify(table, &wants, &dir)?;
            print!("{text}");
            Ok(i32::from(bad))
        }
        c => bail!("{prog} weights: unknown command {c}\n{}", usage(prog)),
    }
}

/// Where each tree comes from: R2 when the plan has it, else the Hub.
pub struct Sources {
    plan: Option<Origin>,
    /// Carries the Hub token (`HF_TOKEN`).
    hub: Http,
    /// No extra headers: a presigned URL is its own authorization and S3
    /// refuses a second one.
    plain: Http,
}

impl Sources {
    fn new(a: &Args) -> Result<Sources> {
        let plain = Http::from_env(Duration::from_secs(20));
        let plan = match &a.plan {
            Some(p) => Some(Origin::Plan(read_plan_map(p, &plain)?)),
            None => None,
        };
        Ok(Sources {
            plan,
            hub: plain.clone().with_headers(hf::token_headers()?),
            plain,
        })
    }

    /// `(origin, client, "r2" | "hub")` for `tree`, or why it is skipped.
    fn pick(&self, tree: &Tree) -> std::result::Result<(&Origin, &Http, &'static str), String> {
        if let Some(o @ Origin::Plan(plan)) = &self.plan {
            let base = format!("weights/{}/", tree.name);
            if plan.keys().any(|k| k.starts_with(&base)) {
                return Ok((o, &self.plain, "r2"));
            }
        }
        if tree.hub.is_some() {
            return Ok((&Origin::Hub, &self.hub, "hub"));
        }
        Err(if self.plan.is_some() {
            "R2 only, and not in the plan".to_string()
        } else {
            "R2 only: fetch it with --plan (a presigned plan of its R2 keys)".to_string()
        })
    }
}

/// The trees under `dir` that have a record, in table order.
fn fetched(table: &Table, dir: &Path) -> Vec<Want> {
    table
        .trees
        .iter()
        .filter(|t| dir.join(&t.name).join(RECORD).is_file())
        .map(|t| Want {
            tree: t.name.clone(),
            only: vec![],
        })
        .collect()
}

/// The table, for `weights list`.
pub fn list(table: &Table) -> String {
    let mut s = String::from("trees (DIR/<tree>/):\n");
    for t in &table.trees {
        let hub = match (&t.hub, &t.revision) {
            (Some(h), Some(r)) => format!("{h}@{}", &r[..r.len().min(12)]),
            _ => "R2 only".into(),
        };
        let _ = writeln!(s, "  {:<34} {hub}", t.name);
        if let Some(n) = &t.note {
            let _ = writeln!(s, "  {:<34}   {n}", "");
        }
    }
    s.push_str("variants:\n");
    for (v, ws) in &table.variants {
        let ws: Vec<String> = ws
            .iter()
            .map(|w| {
                if w.only.is_empty() {
                    w.tree.clone()
                } else {
                    format!("{}:{}", w.tree, w.only.join(","))
                }
            })
            .collect();
        let _ = writeln!(s, "  {v:<20} {}", ws.join(" "));
    }
    s
}

/// The items a want's record lists, under `dir`.
fn recorded_items(want: &Want, rec: &Record, dir: &Path) -> Vec<Item> {
    rec.files
        .iter()
        .filter(|f| want.takes(&f.path))
        .map(|f| {
            let it = Item::new(
                Source::Path(PathBuf::new()),
                dir.join(&want.tree).join(&f.path),
                Some(f.size),
            );
            match &f.sha256 {
                Some(h) => it.with_sha256(h.clone()),
                None => it,
            }
        })
        .collect()
}

/// A report of what is on disk; `true` when something is missing.
pub fn status(
    table: &Table,
    wants: &[Want],
    dir: &Path,
    sources: Option<&Sources>,
) -> Result<(String, bool)> {
    let chunk = Options::default().chunk;
    let mut s = String::new();
    let mut missing_any = false;
    let (mut need_all, mut have_all) = (0u64, 0u64);
    for w in wants {
        let tree = table.tree(&w.tree).unwrap();
        let label = if w.only.is_empty() {
            w.tree.clone()
        } else {
            format!("{} ({})", w.tree, w.only.join(","))
        };
        let (items, from) = match sources {
            Some(srcs) => {
                let (o, http, src) = match srcs.pick(tree) {
                    Ok(p) => p,
                    Err(why) => {
                        let _ = writeln!(s, "{label}: skipped ({why})");
                        continue;
                    }
                };
                let (rev, items) = resolve(table, w, o, dir, http)?;
                (
                    items,
                    format!("listed from {src} @ {}", &rev[..rev.len().min(12)]),
                )
            }
            None => match Record::read(&dir.join(&w.tree))? {
                Some(r) => (
                    recorded_items(w, &r, dir),
                    format!(
                        "fetched from {} @ {}",
                        r.origin,
                        &r.revision[..r.revision.len().min(12)]
                    ),
                ),
                None => {
                    missing_any = true;
                    let _ = writeln!(
                        s,
                        "{label}: not fetched (no record; `weights status --online` lists the source)"
                    );
                    if let Some(n) = &tree.note {
                        let _ = writeln!(s, "  note: {n}");
                    }
                    continue;
                }
            },
        };
        let (mut present, mut partial, mut absent, mut wrong) = (0, 0, 0, 0);
        let (mut need, mut have) = (0u64, 0u64);
        let mut lines = String::new();
        for it in &items {
            let size = it.size.unwrap_or(0);
            need += size;
            let st = local_state(it, chunk);
            let rel = it
                .dest
                .strip_prefix(dir.join(&w.tree))
                .unwrap_or(&it.dest)
                .display();
            match st {
                Local::Present => {
                    present += 1;
                    have += size;
                }
                Local::Partial { bytes } => {
                    partial += 1;
                    have += bytes;
                    let _ = writeln!(lines, "    partial  {rel} ({} of {})", gb(bytes), gb(size));
                }
                Local::WrongSize { bytes } => {
                    wrong += 1;
                    let _ = writeln!(lines, "    size     {rel} ({bytes} B, want {size} B)");
                }
                Local::Missing => {
                    absent += 1;
                    let _ = writeln!(lines, "    missing  {rel} ({})", gb(size));
                }
            }
        }
        need_all += need;
        have_all += have;
        missing_any |= partial + absent + wrong > 0;
        let state = if partial + absent + wrong == 0 {
            "complete"
        } else {
            "incomplete"
        };
        let _ = writeln!(
            s,
            "{label}: {state}, {present} of {} files, {} of {} ({from})",
            items.len(),
            gb(have),
            gb(need)
        );
        s.push_str(&lines);
        if let Some(n) = &tree.note {
            let _ = writeln!(s, "  note: {n}");
        }
    }
    if need_all > have_all {
        let free = crate::free_space(dir)
            .map(gb)
            .unwrap_or_else(|_| "?".into());
        let _ = writeln!(
            s,
            "still to fetch {} into {} ({free} free)",
            gb(need_all - have_all),
            dir.display()
        );
    }
    Ok((s, missing_any))
}

/// Fetch every wanted tree (R2 trees through the plan, the rest from the
/// Hub), then record each.
fn fetch_trees(
    table: &Table,
    wants: &[Want],
    dir: &Path,
    sources: &Sources,
    a: &Args,
) -> Result<()> {
    // per source: the items and, per tree, (tree, revision, range of items)
    type Group = (Vec<Item>, Vec<(String, String, std::ops::Range<usize>)>);
    let mut groups: BTreeMap<&'static str, (Group, &Http)> = BTreeMap::new();
    for w in wants {
        let tree = table
            .tree(&w.tree)
            .ok_or_else(|| anyhow!("unknown tree {}", w.tree))?;
        let (o, http, src) = match sources.pick(tree) {
            Ok(p) => p,
            Err(why) => {
                eprintln!("{}: skipped ({why})", w.tree);
                continue;
            }
        };
        let (rev, items) = resolve(table, w, o, dir, http)?;
        if items.is_empty() {
            bail!("{}: no file of the {src} tree matches", w.tree);
        }
        let ((all, per), _) = groups.entry(src).or_insert(((vec![], vec![]), http));
        let n = all.len();
        all.extend(items);
        per.push((w.tree.clone(), rev, n..all.len()));
    }
    if groups.is_empty() {
        bail!("nothing to fetch");
    }
    for (src, ((all, per), http)) in groups {
        let known: u64 = all.iter().filter_map(|i| i.size).sum();
        eprintln!(
            "{} files from {src}{} into {}",
            all.len(),
            if all.iter().all(|i| i.size.is_some()) {
                format!(", {}", gb(known))
            } else {
                String::new()
            },
            dir.display()
        );
        let mut opts = Options {
            headers: http.headers().clone(),
            ..Options::default()
        };
        if let Some(j) = a.jobs {
            opts.jobs = j.max(1);
        }
        if let Some(p) = a.progress {
            opts.progress_s = p;
        }
        if a.dry_run {
            if all.iter().all(|i| i.size.is_some())
                && let Err(e) = check_space(&all, opts.chunk, 0)
            {
                println!("no room: {e}");
            }
            for it in &all {
                let tag = match local_state(it, opts.chunk) {
                    Local::Present => "present",
                    Local::Partial { .. } => "partial",
                    Local::WrongSize { .. } => "size",
                    Local::Missing => "missing",
                };
                let size = it.size.map(|s| s.to_string()).unwrap_or_else(|| "?".into());
                println!("{tag:<8} {size} {}", it.dest.display());
            }
            continue;
        }
        let stats = fetch(&all, &opts)?;
        eprintln!(
            "{} files ({} already there), moved {} in {:.0} s ({:.2} GB/s)",
            stats.files,
            stats.skipped,
            gb(stats.moved_bytes),
            stats.seconds,
            stats.rate_gbps()
        );
        for (tree, rev, r) in per {
            let tree_dir = dir.join(&tree);
            let files: Vec<Recorded> = all[r]
                .iter()
                .map(|it| Recorded {
                    path: it
                        .dest
                        .strip_prefix(&tree_dir)
                        .unwrap_or(&it.dest)
                        .to_string_lossy()
                        .into_owned(),
                    size: std::fs::metadata(&it.dest).map(|m| m.len()).unwrap_or(0),
                    sha256: it.sha256.clone(),
                })
                .collect();
            Record::write(&tree_dir, src, &rev, &files)?;
        }
    }
    Ok(())
}

/// Check every recorded file's size and, when recorded, SHA-256; `true` when
/// one is wrong or missing.
pub fn verify(table: &Table, wants: &[Want], dir: &Path) -> Result<(String, bool)> {
    let mut s = String::new();
    let mut bad = false;
    for w in wants {
        let _ = table
            .tree(&w.tree)
            .ok_or_else(|| anyhow!("unknown tree {}", w.tree))?;
        let Some(rec) = Record::read(&dir.join(&w.tree))? else {
            bad = true;
            let _ = writeln!(
                s,
                "{}: no record (not fetched with `weights fetch`)",
                w.tree
            );
            continue;
        };
        let items = recorded_items(w, &rec, dir);
        let (mut ok, mut hashed) = (0, 0);
        for it in &items {
            let rel = it
                .dest
                .strip_prefix(dir.join(&w.tree))
                .unwrap_or(&it.dest)
                .display()
                .to_string();
            match std::fs::metadata(&it.dest) {
                Ok(m) if Some(m.len()) == it.size => {}
                Ok(m) => {
                    bad = true;
                    let _ = writeln!(
                        s,
                        "  size     {rel}: {} B, recorded {} B",
                        m.len(),
                        it.size.unwrap_or(0)
                    );
                    continue;
                }
                Err(_) => {
                    bad = true;
                    let _ = writeln!(s, "  missing  {rel}");
                    continue;
                }
            }
            if let Some(h) = &it.sha256 {
                let got = sha256_file(&it.dest)?;
                hashed += 1;
                if &got != h {
                    bad = true;
                    let _ = writeln!(s, "  sha256   {rel}: {got}, recorded {h}");
                    continue;
                }
            }
            ok += 1;
        }
        let _ = writeln!(
            s,
            "{}: {ok} of {} files good ({hashed} by SHA-256, the rest by size)",
            w.tree,
            items.len()
        );
    }
    Ok((s, bad))
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "
# test table
tree base  o/base  abc  abc  text_encoder/* vae/* model_index.json
tree conv  -       -    r1
note conv  converted with convert.py
tree lora  o/lora  def  -
variant v1  base
variant v2  lora base:text_encoder,vae
";

    #[test]
    fn table_parses_and_merges_wants() {
        let t = Table::parse(T).unwrap();
        assert_eq!(t.trees.len(), 3);
        assert_eq!(
            t.tree("conv").unwrap().note.as_deref(),
            Some("converted with convert.py")
        );
        assert_eq!(t.tree("conv").unwrap().hub, None);
        let w = t.wants(&["v2".into()], &[]).unwrap();
        assert_eq!(w[1].only, vec!["text_encoder/*", "vae/*"]);
        // a whole tree absorbs a part of it
        let w = t.wants(&["v2".into(), "v1".into()], &[]).unwrap();
        assert!(w.iter().find(|w| w.tree == "base").unwrap().only.is_empty());
        assert!(t.wants(&["nope".into()], &[]).is_err());
        assert!(t.wants(&[], &["nope".into()]).is_err());
        assert!(Table::parse("variant x missing").is_err());
        assert!(list(&t).contains("R2 only"));
    }

    #[test]
    fn plan_values_are_urls_or_url_and_fallback() {
        let f = std::env::temp_dir().join(format!("weights-plan-{}.json", std::process::id()));
        std::fs::write(
            &f,
            r#"{"a": "https://x/a?s", "b": {"url": "https://c/b?sig", "fallback": "https://x/b?s"},
                "c": {"url": "https://c/c", "fallback": null}}"#,
        )
        .unwrap();
        let http = Http::from_env(Duration::from_secs(5));
        let m = read_plan_map(f.to_str().unwrap(), &http).unwrap();
        assert_eq!(m["a"], PlanUrl::from("https://x/a?s"));
        assert_eq!(m["b"].fallback.as_deref(), Some("https://x/b?s"));
        assert_eq!(m["c"], PlanUrl::from("https://c/c"));
        for bad in [
            r#"{"a": 1}"#,
            r#"{"a": {"fallback": "u"}}"#,
            r#"{"a": {"url": "u", "fallback": 2}}"#,
        ] {
            std::fs::write(&f, bad).unwrap();
            assert!(read_plan_map(f.to_str().unwrap(), &http).is_err(), "{bad}");
        }
        let _ = std::fs::remove_file(&f);
    }

    #[test]
    fn plan_resolves_one_revision_with_sums() {
        let t = Table::parse(T).unwrap();
        let mut plan = BTreeMap::new();
        plan.insert(
            "weights/conv/r1/a.safetensors".to_string(),
            PlanUrl {
                url: "https://x/a?sig".to_string(),
                fallback: Some("https://y/a?sig".to_string()),
            },
        );
        plan.insert(
            "weights/conv/r0/old.safetensors".to_string(),
            PlanUrl::from("https://x/old"),
        );
        plan.insert(
            "weights/lora/v/l.safetensors".to_string(),
            PlanUrl::from("https://x/l"),
        );
        let http = Http::from_env(Duration::from_secs(5));
        let (rev, items) = resolve(
            &t,
            &Want::parse("conv").unwrap(),
            &Origin::Plan(plan.clone()),
            Path::new("/w"),
            &http,
        )
        .unwrap();
        assert_eq!(rev, "r1");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].dest, Path::new("/w/conv/a.safetensors"));
        assert_eq!(
            items[0].fallback,
            Some(Source::Url("https://y/a?sig".to_string()))
        );
        let (rev, _) = resolve(
            &t,
            &Want::parse("lora").unwrap(),
            &Origin::Plan(plan),
            Path::new("/w"),
            &http,
        )
        .unwrap();
        assert_eq!(rev, "v");
        assert!(
            resolve(
                &t,
                &Want::parse("conv").unwrap(),
                &Origin::Hub,
                Path::new("/w"),
                &http
            )
            .is_err()
        );
        assert_eq!(
            parse_sums(
                "ABC  x\n0123456789abcdef0123456789abcdef0123456789abcdef0123456789ABCDEF *./d/f.bin\n"
            ),
            vec![(
                "d/f.bin".to_string(),
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string()
            )]
        );
    }
}
