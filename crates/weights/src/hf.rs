//! Hugging Face Hub repos as [`Item`]s.
//!
//! [`list`] reads a repo's file tree at a revision from the Hub API
//! (`/api/{models|datasets|spaces}/REPO/tree/REV?recursive=true`, following
//! its `Link: rel="next"` pages); [`items`] turns the files that match the
//! include patterns into `resolve` URLs with their sizes and, for LFS files,
//! the SHA-256 the Hub records (`lfs.oid`), which [`crate::fetch`] checks
//! before the rename. Small non-LFS files carry only a git blob id, so they
//! are fetched by size alone.
//!
//! A token comes from `HF_TOKEN` (or `HUGGING_FACE_HUB_TOKEN`) through
//! [`token_headers`] and travels as a header, so it never appears in a URL,
//! a log line or an error. `HF_ENDPOINT` replaces `https://huggingface.co`.

use crate::{Headers, Http, Item, Source, is_sha256};
use anyhow::{Context, Result, anyhow, bail};
use std::io::Read;
use std::path::Path;

/// What kind of repo: the Hub's API and URL paths differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Model,
    Dataset,
    Space,
}

/// A repo at a revision (`main` by default).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Repo {
    pub kind: Kind,
    /// `owner/name`.
    pub id: String,
    pub revision: String,
}

impl Repo {
    /// `owner/name[@rev]`, with an optional `datasets/` or `spaces/` prefix.
    pub fn parse(s: &str) -> Result<Repo> {
        let (kind, rest) = if let Some(r) = s.strip_prefix("datasets/") {
            (Kind::Dataset, r)
        } else if let Some(r) = s.strip_prefix("spaces/") {
            (Kind::Space, r)
        } else {
            (Kind::Model, s.strip_prefix("models/").unwrap_or(s))
        };
        let (id, revision) = match rest.split_once('@') {
            Some((id, rev)) if !rev.is_empty() => (id, rev),
            Some(_) => bail!("{s}: empty revision after @"),
            None => (rest, "main"),
        };
        let parts: Vec<&str> = id.split('/').collect();
        if parts.len() != 2 || parts.iter().any(|p| p.is_empty()) {
            bail!("{s}: expected owner/name[@revision]");
        }
        Ok(Repo {
            kind,
            id: id.to_string(),
            revision: revision.to_string(),
        })
    }

    fn api_kind(&self) -> &'static str {
        match self.kind {
            Kind::Model => "models",
            Kind::Dataset => "datasets",
            Kind::Space => "spaces",
        }
    }

    /// The URL prefix of `resolve` links (models have none).
    fn url_kind(&self) -> &'static str {
        match self.kind {
            Kind::Model => "",
            Kind::Dataset => "datasets/",
            Kind::Space => "spaces/",
        }
    }

    /// The first page of the recursive tree listing.
    pub fn tree_url(&self, endpoint: &str) -> String {
        format!(
            "{endpoint}/api/{}/{}/tree/{}?recursive=true",
            self.api_kind(),
            self.id,
            encode(&self.revision)
        )
    }

    /// The download URL of `path` at this revision.
    pub fn resolve_url(&self, endpoint: &str, path: &str) -> String {
        let path: Vec<String> = path.split('/').map(encode).collect();
        format!(
            "{endpoint}/{}{}/resolve/{}/{}",
            self.url_kind(),
            self.id,
            encode(&self.revision),
            path.join("/")
        )
    }
}

/// One file of a repo.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct File {
    /// The path inside the repo, `/`-separated.
    pub path: String,
    pub size: u64,
    /// The SHA-256 of an LFS file (lowercase hex); `None` for a git file.
    pub sha256: Option<String>,
}

/// `HF_ENDPOINT` without a trailing slash, else `https://huggingface.co`.
pub fn endpoint() -> String {
    std::env::var("HF_ENDPOINT")
        .ok()
        .filter(|e| !e.trim().is_empty())
        .map(|e| e.trim().trim_end_matches('/').to_string())
        .unwrap_or_else(|| "https://huggingface.co".to_string())
}

/// `Authorization: Bearer $HF_TOKEN` (or `HUGGING_FACE_HUB_TOKEN`) when set.
pub fn token_headers() -> Result<Headers> {
    let mut h = Headers::default();
    if let Some(t) = ["HF_TOKEN", "HUGGING_FACE_HUB_TOKEN"]
        .iter()
        .filter_map(|k| std::env::var(k).ok())
        .map(|t| t.trim().to_string())
        .find(|t| !t.is_empty())
    {
        h.add("Authorization", &format!("Bearer {t}"))
            .context("HF_TOKEN")?;
    }
    Ok(h)
}

/// Every file of `repo` at its revision. `http` should carry the token
/// headers for a gated or private repo.
pub fn list(http: &Http, endpoint: &str, repo: &Repo) -> Result<Vec<File>> {
    let mut url = Some(repo.tree_url(endpoint));
    let mut files = Vec::new();
    let mut pages = 0;
    while let Some(u) = url.take() {
        pages += 1;
        if pages > 10_000 {
            bail!("{}: more than 10000 tree pages", repo.id);
        }
        let resp = http
            .get(&u, None)
            .with_context(|| format!("listing {}@{}", repo.id, repo.revision))?;
        url = resp.header("Link").and_then(next_link);
        let mut body = String::new();
        resp.into_reader()
            .take(256 << 20)
            .read_to_string(&mut body)?;
        files.extend(parse_tree(&body).with_context(|| format!("listing {}", repo.id))?);
    }
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(files)
}

/// The files of one tree page (directories are skipped).
pub fn parse_tree(json: &str) -> Result<Vec<File>> {
    let v: serde_json::Value = serde_json::from_str(json)?;
    let entries = v
        .as_array()
        .ok_or_else(|| anyhow!("the tree is not a list"))?;
    let mut out = Vec::new();
    for e in entries {
        if e.get("type").and_then(|t| t.as_str()) != Some("file") {
            continue;
        }
        let path = e
            .get("path")
            .and_then(|p| p.as_str())
            .ok_or_else(|| anyhow!("a tree entry without a path"))?;
        if path
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..")
        {
            bail!("{path}: not a plain relative path");
        }
        let lfs = e.get("lfs").filter(|l| l.is_object());
        let size = lfs
            .and_then(|l| l.get("size"))
            .or_else(|| e.get("size"))
            .and_then(|s| s.as_u64())
            .ok_or_else(|| anyhow!("{path}: no size"))?;
        let sha256 = lfs
            .and_then(|l| l.get("oid"))
            .and_then(|o| o.as_str())
            .map(|o| o.strip_prefix("sha256:").unwrap_or(o).to_ascii_lowercase())
            .filter(|o| is_sha256(o));
        out.push(File {
            path: path.to_string(),
            size,
            sha256,
        });
    }
    Ok(out)
}

/// The `rel="next"` target of a `Link` header.
fn next_link(h: &str) -> Option<String> {
    h.split(',').find_map(|part| {
        let (url, params) = part.split_once(';')?;
        params
            .split(';')
            .any(|p| {
                let p = p.trim().replace(' ', "");
                p == "rel=\"next\"" || p == "rel=next"
            })
            .then(|| {
                url.trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>')
                    .to_string()
            })
    })
}

/// Items for the files matching any of `include` (all files when empty) and
/// none of `exclude`, each at `dest/<path>`.
pub fn items(
    endpoint: &str,
    repo: &Repo,
    files: &[File],
    dest: &Path,
    include: &[String],
    exclude: &[String],
) -> Vec<Item> {
    files
        .iter()
        .filter(|f| include.is_empty() || include.iter().any(|g| glob(g, &f.path)))
        .filter(|f| !exclude.iter().any(|g| glob(g, &f.path)))
        .map(|f| {
            let it = Item::new(
                Source::Url(repo.resolve_url(endpoint, &f.path)),
                dest.join(&f.path),
                Some(f.size),
            );
            match &f.sha256 {
                Some(h) => it.with_sha256(h.clone()),
                None => it,
            }
        })
        .collect()
}

/// `huggingface_hub`'s `allow_patterns` rule (`fnmatch`): `*` and `?` match
/// any characters, `/` included, so `transformer/*` takes the whole subtree
/// and `*.safetensors` every depth. A pattern ending in `/` means everything
/// under that folder.
pub fn glob(pattern: &str, path: &str) -> bool {
    let owned;
    let pattern = if pattern.ends_with('/') {
        owned = format!("{pattern}*");
        owned.as_str()
    } else {
        pattern
    };
    let (p, s): (Vec<char>, Vec<char>) = (pattern.chars().collect(), path.chars().collect());
    let (mut pi, mut si) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while si < s.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == s[si]) {
            pi += 1;
            si += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, si));
            pi += 1;
        } else if let Some((sp, ss)) = star {
            pi = sp + 1;
            si = ss + 1;
            star = Some((sp, ss + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

/// Percent-encode one URL path segment (RFC 3986 unreserved bytes kept).
fn encode(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for b in seg.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repos_parse() {
        let r = Repo::parse("Wan-AI/Wan2.1-T2V-1.3B-Diffusers@refs/pr/3").unwrap();
        assert_eq!(r.kind, Kind::Model);
        assert_eq!(r.revision, "refs/pr/3");
        assert_eq!(
            r.tree_url("https://hf.co"),
            "https://hf.co/api/models/Wan-AI/Wan2.1-T2V-1.3B-Diffusers/tree/refs%2Fpr%2F3?recursive=true"
        );
        assert_eq!(
            r.resolve_url("https://hf.co", "vae/a b.json"),
            "https://hf.co/Wan-AI/Wan2.1-T2V-1.3B-Diffusers/resolve/refs%2Fpr%2F3/vae/a%20b.json"
        );
        let d = Repo::parse("datasets/o/n").unwrap();
        assert_eq!(d.revision, "main");
        assert!(
            d.resolve_url("e", "x")
                .starts_with("e/datasets/o/n/resolve/main/")
        );
        assert!(Repo::parse("noslash").is_err());
        assert!(Repo::parse("a/b/c").is_err());
        assert!(Repo::parse("a/b@").is_err());
    }

    #[test]
    fn globs_follow_fnmatch() {
        assert!(glob("*.safetensors", "transformer/x.safetensors"));
        assert!(glob("transformer/*", "transformer/a/b.bin"));
        assert!(glob("vae/", "vae/config.json"));
        assert!(!glob("vae/", "vae_fast/config.json"));
        assert!(glob("model_index.json", "model_index.json"));
        assert!(!glob("model_index.json", "a/model_index.json"));
        assert!(glob(
            "diffusion_pytorch_model-0000?-of-*",
            "diffusion_pytorch_model-00002-of-00003"
        ));
        assert!(!glob("*.bin", "x.safetensors"));
    }

    #[test]
    fn tree_pages_parse() {
        let sha = "a".repeat(64);
        let page = format!(
            r#"[{{"type":"directory","oid":"1","size":0,"path":"vae"}},
               {{"type":"file","oid":"2","size":12,"path":"vae/config.json"}},
               {{"type":"file","oid":"3","size":134,"path":"vae/w.safetensors",
                 "lfs":{{"oid":"{sha}","size":5000000000,"pointerSize":134}}}}]"#
        );
        let f = parse_tree(&page).unwrap();
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].sha256, None);
        assert_eq!(f[0].size, 12);
        assert_eq!(f[1].size, 5_000_000_000);
        assert_eq!(f[1].sha256.as_deref(), Some(sha.as_str()));
        assert!(parse_tree(r#"[{"type":"file","size":1,"path":"../x"}]"#).is_err());
    }

    #[test]
    fn link_headers() {
        assert_eq!(
            next_link(r#"<https://h/api/x?cursor=abc>; rel="next""#).as_deref(),
            Some("https://h/api/x?cursor=abc")
        );
        assert_eq!(next_link(r#"<https://h/p>; rel="prev""#), None);
    }
}
