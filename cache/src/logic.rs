//! The Worker's pure parts, tested natively (`cargo test`): signatures,
//! `Range` headers, the pieces a range covers and their keys.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

/// The message a URL signs: `GET\n<key>\n<exp>`, with `\n<size>\n<etag>` when
/// the URL names the object's version (then the Worker reads no head).
pub fn message(key: &str, exp: &str, version: Option<(&str, &str)>) -> String {
    match version {
        Some((size, etag)) => format!("GET\n{key}\n{exp}\n{size}\n{etag}"),
        None => format!("GET\n{key}\n{exp}"),
    }
}

fn mac(secret: &str) -> Hmac<Sha256> {
    Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key length")
}

/// HMAC-SHA256 of `message(..)` in hex (`scripts/cache/plan.py` signs the same).
pub fn sign(secret: &str, key: &str, exp: &str, version: Option<(&str, &str)>) -> String {
    let mut m = mac(secret);
    m.update(message(key, exp, version).as_bytes());
    hex::encode(m.finalize().into_bytes())
}

/// Whether `sig` (hex) signs `message(..)`; compared in constant time.
pub fn verify(
    secret: &str,
    sig: &str,
    key: &str,
    exp: &str,
    version: Option<(&str, &str)>,
) -> bool {
    let Ok(sig) = hex::decode(sig) else {
        return false;
    };
    let mut m = mac(secret);
    m.update(message(key, exp, version).as_bytes());
    m.verify_slice(&sig).is_ok()
}

#[derive(Debug, PartialEq, Eq)]
pub enum Range {
    /// No `Range` header: the whole object.
    All,
    /// `[start, end]`, inclusive.
    Bytes(u64, u64),
    /// A header that cannot be served (416).
    Bad,
}

/// A `Range: bytes=…` header against a `size`-byte object.
pub fn parse_range(h: Option<&str>, size: u64) -> Range {
    let Some(h) = h else { return Range::All };
    let Some(spec) = h.trim().strip_prefix("bytes=") else {
        return Range::Bad;
    };
    let Some((a, b)) = spec.split_once('-') else {
        return Range::Bad;
    };
    let num = |s: &str| {
        (!s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
            .then(|| s.parse::<u64>().ok())
            .flatten()
    };
    let (a, b) = match (a.is_empty(), b.is_empty()) {
        (true, true) => return Range::Bad,
        (true, false) => {
            let Some(n) = num(b) else { return Range::Bad };
            if n == 0 {
                return Range::Bad;
            }
            (size.saturating_sub(n), size.wrapping_sub(1))
        }
        (false, _) => {
            let Some(a) = num(a) else { return Range::Bad };
            let e = if b.is_empty() {
                size.wrapping_sub(1)
            } else {
                match num(b) {
                    Some(e) => e.min(size.wrapping_sub(1)),
                    None => return Range::Bad,
                }
            };
            (a, e)
        }
    };
    if size == 0 || a > b || a >= size {
        return Range::Bad;
    }
    Range::Bytes(a, b)
}

/// One piece of an object a range touches: piece `index` is `len` bytes at
/// `off`; this range wants `take` bytes of it from `skip`.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct Piece {
    pub index: u64,
    pub off: u64,
    pub len: u64,
    pub skip: u64,
    pub take: u64,
}

impl Piece {
    pub fn whole(&self) -> bool {
        self.skip == 0 && self.take == self.len
    }
}

/// The `chunk`-byte pieces of a `size`-byte object that `[a, b]` covers.
pub fn pieces(a: u64, b: u64, size: u64, chunk: u64) -> Vec<Piece> {
    (a / chunk..=b / chunk)
        .map(|index| {
            let off = index * chunk;
            let len = chunk.min(size - off);
            let s = a.max(off);
            let e = b.min(off + len - 1);
            Piece {
                index,
                off,
                len,
                skip: s - off,
                take: e - s + 1,
            }
        })
        .collect()
}

/// The object's id in a store: its key and etag hashed, so a replaced object
/// never serves an older one's pieces.
pub fn object_id(key: &str, etag: &str) -> String {
    hex::encode(Sha256::digest(format!("{key}\n{etag}").as_bytes()))
}

/// The Durable Object shard that holds piece `i` of `object`, of `shards`:
/// pieces of one file spread over every shard, so a file's ranges are
/// served by many objects at once.
pub fn shard(object: &str, i: u64, shards: u64) -> u64 {
    let d = Sha256::digest(format!("{object}/{i}").as_bytes());
    u64::from_be_bytes(d[..8].try_into().unwrap()) % shards.max(1)
}

/// A shard keeps a piece until it goes `evict_s` seconds unread (7 days in
/// `wrangler.toml`). Its alarm sweeps every `sweep_ms(evict_s)` (a day, or
/// sooner when pieces live shorter), and a read stamps a piece's time only
/// when its stamp is older than `touch_ms(evict_s)` (an hour, or an eighth of
/// the lifetime), so a busy piece costs one row write an hour, not one a read.
pub fn sweep_ms(evict_s: u64) -> u64 {
    evict_s.clamp(1, 86_400) * 1000
}

pub fn touch_ms(evict_s: u64) -> u64 {
    (evict_s * 1000 / 8).min(3_600_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_match_the_js_worker_and_plan_py() {
        // HMAC-SHA256("k", "GET\nweights/a\n100\n5\nabc"): python3 hmac, the
        // JS Worker's `sign`.
        let s = sign("k", "weights/a", "100", Some(("5", "abc")));
        assert_eq!(
            s,
            "c82747f92156b18c81f23d35ca28cd01d8007d0c0eb229fae01020c954d12d06"
        );
        assert!(verify("k", &s, "weights/a", "100", Some(("5", "abc"))));
        assert!(!verify("k", &s, "weights/a", "100", Some(("6", "abc"))));
        assert!(!verify("k", &s, "weights/b", "100", Some(("5", "abc"))));
        assert!(!verify("other", &s, "weights/a", "100", Some(("5", "abc"))));
        assert!(!verify("k", "zz", "weights/a", "100", Some(("5", "abc"))));
        let bare = sign("k", "weights/a", "100", None);
        assert!(verify("k", &bare, "weights/a", "100", None));
        assert_ne!(bare, s);
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range(None, 10), Range::All);
        assert_eq!(parse_range(Some("bytes=0-0"), 10), Range::Bytes(0, 0));
        assert_eq!(parse_range(Some("bytes=2-"), 10), Range::Bytes(2, 9));
        assert_eq!(parse_range(Some("bytes=2-100"), 10), Range::Bytes(2, 9));
        assert_eq!(parse_range(Some("bytes=-3"), 10), Range::Bytes(7, 9));
        assert_eq!(parse_range(Some("bytes=-30"), 10), Range::Bytes(0, 9));
        assert_eq!(parse_range(Some(" bytes=1-2 "), 10), Range::Bytes(1, 2));
        for bad in [
            "bytes=-",
            "bytes=-0",
            "bytes=10-",
            "bytes=5-2",
            "bytes=a-2",
            "items=0-1",
            "bytes=0-1,3-4",
        ] {
            assert_eq!(parse_range(Some(bad), 10), Range::Bad, "{bad}");
        }
        assert_eq!(parse_range(Some("bytes=0-0"), 0), Range::Bad);
    }

    #[test]
    fn pieces_cover_a_range_exactly() {
        let p = pieces(5, 24, 30, 10);
        assert_eq!(
            p,
            vec![
                Piece {
                    index: 0,
                    off: 0,
                    len: 10,
                    skip: 5,
                    take: 5
                },
                Piece {
                    index: 1,
                    off: 10,
                    len: 10,
                    skip: 0,
                    take: 10
                },
                Piece {
                    index: 2,
                    off: 20,
                    len: 10,
                    skip: 0,
                    take: 5
                },
            ]
        );
        assert!(p[1].whole() && !p[0].whole());
        // The last piece is short.
        assert_eq!(
            pieces(25, 26, 27, 10),
            vec![Piece {
                index: 2,
                off: 20,
                len: 7,
                skip: 5,
                take: 2
            }]
        );
        assert!(pieces(20, 26, 27, 10)[0].whole());
        let total: u64 = pieces(3, 99_999, 100_000, 4096)
            .iter()
            .map(|p| p.take)
            .sum();
        assert_eq!(total, 99_997);
    }

    #[test]
    fn keys_and_shards() {
        let o = object_id("weights/a", "e1");
        assert_ne!(o, object_id("weights/a", "e2"));
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..400 {
            let s = shard(&o, i, 64);
            assert!(s < 64);
            seen.insert(s);
        }
        assert!(
            seen.len() > 55,
            "400 pieces spread over {} of 64 shards",
            seen.len()
        );
        assert_eq!(shard(&o, 7, 0), 0);
    }

    #[test]
    fn eviction_timing() {
        let week = 7 * 86_400;
        assert_eq!(sweep_ms(week), 86_400_000);
        assert_eq!(touch_ms(week), 3_600_000);
        // A short lifetime (the e2e's) sweeps and stamps in step with it.
        assert_eq!(sweep_ms(4), 4_000);
        assert_eq!(touch_ms(4), 500);
        assert_eq!(sweep_ms(0), 1_000);
        // A piece read within its lifetime is always stamped before it ends.
        for e in [4, 60, 3_600, week, 30 * 86_400] {
            assert!(touch_ms(e) < e * 1000);
        }
    }
}
