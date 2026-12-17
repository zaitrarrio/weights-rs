//! Transfers against a local HTTP server that serves ranges (and can drop
//! requests or ignore ranges), and local copies.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use weights::{Event, Headers, Item, MemSink, Options, Source, fetch, plan_items, tree_items};

fn data(n: usize, seed: u64) -> Vec<u8> {
    let mut x = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Mode {
    Ranges,
    /// Every third request fails with a 503.
    Flaky,
    /// Ignores `Range` and always sends the whole body with 200.
    NoRanges,
    /// As `NoRanges`, but the second request (the first GET after the size
    /// probe) gets half the body, then the connection closes.
    /// No ranges, and request n (counting from 1) gets half the body.
    NoRangesBreakAt(usize),
    /// Sends half of each range, then closes (a broken connection).
    Truncate,
    /// The first GET that starts at this offset trickles at ~200 KB/s; every
    /// other GET (the rest of that range included) is served at once.
    Trickle(usize),
}

/// A body read in 4 KiB pieces 20 ms apart.
struct Slow(std::io::Cursor<Vec<u8>>);

impl std::io::Read for Slow {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        std::thread::sleep(std::time::Duration::from_millis(20));
        let n = buf.len().min(4096);
        self.0.read(&mut buf[..n])
    }
}

struct Server {
    url: String,
    requests: Arc<AtomicUsize>,
    /// The `Authorization` header of every request (`None` when absent).
    auth_seen: Arc<Mutex<Vec<Option<String>>>>,
}

fn serve(files: Vec<(&'static str, Vec<u8>)>, mode: Mode) -> Server {
    serve_auth(files, mode, None)
}

/// With `auth`, a request without exactly that `Authorization` header gets a
/// 401 whose body echoes the header it carried.
fn serve_auth(
    files: Vec<(&'static str, Vec<u8>)>,
    mode: Mode,
    auth: Option<&'static str>,
) -> Server {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let url = format!("http://{}", server.server_addr().to_ip().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let auth_seen = Arc::new(Mutex::new(Vec::new()));
    let seen = auth_seen.clone();
    let files: Vec<(String, Arc<Vec<u8>>)> = files
        .into_iter()
        .map(|(n, d)| (format!("/{n}"), Arc::new(d)))
        .collect();
    let trickled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    std::thread::spawn(move || {
        for req in server.incoming_requests() {
            let n = count.fetch_add(1, Ordering::SeqCst) + 1;
            let path = req.url().split('?').next().unwrap().to_string();
            let got = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Authorization"))
                .map(|h| h.value.as_str().to_string());
            seen.lock().unwrap().push(got.clone());
            if let Some(want) = auth
                && got.as_deref() != Some(want)
            {
                let body = format!("denied: {}", got.unwrap_or_default());
                let _ = req.respond(tiny_http::Response::from_string(body).with_status_code(401));
                continue;
            }
            let Some((_, body)) = files.iter().find(|(p, _)| *p == path) else {
                let _ = req.respond(tiny_http::Response::empty(404));
                continue;
            };
            if matches!(mode, Mode::Flaky) && n.is_multiple_of(3) {
                let _ = req.respond(tiny_http::Response::empty(503));
                continue;
            }
            let range = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Range"))
                .map(|h| h.value.as_str().to_string());
            if let Mode::NoRangesBreakAt(at) = mode {
                let full = body.len();
                let mut b = body.to_vec();
                if n == at {
                    b.truncate(full / 2);
                }
                let resp = tiny_http::Response::new(
                    tiny_http::StatusCode(200),
                    vec![],
                    std::io::Cursor::new(b),
                    Some(full),
                    None,
                );
                let _ = req.respond(resp);
                continue;
            }
            match (mode, range) {
                (Mode::NoRanges, _) | (_, None) => {
                    let _ = req.respond(tiny_http::Response::from_data(body.to_vec()));
                }
                (_, Some(r)) => {
                    let (a, b) = r.trim_start_matches("bytes=").split_once('-').unwrap();
                    let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
                    let b = b.min(body.len() - 1);
                    let mut slice = body[a..=b].to_vec();
                    if let Mode::Trickle(at) = mode
                        && a == at
                        && !trickled.swap(true, Ordering::SeqCst)
                    {
                        let header = format!("bytes {a}-{b}/{}", body.len());
                        let len = slice.len();
                        // Its own thread: the other GETs go on meanwhile.
                        std::thread::spawn(move || {
                            let resp = tiny_http::Response::new(
                                tiny_http::StatusCode(206),
                                vec![
                                    tiny_http::Header::from_bytes("Content-Range", header).unwrap(),
                                ],
                                Slow(std::io::Cursor::new(slice)),
                                Some(len),
                                None,
                            );
                            let _ = req.respond(resp);
                        });
                        continue;
                    }
                    if matches!(mode, Mode::Truncate) && slice.len() > 1 && n.is_multiple_of(2) {
                        // Promise the whole range, send half: the client sees a short body.
                        let full = slice.len();
                        slice.truncate(full / 2);
                        let header = format!("bytes {a}-{b}/{}", body.len());
                        let resp = tiny_http::Response::new(
                            tiny_http::StatusCode(206),
                            vec![tiny_http::Header::from_bytes("Content-Range", header).unwrap()],
                            std::io::Cursor::new(slice),
                            Some(full),
                            None,
                        );
                        let _ = req.respond(resp);
                        continue;
                    }
                    let header = format!("bytes {a}-{b}/{}", body.len());
                    let resp = tiny_http::Response::from_data(slice)
                        .with_status_code(206)
                        .with_header(
                            tiny_http::Header::from_bytes("Content-Range", header).unwrap(),
                        );
                    let _ = req.respond(resp);
                }
            }
        }
    });
    Server {
        url,
        requests,
        auth_seen,
    }
}

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("weights-test-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn opts(chunk: u64, jobs: usize) -> Options {
    Options {
        jobs,
        chunk,
        retries: 6,
        progress_s: 0,
        read_timeout_s: 2,
        slow_after_s: 0.0,
        ..Options::default()
    }
}

#[test]
fn ranged_download_of_several_files_is_exact() {
    let (a, b, c) = (data(3_000_017, 1), data(70_001, 2), Vec::new());
    let s = serve(
        vec![
            ("a.bin", a.clone()),
            ("b.bin", b.clone()),
            ("c.bin", c.clone()),
        ],
        Mode::Ranges,
    );
    let dir = tmp("ranged");
    let items = vec![
        Item {
            src: Source::Url(format!("{}/a.bin?X-Amz-Signature=secret", s.url)),
            dest: dir.join("x/a.bin"),
            size: None,
            sha256: None,
            fallback: None,
        },
        Item {
            src: Source::Url(format!("{}/b.bin", s.url)),
            dest: dir.join("b.bin"),
            size: Some(b.len() as u64),
            sha256: None,
            fallback: None,
        },
        Item {
            src: Source::Url(format!("{}/c.bin", s.url)),
            dest: dir.join("c.bin"),
            size: Some(0),
            sha256: None,
            fallback: None,
        },
    ];
    let st = fetch(&items, &opts(256 << 10, 8)).unwrap();
    assert_eq!(std::fs::read(dir.join("x/a.bin")).unwrap(), a);
    assert_eq!(std::fs::read(dir.join("b.bin")).unwrap(), b);
    assert_eq!(std::fs::read(dir.join("c.bin")).unwrap(), c);
    assert_eq!(
        (st.files, st.skipped, st.moved_bytes),
        (3, 0, (a.len() + b.len()) as u64)
    );
    assert!(!dir.join("x/a.bin.part").exists() && !dir.join("x/a.bin.part.done").exists());
    // A second run finds every file complete and requests nothing but the size probe.
    let before = s.requests.load(Ordering::SeqCst);
    let st = fetch(&items, &opts(256 << 10, 8)).unwrap();
    assert_eq!((st.skipped, st.moved_bytes), (3, 0));
    assert_eq!(
        s.requests.load(Ordering::SeqCst) - before,
        1,
        "only a.bin's size probe"
    );
}

#[test]
fn failed_and_truncated_ranges_are_retried() {
    let a = data(2_000_003, 3);
    for mode in [Mode::Flaky, Mode::Truncate] {
        let s = serve(vec![("a.bin", a.clone())], mode);
        let dir = tmp(if matches!(mode, Mode::Flaky) {
            "flaky"
        } else {
            "trunc"
        });
        let items = vec![Item {
            src: Source::Url(format!("{}/a.bin", s.url)),
            dest: dir.join("a.bin"),
            size: Some(a.len() as u64),
            sha256: None,
            fallback: None,
        }];
        let st = fetch(&items, &opts(100_000, 4)).unwrap();
        assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), a);
        assert_eq!(
            st.moved_bytes,
            a.len() as u64,
            "bytes of failed attempts are not counted"
        );
    }
}

#[test]
fn a_server_without_ranges_is_read_in_one_stream() {
    let a = data(500_000, 4);
    let s = serve(vec![("a.bin", a.clone())], Mode::NoRanges);
    let dir = tmp("noranges");
    let items = vec![Item {
        src: Source::Url(format!("{}/a.bin", s.url)),
        dest: dir.join("a.bin"),
        size: None,
        sha256: None,
        fallback: None,
    }];
    fetch(&items, &opts(64 << 10, 8)).unwrap();
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), a);
}

#[test]
fn an_interrupted_transfer_resumes_only_the_missing_ranges() {
    let a = data(1_000_000, 5);
    let s = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    let dir = tmp("resume");
    let dest = dir.join("a.bin");
    // As left by a stopped run: ranges 0, 2 and 3 of ten written and recorded.
    let chunk = 100_000usize;
    let mut part = vec![0u8; a.len()];
    for i in [0usize, 2, 3] {
        part[i * chunk..(i + 1) * chunk].copy_from_slice(&a[i * chunk..(i + 1) * chunk]);
    }
    std::fs::write(dir.join("a.bin.part"), &part).unwrap();
    std::fs::write(dir.join("a.bin.part.done"), "0\n2\n3\n").unwrap();
    let items = vec![Item {
        src: Source::Url(format!("{}/a.bin", s.url)),
        dest: dest.clone(),
        size: Some(a.len() as u64),
        sha256: None,
        fallback: None,
    }];
    let st = fetch(&items, &opts(chunk as u64, 3)).unwrap();
    assert_eq!(std::fs::read(&dest).unwrap(), a);
    assert_eq!(st.moved_bytes, 7 * chunk as u64);
    assert_eq!(
        s.requests.load(Ordering::SeqCst),
        8,
        "one range probe, then one request per missing range"
    );
}

#[test]
fn local_trees_copy_in_ranges_and_stay_under_their_root() {
    let base = tmp("copy");
    let (vol, local) = (base.join("vol"), base.join("local"));
    std::fs::create_dir_all(vol.join("w/t/sub")).unwrap();
    let big = data(1_234_567, 6);
    std::fs::write(vol.join("w/t/big.bin"), &big).unwrap();
    std::fs::write(vol.join("w/t/sub/small.bin"), b"abc").unwrap();
    std::fs::write(base.join("outside.bin"), b"x").unwrap();
    let items = tree_items(&[vol.join("w/t")], &vol, &local).unwrap();
    assert_eq!(items.len(), 2);
    let st = fetch(&items, &opts(100_000, 4)).unwrap();
    assert_eq!(std::fs::read(local.join("w/t/big.bin")).unwrap(), big);
    assert_eq!(
        std::fs::read(local.join("w/t/sub/small.bin")).unwrap(),
        b"abc"
    );
    assert_eq!(st.moved_bytes, big.len() as u64 + 3);
    assert_eq!(
        fetch(&items, &opts(100_000, 4)).unwrap().moved_bytes,
        0,
        "a second copy moves nothing"
    );
    assert!(tree_items(&[base.join("outside.bin")], &vol, &local).is_err());
    assert!(
        tree_items(&[vol.join("w/../../outside.bin")], &vol, &local).is_err(),
        "`..` cannot leave the root"
    );
}

#[test]
fn plans_parse_with_and_without_sizes() {
    let p = plan_items(
        "# comment\nhttps://r2.example/a?sig=1 123 weights/a.bin\n\n/vol/b.bin /abs/b.bin\n",
        Some(Path::new("/w")),
    )
    .unwrap();
    assert_eq!(p.len(), 2);
    assert_eq!(p[0].src, Source::Url("https://r2.example/a?sig=1".into()));
    assert_eq!(
        (p[0].size, p[0].dest.clone()),
        (Some(123), PathBuf::from("/w/weights/a.bin"))
    );
    assert_eq!(
        (p[1].src.clone(), p[1].size, p[1].dest.clone()),
        (
            Source::Path("/vol/b.bin".into()),
            None,
            PathBuf::from("/abs/b.bin")
        )
    );
    assert!(plan_items("a b c d\n", None).is_err());
    // An optional trailing sha256 token; the old forms are unchanged.
    let h = "AB".repeat(32);
    let p = plan_items(
        &format!("https://r2.example/a 5 a.bin sha256={h}\n/vol/b b.bin sha256={h}\n"),
        None,
    )
    .unwrap();
    assert_eq!(
        (p[0].size, p[0].dest.clone(), p[0].sha256.clone()),
        (
            Some(5),
            PathBuf::from("a.bin"),
            Some(h.to_ascii_lowercase())
        )
    );
    assert_eq!(
        (p[1].size, p[1].dest.clone(), p[1].sha256.clone()),
        (None, PathBuf::from("b.bin"), Some(h.to_ascii_lowercase()))
    );
    // fallback= in either order with sha256=; each at most once.
    let p = plan_items(
        &format!(
            "https://c.example/o/a?sig=1 5 a.bin fallback=https://r2.example/a?X-Amz-Signature=2 sha256={h}\n\
             https://c.example/o/b b.bin sha256={h} fallback=/vol/b\n"
        ),
        None,
    )
    .unwrap();
    assert_eq!(
        p[0].fallback,
        Some(Source::Url("https://r2.example/a?X-Amz-Signature=2".into()))
    );
    assert_eq!((p[0].size, p[0].sha256.is_some()), (Some(5), true));
    assert_eq!(p[1].fallback, Some(Source::Path("/vol/b".into())));
    assert!(plan_items("https://x/a a.bin fallback=/a fallback=/b\n", None).is_err());
    assert!(plan_items("https://x/a a.bin fallback=\n", None).is_err());
    assert!(plan_items("https://r2.example/a a.bin sha256=abc\n", None).is_err());
    assert!(plan_items("https://r2.example/a 5 a.bin sha256=x y\n", None).is_err());
    assert_eq!(
        weights::redact("https://x/y?X-Amz-Signature=s"),
        "https://x/y"
    );
}

#[test]
fn no_proxy_matching() {
    use weights::{bypass, host_of};
    let e: Vec<String> = ["localhost", "127.0.0.0/8", ".internal.example", "::1"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(host_of("http://127.0.0.1:8080/a?b=c"), "127.0.0.1");
    assert_eq!(host_of("https://user@R2.example.com/x"), "r2.example.com");
    assert_eq!(host_of("http://[::1]:9/x"), "::1");
    assert!(bypass(&e, host_of("http://127.4.5.6/x")));
    assert!(bypass(&e, host_of("http://localhost:1/x")));
    assert!(bypass(&e, host_of("https://a.internal.example/x")));
    assert!(bypass(&e, host_of("http://[::1]/x")));
    assert!(!bypass(&e, host_of("https://r2.cloudflarestorage.com/x")));
    assert!(!bypass(&e, host_of("http://10.0.0.1/x")));
}

#[test]
fn errors_never_carry_a_presigned_signature() {
    let s = serve(vec![], Mode::Ranges);
    let dir = tmp("redact");
    let items = vec![Item {
        src: Source::Url(format!("{}/missing.bin?X-Amz-Signature=topsecret", s.url)),
        dest: dir.join("m"),
        size: None,
        sha256: None,
        fallback: None,
    }];
    let e = format!("{:#}", fetch(&items, &opts(1 << 20, 2)).unwrap_err());
    assert!(e.contains("404") && !e.contains("topsecret"), "{e}");
}

#[test]
fn a_trickling_get_is_cut_and_its_rest_fetched_again() {
    let chunk = 256 << 10;
    let body = data(16 * chunk, 9);
    // Range 12 trickles: 256 KiB at ~200 KB/s would take ~1.3 s alone.
    let srv = serve(vec![("big.bin", body.clone())], Mode::Trickle(12 * chunk));
    let d = tmp("trickle");
    let items = vec![Item {
        src: Source::Url(format!("{}/big.bin?X-Amz-Signature=s", srv.url)),
        dest: d.join("big.bin"),
        size: None,
        sha256: None,
        fallback: None,
    }];
    let mut o = opts(chunk as u64, 4);
    o.slow_after_s = 0.3;
    let t = std::time::Instant::now();
    let s = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), body);
    assert_eq!(s.slow_restarts, 1, "{s:?}");
    assert!(t.elapsed().as_secs_f64() < 1.0, "{:?}", t.elapsed());

    // The same server with the watchdog and the tail splits off waits for the trickle.
    let srv = serve(vec![("big.bin", body.clone())], Mode::Trickle(12 * chunk));
    let d = tmp("trickle-off");
    let items = vec![Item {
        src: Source::Url(format!("{}/big.bin", srv.url)),
        dest: d.join("big.bin"),
        size: None,
        sha256: None,
        fallback: None,
    }];
    let mut o = opts(chunk as u64, 4);
    o.split_tail = false;
    let t = std::time::Instant::now();
    let s = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), body);
    assert_eq!((s.slow_restarts, s.splits), (0, 0));
    assert!(t.elapsed().as_secs_f64() > 1.0, "{:?}", t.elapsed());
}

#[test]
fn an_idle_worker_takes_the_rest_of_a_trickling_range() {
    // The watchdog off: once the queue is empty, an idle worker splits the
    // trickling range and fetches its back part on a new GET, recorded once.
    let chunk = 1 << 20;
    let body = data(16 * chunk, 31);
    let srv = serve(vec![("big.bin", body.clone())], Mode::Trickle(12 * chunk));
    let d = tmp("split");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/big.bin", srv.url)),
            d.join("big.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let mut o = opts(chunk as u64, 4);
    let r = ranges.clone();
    o.on_event = Some(Arc::new(move |e| {
        if let Event::Range { bytes, .. } = e {
            r.lock().unwrap().push(bytes);
        }
    }));
    let t = std::time::Instant::now();
    let s = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), body);
    assert!(s.splits >= 1 && s.slow_restarts == 0, "{s:?}");
    // 1 MiB at ~200 KB/s alone would take ~5 s.
    assert!(t.elapsed().as_secs_f64() < 3.0, "{:?}", t.elapsed());
    // Every range reported once, with its whole length; nothing counted twice.
    let r = ranges.lock().unwrap();
    assert_eq!((r.len(), r.iter().sum::<u64>()), (16, body.len() as u64));
    assert_eq!(s.moved_bytes, body.len() as u64);
}

#[test]
fn a_broken_stream_without_ranges_is_read_again_from_its_start() {
    let body = data(3 << 20, 41);
    // Request 1 is the size probe (the file is over one chunk).
    let s = serve(vec![("w.bin", body.clone())], Mode::NoRangesBreakAt(2));
    let d = tmp("noranges-break");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/w.bin", s.url)),
            d.join("w.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    let st = fetch(&items, &opts(1 << 20, 4)).unwrap();
    assert_eq!(std::fs::read(d.join("w.bin")).unwrap(), body);
    assert_eq!(st.moved_bytes, body.len() as u64);
}

#[test]
fn a_small_unprobed_file_on_a_server_without_ranges_is_read_again_from_its_start() {
    // Within one chunk and planned: no probe, so the first GET (request 1)
    // asks for a range, gets 200 and breaks; the retry must not ask for the
    // rest as a range.
    let body = data(3 << 20, 43);
    let s = serve(vec![("w.bin", body.clone())], Mode::NoRangesBreakAt(1));
    let d = tmp("noranges-small-break");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/w.bin", s.url)),
            d.join("w.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    let st = fetch(&items, &opts(4 << 20, 4)).unwrap();
    assert_eq!(std::fs::read(d.join("w.bin")).unwrap(), body);
    assert_eq!(st.moved_bytes, body.len() as u64);
}

#[test]
fn a_planned_size_on_a_server_without_ranges_reads_one_stream() {
    let body = data(3 * 4096 + 7, 11);
    let srv = serve(vec![("whole.bin", body.clone())], Mode::NoRanges);
    let d = tmp("planned-noranges");
    let plan = format!("{}/whole.bin {} out.bin\n", srv.url, body.len());
    let items = plan_items(&plan, Some(&d)).unwrap();
    fetch(&items, &opts(4096, 4)).unwrap();
    assert_eq!(std::fs::read(d.join("out.bin")).unwrap(), body);
}

#[test]
fn a_planned_size_that_disagrees_with_the_source_is_an_error() {
    let body = data(3 * 4096, 12);
    let srv = serve(vec![("f.bin", body.clone())], Mode::Ranges);
    let d = tmp("planned-wrong");
    let plan = format!("{}/f.bin {} out.bin\n", srv.url, body.len() + 1);
    let items = plan_items(&plan, Some(&d)).unwrap();
    let e = fetch(&items, &opts(4096, 4)).unwrap_err();
    assert!(format!("{e:#}").contains("the plan says"), "{e:#}");
}

fn sha(b: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(b)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[test]
fn a_matching_sha256_is_renamed_and_reported() {
    let a = data(1_000_003, 21);
    let s = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    let d = tmp("sha-ok");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/a.bin", s.url)),
            d.join("a.bin"),
            None,
        )
        .with_sha256(sha(&a).to_uppercase()),
    ];
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev = events.clone();
    let mut o = opts(100_000, 4);
    o.on_event = Some(Arc::new(move |e| ev.lock().unwrap().push(e)));
    let st = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    assert_eq!(st.moved_bytes, a.len() as u64);
    let ev = events.lock().unwrap().clone();
    let ranged: u64 = ev
        .iter()
        .map(|e| match e {
            Event::Range { item: 0, bytes } => *bytes,
            _ => 0,
        })
        .sum();
    assert_eq!(ranged, a.len() as u64);
    assert_eq!(
        &ev[ev.len() - 2..],
        &[Event::Verifying { item: 0 }, Event::Done { item: 0 }]
    );
    // Complete at its size: skipped, not hashed, nothing reported.
    events.lock().unwrap().clear();
    let st = fetch(&items, &o).unwrap();
    assert_eq!((st.skipped, st.moved_bytes), (1, 0));
    assert!(events.lock().unwrap().is_empty());
}

#[test]
fn a_sha256_mismatch_removes_the_part_and_fails_the_item() {
    let a = data(700_001, 22);
    let s = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    let d = tmp("sha-bad");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/a.bin", s.url)),
            d.join("a.bin"),
            Some(a.len() as u64),
        )
        .with_sha256(sha(b"something else")),
    ];
    let e = format!("{:#}", fetch(&items, &opts(100_000, 4)).unwrap_err());
    assert!(e.contains("sha256") && e.contains(&sha(&a)), "{e}");
    assert!(!d.join("a.bin").exists());
    assert!(!d.join("a.bin.part").exists() && !d.join("a.bin.part.done").exists());
    // A local copy is checked the same way; a malformed hash is refused up front.
    std::fs::write(d.join("src.bin"), &a).unwrap();
    let local = Item::new(Source::Path(d.join("src.bin")), d.join("b.bin"), None);
    assert!(fetch(&[local.clone().with_sha256(sha(b"x"))], &opts(100_000, 2)).is_err());
    assert!(!d.join("b.bin").exists() && !d.join("b.bin.part").exists());
    fetch(&[local.clone().with_sha256(sha(&a))], &opts(100_000, 2)).unwrap();
    assert_eq!(std::fs::read(d.join("b.bin")).unwrap(), a);
    let e = fetch(&[local.with_sha256("abc")], &opts(100_000, 2)).unwrap_err();
    assert!(format!("{e:#}").contains("64 hex"), "{e:#}");
}

#[test]
fn a_resumed_file_is_hashed_whole() {
    let a = data(1_000_000, 23);
    let s = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    let d = tmp("sha-resume");
    let chunk = 100_000usize;
    let mut part = vec![0u8; a.len()];
    for i in [1usize, 4] {
        part[i * chunk..(i + 1) * chunk].copy_from_slice(&a[i * chunk..(i + 1) * chunk]);
    }
    std::fs::write(d.join("a.bin.part"), &part).unwrap();
    std::fs::write(d.join("a.bin.part.done"), "1\n4\n").unwrap();
    let items = vec![
        Item::new(
            Source::Url(format!("{}/a.bin", s.url)),
            d.join("a.bin"),
            Some(a.len() as u64),
        )
        .with_sha256(sha(&a)),
    ];
    let st = fetch(&items, &opts(chunk as u64, 3)).unwrap();
    assert_eq!(st.moved_bytes, 8 * chunk as u64, "only the missing ranges");
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
}

const TOKEN: &str = "Bearer tok-0123456789abcdef-secret";

#[test]
fn headers_are_sent_on_every_request() {
    let a = data(600_000, 24);
    let s = serve_auth(vec![("a.bin", a.clone())], Mode::Ranges, Some(TOKEN));
    let d = tmp("headers");
    let items = vec![Item::new(
        Source::Url(format!("{}/a.bin", s.url)),
        d.join("a.bin"),
        None,
    )];
    let mut o = opts(100_000, 3);
    o.headers
        .add_line(&format!("Authorization: {TOKEN}"))
        .unwrap();
    fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    let seen = s.auth_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 7, "the size probe and six ranges");
    assert!(seen.iter().all(|h| h.as_deref() == Some(TOKEN)), "{seen:?}");
}

#[test]
fn errors_and_debug_never_carry_a_header_value() {
    let a = data(300_000, 25);
    let s = serve_auth(
        vec![("a.bin", a)],
        Mode::Ranges,
        Some("Bearer the-right-one"),
    );
    let d = tmp("headers-redact");
    let items = vec![Item::new(
        Source::Url(format!("{}/a.bin", s.url)),
        d.join("a.bin"),
        Some(300_000),
    )];
    let mut o = opts(100_000, 2);
    o.headers.add("Authorization", TOKEN).unwrap();
    o.headers.add("X-Extra", "extra-secret-value").unwrap();
    // The server answers 401 and echoes the header back in its body.
    let e = format!("{:#} {:?}", fetch(&items, &o).unwrap_err(), o);
    assert!(e.contains("401"), "{e}");
    assert!(
        !e.contains("tok-0123456789abcdef") && !e.contains("extra-secret-value"),
        "{e}"
    );
    assert!(
        e.contains("Authorization") && e.contains("<redacted>"),
        "{e}"
    );
    let mut h = Headers::new();
    for bad in [
        "Bad Name: x",
        "Range: bytes=0-1",
        "X: a\r\nInjected: 1",
        "no colon",
    ] {
        let e = format!("{:#}", h.add_line(bad).unwrap_err());
        assert!(!e.contains("Injected") && !e.contains("bytes=0-1"), "{e}");
    }
}

#[test]
fn a_cancelled_fetch_stops_and_resumes_later() {
    let chunk = 64 << 10;
    let body = data(16 * chunk, 26);
    let s = serve(vec![("big.bin", body.clone())], Mode::Ranges);
    let d = tmp("cancel");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/big.bin", s.url)),
            d.join("big.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    // Cancel after the third recorded range.
    let cancel = Arc::new(AtomicBool::new(false));
    let ranges = Arc::new(AtomicUsize::new(0));
    let mut o = opts(chunk as u64, 1);
    o.cancel = Some(cancel.clone());
    let (c, r) = (cancel.clone(), ranges.clone());
    o.on_event = Some(Arc::new(move |e| {
        if matches!(e, Event::Range { .. }) && r.fetch_add(1, Ordering::SeqCst) == 2 {
            c.store(true, Ordering::SeqCst);
        }
    }));
    let e = fetch(&items, &o).unwrap_err();
    assert!(format!("{e:#}").contains("cancelled"), "{e:#}");
    assert!(!d.join("big.bin").exists() && d.join("big.bin.part").exists());
    assert_eq!(ranges.load(Ordering::SeqCst), 3);
    let st = fetch(&items, &opts(chunk as u64, 4)).unwrap();
    assert_eq!(st.moved_bytes, 13 * chunk as u64);
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), body);
}

#[test]
fn local_state_and_space_check() {
    use weights::{Local, check_space, local_state, part_paths};
    let dir = std::env::temp_dir().join(format!("weights-local-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let item =
        |name: &str, size| Item::new(Source::parse("https://x/y"), dir.join(name), Some(size));
    std::fs::write(dir.join("whole"), vec![0u8; 10]).unwrap();
    assert_eq!(local_state(&item("whole", 10), 4), Local::Present);
    assert_eq!(
        local_state(&item("whole", 12), 4),
        Local::WrongSize { bytes: 10 }
    );
    assert_eq!(local_state(&item("none", 10), 4), Local::Missing);
    // Ranges 0 and 2 of a 10-byte file in 4-byte ranges: 4 + 2 bytes.
    let (part, done) = part_paths(&dir.join("half"));
    std::fs::write(&part, vec![0u8; 10]).unwrap();
    std::fs::write(&done, "0\n2\n9\n").unwrap();
    assert_eq!(
        local_state(&item("half", 10), 4),
        Local::Partial { bytes: 6 }
    );
    // A .part of the wrong size records nothing.
    assert_eq!(local_state(&item("half", 11), 4), Local::Missing);
    check_space(&[item("whole", 10), item("half", 10)], 4, 0).unwrap();
    let err = check_space(&[item("huge", u64::MAX / 2)], 4, 0).unwrap_err();
    assert!(err.to_string().contains("GB free"), "{err}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn trees_fetch_through_a_plan_then_status_and_verify_offline() {
    use sha2::{Digest, Sha256};
    use weights::trees::{Table, run};
    let (a, b) = (data(1_500_007, 7), data(9_001, 8));
    let hex = |d: &[u8]| -> String {
        Sha256::digest(d)
            .iter()
            .map(|x| format!("{x:02x}"))
            .collect()
    };
    let sums = format!("{}  a.bin\n{}  sub/b.bin\n", hex(&a), hex(&b));
    let s = serve(
        vec![
            ("a.bin", a.clone()),
            ("b.bin", b.clone()),
            ("sums", sums.into_bytes()),
            ("x.txt", b"no".to_vec()),
        ],
        Mode::Ranges,
    );
    let dir = tmp("trees");
    let plan = dir.join("plan.json");
    let u = |f: &str| format!("{}/{f}?X-Amz-Signature=secret", s.url);
    std::fs::write(
        &plan,
        serde_json::json!({
            "weights/t/r1/a.bin": u("a.bin"),
            "weights/t/r1/sub/b.bin": u("b.bin"),
            "weights/t/r1/sha256.txt": u("sums"),
            "weights/t/r1/README.md": u("x.txt"),
            "weights/other/r9/z.bin": u("x.txt"),
        })
        .to_string(),
    )
    .unwrap();
    let table = Table::parse("tree t o/t - r1 *.bin\nvariant v t\n").unwrap();
    let w = dir.join("w");
    let args = |v: &[&str]| -> Vec<String> {
        v.iter()
            .map(|s| s.to_string())
            .chain(["--dir".to_string(), w.display().to_string()])
            .collect()
    };
    let p = plan.display().to_string();
    assert_eq!(
        run(
            "eng",
            &args(&["fetch", "--variant", "v", "--plan", &p, "--progress", "0"]),
            &table
        )
        .unwrap(),
        0
    );
    assert_eq!(std::fs::read(w.join("t/a.bin")).unwrap(), a);
    assert_eq!(std::fs::read(w.join("t/sub/b.bin")).unwrap(), b);
    assert!(
        !w.join("t/README.md").exists(),
        "the tree's globs take *.bin only"
    );
    let rec = std::fs::read_to_string(w.join("t/.weights.tsv")).unwrap();
    assert!(
        rec.contains("# origin r2 revision r1") && rec.contains(&hex(&a)),
        "{rec}"
    );
    assert!(!rec.contains("secret"), "no presigned URL in the record");
    // offline: no plan, no network
    assert_eq!(run("eng", &args(&["status"]), &table).unwrap(), 0);
    assert_eq!(
        run("eng", &args(&["verify", "--tree", "t"]), &table).unwrap(),
        0
    );
    // a flipped byte fails verify; a removed file fails status
    let mut bad = a.clone();
    bad[100] ^= 1;
    std::fs::write(w.join("t/a.bin"), &bad).unwrap();
    assert_eq!(run("eng", &args(&["verify"]), &table).unwrap(), 1);
    std::fs::remove_file(w.join("t/sub/b.bin")).unwrap();
    assert_eq!(
        run("eng", &args(&["status", "-v", "v"]), &table).unwrap(),
        1
    );
    // a rerun fetches what is missing; a tree the Hub cannot serve says so
    std::fs::write(w.join("t/a.bin"), &a).unwrap();
    assert_eq!(
        run(
            "eng",
            &args(&["fetch", "-v", "v", "--plan", &p, "--progress", "0"]),
            &table
        )
        .unwrap(),
        0
    );
    assert_eq!(std::fs::read(w.join("t/sub/b.bin")).unwrap(), b);
    let t2 = Table::parse("tree r - - -\n").unwrap();
    let e = run("eng", &args(&["fetch", "--tree", "r"]), &t2)
        .unwrap_err()
        .to_string();
    assert!(e.contains("nothing to fetch"), "{e}");
}

#[test]
fn a_dead_cache_falls_back_to_its_source() {
    let (a, b) = (data(900_001, 31), data(50_003, 32));
    let origin = serve(
        vec![("a.bin", a.clone()), ("b.bin", b.clone())],
        Mode::Ranges,
    );
    // The cache knows b only; a is a 404 there.
    let cache = serve(vec![("b.bin", b.clone())], Mode::Ranges);
    let d = tmp("fallback-dead");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/a.bin?sig=cache-secret", cache.url)),
            d.join("a.bin"),
            Some(a.len() as u64),
        )
        .with_sha256(sha(&a))
        .with_fallback(Source::Url(format!(
            "{}/a.bin?X-Amz-Signature=s",
            origin.url
        ))),
        Item::new(
            Source::Url(format!("{}/b.bin", cache.url)),
            d.join("b.bin"),
            Some(b.len() as u64),
        )
        .with_fallback(Source::Url(format!("{}/b.bin", origin.url))),
    ];
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev = events.clone();
    let mut o = opts(100_000, 4);
    o.on_event = Some(Arc::new(move |e| ev.lock().unwrap().push(e)));
    let st = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    assert_eq!(std::fs::read(d.join("b.bin")).unwrap(), b);
    assert!(st.fallbacks >= 1, "{st:?}");
    assert!(
        events
            .lock()
            .unwrap()
            .contains(&Event::Fallback { item: 0 })
    );
    // b came from the cache unless the failed pass stopped it first.
    assert!(origin.requests.load(Ordering::SeqCst) > 0);
}

#[test]
fn a_cache_serving_wrong_bytes_is_caught_by_the_sha256_and_replaced() {
    let a = data(600_007, 33);
    let mut bad = a.clone();
    bad[300_000] ^= 1;
    let origin = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    let cache = serve(vec![("a.bin", bad)], Mode::Ranges);
    let d = tmp("fallback-sha");
    let item = Item::new(
        Source::Url(format!("{}/a.bin", cache.url)),
        d.join("a.bin"),
        Some(a.len() as u64),
    )
    .with_sha256(sha(&a))
    .with_fallback(Source::Url(format!("{}/a.bin", origin.url)));
    let st = fetch(std::slice::from_ref(&item), &opts(100_000, 4)).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    assert_eq!(st.fallbacks, 1);
    // Without a fallback the mismatch still fails the item.
    let d2 = tmp("fallback-none");
    let plain = Item {
        dest: d2.join("a.bin"),
        fallback: None,
        ..item
    };
    assert!(fetch(&[plain], &opts(100_000, 4)).is_err());
}

#[test]
fn a_fallback_keeps_the_ranges_the_cache_recorded() {
    let a = data(1_000_000, 34);
    let origin = serve(vec![("a.bin", a.clone())], Mode::Ranges);
    // A cache that holds a, then dies: every request after the fourth is a 404.
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let cache_url = format!("http://{}", server.server_addr().to_ip().unwrap());
    let body = a.clone();
    std::thread::spawn(move || {
        for (n, req) in server.incoming_requests().enumerate() {
            let range = req
                .headers()
                .iter()
                .find(|h| h.field.equiv("Range"))
                .map(|h| h.value.as_str().to_string());
            match range {
                Some(r) if n < 4 => {
                    let (x, y) = r.trim_start_matches("bytes=").split_once('-').unwrap();
                    let (x, y): (usize, usize) = (x.parse().unwrap(), y.parse().unwrap());
                    let header = format!("bytes {x}-{y}/{}", body.len());
                    let resp = tiny_http::Response::from_data(body[x..=y].to_vec())
                        .with_status_code(206)
                        .with_header(
                            tiny_http::Header::from_bytes(&b"Content-Range"[..], header.as_bytes())
                                .unwrap(),
                        );
                    let _ = req.respond(resp);
                }
                _ => {
                    let _ = req.respond(tiny_http::Response::empty(404));
                }
            }
        }
    });
    let d = tmp("fallback-resume");
    let item = Item::new(
        Source::Url(format!("{cache_url}/a.bin")),
        d.join("a.bin"),
        Some(a.len() as u64),
    )
    .with_sha256(sha(&a))
    .with_fallback(Source::Url(format!("{}/a.bin", origin.url)));
    // One worker: the size probe and ranges 0-2 come from the cache, then it fails.
    let st = fetch(&[item], &opts(100_000, 1)).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    assert_eq!(st.fallbacks, 1);
    assert_eq!(
        st.moved_bytes, 700_000,
        "the fallback fetched only the seven ranges the cache did not"
    );
    assert_eq!(
        origin.requests.load(Ordering::SeqCst),
        8,
        "a size probe and seven ranges"
    );
}

fn with_sink(mut o: Options, sink: &Arc<MemSink>, disk: bool) -> Options {
    o.sink = Some(sink.clone());
    o.disk = disk;
    o
}

#[test]
fn a_sink_gets_every_byte_beside_the_files() {
    let (a, b, c) = (data(3_000_017, 51), data(70_001, 52), Vec::new());
    let s = serve(
        vec![
            ("a.bin", a.clone()),
            ("b.bin", b.clone()),
            ("c.bin", c.clone()),
        ],
        Mode::Ranges,
    );
    let d = tmp("sink-disk");
    // a.bin's size is probed; c.bin is empty (the test server cannot serve it a range).
    let sizes = [None, Some(b.len() as u64), Some(0)];
    let items: Vec<Item> = ["a.bin", "b.bin", "c.bin"]
        .iter()
        .zip(sizes)
        .map(|(n, z)| Item::new(Source::Url(format!("{}/{n}", s.url)), d.join(n), z))
        .collect();
    let sink = Arc::new(MemSink::new());
    let st = fetch(&items, &with_sink(opts(256 << 10, 8), &sink, true)).unwrap();
    for (i, (n, body)) in [("a.bin", &a), ("b.bin", &b), ("c.bin", &c)]
        .iter()
        .enumerate()
    {
        assert_eq!(&std::fs::read(d.join(n)).unwrap(), *body);
        assert_eq!(&sink.get(i).unwrap(), *body, "{n} in the sink");
    }
    let mut done = sink.completed();
    done.sort();
    assert_eq!(done, vec![0, 1, 2]);
    assert_eq!(
        (st.moved_bytes, st.fed_bytes),
        ((a.len() + b.len()) as u64, 0)
    );
}

#[test]
fn with_disk_off_nothing_lands_under_dest_and_the_sha256_is_read_back_from_the_sink() {
    let chunk = 1 << 20;
    let body = data(16 * chunk, 53);
    // A trickling range: the tail split and its pieces must land in the sink too.
    let s = serve(vec![("big.bin", body.clone())], Mode::Trickle(12 * chunk));
    let d = tmp("sink-nodisk");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/big.bin", s.url)),
            d.join("big.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    let sink = Arc::new(MemSink::new());
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut o = with_sink(opts(chunk as u64, 4), &sink, false);
    let ev = events.clone();
    o.on_event = Some(Arc::new(move |e| ev.lock().unwrap().push(e)));
    let st = fetch(&items, &o).unwrap();
    assert_eq!(sink.get(0).unwrap(), body);
    assert!(st.splits >= 1, "{st:?}");
    assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0, "nothing on disk");
    let ev = events.lock().unwrap();
    assert!(ev.contains(&Event::Verifying { item: 0 }) && ev.contains(&Event::Done { item: 0 }));
    let ranges: u64 = ev
        .iter()
        .filter_map(|e| match e {
            Event::Range { bytes, .. } => Some(*bytes),
            _ => None,
        })
        .sum();
    assert_eq!(ranges, body.len() as u64);

    // A wrong hash fails the item, still without touching the disk.
    let bad = vec![items[0].clone().with_sha256("0".repeat(64))];
    let e = fetch(
        &bad,
        &with_sink(opts(chunk as u64, 4), &Arc::new(MemSink::new()), false),
    )
    .unwrap_err();
    assert!(format!("{e:#}").contains("sha256"), "{e:#}");
    assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0);
}

#[test]
fn a_complete_file_and_recorded_ranges_are_fed_from_disk_into_the_sink() {
    let (a, b) = (data(1_000_000, 54), data(500_000, 55));
    let s = serve(
        vec![("a.bin", a.clone()), ("b.bin", b.clone())],
        Mode::Ranges,
    );
    let d = tmp("sink-feed");
    let chunk = 100_000usize;
    // b.bin is complete; a.bin has ranges 1 and 4 recorded.
    std::fs::write(d.join("b.bin"), &b).unwrap();
    let mut part = vec![0u8; a.len()];
    for i in [1usize, 4] {
        part[i * chunk..(i + 1) * chunk].copy_from_slice(&a[i * chunk..(i + 1) * chunk]);
    }
    std::fs::write(d.join("a.bin.part"), &part).unwrap();
    std::fs::write(d.join("a.bin.part.done"), "1\n4\n").unwrap();
    let items = vec![
        Item::new(
            Source::Url(format!("{}/a.bin", s.url)),
            d.join("a.bin"),
            Some(a.len() as u64),
        )
        .with_sha256(sha(&a)),
        Item::new(
            Source::Url(format!("{}/b.bin", s.url)),
            d.join("b.bin"),
            Some(b.len() as u64),
        ),
    ];
    let sink = Arc::new(MemSink::new());
    let ranges = Arc::new(Mutex::new(0u64));
    let mut o = with_sink(opts(chunk as u64, 3), &sink, true);
    let r = ranges.clone();
    o.on_event = Some(Arc::new(move |e| {
        if let Event::Range { bytes, .. } = e {
            *r.lock().unwrap() += bytes;
        }
    }));
    let before = s.requests.load(Ordering::SeqCst);
    let st = fetch(&items, &o).unwrap();
    assert_eq!(std::fs::read(d.join("a.bin")).unwrap(), a);
    assert_eq!(sink.get(0).unwrap(), a);
    assert_eq!(sink.get(1).unwrap(), b);
    assert_eq!(st.skipped, 1);
    assert_eq!(
        st.moved_bytes,
        8 * chunk as u64,
        "only a.bin's missing ranges"
    );
    assert_eq!(st.fed_bytes, (2 * chunk + b.len()) as u64);
    assert_eq!(
        *ranges.lock().unwrap(),
        8 * chunk as u64,
        "fed ranges are not reported"
    );
    assert_eq!(
        s.requests.load(Ordering::SeqCst) - before,
        9,
        "a.bin's probe and its 8 missing ranges; nothing for b.bin"
    );
}

#[test]
fn a_broken_stream_without_ranges_lands_whole_in_a_sink_with_disk_off() {
    let body = data(3 << 20, 56);
    let s = serve(vec![("w.bin", body.clone())], Mode::NoRangesBreakAt(2));
    let d = tmp("sink-noranges");
    let items = vec![
        Item::new(
            Source::Url(format!("{}/w.bin", s.url)),
            d.join("w.bin"),
            Some(body.len() as u64),
        )
        .with_sha256(sha(&body)),
    ];
    let sink = Arc::new(MemSink::new());
    fetch(&items, &with_sink(opts(1 << 20, 4), &sink, false)).unwrap();
    assert_eq!(sink.get(0).unwrap(), body);
    assert!(!d.join("w.bin").exists());
}

#[test]
fn disk_off_without_a_sink_is_refused() {
    let d = tmp("nodisk-nosink");
    let items = vec![Item::new(Source::Path(d.join("x")), d.join("y"), Some(1))];
    let o = Options {
        disk: false,
        ..opts(1 << 20, 1)
    };
    assert!(format!("{:#}", fetch(&items, &o).unwrap_err()).contains("needs a sink"));
}
