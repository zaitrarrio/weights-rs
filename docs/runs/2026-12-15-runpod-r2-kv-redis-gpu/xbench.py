#!/usr/bin/env python3
"""One file, three stores (R2, Cloudflare KV behind a Worker, a self-hosted Redis),
two sinks (local disk, GPU memory). Standard library + torch (gpu sink only).

  xbench.py down  --src r2|kv|redis --sink disk|gpu [-j N] [--out PATH] [--whole-hash] [--verify-gpu]
  xbench.py up    --dst r2|kv|redis --run K [-j N] --file PATH
  xbench.py gpuload --file PATH                 # disk -> VRAM, the baseline for the gpu sink
  xbench.py hashfile --file PATH                # whole-file SHA-256 of a file on disk

The work unit is the manifest's 64 MiB part: a thread pulls a part index, reads the
part into its own buffer (KV: four 16 MiB values, the KV value cap is 25 MiB; Redis:
one value), checks the part's SHA-256 against the manifest, then writes it (pwrite at
its offset, or one async H2D copy from a pinned buffer into one device allocation).
A failed or bad part is fetched again (at most 5 times). No straggler watchdog.
Secrets (presigned URLs, tokens, the Redis password) come from --cfg and are never
printed. Prints one JSON line of results.
"""
import argparse, hashlib, http.client, json, os, queue, socket, sys, threading, time, urllib.parse

KV_SUB = 16 << 20
SLOW_AFTER = 4.0


def now():
    return time.perf_counter()


class Cfg:
    def __init__(self, path):
        c = json.load(open(path))
        self.c = c
        self.size = c["size"]
        self.ps = c["part_size"]
        self.parts = c["parts"]
        self.n = len(self.parts)
        assert (self.size + self.ps - 1) // self.ps == self.n

    def span(self, i):
        off = i * self.ps
        return off, min(self.ps, self.size - off)


# ---------------------------------------------------------------- transports
class Http:
    def __init__(self, url, headers=None):
        u = urllib.parse.urlsplit(url)
        self.host, self.base, self.query = u.netloc, u.path, u.query
        self.headers = headers or {}
        self.conn = None

    def _c(self):
        if self.conn is None:
            self.conn = http.client.HTTPSConnection(self.host, timeout=60)
        return self.conn

    def reset(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
        self.conn = None

    def cut(self):
        c = self.conn
        if c is not None and c.sock is not None:
            try:
                c.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def path(self, suffix=""):
        p = self.base + suffix
        return p + ("?" + self.query if self.query else "")

    def get_into(self, mv, path, rng=None):
        h = dict(self.headers)
        if rng:
            h["Range"] = "bytes=%d-%d" % rng
        c = self._c()
        c.request("GET", path, headers=h)
        r = c.getresponse()
        if r.status not in (200, 206):
            r.read()
            raise IOError("GET status %d" % r.status)
        n = len(mv)
        got = 0
        while got < n:
            k = r.readinto(mv[got:])
            if not k:
                raise IOError("short body %d of %d" % (got, n))
            got += k
        if r.read(1):
            raise IOError("long body")
        return got

    def send(self, method, path, body, extra=None):
        h = dict(self.headers)
        h["Content-Length"] = str(len(body))
        if extra:
            h.update(extra)
        c = self._c()
        c.request(method, path, body=body, headers=h)
        r = c.getresponse()
        data = r.read()
        if r.status != 200:
            raise IOError("%s status %d" % (method, r.status))
        return r, data


class Redis:
    def __init__(self, host, port, pw):
        self.addr, self.pw = (host, int(port)), pw
        self.s = None

    def _c(self):
        if self.s is None:
            s = socket.create_connection(self.addr, timeout=60)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for opt in (socket.SO_RCVBUF, socket.SO_SNDBUF):
                try:
                    s.setsockopt(socket.SOL_SOCKET, opt, 16 << 20)
                except OSError:
                    pass
            self.s, self.rf = s, s.makefile("rb", buffering=1 << 20)
            self._cmd(b"AUTH", self.pw.encode())
            if self.rf.readline() != b"+OK\r\n":
                raise IOError("redis AUTH refused")
        return self.s

    def reset(self):
        if self.s is not None:
            try:
                self.s.close()
            except Exception:
                pass
        self.s = None

    def cut(self):
        if self.s is not None:
            try:
                self.s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _cmd(self, *args, tail=None):
        parts = [b"*%d\r\n" % (len(args) + (1 if tail is not None else 0))]
        for a in args:
            parts.append(b"$%d\r\n%s\r\n" % (len(a), a))
        if tail is not None:
            parts.append(b"$%d\r\n" % len(tail))
        self.s.sendall(b"".join(parts))
        if tail is not None:
            self.s.sendall(tail)
            self.s.sendall(b"\r\n")

    def get_into(self, mv, key):
        self._c()
        self._cmd(b"GET", key.encode())
        line = self.rf.readline()
        if not line.startswith(b"$") or int(line[1:]) != len(mv):
            raise IOError("redis GET header %r" % line[:40])
        if self.rf.readinto(mv) != len(mv) or self.rf.read(2) != b"\r\n":
            raise IOError("redis short body")

    def set(self, key, mv):
        self._c()
        self._cmd(b"SET", key.encode(), tail=mv)
        if self.rf.readline() != b"+OK\r\n":
            raise IOError("redis SET failed")


def kv_key(i, j):
    return "p%04d.%d" % (i, j)


def redis_key(i):
    return "p%04d" % i


# ---------------------------------------------------------------- pool
def pool(cfg, jobs, work):
    """work(tid, i, state) -> (bytes, hash_s); retries 5 per part. Returns stats."""
    q = queue.Queue()
    for i in range(cfg.n):
        q.put(i)
    lock = threading.Lock()
    st = {"bytes": 0, "hash_cpu_s": 0.0, "retries": 0, "cuts": 0, "errors": {}, "first_byte_s": None, "err": None, "part_s": []}
    t0 = now()
    inflight = {}  # tid -> (start, state, part)
    cuts = {}
    done_flag = [False]

    def monitor():
        while not done_flag[0]:
            time.sleep(0.25)
            if SLOW_AFTER <= 0:
                continue
            with lock:
                ps = sorted(st.get("part_s") or [])
                med = ps[len(ps) // 2] if len(ps) >= 4 else None
                items = list(inflight.items())
            limit = max(SLOW_AFTER, 3 * med) if med else max(SLOW_AFTER, 20.0)
            for tid, (ts, state, i) in items:
                if now() - ts > limit and cuts.get(i, 0) < 4:
                    cuts[i] = cuts.get(i, 0) + 1
                    with lock:
                        st["cuts"] += 1
                        inflight.pop(tid, None)
                    for k in ("http", "redis"):
                        if k in state:
                            state[k].cut()

    threading.Thread(target=monitor, daemon=True).start()

    def run(tid):
        state = {}
        while st["err"] is None:
            try:
                i = q.get_nowait()
            except queue.Empty:
                return
            attempt = 0
            while True:
                try:
                    ts = now()
                    with lock:
                        inflight[tid] = (ts, state, i)
                    b, hs = work(tid, i, state, t0, st, lock)
                    with lock:
                        inflight.pop(tid, None)
                        st["bytes"] += b
                        st["hash_cpu_s"] += hs
                        st["part_s"].append(now() - ts)
                    break
                except Exception as e:  # noqa: BLE001
                    for k in ("http", "redis"):
                        if k in state:
                            state[k].reset()
                    with lock:
                        was_cut = tid not in inflight
                        inflight.pop(tid, None)
                    if was_cut and not isinstance(e, ValueError):
                        continue  # a cut is not a retry: fetch the part again at once
                    with lock:
                        st["retries"] += 1
                        k = str(e)[:60]
                        st["errors"][k] = st["errors"].get(k, 0) + 1
                    attempt += 1
                    if attempt > 5:
                        st["err"] = "part %d: %s" % (i, str(e)[:200])
                        break
                    time.sleep(min(8, 0.5 * 2 ** attempt))

    ts = [threading.Thread(target=run, args=(k,), daemon=True) for k in range(jobs)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    done_flag[0] = True
    st["wall_s"] = now() - t0
    ps = sorted(st.pop("part_s"))
    if ps:
        st["part_p50_s"] = round(ps[len(ps) // 2], 3)
        st["part_max_s"] = round(ps[-1], 3)
    return st


def mark_first(st, lock, t0):
    if st["first_byte_s"] is None:
        with lock:
            if st["first_byte_s"] is None:
                st["first_byte_s"] = round(now() - t0, 3)


# ---------------------------------------------------------------- down
def fetcher(cfg, src):
    c = cfg.c
    if src == "r2":
        def fetch(state, i, mv, off):
            h = state.setdefault("http", Http(c["r2_url"]))
            h.get_into(mv, h.path(), (off, off + len(mv) - 1))
    elif src == "kv":
        def fetch(state, i, mv, off):
            h = state.setdefault("http", Http(c["kv_url"], {"Authorization": "Bearer " + c["kv_token"]}))
            for j in range((len(mv) + KV_SUB - 1) // KV_SUB):
                h.get_into(mv[j * KV_SUB:(j + 1) * KV_SUB], h.path("/k/" + kv_key(i, j)))
    elif src == "redis":
        def fetch(state, i, mv, off):
            r = state.setdefault("redis", Redis(c["redis_host"], c["redis_port"], c["redis_pw"]))
            r.get_into(mv, redis_key(i))
    else:
        raise SystemExit("src?")
    return fetch


def down(a, cfg):
    fetch = fetcher(cfg, a.src)
    res = {"op": "down", "src": a.src, "sink": a.sink, "jobs": a.jobs, "size": cfg.size}
    t_setup = now()
    if a.sink == "gpu":
        import torch
        torch.cuda.init()
        dev = torch.empty(cfg.size, dtype=torch.uint8, device="cuda")
        torch.cuda.synchronize()
        pinned = [torch.empty(cfg.ps, dtype=torch.uint8, pin_memory=True) for _ in range(a.jobs)]
        streams = [torch.cuda.Stream() for _ in range(a.jobs)]
        bufs = [memoryview(p.numpy()).cast("B") for p in pinned]
        pending = [False] * a.jobs
    else:
        part = a.out + ".part"
        fd = os.open(part, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
        os.posix_fallocate(fd, 0, cfg.size)
        bufs = [memoryview(bytearray(cfg.ps)) for _ in range(a.jobs)]
    res["setup_s"] = round(now() - t_setup, 3)

    def work(tid, i, state, t0, st, lock):
        off, n = cfg.span(i)
        if a.sink == "gpu" and pending[tid]:
            streams[tid].synchronize()  # the buffer's previous copy is done
            pending[tid] = False
        mv = bufs[tid][:n]
        fetch(state, i, mv, off)
        mark_first(st, lock, t0)
        th = now()
        if hashlib.sha256(mv).hexdigest() != cfg.parts[i]:
            raise IOError("part %d sha256 mismatch" % i)
        hs = now() - th
        if a.sink == "gpu":
            with torch.cuda.stream(streams[tid]):
                dev[off:off + n].copy_(pinned[tid][:n], non_blocking=True)
            pending[tid] = True
        else:
            w = 0
            while w < n:
                w += os.pwrite(fd, mv[w:], off + w)
        return n, hs

    st = pool(cfg, a.jobs, work)
    res.update(st)
    if st["err"]:
        res["ok"] = False
        print(json.dumps(res), flush=True)
        return 1
    tf = now()
    if a.sink == "gpu":
        torch.cuda.synchronize()
        res["finalize_s"] = round(now() - tf, 3)  # last H2D copies
        if a.verify_gpu:
            tv = now()
            h = hashlib.sha256()
            for off in range(0, cfg.size, cfg.ps):
                h.update(dev[off:off + cfg.ps].cpu().numpy().tobytes())
            res["verify_gpu_whole_sha256_ok"] = h.hexdigest() == cfg.c["sha256"]
            res["verify_gpu_s"] = round(now() - tv, 3)
    else:
        os.close(fd)
        os.rename(part, a.out)
        res["finalize_s"] = round(now() - tf, 3)  # close + rename
        if a.whole_hash:
            res.update(hashfile(a.out, cfg))
    res["total_s"] = round(st["wall_s"] + res["finalize_s"], 3)
    res["gb_per_s"] = round(cfg.size / res["total_s"] / 1e9, 3)
    res["wall_s"] = round(res["wall_s"], 3)
    res["hash_cpu_s"] = round(res["hash_cpu_s"], 3)
    res["ok"] = True
    print(json.dumps(res), flush=True)
    return 0


def hashfile(path, cfg):
    t = now()
    h = hashlib.sha256()
    with open(path, "rb", buffering=0) as f:
        buf = bytearray(16 << 20)
        mv = memoryview(buf)
        while True:
            k = f.readinto(buf)
            if not k:
                break
            h.update(mv[:k])
    return {"whole_hash_s": round(now() - t, 3), "whole_sha256_ok": h.hexdigest() == cfg.c["sha256"]}


# ---------------------------------------------------------------- up
def up(a, cfg):
    c = cfg.c
    fd = os.open(a.file, os.O_RDONLY)
    bufs = [memoryview(bytearray(cfg.ps)) for _ in range(a.jobs)]
    etags = {}
    res = {"op": "up", "dst": a.dst, "run": a.run, "jobs": a.jobs, "size": cfg.size}
    if a.dst == "r2":
        upl = c["r2_up"][a.run]

    def work(tid, i, state, t0, st, lock):
        off, n = cfg.span(i)
        mv = bufs[tid][:n]
        k = os.preadv(fd, [mv], off)
        assert k == n
        th = now()
        if hashlib.sha256(mv).hexdigest() != cfg.parts[i]:
            raise IOError("source part %d sha256 mismatch" % i)
        hs = now() - th
        if a.dst == "r2":
            h = state.setdefault("http", Http(upl["parts"][0]))
            u = urllib.parse.urlsplit(upl["parts"][i])
            r, _ = h.send("PUT", u.path + "?" + u.query, mv)
            etags[i + 1] = r.getheader("ETag")
        elif a.dst == "kv":
            h = state.setdefault("http", Http(c["kv_url"], {"Authorization": "Bearer " + c["kv_token"]}))
            for j in range((n + KV_SUB - 1) // KV_SUB):
                h.send("PUT", h.path("/k/" + kv_key(i, j)), mv[j * KV_SUB:(j + 1) * KV_SUB])
        else:
            r = state.setdefault("redis", Redis(c["redis_host"], c["redis_port"], c["redis_pw"]))
            r.set(redis_key(i), mv)
        mark_first(st, lock, t0)
        return n, hs

    st = pool(cfg, a.jobs, work)
    res.update(st)
    if st["err"]:
        res["ok"] = False
        print(json.dumps(res), flush=True)
        return 1
    tf = now()
    if a.dst == "r2":
        xml = "<CompleteMultipartUpload>" + "".join(
            "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>" % (k, etags[k]) for k in sorted(etags)) + "</CompleteMultipartUpload>"
        h = Http(upl["complete"])
        u = urllib.parse.urlsplit(upl["complete"])
        _, body = h.send("POST", u.path + "?" + u.query, xml.encode(), {"Content-Type": "application/xml"})
        if b"<Error>" in body:
            raise SystemExit("complete failed: " + body[:200].decode(errors="replace"))
    elif a.dst == "redis":
        r = Redis(c["redis_host"], c["redis_port"], c["redis_pw"])
        r._c()
        r._cmd(b"DBSIZE")
        res["redis_keys"] = int(r.rf.readline()[1:])
    res["finalize_s"] = round(now() - tf, 3)
    res["total_s"] = round(st["wall_s"] + res["finalize_s"], 3)
    res["gb_per_s"] = round(cfg.size / res["total_s"] / 1e9, 3)
    res["wall_s"] = round(res["wall_s"], 3)
    res["hash_cpu_s"] = round(res["hash_cpu_s"], 3)
    res["ok"] = True
    print(json.dumps(res), flush=True)
    return 0


def gpuload(a, cfg):
    """disk -> pinned -> VRAM in 64 MiB parts, one thread (as a loader would)."""
    import torch
    torch.cuda.init()
    t = now()
    dev = torch.empty(cfg.size, dtype=torch.uint8, device="cuda")
    pin = [torch.empty(cfg.ps, dtype=torch.uint8, pin_memory=True) for _ in range(2)]
    ev = [None, None]
    with open(a.file, "rb", buffering=0) as f:
        k = 0
        for off in range(0, cfg.size, cfg.ps):
            b = k % 2
            if ev[b] is not None:
                ev[b].synchronize()
            n = f.readinto(memoryview(pin[b].numpy()).cast("B")[:min(cfg.ps, cfg.size - off)])
            dev[off:off + n].copy_(pin[b][:n], non_blocking=True)
            ev[b] = torch.cuda.Event()
            ev[b].record()
            k += 1
    torch.cuda.synchronize()
    s = now() - t
    print(json.dumps({"op": "gpuload", "total_s": round(s, 3), "gb_per_s": round(cfg.size / s / 1e9, 3), "ok": True}), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("op", choices=["down", "up", "gpuload", "hashfile"])
    ap.add_argument("--cfg", default=os.environ.get("XBENCH_CFG", "/opt/xb/cfg.json"))
    ap.add_argument("--src")
    ap.add_argument("--dst")
    ap.add_argument("--sink", default="disk")
    ap.add_argument("-j", "--jobs", type=int, default=32)
    ap.add_argument("--out", default="/data/out.safetensors")
    ap.add_argument("--file", default="/data/src.safetensors")
    ap.add_argument("--run", type=int, default=0)
    ap.add_argument("--whole-hash", action="store_true")
    ap.add_argument("--verify-gpu", action="store_true")
    ap.add_argument("--slow-after", type=float, default=4.0, help="watchdog floor in s (0: off)")
    a = ap.parse_args()
    global SLOW_AFTER
    SLOW_AFTER = a.slow_after
    cfg = Cfg(a.cfg)
    if a.op == "down":
        return down(a, cfg)
    if a.op == "up":
        return up(a, cfg)
    if a.op == "gpuload":
        return gpuload(a, cfg)
    r = hashfile(a.file, cfg)
    r["op"] = "hashfile"
    print(json.dumps(r), flush=True)


if __name__ == "__main__":
    sys.exit(main() or 0)
