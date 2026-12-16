#!/usr/bin/env python3
"""On the GPU pod: every method, RUNS rounds, interleaved; results to /srv/results.jsonl.
Logs are scrubbed of URLs. Each record: tag, round, wall time, the children's CPU seconds, and the
tool's own JSON (xbench) or summary line (r2-fetch, weights)."""
import json, os, re, resource, shutil, subprocess, sys, time

XB = "/opt/xb"
RUNS = int(os.environ.get("XB_RUNS", "3"))
OUT = "/srv/results.jsonl"
D = "/data"
SRC = f"{D}/src.safetensors"
URL = re.compile(r"https?://[^ '\"]*")
PY = sys.executable


def log(msg):
    print(time.strftime("%H:%M:%S ") + URL.sub("<url>", msg), flush=True)


def clean():
    for p in (f"{D}/out.safetensors", f"{D}/out.safetensors.part", f"{D}/rf", f"{D}/w"):
        if os.path.isdir(p):
            shutil.rmtree(p)
        elif os.path.exists(p):
            os.remove(p)
    os.makedirs(f"{D}/w", exist_ok=True)


def run(tag, rnd, cmd):
    clean_before = tag not in ("hashfile", "gpuload") and not tag.startswith("up-")
    if clean_before:
        clean()
    subprocess.run(["sync"])
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.perf_counter()
    p = subprocess.run(cmd, capture_output=True, text=True)
    wall = time.perf_counter() - t0
    r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    rec = {"tag": tag, "round": rnd, "rc": p.returncode, "wall_s": round(wall, 3),
           "cpu_user_s": round(r1.ru_utime - r0.ru_utime, 2), "cpu_sys_s": round(r1.ru_stime - r0.ru_stime, 2)}
    js = [l for l in p.stdout.splitlines() if l.startswith("{")]
    if js:
        rec["tool"] = json.loads(js[-1])
    tail = [URL.sub("<url>", l) for l in (p.stdout + p.stderr).splitlines() if l.strip()][-3:]
    rec["tail"] = tail
    with open(OUT, "a") as f:
        f.write(json.dumps(rec) + "\n")
    log(f"{tag} r{rnd}: rc={p.returncode} {wall:.1f}s {'|'.join(tail)[-300:]}")
    return rec


def xb(*a):
    return [PY, f"{XB}/xbench.py", "--cfg", f"{XB}/cfg.json", *a]


def pass2():
    """Every source with the watchdog harness, the two tools in the same rounds."""
    W = f"{XB}/weights"
    rf = [PY, f"{XB}/r2-fetch.py", "--root", f"{D}/rf", "--plan", f"{XB}/cfg.json.rfetch-plan.json"]
    for k in range(RUNS):
        run("p2-rfetch", k, rf)
        run("p2-weights-j32", k, [W, "plan", f"{XB}/cfg.json.weights-plan", "-j", "32", "--progress", "0"])
        run("p2-xb-r2-disk", k, xb("down", "--src", "r2", "--sink", "disk", "-j", "32", "--whole-hash"))
        if k == 0:
            os.replace(f"{D}/out.safetensors", SRC)
        run("p2-xb-r2-gpu", k, xb("down", "--src", "r2", "--sink", "gpu", "-j", "32", *(["--verify-gpu"] if k == 0 else [])))
        run("p2-xb-kv-disk", k, xb("down", "--src", "kv", "--sink", "disk", "-j", "32", "--whole-hash"))
        run("p2-xb-kv-gpu", k, xb("down", "--src", "kv", "--sink", "gpu", "-j", "32"))
        run("p2-xb-redis-disk", k, xb("down", "--src", "redis", "--sink", "disk", "-j", "8", "--whole-hash"))
        run("p2-xb-redis-gpu", k, xb("down", "--src", "redis", "--sink", "gpu", "-j", "8"))
    for k in range(RUNS):
        run("p2-gpuload", k, xb("gpuload", "--file", SRC))
    # KV uploads at lower concurrency (pass 1's -j 32 hit many errors), then one read of what was written
    for j in (8, 16):
        run(f"p2-up-kv-j{j}", 0, xb("up", "--dst", "kv", "--run", "0", "-j", str(j), "--file", SRC))
    run("p2-xb-kv-disk-after-rewrite", 0, xb("down", "--src", "kv", "--sink", "disk", "-j", "32"))
    for j in (16, 64):
        run(f"p2-xb-kv-disk-j{j}", 0, xb("down", "--src", "kv", "--sink", "disk", "-j", str(j)))
    clean()
    open("/srv/DONE2", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    log("DONE2")


def pass3():
    """weights v0.3.0 against this change (write blocks, tail splits), with r2-fetch.py in the same rounds."""
    rf = [PY, f"{XB}/r2-fetch.py", "--root", f"{D}/rf", "--plan", f"{XB}/cfg.json.rfetch-plan.json"]
    plan = f"{XB}/cfg.json.weights-plan"
    for k in range(RUNS):
        run("p3-rfetch", k, rf)
        run("p3-w030-j32", k, [f"{XB}/weights", "plan", plan, "-j", "32", "--progress", "0"])
        run("p3-wnew-j32", k, [f"{XB}/weights-new", "plan", plan, "-j", "32", "--progress", "0"])
        run("p3-wnew-j64", k, [f"{XB}/weights-new", "plan", plan, "-j", "64", "--progress", "0"])
        run("p3-wnew-j32-nosplit", k, [f"{XB}/weights-new", "plan", plan, "-j", "32", "--no-split", "--progress", "0"])
    clean()
    open("/srv/DONE3", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    log("DONE3")


def pass4():
    """The change with live-rate splits: -j 32 / 64, splits on and off, 128 MiB ranges."""
    rf = [PY, f"{XB}/r2-fetch.py", "--root", f"{D}/rf", "--plan", f"{XB}/cfg.json.rfetch-plan.json"]
    plan = f"{XB}/cfg.json.weights-plan"
    w = lambda *a: [f"{XB}/weights-new", "plan", plan, "--progress", "0", *a]
    for k in range(RUNS):
        run("p4-rfetch", k, rf)
        run("p4-wnew-j32", k, w("-j", "32"))
        run("p4-wnew-j64", k, w("-j", "64"))
        run("p4-wnew-j64-nosplit", k, w("-j", "64", "--no-split"))
        run("p4-wnew-j64-c128", k, w("-j", "64", "--chunk-mb", "128"))
    clean()
    open("/srv/DONE4", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    log("DONE4")


def pass5():
    """The v0.4.0 release binary against v0.3.0 and r2-fetch.py, the same rounds."""
    rf = [PY, f"{XB}/r2-fetch.py", "--root", f"{D}/rf", "--plan", f"{XB}/cfg.json.rfetch-plan.json"]
    plan = f"{XB}/cfg.json.weights-plan"
    w = lambda b, *a: [f"{XB}/{b}", "plan", plan, "--progress", "0", *a]
    for k in range(RUNS):
        run("p5-rfetch", k, rf)
        run("p5-w030-j32", k, w("weights", "-j", "32"))
        run("p5-w040-j32", k, w("weights-new", "-j", "32"))
        run("p5-w040-j64", k, w("weights-new", "-j", "64"))
        run("p5-w040-j32-nosplit", k, w("weights-new", "-j", "32", "--no-split"))
    clean()
    open("/srv/DONE5", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    log("DONE5")


def main():
    os.makedirs(D, exist_ok=True)
    if os.environ.get("XB_PASS") == "5":
        return pass5()
    if os.environ.get("XB_PASS") == "4":
        return pass4()
    if os.environ.get("XB_PASS") == "3":
        return pass3()
    if os.environ.get("XB_PASS") == "2":
        return pass2()
    nvsmi = subprocess.run(["nvidia-smi", "--query-gpu=name,driver_version,pcie.link.gen.max,pcie.link.width.max", "--format=csv,noheader"], capture_output=True, text=True).stdout.strip()
    info = {"tag": "host", "gpu": nvsmi, "cpus": os.cpu_count(), "mem_gb": round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1),
            "dc": os.environ.get("RUNPOD_DC_ID", ""), "python": sys.version.split()[0]}
    try:
        import torch
        info["torch"] = torch.__version__
    except Exception:
        pass
    with open(OUT, "a") as f:
        f.write(json.dumps(info) + "\n")
    log(json.dumps(info))
    W = f"{XB}/weights"
    rf = [PY, f"{XB}/r2-fetch.py", "--root", f"{D}/rf", "--plan", f"{XB}/cfg.json.rfetch-plan.json"]
    # Phase A: R2 -> this box, every method.
    for k in range(RUNS):
        run("rfetch", k, rf)
        run("rfetch-fullhash", k, rf + ["--full-hash"])
        run("weights-j32", k, [W, "plan", f"{XB}/cfg.json.weights-plan", "-j", "32", "--progress", "0"])
        run("weights-j32-nohash", k, [W, "plan", f"{XB}/cfg.json.weights-plan-nohash", "-j", "32", "--progress", "0"])
        run("xb-r2-disk", k, xb("down", "--src", "r2", "--sink", "disk", "-j", "32", "--whole-hash"))
        if k == 0:
            os.replace(f"{D}/out.safetensors", SRC)
        run("xb-r2-gpu", k, xb("down", "--src", "r2", "--sink", "gpu", "-j", "32", *(["--verify-gpu"] if k == 0 else [])))
    for k in range(RUNS):
        run("hashfile", k, xb("hashfile", "--file", SRC))
        run("gpuload", k, xb("gpuload", "--file", SRC))
    # Phase B: uploads from this box's disk (page cache warm after hashfile).
    for k in range(RUNS):
        run("up-r2", k, xb("up", "--dst", "r2", "--run", str(k), "-j", "16", "--file", SRC))
        run("up-kv", k, xb("up", "--dst", "kv", "--run", str(k), "-j", "32", "--file", SRC))
        run("up-redis", k, xb("up", "--dst", "redis", "--run", str(k), "-j", "8", "--file", SRC))
    # Phase C: downloads from KV and Redis (KV round 0 is the cold read).
    for k in range(RUNS):
        run("xb-kv-disk", k, xb("down", "--src", "kv", "--sink", "disk", "-j", "32", "--whole-hash"))
        run("xb-kv-gpu", k, xb("down", "--src", "kv", "--sink", "gpu", "-j", "32", *(["--verify-gpu"] if k == 0 else [])))
        run("xb-redis-disk", k, xb("down", "--src", "redis", "--sink", "disk", "-j", "8", "--whole-hash"))
        run("xb-redis-gpu", k, xb("down", "--src", "redis", "--sink", "gpu", "-j", "8", *(["--verify-gpu"] if k == 0 else [])))
    for j in (4, 16, 32):
        run(f"xb-redis-disk-j{j}", 0, xb("down", "--src", "redis", "--sink", "disk", "-j", str(j)))
    for j in (16, 64):
        run(f"xb-r2-gpu-j{j}", 0, xb("down", "--src", "r2", "--sink", "gpu", "-j", str(j)))
    clean()
    open("/srv/DONE", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    log("DONE")


if __name__ == "__main__":
    main()
