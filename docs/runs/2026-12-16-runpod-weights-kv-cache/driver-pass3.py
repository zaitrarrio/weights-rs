#!/usr/bin/env python3
"""On the pod: R2 direct against the KV cache Worker, cold and warm; results to /srv/results.jsonl.
Logs scrub URLs. Each record: tag, round, wall time, the child's CPU seconds, the tool's last lines."""
import json, os, re, resource, shutil, subprocess, time

X = "/opt/xb"
OUT = "/srv/results.jsonl"
URL = re.compile(r"https?://[^ '\"]*")
RUNS = int(os.environ.get("XB_RUNS", "5"))


def log(msg):
    print(time.strftime("%H:%M:%S ") + URL.sub("<url>", msg), flush=True)


def clean():
    shutil.rmtree("/data/w", ignore_errors=True)
    os.makedirs("/data/w", exist_ok=True)


def run(tag, rnd, plan, j, *extra):
    clean()
    subprocess.run(["sync"])
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.perf_counter()
    p = subprocess.run([f"{X}/weights", "plan", f"{X}/{plan}", "-j", str(j), "--progress", "0", *extra], capture_output=True, text=True)
    wall = time.perf_counter() - t0
    r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    tail = [URL.sub("<url>", l) for l in (p.stdout + p.stderr).splitlines() if l.strip()]
    rec = {"tag": tag, "round": rnd, "j": j, "extra": list(extra), "rc": p.returncode, "wall_s": round(wall, 3),
           "cpu_user_s": round(r1.ru_utime - r0.ru_utime, 2), "cpu_sys_s": round(r1.ru_stime - r0.ru_stime, 2),
           "fallback": any("from their fallback" in l for l in tail), "tail": tail[-4:]}
    with open(OUT, "a") as f:
        f.write(json.dumps(rec) + "\n")
    log(f"{tag} r{rnd} j{j}: rc={p.returncode} {wall:.1f}s {'|'.join(tail[-2:])[-300:]}")


# Pass 3: the Worker as shipped (one piece looked up ahead per response).
# Cold: a 10 GB file never read through the cache.
run("cold-r2", 0, "cold-r2.plan", 64)
run("cold-cache-1st", 0, "cold-cache.plan", 64)
run("cold-cache-2nd", 0, "cold-cache.plan", 64)
# Warm: the transformer, filled in pass 1.
for k in range(RUNS):
    run("warm-r2", k, "tr-r2.plan", 32)
    run("warm-cache", k, "tr-cache.plan", 32)
    run("warm-r2", k, "tr-r2.plan", 64)
    run("warm-cache", k, "tr-cache.plan", 64)
clean()
open("/srv/DONE", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
log("DONE")
