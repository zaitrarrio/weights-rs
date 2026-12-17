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
    if os.path.exists("/data/w/out.safetensors"):
        rec["sha256"] = subprocess.run(["sha256sum", "/data/w/out.safetensors"], capture_output=True, text=True).stdout.split()[0]
    with open(OUT, "a") as f:
        f.write(json.dumps(rec) + "\n")
    log(f"{tag} r{rnd} j{j}: rc={p.returncode} {wall:.1f}s {'|'.join(tail[-2:])[-300:]}")


# Pass 4: cold reads only, with at most 2 KV writes in flight per isolate.
# Two files never read through the cache; R2 direct, then three reads through it.
for name in ("te", "tr"):
    run("cold-r2", 0, f"{name}-r2.plan", 64)
    for n in (1, 2, 3):
        run(f"cold-cache-{n}", 0, f"{name}-cache.plan", 64)
clean()
open("/srv/DONE", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
log("DONE")
