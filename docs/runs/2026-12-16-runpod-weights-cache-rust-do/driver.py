#!/usr/bin/env python3
"""On the pod: R2 direct against the Rust cache Worker with each store (r2: R2 through the
Worker, kv, do), cold then warm; results to /srv/results.jsonl. Logs scrub URLs. Each
record: tag, file, round, wall time, the child's CPU seconds, sha256, the tool's last lines."""
import json, os, re, resource, shutil, subprocess, time

X = "/opt/xb"
OUT = "/srv/results.jsonl"
URL = re.compile(r"https?://[^ '\"]*")
J = 64


def log(msg):
    print(time.strftime("%H:%M:%S ") + URL.sub("<url>", msg), flush=True)


def clean():
    shutil.rmtree("/data/w", ignore_errors=True)
    os.makedirs("/data/w", exist_ok=True)


def run(tag, name, rnd):
    clean()
    subprocess.run(["sync"])
    plan = f"{X}/{name}-{tag}.plan"
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.perf_counter()
    p = subprocess.run([f"{X}/weights", "plan", plan, "-j", str(J), "--progress", "0"], capture_output=True, text=True)
    wall = time.perf_counter() - t0
    r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    tail = [URL.sub("<url>", l) for l in (p.stdout + p.stderr).splitlines() if l.strip()]
    rec = {"tag": tag, "file": name, "round": rnd, "j": J, "rc": p.returncode, "wall_s": round(wall, 3),
           "start": time.strftime("%H:%M:%S", time.gmtime(time.time() - wall)),
           "cpu_user_s": round(r1.ru_utime - r0.ru_utime, 2), "cpu_sys_s": round(r1.ru_stime - r0.ru_stime, 2),
           "fallback": any("from their fallback" in l for l in tail), "tail": tail[-4:]}
    files = [os.path.join("/data/w", f) for f in os.listdir("/data/w") if f.endswith(".safetensors")]
    if files:
        rec["sha256"] = subprocess.run(["sha256sum", files[0]], capture_output=True, text=True).stdout.split()[0]
    with open(OUT, "a") as f:
        f.write(json.dumps(rec) + "\n")
    log(f"{name} {tag} r{rnd}: rc={p.returncode} {wall:.1f}s {'|'.join(tail[-2:])[-300:]}")


# Cold: neither file has been read through this KV namespace or these shards.
for name in ("tr", "l2"):
    run("r2", name, 0)
    run("wr2", name, 0)
    for n in (1, 2, 3):
        run("wkv", name, n)
    for n in (1, 2, 3):
        run("wdo", name, n)
    run("r2", name, 9)
# Warm: interleaved.
for k in range(2):
    for name in ("tr", "l2"):
        for tag in ("r2", "wkv", "wdo"):
            run(tag, name, 10 + k)
clean()
open("/srv/DONE", "w").write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
log("DONE")
