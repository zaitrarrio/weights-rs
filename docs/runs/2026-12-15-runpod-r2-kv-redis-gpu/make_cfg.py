#!/usr/bin/env python3
"""Build the bench's secret config (presigned URLs, tokens): never printed.

  make_cfg.py OUT --manifest M.json --path transformer/... --obj-key weights/...   (a real file in fv-weights)
  make_cfg.py OUT --synthetic FILE                                                 (a local test file, uploaded to the scratch bucket)
Also writes OUT.rfetch-plan.json (r2-fetch.py's plan) and OUT.weights-plan (weights-rs plan lines).
"""
import argparse, hashlib, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import r2

TTL = 6 * 3600
SCRATCH = "weights-bench-scratch"


def wpriv(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--manifest")
    ap.add_argument("--dest", default="fastwan21-1.3b")
    ap.add_argument("--path")
    ap.add_argument("--synthetic")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--redis", default="", help="host:port")
    ap.add_argument("--redis-pw-file", default="")
    ap.add_argument("--target", default="/data/w/diffusion_pytorch_model.safetensors")
    a = ap.parse_args()
    s3 = r2.s3()
    here = os.path.dirname(os.path.abspath(__file__))
    if a.synthetic:
        ps = 64 << 20
        data = open(a.synthetic, "rb").read()
        parts = [hashlib.sha256(data[o:o + ps]).hexdigest() for o in range(0, len(data), ps)]
        f = {"path": "synthetic.bin", "size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "parts": parts}
        key = "synthetic/synthetic.bin"
        s3.put_object(Bucket=SCRATCH, Key=key, Body=data)
        bucket, rev = SCRATCH, "0" * 40
    else:
        m = json.load(open(a.manifest))
        ps = m["part_size"]
        f = next(x for x in m["files"] if x["path"] == a.path)
        bucket, rev = "fv-weights", m["rev"]
        key = f"weights/{a.dest}/{rev}/{a.path}"
    get_url = s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=TTL)
    ups = []
    for k in range(a.runs):
        ukey = f"upload/run{k}/{os.path.basename(f['path'])}"
        mp = s3.create_multipart_upload(Bucket=SCRATCH, Key=ukey)
        uid = mp["UploadId"]
        n = len(f["parts"])
        ups.append({
            "key": ukey, "upload_id": uid,
            "parts": [s3.generate_presigned_url("upload_part", Params={"Bucket": SCRATCH, "Key": ukey, "UploadId": uid, "PartNumber": p + 1}, ExpiresIn=TTL) for p in range(n)],
            "complete": s3.generate_presigned_url("complete_multipart_upload", Params={"Bucket": SCRATCH, "Key": ukey, "UploadId": uid}, ExpiresIn=TTL),
        })
    cfg = {"size": f["size"], "part_size": ps, "parts": f["parts"], "sha256": f["sha256"], "r2_url": get_url, "r2_up": ups,
           "kv_url": open(os.path.join(here, "kv_url")).read().strip(), "kv_token": open(os.path.join(here, "kv_token")).read().strip()}
    if a.redis:
        h, p = a.redis.rsplit(":", 1)
        cfg.update(redis_host=h, redis_port=int(p), redis_pw=open(a.redis_pw_file).read().strip())
    wpriv(a.out, json.dumps(cfg))
    import importlib.util
    plan = {"format": "fv-weights-plan/1", "expires_at": int(time.time() + TTL),
            "trees": [{"dest": a.dest if not a.synthetic else "synthetic", "rev": rev, "part_size": ps, "total_bytes": f["size"],
                       "files": [dict(f, url=get_url)]}]}
    wpriv(a.out + ".rfetch-plan.json", json.dumps(plan))
    wpriv(a.out + ".weights-plan", f"{get_url} {f['size']} {a.target} sha256={f['sha256']}\n")
    wpriv(a.out + ".weights-plan-nohash", f"{get_url} {f['size']} {a.target}\n")
    print(f"cfg: {f['size']} bytes, {len(f['parts'])} parts, {a.runs} upload runs -> {a.out}")


if __name__ == "__main__":
    main()
