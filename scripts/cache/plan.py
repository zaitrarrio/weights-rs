#!/usr/bin/env python3
"""A weights plan through the cache Worker (`cache/`), with R2 behind it.

  plan.py PREFIX... [--bucket fv-weights] [--hours 12] [--store kv|do|r2] [--json OUT.json] [--lines OUT.plan --root DIR]

Lists every R2 key under each PREFIX (e.g. `weights/longlive-rs/564d3ef-20261206/`)
and writes, for each, the cache's signed GET and the R2 presigned GET as its
fallback. `--store` picks where the Worker keeps the pieces (KV, the sharded
Durable Objects, or nowhere: R2 through the Worker); it is not signed.


- `--json`: the `trees` plan, `{"key": {"url": CACHE, "fallback": R2}}`
  (`weights fetch --plan`, longlive `weights fetch --plan`);
- `--lines`: `weights plan` lines, `CACHE SIZE DEST fallback=R2`, DEST the
  key below its PREFIX under `--root`.

Environment (never on a box): `CLOUDFLARE_API_TOKEN` (R2's S3 keys are derived
from it: id and SHA-256), `CLOUDFLARE_ACCOUNT_ID`, `WEIGHTS_CACHE_URL` (the
Worker, e.g. https://weights-cache.<sub>.workers.dev) and
`WEIGHTS_CACHE_SIGN_KEY` (its `SIGN_KEY` secret). The outputs hold
credentials: written 0600, never printed.
"""
import argparse, hashlib, hmac, json, os, sys, time, urllib.parse, urllib.request


def s3(account):
    import boto3
    from botocore.config import Config

    tok = os.environ["CLOUDFLARE_API_TOKEN"]
    req = urllib.request.Request(
        f"https://api.cloudflare.com/client/v4/accounts/{account}/tokens/verify",
        headers={"Authorization": f"Bearer {tok}"},
    )
    tid = json.load(urllib.request.urlopen(req))["result"]["id"]
    return boto3.client(
        "s3",
        endpoint_url=f"https://{account}.r2.cloudflarestorage.com",
        aws_access_key_id=tid,
        aws_secret_access_key=hashlib.sha256(tok.encode()).hexdigest(),
        region_name="auto",
        config=Config(signature_version="s3v4"),
    )


def cache_url(base, key, exp, secret, size=None, etag=None):
    """The Worker's signed GET (src/logic.rs `sign`): HMAC-SHA256(secret,
    "GET\\n<key>\\n<exp>\\n<size>\\n<etag>"), which names the object's version so the
    Worker reads no head; without size and etag, "GET\\n<key>\\n<exp>"."""
    path = f"{base.rstrip('/')}/o/{urllib.parse.quote(key, safe='/')}"
    if size is None:
        sig = hmac.new(secret.encode(), f"GET\n{key}\n{exp}".encode(), hashlib.sha256).hexdigest()
        return f"{path}?exp={exp}&sig={sig}"
    msg = f"GET\n{key}\n{exp}\n{size}\n{etag}"
    sig = hmac.new(secret.encode(), msg.encode(), hashlib.sha256).hexdigest()
    return f"{path}?exp={exp}&size={size}&etag={urllib.parse.quote(etag, safe='')}&sig={sig}"


def wpriv(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("prefix", nargs="+")
    ap.add_argument("--bucket", default="fv-weights")
    ap.add_argument("--hours", type=float, default=12)
    ap.add_argument("--json")
    ap.add_argument("--lines")
    ap.add_argument("--root", default=".")
    ap.add_argument("--store", choices=["kv", "do", "r2"], default="kv")
    a = ap.parse_args()
    if not (a.json or a.lines):
        sys.exit("plan.py: give --json and/or --lines")
    account = os.environ["CLOUDFLARE_ACCOUNT_ID"]
    base = os.environ["WEIGHTS_CACHE_URL"]
    secret = os.environ["WEIGHTS_CACHE_SIGN_KEY"]
    ttl = int(a.hours * 3600)
    exp = int(time.time()) + ttl
    c = s3(account)
    plan, lines, total = {}, [], 0
    for prefix in a.prefix:
        n = 0
        for page in c.get_paginator("list_objects_v2").paginate(Bucket=a.bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                k, size = o["Key"], o["Size"]
                r2 = c.generate_presigned_url("get_object", Params={"Bucket": a.bucket, "Key": k}, ExpiresIn=ttl)
                url = cache_url(base, k, exp, secret, size, o["ETag"].strip('"')) + f"&store={a.store}"
                plan[k] = {"url": url, "fallback": r2}
                dest = os.path.join(a.root, k[len(prefix):].lstrip("/") or os.path.basename(k))
                lines.append(f"{url} {size} {dest} fallback={r2}")
                n += 1
                total += size
        if n == 0:
            sys.exit(f"plan.py: nothing under {a.bucket}/{prefix}")
    if a.json:
        wpriv(a.json, json.dumps(plan, indent=0))
    if a.lines:
        wpriv(a.lines, "\n".join(lines) + "\n")
    print(f"plan.py: {len(plan)} keys, {total / 1e9:.2f} GB, valid {a.hours:g} h", file=sys.stderr)


if __name__ == "__main__":
    main()
