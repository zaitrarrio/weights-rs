import boto3, hashlib, json, os, urllib.request
ACCOUNT = "0cd06fd37ee4e07de370821cb3852a8a"
def s3():
    tok = os.environ["CLOUDFLARE_API_TOKEN"]
    req = urllib.request.Request(f"https://api.cloudflare.com/client/v4/accounts/{ACCOUNT}/tokens/verify", headers={"Authorization": f"Bearer {tok}"})
    tid = json.load(urllib.request.urlopen(req))["result"]["id"]
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=f"https://{ACCOUNT}.r2.cloudflarestorage.com", aws_access_key_id=tid,
                        aws_secret_access_key=hashlib.sha256(tok.encode()).hexdigest(), region_name="auto",
                        config=Config(signature_version="s3v4"))
