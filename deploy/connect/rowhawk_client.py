"""Call RowHawk, and check its messages, from any Python system. No packages needed. Works in AWS Lambda.

Set ROWHAWK_URL, ROWHAWK_TOKEN (the admin token) and ROWHAWK_WEBHOOK_SECRET from your secrets store.
"""
import hashlib
import hmac
import json
import os
import time
import urllib.request


def call(method, path, body=None):
    req = urllib.request.Request(os.environ["ROWHAWK_URL"] + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + os.environ["ROWHAWK_TOKEN"], "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def is_from_rowhawk(signature, body):
    """body must be the exact bytes that arrived."""
    parts = dict(p.partition("=")[::2] for p in (signature or "").split(","))
    stamp = parts.get("t", "")
    if not stamp.isdigit() or abs(time.time() - int(stamp)) > 300:
        return False
    want = hmac.new(os.environ["ROWHAWK_WEBHOOK_SECRET"].encode(), stamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(want, parts.get("v1", ""))


def lambda_handler(event, context):
    """Example: start a pipeline when a file lands in S3."""
    return call("POST", "/v1/runs", {"pipelines": ["sales"]})
