"""Ask the customer's own PipeHawk why a pipeline failed. Optional: without it, or when it is slow or away, everything works as before.

The error text goes only to that PipeHawk, which runs on the customer's side like this data plane. From its answer only the
part "general" is used, which never holds a value from the error.
"""
import json
import logging
import urllib.parse
import urllib.request

from ..trace import clean_why
from . import secret

log = logging.getLogger("rowhawk.data")
LOCAL = ("localhost", "127.0.0.1", "::1")


def check(c):
    """What is wrong with the [pipehawk] settings, or nothing."""
    if not isinstance(c, dict) or not c.get("url") or not c.get("token") or set(c) - {"url", "token"}:
        return 'needs url and token, and nothing else. For example url = "http://127.0.0.1:8702" and token = "env:PIPEHAWK_TOKEN"'
    if not secret.is_place(c["token"]) or secret.problem(c["token"]):
        return 'token: don\'t write secrets in this file. Use token = "env:PIPEHAWK_TOKEN", "file:/a/file" or "vault:PATH#FIELD"'
    u = urllib.parse.urlparse(str(c["url"]))
    if not u.hostname or u.username or u.scheme != "https" and not (u.scheme == "http" and u.hostname in LOCAL):
        return "url must start with https://, because error text can quote your data"
    return ""


def ask(c, error, timeout=5):
    try:
        body = json.dumps({"log": "ERROR - " + error[-20_000:], "source": "file"}).encode()
        req = urllib.request.Request(c["url"].rstrip("/") + "/v1/explain", data=body, headers={"Authorization": f"Bearer {secret.read(c['token'])}", "Content-Type": "application/json"})
        with urllib.request.build_opener(secret._NoRedirect).open(req, timeout=timeout) as r:
            got = json.loads(r.read(200_000))
        return clean_why(got.get("general")) if isinstance(got, dict) else None
    except Exception as e:                                   # an explanation is never worth a second problem
        log.warning("PipeHawk could not explain this error: %s", type(e).__name__)
        return None
