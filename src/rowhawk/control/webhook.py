"""Tell another system when a run finishes. The message has names, counts and results, never data.

The receiver checks the X-RowHawk-Signature header: "t=TIME,v1=HEX", where HEX is HMAC-SHA256(secret, "TIME." + body).
A message can arrive twice, so use run_id to ignore the second one.
"""
import hashlib
import hmac
import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("rowhawk.webhook")
WAITS = (0, 5, 30, 120, 600)


def sign(secret, stamp, body):
    return hmac.new(secret.encode(), f"{stamp}.".encode() + body, hashlib.sha256).hexdigest()


def verify(secret, header, body, max_age=300, now=time.time):
    """For the receiver, if it is written in Python."""
    parts = dict(p.partition("=")[::2] for p in (header or "").split(","))
    stamp = parts.get("t", "")
    return stamp.isdigit() and abs(now() - int(stamp)) <= max_age and hmac.compare_digest(sign(secret, stamp, body), parts.get("v1", ""))


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def message(store, run_id):
    run = store.run(run_id)
    keep = ("pipeline_id", "connection", "status", "rows", "seconds", "cost", "message", "why")
    return {"event": "run.finished", "run_id": run_id, "status": run["status"], "pipelines": [{k: t[k] for k in keep} for t in run["tasks"]]}


def send(url, secret, body, sleep=time.sleep):
    data, opener, last = json.dumps(body).encode(), urllib.request.build_opener(_NoRedirect), ""
    for wait in WAITS:
        sleep(wait)
        stamp = str(int(time.time()))
        req = urllib.request.Request(url, data=data, method="POST", headers={
            "Content-Type": "application/json", "User-Agent": "RowHawk", "X-RowHawk-Event": body["event"], "X-RowHawk-Signature": f"t={stamp},v1={sign(secret, stamp, data)}"})
        try:
            with opener.open(req, timeout=15) as r:
                return f"sent ({r.status})"
        except urllib.error.HTTPError as e:
            last = f"the address answered {e.code}"
            if 400 <= e.code < 500 and e.code not in (408, 425, 429):
                break                    # asking again won't help
        except Exception as e:
            last = type(e).__name__
    log.error("Run %s was not delivered: %s", body.get("run_id", body["event"]), last)
    return f"not sent: {last}"


def start(store, url, secret, every=5):
    u = urllib.parse.urlparse(url)
    if u.scheme != "https" and u.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise SystemExit("ROWHAWK_WEBHOOK_URL must start with https://")
    if len(secret or "") < 24:
        raise SystemExit("Set ROWHAWK_WEBHOOK_SECRET to 24 or more characters. 'rowhawk token' makes one")
    store.finished_unsent()              # from now on; runs that finished earlier are not sent

    def loop():
        while True:
            try:
                for run_id in store.finished_unsent():
                    store.mark_sent(run_id, send(url, secret, message(store, run_id)))
            except Exception as e:
                log.error("Webhook: %s: %s", type(e).__name__, e)
            time.sleep(every)
    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return t
