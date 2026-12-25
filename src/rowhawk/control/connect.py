"""Ways in and out for a client's other systems: Slack commands, AI agents and run alerts.

None of them can change the control table, a budget or a token. Agents get names, states and numbers only: no SQL, no
free text that someone typed, because an AI model could read such text as an instruction.
"""
import collections
import hashlib
import hmac
import json
import logging
import queue
import re
import threading
import time
import urllib.parse
import urllib.request

from ..client import _NoRedirect
from ..spec import NAME, ControlError

log = logging.getLogger("rowhawk.control")
CODES = (("Quality check failed", "quality check failed, target not changed"), ("Budget", "monthly budget reached"), ("The data plane stopped", "the data plane stopped reporting"),
         ("An earlier step", "an earlier step failed"), ("This data plane", "the data plane's settings do not allow it"), ("Nothing new", "nothing new"), ("Governance", "stopped by a data governance label"))


def reason(message):
    """One of a few fixed sentences, never the message itself."""
    if not message:
        return ""
    return next((text for start, text in CODES if message.startswith(start)), "see the data plane's log")


def brief_run(run):
    return {"run_id": run["run_id"], "status": run["status"],
            "pipelines": [{"name": t["pipeline_id"], "status": t["status"], "rows": t["rows"], "seconds": t["seconds"], "cost": t["cost"], "reason": reason(t["message"])} for t in run["tasks"]]}


class Once:
    """Remembers the last requests, so that a copy of a signed request can't be used again."""

    def __init__(self, most=2000):
        self.seen, self.most, self.lock = collections.OrderedDict(), most, threading.Lock()

    def first_time(self, key):
        with self.lock:
            if key in self.seen:
                return False
            self.seen[key] = True
            if len(self.seen) > self.most:
                self.seen.popitem(last=False)
            return True


class Limit:
    """At most `most` runs an hour, so a confused agent can't run up a bill."""

    def __init__(self, most=20, clock=time.time):
        self.most, self.clock, self.seen, self.lock = most, clock, collections.deque(), threading.Lock()

    def take(self):
        with self.lock:
            now = self.clock()
            while self.seen and self.seen[0] < now - 3600:
                self.seen.popleft()
            if len(self.seen) >= self.most:
                return False
            self.seen.append(now)
            return True


# ---- what an agent may ask
def agent_pipelines(store):
    return [{"name": p["id"], "version": p["version"], "mode": p["row"]["mode"].upper(), "connection": p["row"]["connection"], "target": p["row"]["target"],
             "load_type": p["row"]["load_type"].lower(), "active": p["row"]["active"].upper() == "Y"} for p in store.pipelines()]


def agent_start(store, names, limit):
    if not isinstance(names, list) or not names or len(names) > 20 or not all(isinstance(n, str) and NAME.match(n) for n in names):
        raise ControlError("name the pipelines to run, up to 20")
    if not limit.take():
        raise ControlError("too many runs were started in the last hour. Ask a person to start this one")
    return store.start(names)


# ---- Slack
def slack_ok(secret, stamp, signature, body, clock=time.time):
    """Slack signs every request. This checks the signature, and that the request is not an old one sent again."""
    if not secret or not re.fullmatch(r"\d{1,12}", stamp or "") or abs(clock() - int(stamp)) > 300:
        return False
    want = "v0=" + hmac.new(secret.encode(), f"v0:{stamp}:".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(want.encode(), (signature or "").encode())


HELP = ("`list` shows the pipelines\n`run sales` starts one or more pipelines\n`runs` shows the last runs\n`status RUN_ID` shows one run\n`costs` shows this month's estimated cost")


def slack_answer(store, body, users, limit):
    form = {k: v[0] for k, v in urllib.parse.parse_qs(body.decode("utf-8", "replace")).items()}
    if form.get("user_id") not in users:
        return "You are not on RowHawk's list. Ask the person who runs it to add your Slack member ID."
    words = form.get("text", "").split()
    cmd, args = (words[0].lower() if words else "help"), words[1:]
    try:
        if cmd == "list":
            return "\n".join(f"{'•' if p['active'] else '◦ (off)'} `{p['name']}` {p['mode']} to `{p['target']}`" for p in agent_pipelines(store)[:50]) or "The control table is empty."
        if cmd == "run":
            return f"Started run `{agent_start(store, args, limit)}`. A data plane picks it up when it next asks for work."
        if cmd == "runs":
            return "\n".join(f"`{r['run_id']}` {r['created_at'][:16]} UTC: {r['ok']} OK, {r['failed']} failed, {r['skipped']} skipped, {r['open']} open" for r in store.runs(10)) or "No runs yet."
        if cmd == "status" and len(args) == 1 and NAME.match("r" + args[0]):
            run = store.run(args[0])
            return run_text(brief_run(run)) if run else "There is no run with that ID."
        if cmd == "costs":
            return "\n".join(f"`{c['connection']}`: {c['cost']} this month" + (f" of {c['budget']} ({c['state']})" if c["budget"] is not None else ", no budget") for c in store.costs()) or "No costs yet this month."
    except ControlError as e:
        return f"That didn't work: {re.sub('[<>&`*_~]', '', str(e))[:300]}"
    return HELP


def run_text(run, whys=None):
    lines = [f"RowHawk run `{run['run_id']}`: *{run['status']}*"]
    lines += [f"{'✅' if p['status'] == 'OK' else '⏳' if p['status'] in ('WAITING', 'RUNNING') else '❌'} `{p['name']}` {p['status']}, {p['rows'] or 0} rows" + (f": {p['reason']}" if p["reason"] else "") for p in run["pipelines"][:40]]
    for name, why in list((whys or {}).items())[:10]:        # PipeHawk's text comes from the data plane, so it can't carry a link or a mention
        say = lambda x: re.sub(r"[<>&`*_~]", "", x).replace("://", ": //").replace("www.", "www .")  # noqa: E731
        lines.append(f"💡 `{name}`: {say(why['title'])}. {say(why['cause'])}" + (f"\n      Try: {say(why['fix'][0])}" if why["fix"] else ""))
    return "\n".join(lines)


# ---- alerts when a run ends
class Alerts:
    """Sends a short message to a Slack incoming webhook when a run ends. For any other system, use webhook.py."""

    def __init__(self, url, only_failures=False, send=None):
        if urllib.parse.urlparse(url).scheme != "https" and not send:
            raise SystemExit("ROWHAWK_SLACK_ALERT_URL must start with https://")
        self.url, self.only_failures, self.send = url, only_failures, send or self._post
        self.todo = queue.Queue(maxsize=1000)
        threading.Thread(target=self._work, daemon=True).start()

    def run_ended(self, run):
        if run["status"] == "FAILED" or not self.only_failures:
            try:
                self.todo.put_nowait((brief_run(run), {t["pipeline_id"]: t["why"] for t in run["tasks"] if t.get("why")}))
            except queue.Full:
                log.error("Too many alerts are waiting, so one was dropped")

    def _work(self):
        while True:
            run, whys = self.todo.get()
            body = json.dumps({"text": run_text(run, whys)}).encode()
            for wait in (2, 10, None):
                try:
                    self.send(body)
                    break
                except Exception as e:                       # never log the address: a Slack webhook address is a secret
                    if wait is None:
                        log.error("Could not send the alert for run %s: %s", run["run_id"], type(e).__name__)
                    else:
                        time.sleep(wait)
            self.todo.task_done()

    def _post(self, body):
        req = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json"})
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=10):
            pass
