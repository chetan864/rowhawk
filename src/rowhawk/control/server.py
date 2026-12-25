"""The control plane's API. Tokens: 'admin' for people and schedulers, 'worker' for data planes, and an optional 'agent'
for AI agents, which can only look, and start named pipelines if the owner allows it.

It listens on this computer only unless told otherwise. Put it behind HTTPS (a load balancer or a proxy) before others use it.
"""
import hmac
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .. import __version__
from ..govern import FIELDS as CATALOG_FIELDS
from ..spec import FIELDS, NAME, ControlError, parse_row
from ..sqlgen import DIALECTS, preview
from .. import plugins
from . import connect

LIMIT = 2_000_000


class Refused(Exception):
    """The answer when a call isn't done. A status under 400 isn't an error: 202 means that it waits, for example for an approval."""

    def __init__(self, status, message, **more):
        super().__init__(message)
        self.status, self.more = status, more


def _names(value, what):
    if not isinstance(value, list) or not value or len(value) > 200 or not all(isinstance(v, str) and NAME.match(v) for v in value):
        raise Refused(400, f"{what} must be a list of names")
    return value


def _preview(s, a, b):
    dialect = b.get("dialect", "spark")
    if dialect not in DIALECTS:
        raise Refused(400, f"dialect must be one of: {', '.join(DIALECTS)}")
    return {"sql": preview(parse_row(b.get("row")), dialect)}


def _save(s, a, b):
    rows = b.get("rows")
    if not isinstance(rows, list) or not rows or len(rows) > 5000:
        raise Refused(400, "rows must be a list with 1 to 5,000 rows")
    return {"changed": s.save(rows, str(b.get("changed_by") or "api"))}


def _budget(s, a, b):
    s.set_budget(_names([b.get("connection")], "connection")[0], b.get("monthly"), b.get("action", "warn"), str(b.get("changed_by") or "api"))
    return {"costs": s.costs()}


def _catalog(s, a, b):
    rows = b.get("rows")
    if not isinstance(rows, list) or len(rows) > 50000:
        raise Refused(400, "rows must be a list")
    return s.save_catalog(rows, str(b.get("changed_by") or "api"))


def _found(x, what):
    if not x:
        raise Refused(404, f"No such {what}")
    return x


def _held(ok):
    if not ok:
        raise Refused(409, "This task is no longer yours")
    return {"ok": True}


def _agent_run(s, a, b):
    if not s.agent_may_run:
        raise Refused(403, "Agents may only look here. The owner can allow runs with ROWHAWK_AGENT_MAY_RUN=yes")
    return {"run_id": connect.agent_start(s, b.get("pipelines"), s.agent_limit)}


# method, path, role, what it does, handler(store, path arguments, body)
ROUTES = [
    ("GET", "/v1/pipelines", "admin", "List the control table", lambda s, a, b: {"pipelines": s.pipelines()}),
    ("PUT", "/v1/pipelines", "admin", "Add or change rows: {rows, changed_by}", _save),
    ("GET", "/v1/pipelines/{id}/history", "admin", "Every version of one row, and who changed it", lambda s, a, b: {"history": _found(s.history(a[0]), "pipeline")}),
    ("POST", "/v1/preview", "admin", "Show the SQL for a row without running it: {row, dialect}", _preview),
    ("POST", "/v1/runs", "admin", "Start a run: {pipelines (optional), reload (optional), key (optional: the same key never starts a second run)}",
     lambda s, a, b: {"run_id": s.start(_names(b["pipelines"], "pipelines") if b.get("pipelines") is not None else None, b.get("reload") is True, b.get("key"))}),
    ("GET", "/v1/runs", "admin", "The last 50 runs", lambda s, a, b: {"runs": s.runs()}),
    ("GET", "/v1/runs/{id}", "admin", "One run, with every pipeline in it", lambda s, a, b: _found(s.run(a[0]), "run")),
    ("GET", "/v1/runs/{id}/trace", "admin", "Every query of a run, in order, with its time and the warehouse's own id, and what was read and written", lambda s, a, b: _found(s.trace(a[0]), "run")),
    ("GET", "/v1/costs", "admin", "This month's estimated cost of each connection, and its budget", lambda s, a, b: {"costs": s.costs()}),
    ("PUT", "/v1/budgets", "admin", "Set a monthly budget: {connection, monthly, action: warn or block}", _budget),
    ("GET", "/v1/catalog", "admin", "Who owns each table, and how sensitive each column is", lambda s, a, b: {"rows": s.catalog()}),
    ("PUT", "/v1/catalog", "admin", "Replace the catalog: {rows, changed_by}. Old versions are kept", _catalog),
    ("GET", "/v1/governance", "admin", "What needs attention, and where every column comes from", lambda s, a, b: s.governance()),
    ("GET", "/v1/governance/report", "admin", "The same as one HTML page for an auditor: {html}", lambda s, a, b: {"html": s.governance_report()}),
    ("GET", "/v1/agent/pipelines", "agent", "Names and targets of the pipelines", lambda s, a, b: {"pipelines": connect.agent_pipelines(s)}),
    ("GET", "/v1/agent/runs", "agent", "The last 20 runs", lambda s, a, b: {"runs": s.runs(20)}),
    ("GET", "/v1/agent/runs/{id}", "agent", "One run, with the kind of failure", lambda s, a, b: connect.brief_run(_found(s.run(a[0]), "run"))),
    ("GET", "/v1/agent/costs", "agent", "This month's estimated cost, and the budgets", lambda s, a, b: {"costs": s.costs()}),
    ("POST", "/v1/agent/runs", "agent", "Start named pipelines, if the owner allows it: {pipelines}", _agent_run),
    ("POST", "/v1/worker/claim", "worker", "A data plane asks for work: {worker, connections}",
     lambda s, a, b: s.claim(str(b.get("worker") or "worker")[:100], _names(b.get("connections"), "connections"))),
    ("POST", "/v1/worker/waiting", "worker", "What could start now, without taking it: {connections}",
     lambda s, a, b: {"waiting": s.waiting(_names(b.get("connections"), "connections"))}),
    ("POST", "/v1/worker/tasks/{id}/heartbeat", "worker", "Still working: {lease}", lambda s, a, b: _held(s.heartbeat(a[0], b.get("lease")))),
    ("POST", "/v1/worker/tasks/{id}/report", "worker", "Finished: {lease, status, rows, seconds, cost, watermark, message, sources, trace, why}", lambda s, a, b: _held(s.report(a[0], b.get("lease"), b))),
]


def compiled(routes):
    return [(m, re.compile(re.sub(r"\{id\}", r"([A-Za-z0-9_]{1,100})", p) + r"\Z"), role, fn, p) for m, p, role, _, fn in routes]


_text, _list = {"type": "string"}, {"type": "array", "items": {"type": "string"}}
_row = {"type": "object", "properties": {f: _text for f in FIELDS}, "required": ["pipeline_id", "mode", "connection", "sources", "select_columns", "target", "load_type", "active"]}
SENDS = {        # what each call needs, so that customers can generate a client in their own language
    "PUT /v1/pipelines": ({"rows": {"type": "array", "items": _row}, "changed_by": _text}, ["rows"]),
    "POST /v1/preview": ({"row": _row, "dialect": {"type": "string", "enum": list(DIALECTS)}}, ["row"]),
    "POST /v1/agent/runs": ({"pipelines": _list}, ["pipelines"]),
    "POST /v1/runs": ({"pipelines": _list, "reload": {"type": "boolean"}, "key": _text}, []),
    "PUT /v1/catalog": ({"rows": {"type": "array", "items": {"type": "object", "properties": {f: _text for f in CATALOG_FIELDS}, "required": ["connection", "table"]}}, "changed_by": _text}, ["rows"]),
    "PUT /v1/budgets": ({"connection": _text, "monthly": {"type": "number"}, "action": {"type": "string", "enum": ["warn", "block"]}, "changed_by": _text}, ["connection", "monthly"]),
    "POST /v1/worker/claim": ({"worker": _text, "connections": _list}, ["connections"]),
    "POST /v1/worker/waiting": ({"connections": _list}, ["connections"]),
    "POST /v1/worker/tasks/{id}/heartbeat": ({"lease": _text}, ["lease"]),
    "POST /v1/worker/tasks/{id}/report": ({"lease": _text, "status": {"type": "string", "enum": ["OK", "FAILED"]}, "rows": {"type": "integer"}, "seconds": {"type": "number"},
                                           "cost": {"type": "number"}, "watermark": _text, "message": _text, "sources": {"type": "object"}, "trace": {"type": "object"}, "why": {"type": "object"}}, ["lease", "status", "rows"]),
}


def openapi(routes=ROUTES, sends=SENDS):
    paths = {}
    for m, p, role, about, _ in routes:
        op = {"summary": about, "operationId": m.lower() + "_" + re.sub(r"[^a-z]+", "_", p[4:].replace("{id}", "one")).strip("_"), "security": [{role: []}], "responses": {"200": {"description": "OK"}, "400": {"description": "The request needs a fix"}, "401": {"description": "Wrong or missing token"}}}
        if "{id}" in p:
            op["parameters"] = [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}]
        if m != "GET":
            fields, need = sends.get(f"{m} {p}", ({}, []))
            op["requestBody"] = {"required": bool(need), "content": {"application/json": {"schema": {"type": "object", "properties": fields, **({"required": need} if need else {})}}}}
        paths.setdefault(p, {})[m.lower()] = op
    return {"openapi": "3.0.3", "info": {"title": "RowHawk control plane", "version": __version__}, "paths": paths,
            "components": {"securitySchemes": {r: {"type": "http", "scheme": "bearer"} for r in ("admin", "worker", "agent")}}}


def make_server(store, admin, worker, host="127.0.0.1", port=8080, quiet=False, agent="", agent_may_run=False, slack_secret="", slack_users=(), alerts=None, extensions=(), old=None):
    if len(admin or "") < 24 or len(worker or "") < 24 or admin == worker:
        raise SystemExit("Set ROWHAWK_ADMIN_TOKEN and ROWHAWK_WORKER_TOKEN to two different values of 24 or more characters. 'rowhawk token' makes one")
    tokens = {"admin": admin.encode(), "worker": worker.encode()}
    if agent:
        if len(agent) < 24 or agent in (admin, worker):
            raise SystemExit("ROWHAWK_AGENT_TOKEN must be 24 or more characters, and different from the other two")
        tokens["agent"] = agent.encode()
    tokens = list(tokens.items())
    for role, t in (old or {}).items():                      # during a change, the old one and the new one both work
        if t:
            if role not in dict(tokens) or len(t) < 24 or t.encode() in dict((v, r) for r, v in tokens):
                raise SystemExit(f"ROWHAWK_{role.upper()}_TOKEN_OLD must be 24 or more characters, and different from every other token")
            tokens.append((role, t.encode()))
    if slack_secret and not slack_users:
        raise SystemExit("Set ROWHAWK_SLACK_USERS to the Slack member IDs that may use RowHawk, for example U012AB3CD,U045EF6GH")
    once = connect.Once()
    routes, sends, pages, raws = [*ROUTES, *(r for e in extensions for r in e.routes)], dict(SENDS), {}, {}
    for e in extensions:
        sends.update(e.sends)
        pages.update(e.pages)
        raws.update(e.raw)
    calls = compiled(routes)
    store.agent_may_run, store.agent_limit, store.alerts = agent_may_run, connect.Limit(), alerts

    class Handler(BaseHTTPRequestHandler):
        server_version, sys_version, timeout = "RowHawk", "", 30

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            for k, v in (("Content-Type", "application/json"), ("Content-Length", str(len(data))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff")):
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _answer(self):
            path = self.path.split("?")[0]
            if self.command == "GET" and path == "/v1/health":
                return {"ok": True, "version": __version__}
            if self.command == "GET" and path == "/openapi.json":
                return openapi(routes, sends)
            if self.command == "POST" and path == "/v1/slack" and slack_secret:
                raw = self._raw(20_000)
                if not connect.slack_ok(slack_secret, self.headers.get("X-Slack-Request-Timestamp"), self.headers.get("X-Slack-Signature"), raw):
                    raise Refused(401, "This request was not signed by Slack")
                if not once.first_time(self.headers.get("X-Slack-Signature")):
                    raise Refused(409, "This request was already answered")
                return {"response_type": "ephemeral", "text": connect.slack_answer(store, raw, set(slack_users), store.agent_limit)}
            given = (self.headers.get("Authorization") or "").removeprefix("Bearer ").strip().encode()
            roles = [r for r, t in tokens if hmac.compare_digest(given, t)]
            person = None if roles or not given else next((p for p in (e.sign_in(given.decode(errors="replace")) for e in extensions if e.sign_in) if p), None)
            if not roles and not person:
                raise Refused(401, "Wrong or missing token")
            for method, pattern, role, fn, name in calls:
                m = pattern.match(path)
                if m and method == self.command:
                    if person:
                        no = "This call isn't for people. It needs its own token" if role != "admin" else person.may(method, name)
                        if no:
                            raise Refused(403, no)
                    elif role not in roles:
                        raise Refused(403, f"This call needs the {role} token")
                    body = self._body() if method != "GET" else {}
                    hooks = [e for e in extensions if role == "admin"]
                    for e in hooks:
                        if e.before:
                            e.before(person, method, name, m.groups(), body)
                    answer = fn(store, m.groups(), body)
                    for e in hooks:
                        if e.after and method != "GET":
                            e.after(person, method, name, m.groups(), body, answer)
                    return answer
            raise Refused(404, "No such address. See /openapi.json")

        def _raw(self, limit=LIMIT):
            size = self.headers.get("Content-Length") or "0"
            if not size.isdigit() or int(size) > limit:
                self.close_connection = True
                raise Refused(413, "The request is too big")
            return self.rfile.read(int(size))

        def _body(self):
            try:
                body = json.loads(self._raw() or b"{}")
            except (ValueError, RecursionError):
                raise Refused(400, "The request is not valid JSON") from None
            try:
                json.dumps(body, ensure_ascii=False).encode()
            except UnicodeEncodeError:
                raise Refused(400, "The request has broken characters in it") from None
            if not isinstance(body, dict):
                raise Refused(400, "Send a JSON object")
            return body

        def _page(self, html, policy):
            data = html.encode()
            self.send_response(200)
            for k, v in (("Content-Type", "text/html; charset=utf-8"), ("Content-Length", str(len(data))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"),
                         ("Content-Security-Policy", policy), ("X-Frame-Options", "DENY"), ("Referrer-Policy", "no-referrer")):
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _plain(self, status, headers, data):
            self.send_response(status)
            for k, v in [("Content-Length", str(len(data))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"), ("Referrer-Policy", "no-referrer"), *headers]:
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _go(self):
            try:
                raw = raws.get(f"{self.command} {self.path.split('?')[0]}")
                if raw:
                    return self._plain(*raw(self.headers, self.path.partition("?")[2], self._raw(20_000) if self.command != "GET" else b""))
                if self.command == "GET" and self.path.split("?")[0] in pages:
                    return self._page(*pages[self.path.split("?")[0]])
                self._send(200, self._answer())
            except Refused as e:
                self.close_connection = True
                self._send(e.status, {"error" if e.status >= 400 else "message": str(e), **e.more})
            except ControlError as e:
                self._send(400, {"error": str(e)})
            except Exception as e:
                self.log_error("%s: %s", type(e).__name__, e)
                self.close_connection = True
                self._send(500, {"error": "Something went wrong in the control plane. See its log"})

        do_GET = do_POST = do_PUT = _go

        def log_message(self, fmt, *args):
            if not quiet:
                super().log_message(fmt, *args)

    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads, srv.store = True, store
    for e in extensions:
        if e.start:
            plugins.ask(e, "start")
    return srv
