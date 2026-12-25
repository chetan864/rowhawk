"""The control plane's API. Two tokens: 'admin' for people and schedulers, 'worker' for data planes.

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

LIMIT = 2_000_000


class Refused(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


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


# method, path, role, what it does, handler(store, path arguments, body)
ROUTES = [
    ("GET", "/v1/pipelines", "admin", "List the control table", lambda s, a, b: {"pipelines": s.pipelines()}),
    ("PUT", "/v1/pipelines", "admin", "Add or change rows: {rows, changed_by}", _save),
    ("GET", "/v1/pipelines/{id}/history", "admin", "Every version of one row, and who changed it", lambda s, a, b: {"history": _found(s.history(a[0]), "pipeline")}),
    ("POST", "/v1/preview", "admin", "Show the SQL for a row without running it: {row, dialect}", _preview),
    ("POST", "/v1/runs", "admin", "Start a run: {pipelines (optional), reload (optional)}",
     lambda s, a, b: {"run_id": s.start(_names(b["pipelines"], "pipelines") if b.get("pipelines") is not None else None, b.get("reload") is True)}),
    ("GET", "/v1/runs", "admin", "The last 50 runs", lambda s, a, b: {"runs": s.runs()}),
    ("GET", "/v1/runs/{id}", "admin", "One run, with every pipeline in it", lambda s, a, b: _found(s.run(a[0]), "run")),
    ("GET", "/v1/costs", "admin", "This month's estimated cost of each connection, and its budget", lambda s, a, b: {"costs": s.costs()}),
    ("PUT", "/v1/budgets", "admin", "Set a monthly budget: {connection, monthly, action: warn or block}", _budget),
    ("GET", "/v1/catalog", "admin", "Who owns each table, and how sensitive each column is", lambda s, a, b: {"rows": s.catalog()}),
    ("PUT", "/v1/catalog", "admin", "Replace the catalog: {rows, changed_by}. Old versions are kept", _catalog),
    ("GET", "/v1/governance", "admin", "What needs attention, and where every column comes from", lambda s, a, b: s.governance()),
    ("GET", "/v1/governance/report", "admin", "The same as one HTML page for an auditor: {html}", lambda s, a, b: {"html": s.governance_report()}),
    ("POST", "/v1/worker/claim", "worker", "A data plane asks for work: {worker, connections}",
     lambda s, a, b: s.claim(str(b.get("worker") or "worker")[:100], _names(b.get("connections"), "connections"))),
    ("POST", "/v1/worker/waiting", "worker", "What could start now, without taking it: {connections}",
     lambda s, a, b: {"waiting": s.waiting(_names(b.get("connections"), "connections"))}),
    ("POST", "/v1/worker/tasks/{id}/heartbeat", "worker", "Still working: {lease}", lambda s, a, b: _held(s.heartbeat(a[0], b.get("lease")))),
    ("POST", "/v1/worker/tasks/{id}/report", "worker", "Finished: {lease, status, rows, seconds, cost, watermark, message}", lambda s, a, b: _held(s.report(a[0], b.get("lease"), b))),
]
COMPILED = [(m, re.compile(re.sub(r"\{id\}", r"([A-Za-z0-9_]{1,100})", p) + r"\Z"), role, fn) for m, p, role, _, fn in ROUTES]


_text, _list = {"type": "string"}, {"type": "array", "items": {"type": "string"}}
_row = {"type": "object", "properties": {f: _text for f in FIELDS}, "required": ["pipeline_id", "mode", "connection", "sources", "select_columns", "target", "load_type", "active"]}
SENDS = {        # what each call needs, so that customers can generate a client in their own language
    "PUT /v1/pipelines": ({"rows": {"type": "array", "items": _row}, "changed_by": _text}, ["rows"]),
    "POST /v1/preview": ({"row": _row, "dialect": {"type": "string", "enum": list(DIALECTS)}}, ["row"]),
    "POST /v1/runs": ({"pipelines": _list, "reload": {"type": "boolean"}}, []),
    "PUT /v1/catalog": ({"rows": {"type": "array", "items": {"type": "object", "properties": {f: _text for f in CATALOG_FIELDS}, "required": ["connection", "table"]}}, "changed_by": _text}, ["rows"]),
    "PUT /v1/budgets": ({"connection": _text, "monthly": {"type": "number"}, "action": {"type": "string", "enum": ["warn", "block"]}, "changed_by": _text}, ["connection", "monthly"]),
    "POST /v1/worker/claim": ({"worker": _text, "connections": _list}, ["connections"]),
    "POST /v1/worker/waiting": ({"connections": _list}, ["connections"]),
    "POST /v1/worker/tasks/{id}/heartbeat": ({"lease": _text}, ["lease"]),
    "POST /v1/worker/tasks/{id}/report": ({"lease": _text, "status": {"type": "string", "enum": ["OK", "FAILED"]}, "rows": {"type": "integer"}, "seconds": {"type": "number"},
                                           "cost": {"type": "number"}, "watermark": _text, "message": _text}, ["lease", "status", "rows"]),
}


def openapi():
    paths = {}
    for m, p, role, about, _ in ROUTES:
        op = {"summary": about, "operationId": m.lower() + "_" + re.sub(r"[^a-z]+", "_", p[4:].replace("{id}", "one")).strip("_"), "security": [{role: []}], "responses": {"200": {"description": "OK"}, "400": {"description": "The request needs a fix"}, "401": {"description": "Wrong or missing token"}}}
        if "{id}" in p:
            op["parameters"] = [{"name": "id", "in": "path", "required": True, "schema": {"type": "string"}}]
        if m != "GET":
            fields, need = SENDS[f"{m} {p}"]
            op["requestBody"] = {"required": bool(need), "content": {"application/json": {"schema": {"type": "object", "properties": fields, **({"required": need} if need else {})}}}}
        paths.setdefault(p, {})[m.lower()] = op
    return {"openapi": "3.0.3", "info": {"title": "RowHawk control plane", "version": __version__}, "paths": paths,
            "components": {"securitySchemes": {r: {"type": "http", "scheme": "bearer"} for r in ("admin", "worker")}}}


def make_server(store, admin, worker, host="127.0.0.1", port=8080, quiet=False):
    if len(admin or "") < 24 or len(worker or "") < 24 or admin == worker:
        raise SystemExit("Set ROWHAWK_ADMIN_TOKEN and ROWHAWK_WORKER_TOKEN to two different values of 24 or more characters. 'rowhawk token' makes one")
    tokens = {"admin": admin.encode(), "worker": worker.encode()}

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
                return openapi()
            given = (self.headers.get("Authorization") or "").removeprefix("Bearer ").strip().encode()
            roles = [r for r, t in tokens.items() if hmac.compare_digest(given, t)]
            if not roles:
                raise Refused(401, "Wrong or missing token")
            for method, pattern, role, fn in COMPILED:
                m = pattern.match(path)
                if m and method == self.command:
                    if role not in roles:
                        raise Refused(403, f"This call needs the {role} token")
                    return fn(store, m.groups(), self._body() if method != "GET" else {})
            raise Refused(404, "No such address. See /openapi.json")

        def _body(self):
            size = self.headers.get("Content-Length") or "0"
            if not size.isdigit() or int(size) > LIMIT:
                self.close_connection = True
                raise Refused(413, "The request is too big")
            try:
                body = json.loads(self.rfile.read(int(size)) or b"{}")
            except (ValueError, RecursionError):
                raise Refused(400, "The request is not valid JSON") from None
            if not isinstance(body, dict):
                raise Refused(400, "Send a JSON object")
            return body

        def _go(self):
            try:
                self._send(200, self._answer())
            except Refused as e:
                self.close_connection = True
                self._send(e.status, {"error": str(e)})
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
    return srv
