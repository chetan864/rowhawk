"""The control plane's memory: every version of every row, and every run. SQLite, one file."""
import datetime as dt
import json
import logging
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager

from .. import govern
from ..spec import FIELDS, MOMENT, ControlError, check_set, is_active, parse_all, parse_row
from ..trace import clean, clean_why

LEASE_SECONDS = 120
log = logging.getLogger("rowhawk.control")


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")




class Store:
    def __init__(self, path=":memory:", lease_seconds=LEASE_SECONDS, clock=time.time):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.agent_may_run, self.agent_limit, self.alerts, self._ended = False, None, None, []
        self.want_sources, self.watchers = False, []           # for add-ons: ask workers for source columns, and hear of every result
        self.lock, self.lease_seconds, self.clock = threading.RLock(), lease_seconds, clock
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS pipelines (id TEXT, version INT, row TEXT, changed_by TEXT, changed_at TEXT, PRIMARY KEY (id, version));
            CREATE TABLE IF NOT EXISTS tasks (task_id TEXT PRIMARY KEY, run_id TEXT, pipeline_id TEXT, version INT, connection TEXT,
                target TEXT, ord INT, fresh INT, fingerprint TEXT, status TEXT, lease TEXT, lease_until REAL, worker TEXT, since TEXT,
                rows INT, watermark TEXT, message TEXT, seconds REAL DEFAULT 0, cost REAL DEFAULT 0, created_at TEXT, started_at TEXT, ended_at TEXT);
            CREATE TABLE IF NOT EXISTS catalog (version INTEGER PRIMARY KEY, rows TEXT, changed_by TEXT, changed_at TEXT);
            CREATE TABLE IF NOT EXISTS budgets (connection TEXT PRIMARY KEY, monthly REAL, action TEXT, changed_by TEXT, changed_at TEXT);
            CREATE TABLE IF NOT EXISTS whys (task_id TEXT PRIMARY KEY, why TEXT);
            CREATE TABLE IF NOT EXISTS traces (task_id TEXT PRIMARY KEY, pipeline_id TEXT, trace TEXT);
            CREATE TABLE IF NOT EXISTS starts (key TEXT PRIMARY KEY, run_id TEXT, at TEXT);
            CREATE INDEX IF NOT EXISTS tasks_status ON tasks (status);
            CREATE INDEX IF NOT EXISTS tasks_pipeline ON tasks (pipeline_id, fingerprint, status);
        """)

    @contextmanager
    def _tx(self):
        with self.lock:
            if self.db.in_transaction:                       # inside another one: both are saved together, or neither is
                before = len(self._ended)
                self.db.execute("SAVEPOINT inner_step")
                try:
                    yield self.db
                except BaseException:
                    self.db.execute("ROLLBACK TO inner_step")
                    del self._ended[before:]
                    raise
                finally:
                    self.db.execute("RELEASE inner_step")
                return
            self.db.execute("BEGIN IMMEDIATE")
            try:
                yield self.db
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                self._ended.clear()
                raise
            ended, self._ended[:] = list(dict.fromkeys(self._ended)), []
        for run_id in ended:                                 # after the commit, so an alert never tells of something undone
            run = self._look(run_id)
            if self.alerts and run["status"] != "RUNNING":
                self.alerts.run_ended(run)

    def _all(self, sql, *args):
        with self.lock:
            return [dict(r) for r in self.db.execute(sql, args)]

    tx, query = _tx, _all                                    # the names that add-ons use

    # ---- the control table
    def pipelines(self):
        rows = self._all("SELECT * FROM pipelines p WHERE version = (SELECT MAX(version) FROM pipelines WHERE id = p.id) ORDER BY id")
        return [{"id": r["id"], "version": r["version"], "changed_by": r["changed_by"], "changed_at": r["changed_at"], "row": json.loads(r["row"])} for r in rows]

    def history(self, pid):
        return [{**r, "row": json.loads(r["row"])} for r in self._all("SELECT * FROM pipelines WHERE id = ? ORDER BY version DESC", pid)]

    @staticmethod
    def _sound(table):
        """The stored rows that this version accepts, and what is wrong with the others. An older version may have saved a row
        that is refused today, and that row must not stop the other pipelines."""
        good, bad = {}, {}
        for i, row in table.items():
            try:
                parse_row(row)
                good[i] = row
            except ControlError as e:
                bad[i] = str(e)
        return good, bad

    def save(self, rows, who):
        """Add or change rows. The whole table is checked first; if one row is wrong, nothing is saved."""
        rows = [{k: str(r.get(k) if r.get(k) is not None else "").strip() for k in FIELDS} if isinstance(r, dict) and not set(r) - set(FIELDS) else r for r in rows]
        for r in rows:
            parse_row(r)
        with self._tx() as db:
            table = {p["id"]: p for p in self.pipelines()}
            merged, _ = self._sound({i: p["row"] for i, p in table.items()})
            if len({r["pipeline_id"] for r in rows}) != len(rows):
                raise ControlError("the same pipeline_id is sent twice")
            merged.update({r["pipeline_id"]: r for r in rows})
            stop = govern.blocked(check_set(list(merged.values())), self._catalog(), parse_all(merged.values()))
            bad = next((r["pipeline_id"] for r in rows if r["pipeline_id"] in stop), None)
            if bad:
                raise ControlError(f"governance: pipeline '{bad}': {stop[bad]}")
            changed = []
            for r in rows:
                old = table.get(r["pipeline_id"])
                if old and old["row"] == r:
                    continue
                db.execute("INSERT INTO pipelines VALUES (?,?,?,?,?)", (r["pipeline_id"], old["version"] + 1 if old else 1, json.dumps(r), who[:100], now()))
                changed.append(r["pipeline_id"])
            return changed

    # ---- governance
    def _catalog(self):
        r = self.db.execute("SELECT rows FROM catalog ORDER BY version DESC LIMIT 1").fetchone()
        return govern.parse_catalog(json.loads(r[0])) if r else {}

    def catalog(self):
        with self.lock:
            return list(self._catalog().values())

    def save_catalog(self, rows, who):
        """Replaces the whole catalog. Old versions are kept. Returns what now needs attention."""
        rows = list(govern.parse_catalog(rows).values())
        with self._tx() as db:
            if rows != list(self._catalog().values()):
                db.execute("INSERT INTO catalog (rows, changed_by, changed_at) VALUES (?,?,?)", (json.dumps(rows), who[:100], now()))
        return self.governance()

    def _active(self):
        return check_set(list(self._sound({p["id"]: p["row"] for p in self.pipelines()})[0].values()))

    def _every(self):
        return parse_all(self._sound({p["id"]: p["row"] for p in self.pipelines()})[0].values())

    def governance(self):
        with self.lock:
            pipes, cat, every = self._active(), self._catalog(), self._every()
        return {"issues": [vars(i) for i in govern.check(pipes, cat, every)], "lineage": govern.lineage(pipes, cat, every), "labels": len(cat)}

    def changes(self, limit=200):
        got = [{"changed_at": r["changed_at"], "changed_by": r["changed_by"], "what": f"pipeline {r['id']}, version {r['version']}"} for r in self._all("SELECT * FROM pipelines")]
        got += [{"changed_at": r["changed_at"], "changed_by": r["changed_by"], "what": f"catalog, version {r['version']}"} for r in self._all("SELECT * FROM catalog")]
        got += [{"changed_at": r["changed_at"], "changed_by": r["changed_by"], "what": f"budget for {r['connection']}: {r['monthly']} ({r['action']})"} for r in self._all("SELECT * FROM budgets")]
        return sorted(got, key=lambda c: c["changed_at"], reverse=True)[:limit]

    def governance_report(self):
        with self.lock:
            return govern.report(self._active(), self._catalog(), self.changes(), every=self._every())

    # ---- money
    def costs(self):
        """This month's estimated cost of each connection (UTC months), next to its budget."""
        month = now()[:7]
        spent = {r["connection"]: r for r in self._all("SELECT connection, SUM(cost) AS cost, SUM(seconds) AS seconds, SUM(rows) AS rows FROM tasks "
                                                       "WHERE substr(ended_at, 1, 7) = ? GROUP BY connection", month)}
        limits = {r["connection"]: r for r in self._all("SELECT * FROM budgets")}
        out = []
        for c in sorted(set(spent) | set(limits)):
            s, b = spent.get(c, {}), limits.get(c)
            cost = round(s.get("cost") or 0, 4)
            state = "no budget" if not b else "over" if cost >= b["monthly"] else "near" if cost >= 0.8 * b["monthly"] else "ok"
            out.append({"connection": c, "month": month, "cost": cost, "seconds": round(s.get("seconds") or 0, 1), "rows": s.get("rows") or 0,
                        "budget": b["monthly"] if b else None, "action": b["action"] if b else None, "state": state})
        return out

    def set_budget(self, connection, monthly, action, who):
        if isinstance(monthly, bool) or not isinstance(monthly, (int, float)) or not 0 <= monthly < 1e9 or action not in ("warn", "block"):
            raise ControlError("a budget needs a monthly amount and an action: warn or block")
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO budgets VALUES (?,?,?,?,?)", (connection, monthly, action, who[:100], now()))

    def _over(self, connection):
        return next((c for c in self.costs() if c["connection"] == connection and c["state"] == "over" and c["action"] == "block"), None)

    # ---- runs
    def start(self, only=None, reload=False, key=None):
        """Queue the active pipelines, or only the named ones. reload reads everything again from the start.

        key is any text that names this start. The same key again within 30 days gives the same run back, and starts nothing."""
        if key is not None and (not isinstance(key, str) or not 1 <= len(key) <= 200):
            raise ControlError("key must be a text of 1 to 200 characters")
        with self._tx() as db:
            if key:
                db.execute("DELETE FROM starts WHERE at < ?", ((dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)).isoformat(timespec="seconds"),))
                old = db.execute("SELECT run_id FROM starts WHERE key = ?", (key,)).fetchone()
                if old:
                    return old[0]
            table = {p["id"]: p for p in self.pipelines()}
            rows, bad = self._sound({i: p["row"] for i, p in table.items()})
            every = pipes = check_set(list(rows.values()))
            bad = {i: m for i, m in bad.items() if is_active(table[i]["row"]) and (not only or i in only)}
            if only:
                missing = sorted(set(only) - {p.id for p in pipes} - set(bad))
                if missing:
                    raise ControlError(f"no active pipeline with this name: {', '.join(missing)}")
                pipes = [p for p in pipes if p.id in set(only)]
            if not pipes and not bad:
                raise ControlError("there is no active pipeline to run")
            if reload and any(p.load == "append" for p in pipes):
                raise ControlError("an append pipeline can't be reloaded, because its rows would be added twice: " + ", ".join(p.id for p in pipes if p.load == "append"))
            run_id, stop = secrets.token_hex(6), govern.blocked(every, self._catalog(), parse_all(rows.values()))
            for i in bad:
                r, order = table[i]["row"], str(table[i]["row"].get("run_order") or "1")
                db.execute("INSERT INTO tasks (task_id, run_id, pipeline_id, version, connection, target, ord, fresh, fingerprint, status, created_at) "
                           "VALUES (?,?,?,?,?,?,?,?,?,?,?)", (secrets.token_hex(8), run_id, i, table[i]["version"], r["connection"], r["target"].lower(),
                                                              int(order) if order.isdigit() else 1, int(reload), "", "WAITING", now()))
            for p in pipes:
                db.execute("INSERT INTO tasks (task_id, run_id, pipeline_id, version, connection, target, ord, fresh, fingerprint, status, created_at) "
                           "VALUES (?,?,?,?,?,?,?,?,?,?,?)", (secrets.token_hex(8), run_id, p.id, table[p.id]["version"], p.connection, p.target.lower(),
                                                              p.order, int(reload), p.fingerprint, "WAITING", now()))
            for t in db.execute("SELECT * FROM tasks WHERE run_id = ? ORDER BY ord", (run_id,)).fetchall():
                if t["pipeline_id"] in bad:
                    self._finish(db, t, "FAILED", 0, "", ("This row needs a fix. " + bad[t["pipeline_id"]])[:300])
                elif t["pipeline_id"] in stop and db.execute("SELECT status FROM tasks WHERE task_id = ?", (t["task_id"],)).fetchone()[0] == "WAITING":
                    self._finish(db, t, "FAILED", 0, "", ("Governance: " + stop[t["pipeline_id"]])[:300])
            if key:
                db.execute("INSERT INTO starts VALUES (?,?,?)", (key, run_id, now()))
            return run_id

    def _expire(self, db):
        for t in db.execute("SELECT * FROM tasks WHERE status = 'RUNNING' AND lease_until < ?", (self.clock(),)).fetchall():
            self._finish(db, t, "FAILED", 0, "", "The data plane stopped reporting")

    def _finish(self, db, t, status, rows, watermark, message, seconds=0, cost=0):
        db.execute("UPDATE tasks SET status = ?, rows = ?, watermark = ?, message = ?, lease = NULL, seconds = ?, cost = ?, ended_at = ? WHERE task_id = ?",
                   (status, rows, watermark, message, seconds, cost, now(), t["task_id"]))
        if status == "FAILED":
            db.execute("UPDATE tasks SET status = 'SKIPPED', message = 'An earlier step failed', ended_at = ? "
                       "WHERE run_id = ? AND status = 'WAITING' AND ord > ?", (now(), t["run_id"], t["ord"]))
        self._ended.append(t["run_id"])

    def _ready(self, db, connections):
        """The waiting tasks of these connections that could start now. Stops the ones that are over budget."""
        self._expire(db)
        marks = ",".join("?" * len(connections))
        for t in db.execute(f"SELECT * FROM tasks WHERE status = 'WAITING' AND connection IN ({marks}) ORDER BY rowid", connections).fetchall():
            blocked = db.execute(
                "SELECT 1 FROM tasks WHERE (run_id = ? AND ord < ? AND status IN ('WAITING','RUNNING')) "       # an earlier step
                "OR (status = 'RUNNING' AND (pipeline_id = ? OR (connection = ? AND target = ?))) LIMIT 1",     # never two loads of one table
                (t["run_id"], t["ord"], t["pipeline_id"], t["connection"], t["target"])).fetchone()
            if blocked or db.execute("SELECT status FROM tasks WHERE task_id = ?", (t["task_id"],)).fetchone()[0] != "WAITING":
                continue
            if self._over(t["connection"]):
                self._finish(db, t, "FAILED", 0, "", f"Budget: {t['connection']} has reached its monthly limit, so this did not run")
                continue
            yield t

    def _count(self, db, connections):
        return db.execute(f"SELECT COUNT(*) FROM tasks WHERE status = 'WAITING' AND connection IN ({','.join('?' * len(connections))})", connections).fetchone()[0]

    def waiting(self, connections):
        """What could start now, for a launcher that starts cloud machines only when there is work."""
        with self._tx() as db:
            out = {}
            for t in self._ready(db, connections):
                w = out.setdefault(t["connection"], {"connection": t["connection"], "run_id": t["run_id"], "pipelines": 0})
                w["pipelines"] += 1
            return list(out.values())

    def claim(self, worker, connections):
        with self._tx() as db:
            t = next(self._ready(db, connections), None)
            if t is None:
                return {"task": None, "waiting": self._count(db, connections)}
            row = json.loads(db.execute("SELECT row FROM pipelines WHERE id = ? AND version = ?", (t["pipeline_id"], t["version"])).fetchone()[0])
            last = None if t["fresh"] else db.execute(
                "SELECT watermark FROM tasks WHERE pipeline_id = ? AND fingerprint = ? AND status = 'OK' AND watermark <> '' "
                "ORDER BY watermark DESC LIMIT 1", (t["pipeline_id"], t["fingerprint"])).fetchone()
            since, lease = last[0] if last else None, secrets.token_hex(16)
            db.execute("UPDATE tasks SET status = 'RUNNING', worker = ?, lease = ?, lease_until = ?, since = ?, started_at = ? WHERE task_id = ?",
                       (worker, lease, self.clock() + self.lease_seconds, since, now(), t["task_id"]))
            return {"task": {"task_id": t["task_id"], "run_id": t["run_id"], "pipeline_id": t["pipeline_id"], "row": row, "since": since,
                             "lease": lease, "lease_seconds": self.lease_seconds, "describe": self.want_sources}, "waiting": self._count(db, connections)}

    def _held(self, db, task_id, lease):
        self._expire(db)
        t = db.execute("SELECT * FROM tasks WHERE task_id = ? AND status = 'RUNNING'", (task_id,)).fetchone()
        return t if t and secrets.compare_digest(str(t["lease"]), str(lease)) else None

    def heartbeat(self, task_id, lease):
        with self._tx() as db:
            if not self._held(db, task_id, lease):
                return False
            db.execute("UPDATE tasks SET lease_until = ? WHERE task_id = ?", (self.clock() + self.lease_seconds, task_id))
            return True

    def report(self, task_id, lease, body):
        status, rows = body.get("status"), body.get("rows", 0)
        seconds, cost = body.get("seconds", 0), body.get("cost", 0)
        if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 <= v < 1e9 for v in (seconds, cost)):
            raise ControlError("seconds and cost must be numbers")
        mark, message = str(body.get("watermark") or ""), str(body.get("message") or "")
        if status not in ("OK", "FAILED") or not isinstance(rows, int) or isinstance(rows, bool) or not 0 <= rows < 10**15:
            raise ControlError("a report needs a status (OK or FAILED) and a row count")
        if mark and not MOMENT.match(mark):
            raise ControlError("the watermark must be a date or a time")
        sources = body.get("sources") or {}
        if not isinstance(sources, dict) or len(sources) > 1000 or not all(isinstance(t, dict) and len(t) <= 5000 and all(isinstance(v, str) for v in t.values()) for t in sources.values()):
            raise ControlError("sources must be {table: {column: type}}")
        sources = {t[:200]: {c[:200]: v[:100] for c, v in cols.items()} for t, cols in sources.items()}
        trace, why = clean(body.get("trace")), clean_why(body.get("why")) if status == "FAILED" else None
        with self._tx() as db:
            t = self._held(db, task_id, lease)
            if not t:
                return False
            self._finish(db, t, status, rows, mark if status == "OK" else "", message[:300], seconds, cost)
            if why:
                db.execute("INSERT OR REPLACE INTO whys VALUES (?,?)", (task_id, json.dumps(why)))
            if trace:                                        # the last 100 of each pipeline are kept
                db.execute("INSERT OR REPLACE INTO traces VALUES (?,?,?)", (task_id, t["pipeline_id"], json.dumps(trace)))
                db.execute("DELETE FROM traces WHERE pipeline_id = ? AND rowid NOT IN (SELECT rowid FROM traces WHERE pipeline_id = ? ORDER BY rowid DESC LIMIT 100)", (t["pipeline_id"], t["pipeline_id"]))
        result = {"pipeline_id": t["pipeline_id"], "connection": t["connection"], "fingerprint": t["fingerprint"], "status": status, "rows": rows, "message": message[:300], "sources": sources}
        for watcher in self.watchers:
            try:
                watcher(result)
            except Exception as e:                           # an add-on's problem is not the pipeline's problem
                log.error("Add-on: %s: %s", type(e).__name__, e)
        return True

    def runs(self, limit=50):
        return self._all("SELECT run_id, MIN(created_at) AS created_at, COUNT(*) AS pipelines, SUM(status = 'OK') AS ok, SUM(status = 'FAILED') AS failed, "
                         "SUM(status = 'SKIPPED') AS skipped, SUM(status IN ('WAITING','RUNNING')) AS open, ROUND(SUM(cost), 4) AS cost FROM tasks GROUP BY run_id ORDER BY MIN(rowid) DESC LIMIT ?", limit)

    def run(self, run_id):
        with self._tx() as db:
            self._expire(db)
        return self._look(run_id)

    def _look(self, run_id):
        tasks = self._all("SELECT t.pipeline_id, t.version, t.connection, t.ord AS run_order, t.status, t.worker, t.since, t.rows, t.seconds, t.cost, t.watermark, t.message, t.started_at, t.ended_at, w.why "
                          "FROM tasks t LEFT JOIN whys w ON w.task_id = t.task_id WHERE t.run_id = ? ORDER BY t.ord, t.pipeline_id", run_id)
        if not tasks:
            return None
        for t in tasks:
            t["why"] = json.loads(t["why"]) if t["why"] else None
        states = {t["status"] for t in tasks}
        state = "RUNNING" if states & {"WAITING", "RUNNING"} else "FAILED" if "FAILED" in states else "OK"
        return {"run_id": run_id, "status": state, "tasks": tasks}

    def trace(self, run_id):
        """Every statement that each pipeline of a run sent, what it read and what it wrote."""
        got = self._all("SELECT t.pipeline_id, t.connection, t.status, t.rows, t.seconds, t.message, t.worker, t.started_at, t.ended_at, x.trace, w.why FROM tasks t LEFT JOIN traces x ON x.task_id = t.task_id LEFT JOIN whys w ON w.task_id = t.task_id "
                        "WHERE t.run_id = ? ORDER BY t.ord, t.pipeline_id", run_id)
        return {"run_id": run_id, "tasks": [{**{k: v for k, v in g.items() if k not in ("trace", "why")}, "why": json.loads(g["why"]) if g["why"] else None, "trace": json.loads(g["trace"]) if g["trace"] else None} for g in got]} if got else None

    # ---- telling other systems
    def finished_unsent(self):
        """Finished runs that the webhook hasn't sent yet. The first time it is turned on, old runs are left out."""
        with self._tx() as db:
            self._expire(db)
            new = not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'sent'").fetchone()
            db.execute("CREATE TABLE IF NOT EXISTS sent (run_id TEXT PRIMARY KEY, at TEXT, result TEXT)")
            if new:
                db.execute("INSERT INTO sent SELECT DISTINCT run_id, ?, 'before the webhook' FROM tasks WHERE run_id NOT IN "
                           "(SELECT run_id FROM tasks WHERE status IN ('WAITING','RUNNING'))", (now(),))
            return [r[0] for r in db.execute("SELECT run_id FROM tasks WHERE run_id NOT IN (SELECT run_id FROM sent) GROUP BY run_id "
                                             "HAVING SUM(status IN ('WAITING','RUNNING')) = 0 ORDER BY MIN(rowid)")]

    def mark_sent(self, run_id, result):
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO sent VALUES (?,?,?)", (run_id, now(), result[:200]))
