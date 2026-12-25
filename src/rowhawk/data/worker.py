"""The data-plane worker. It asks the control plane for work; the control plane never connects in to it.

What it sends back: status, row count, time, estimated cost, the newest timestamp and a short message. Never rows, passwords or database errors.
"""
import fnmatch
import logging
import re
import threading
import time
import tomllib

from ..spec import parse_row
from . import secret
from .engine import LostTask, Result, describe, run_pipeline

log = logging.getLogger("rowhawk.data")
KINDS = ("duckdb", "postgres", "redshift", "snowflake", "bigquery", "spark")
SECRET = re.compile(r"pass|secret|token|private_key(?!_file)|credential", re.I)


GOOGLE_KEY = re.compile(r"projects/[a-z0-9:.-]+/locations/[a-z0-9-]+/keyRings/[\w-]+/cryptoKeys/[\w-]+")
AWS_KEY = re.compile(r"arn:aws[a-z-]*:kms:[a-z0-9-]+:\d{12}:key/[\w-]+")
ELSEWHERE = {"snowflake": "Snowflake uses your key for the whole account (Tri-Secret Secure)", "redshift": "Redshift uses your key for the whole cluster or workgroup",
             "postgres": "Your database service uses your key for the whole database", "duckdb": "Put the DuckDB file on a disk that is encrypted with your key"}


class ConfigError(ValueError):
    pass


def load_config(text):
    try:
        cfg = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"{e}. On Windows, write folders with / or put the path in 'single quotes'") from None
    allow, cons = cfg.get("allow", {}), cfg.get("connections", {})
    if not allow.get("read") or not allow.get("write"):
        raise ConfigError("[allow] needs read and write lists, for example read = [\"raw.*\"]")
    if not cons:
        raise ConfigError("Add at least one [connections.name]")
    if cfg.get("pipehawk") is not None:
        from .why import check
        problem = check(cfg["pipehawk"])
        if problem:
            raise ConfigError(f"[pipehawk] {problem}")
    for name, c in cons.items():
        if c.get("type") not in KINDS:
            raise ConfigError(f"[connections.{name}] type must be one of: {', '.join(KINDS)}")
        if "launch" in c:
            from .launch import check_launch
            problem = check_launch(c["launch"])
            if problem:
                raise ConfigError(f"[connections.{name}.launch] {problem}")
        price = c.get("price_per_hour", 0)
        if isinstance(price, bool) or not isinstance(price, (int, float)) or not 0 <= price < 100000:
            raise ConfigError(f"[connections.{name}] price_per_hour must be a number, for example 0.88")
        if "kms_key" in c:
            problem = check_key(c)
            if problem:
                raise ConfigError(f"[connections.{name}] kms_key: {problem}")
        for k, v in c.items():
            if SECRET.search(k) and not secret.is_place(v):
                raise ConfigError(f"[connections.{name}] {k}: don't write secrets in this file. Use {k} = \"env:MY_VARIABLE\", \"file:/a/file\" or \"vault:PATH#FIELD\"")
            if secret.problem(v):
                raise ConfigError(f"[connections.{name}] {k}: {secret.problem(v)}")
    return cfg


def check_key(c):
    """The customer's own encryption key, by name. Returns what is wrong, in words, or nothing."""
    key, kind, root = str(c["kms_key"]), c["type"], str(c.get("root", ""))
    if kind in ELSEWHERE:
        return f"{ELSEWHERE[kind]}, so set it there and take this line out"
    if kind == "bigquery" or root.startswith("gs://"):
        return "" if GOOGLE_KEY.fullmatch(key) else "write the key's full name: projects/P/locations/L/keyRings/R/cryptoKeys/K"
    if root.startswith(("s3://", "s3a://")):
        return "" if AWS_KEY.fullmatch(key) else "write the key's ARN: arn:aws:kms:REGION:ACCOUNT:key/ID. An alias doesn't work, because RowHawk checks the files afterwards"
    if root.startswith("abfs"):
        return "Azure uses your key for the whole storage account or container (encryption scope), so set it there and take this line out"
    return "this works with BigQuery, and with Spark when root starts with s3:// or gs://"


def settings(c):
    out, seen = {}, {}
    for k, v in c.items():
        if k in ("type", "price_per_hour", "launch"):
            continue
        try:
            out[k] = secret.read(v, seen) if isinstance(v, str) and secret.is_place(v) else v
        except secret.SecretError as e:
            raise ConfigError(str(e)) from None
    return out


class Worker:
    def __init__(self, client, cfg, spark=None, name=""):
        self.client, self.cfg, self.spark = client, cfg, spark
        self.name = name or cfg.get("name") or "worker"

    def engine(self, connection):
        c = self.cfg["connections"][connection]
        s = settings(c)
        if c["type"] != "spark":
            from .warehouse import connect
            return connect(c["type"], s)
        from .lake import Lake
        if self.spark is None:
            from pyspark.sql import SparkSession
            self.spark = SparkSession.builder.getOrCreate()
        return Lake(self.spark, **s)

    def allowed(self, p):
        """This machine decides what it may touch, whatever the control plane asks for."""
        c = self.cfg["connections"].get(p.connection)
        if c is None:
            return f"This data plane has no connection named {p.connection}"
        if (c["type"] == "spark") != (p.mode == "ETL"):
            return f"Mode {p.mode} can't use the {c['type']} connection {p.connection}"

        def ok(table, kind):
            return any(fnmatch.fnmatchcase(table.lower(), pat.lower()) for pat in self.cfg["allow"][kind])
        refused = [t for t in p.sources.values() if not ok(t, "read")] + ([] if ok(p.target, "write") else [p.target])
        return f"This data plane may not use: {', '.join(refused)}" if refused else ""

    def do(self, task):
        stop, lost = threading.Event(), threading.Event()

        def beat():
            if not self.client.heartbeat(task["task_id"], task["lease"]):
                lost.set()

        def beats():
            while not stop.wait(max(1, task["lease_seconds"] / 3)):
                try:
                    beat()
                except Exception as e:                       # a short network problem; the next beat tries again
                    log.warning("Heartbeat failed: %s", e)

        def before_load():
            beat()                                           # if this can't be confirmed, nothing is loaded
            if lost.is_set():
                raise LostTask("The control plane gave this task up, so nothing was loaded")

        engine, sources, p, began = None, None, None, time.monotonic()
        threading.Thread(target=beats, daemon=True).start()
        try:
            p = parse_row(task["row"])                       # never trust a row just because it came from the control plane
            refused = self.allowed(p)
            if refused:
                result = Result("FAILED", message=refused, detail=refused)
            else:
                engine = self.engine(p.connection)
                if getattr(engine, "trace", None):
                    engine.trace.step = "source columns"
                sources = describe(p, engine) if task.get("describe") else None      # first, so a load that breaks still says what changed
                result = run_pipeline(p, engine, task.get("since"), before_load)
        except (Exception, SystemExit) as e:
            result = Result("FAILED", message=f"{type(e).__name__}. The full message is in the data plane's log", detail=f"{type(e).__name__}: {e}")
        finally:
            stop.set()
            if engine is not None:
                try:
                    engine.close()
                except Exception as e:
                    log.warning("Close failed: %s", e)
        price = self.cfg["connections"].get(task["row"].get("connection"), {}).get("price_per_hour", 0)
        result.seconds = round(time.monotonic() - began, 1)
        result.cost = round(result.seconds / 3600 * price, 6)
        log.log(logging.INFO if result.status == "OK" else logging.ERROR, "%s %s rows=%s %s", task["pipeline_id"], result.status, result.rows, result.detail)
        if result.status != "LOST":
            self._report(task, result, sources, engine.trace.report(p) if getattr(engine, "trace", None) and self.cfg.get("trace", True) is not False else None,
                         self._why(result) if result.status == "FAILED" else None)
        return result

    def _why(self, r):
        """Ask the customer's own PipeHawk what the error means. The error text stays on this side; only a general answer goes on."""
        if not self.cfg.get("pipehawk") or not r.detail or r.detail == r.message:
            return None                                      # RowHawk's own messages say already what to do
        from .why import ask
        return ask(self.cfg["pipehawk"], r.detail)

    def _report(self, task, r, sources=None, trace=None, why=None):
        body = {"status": r.status, "rows": r.rows, "watermark": r.watermark, "message": r.message, "seconds": r.seconds, "cost": r.cost, **({"sources": sources} if sources else {}), **({"trace": trace} if trace else {}), **({"why": why} if why else {})}
        for wait in (1, 4, 15, None):
            try:
                if not self.client.report(task["task_id"], task["lease"], body):
                    log.error("%s: the control plane did not accept the result. The next run reads the same rows again", task["pipeline_id"])
                return
            except Exception as e:
                body.pop("sources", None)
                body.pop("trace", None)
                body.pop("why", None)                        # the result matters most: a report that is refused would load the rows twice
                if wait is None:
                    log.error("%s: could not report the result: %s", task["pipeline_id"], e)
                else:
                    time.sleep(wait)

    def drain(self, patience=600, poll=3):
        """Work until nothing is left for this data plane, then stop. For jobs such as Glue or Dataproc."""
        done, idle = [], time.monotonic()
        while True:
            got = self.client.claim(self.name, sorted(self.cfg["connections"]))
            if got["task"]:
                done.append((got["task"]["pipeline_id"], self.do(got["task"])))
                idle = time.monotonic()
            elif not got["waiting"] or time.monotonic() - idle > patience:
                return done
            else:
                time.sleep(poll)                             # an earlier step is still running, maybe in another cloud

    def forever(self, poll=10):
        while True:
            try:
                self.drain(patience=0)
            except Exception as e:
                log.warning("Can't reach the control plane: %s", e)
            time.sleep(poll)
