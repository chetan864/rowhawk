"""rowhawk: the command line."""
import argparse
import json
import logging
import os
import pathlib
import secrets
import shutil
import sqlite3
import sys
import time

from . import __version__
from .client import ApiError, Client
from .spec import NAME, ControlError, check_set, is_active, parse_all, parse_row, read_csv

SAMPLES = pathlib.Path(__file__).parent / "samples"


class LocalClient:
    """Both planes in one process, for a laptop. The data plane still gets only the same four calls."""

    def __init__(self, store):
        self.claim, self.heartbeat, self.report = store.claim, store.heartbeat, store.report


def table(rows, cols):
    rows = [[("" if r.get(c) is None else str(r.get(c))) for c in cols] for r in rows]
    wide = [max(len(c), *(len(r[i]) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    for r in [[c.replace("_", " ").upper() for c in cols], *rows]:
        print("  ".join(v.ljust(w) for v, w in zip(r, wide)).rstrip())


def show_run(run):
    table(run["tasks"], ["pipeline_id", "status", "rows", "seconds", "cost", "watermark", "message"])
    for t in run["tasks"]:
        if t.get("why"):
            print(f"\n{t['pipeline_id']}:")
            show_why(t["why"])
    print(f"Run {run['run_id']}: {run['status']}")
    return 0 if run["status"] == "OK" else 1


def load_raw(folder, path):
    """For the demo: put the sample CSV files in DuckDB as raw tables."""
    import duckdb
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw; CREATE SCHEMA IF NOT EXISTS mart; CREATE SCHEMA IF NOT EXISTS silver; CREATE SCHEMA IF NOT EXISTS gold;")
    for f in sorted(pathlib.Path(folder).glob("*.csv")):
        if not NAME.match(f.stem):
            raise ControlError(f"{f.name}: use only letters, numbers and _ in the file name, because it becomes a table name")
        con.execute(f"CREATE OR REPLACE TABLE raw.{f.stem} AS SELECT * FROM read_csv_auto(?, header = true)", [str(f)])
    con.close()


def cmd_init(a):
    out = pathlib.Path(a.folder)
    out.mkdir(parents=True, exist_ok=True)
    near = SAMPLES / "medallion" if a.medallion else SAMPLES
    for name in ("pipelines.csv", "worker.toml", "catalog.csv", "raw"):
        if (out / name).exists():
            raise SystemExit(f"{out / name} is already there, so nothing was changed. Use another folder")
    shutil.copy(near / "pipelines.csv", out)
    shutil.copy(near / "catalog.csv", out)
    settings = (SAMPLES / "worker.toml").read_text(encoding="utf-8")
    if a.medallion:
        settings = settings.replace('read = ["raw.*", "mart.*"]', 'read = ["raw.*", "silver.*", "gold.*"]').replace('write = ["mart.*"]', 'write = ["silver.*", "gold.*"]')
    (out / "worker.toml").write_text(settings, encoding="utf-8")
    shutil.copytree(SAMPLES / "raw", out / "raw")
    print(f"Made {out}/pipelines.csv (your control table), worker.toml (your settings), catalog.csv (owners and labels) and raw/ (sample data)")


def cmd_demo(a):
    try:
        import duckdb  # noqa: F401
    except ImportError:
        raise SystemExit('The demo needs one more package. Run: pip install duckdb') from None
    import tempfile
    import threading

    from .control.server import make_server
    from .control.store import Store
    from .data.worker import Worker, load_config
    folder = pathlib.Path(tempfile.mkdtemp(prefix="rowhawk-demo-"))
    load_raw(SAMPLES / "raw", folder / "warehouse.duckdb")
    admin, worker = secrets.token_hex(16), secrets.token_hex(16)
    srv = make_server(Store(str(folder / "control.db")), admin, worker, port=0, quiet=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}"
    print(f"1. The control plane is running at {url}")
    boss = Client(url, admin)
    rows = read_csv(SAMPLES / "pipelines.csv")
    boss.call("PUT", "/v1/pipelines", {"rows": rows, "changed_by": "demo"})
    print(f"2. It has {len(rows)} pipelines, one for each row of the control table")
    run = boss.call("POST", "/v1/runs", {})["run_id"]
    cfg = load_config((SAMPLES / "worker.toml").read_text().replace('path = "warehouse.duckdb"', f"path = '{(folder / 'warehouse.duckdb').as_posix()}'"))
    print("3. The data plane asks for work and runs it next to the data\n")
    Worker(Client(url, worker), cfg).drain()
    code = show_run(boss.call("GET", f"/v1/runs/{run}"))
    import duckdb
    print("\nThe result (made-up data):")
    con = duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True)
    for r in con.execute("SELECT city, total_amount, orders FROM mart.sales_by_city ORDER BY 1").fetchall():
        print(f"  {r[0]}: sales {r[1]:,}, orders {r[2]}")
    con.close()
    srv.shutdown()
    print("\nNext: 'rowhawk init my-pipelines' makes files you can change")
    return code


def cmd_check(a):
    pipes = check_set(read_csv(a.control))
    print(f"All good: {len(pipes)} active pipelines")
    table([{"order": p.order, "pipeline": p.id, "mode": p.mode, "connection": p.connection, "target": p.target, "load": "merge_latest" if p.latest else p.load} for p in pipes],
          ["order", "pipeline", "mode", "connection", "target", "load"])
    whole = [p.id for p in pipes if p.load == "full" and not p.group_by]
    if whole:
        print(f"\nTip: {', '.join(whole)} {'reads' if len(whole) == 1 else 'read'} the whole source in every run. That's fine for a small table. "
              "For a big one, use merge with merge_keys and a watermark_column, so only new and changed rows are read")
    for tip in layer_tips(pipes):
        print(f"\nTip: {tip}")


LAYERS = {"landing": 1, "raw": 1, "bronze": 1, "silver": 2, "gold": 3}


def layer_tips(pipes):
    """Only for people who name their schemas after the layers of a medallion design. Nothing is refused."""
    out = []
    for p in pipes:
        to = LAYERS.get(p.target.split(".")[0].lower(), 0)
        for t in sorted(set(p.sources.values())):
            of = LAYERS.get(t.split(".")[0].lower(), 0)
            if to and of > to:
                out.append(f"{p.id} reads {t} and writes {p.target}, which is a layer back. Data should move from raw to silver to gold")
            elif to == 3 and of == 1:
                out.append(f"{p.id} reads {t} straight into gold. Clean it in a silver table first, so that every gold table uses the same clean rows")
    return out


def cmd_sql(a):
    from .sqlgen import preview
    for r in read_csv(a.control):
        p = parse_row(r)
        if (a.pipeline or p.id) == p.id and (a.pipeline or is_active(r)):
            print(f"-- {p.id}\n{preview(p, a.dialect)}")


def cmd_run(a):
    from .control.store import Store
    from .data.worker import Worker, load_config
    store = Store(a.db)
    near = pathlib.Path(a.control).with_name("catalog.csv")
    if a.catalog or near.exists():
        store.save_catalog(read_csv(a.catalog or near), "file")
    store.save(read_csv(a.control), "file")
    cfg = load_config(pathlib.Path(a.config).read_text())
    if a.load_raw:
        c = next((c for c in cfg["connections"].values() if c["type"] == "duckdb"), None)
        if not c:
            raise SystemExit("--load-raw needs a duckdb connection")
        load_raw(a.load_raw, c["path"])
    run = store.start(a.pipeline or None, a.reload)
    Worker(LocalClient(store), cfg).drain(patience=0)
    return show_run(store.run(run))


def cmd_serve(a):
    from . import plugins
    from .control.server import make_server
    from .control.store import Store
    env = lambda k: os.environ.get("ROWHAWK_" + k, "").strip()
    alerts = None
    if env("SLACK_ALERT_URL"):
        from .control.connect import Alerts
        alerts = Alerts(env("SLACK_ALERT_URL"), env("SLACK_ALERT_ONLY_FAILURES").lower() == "yes")
    store = Store(a.db)
    extensions = [e for e in (plugins.ask(p, "control", store, env) for p in plugins.load()) if e]
    srv = make_server(store, env("ADMIN_TOKEN"), env("WORKER_TOKEN"), a.host, a.port, agent=env("AGENT_TOKEN"), agent_may_run=env("AGENT_MAY_RUN").lower() == "yes",
                      slack_secret=env("SLACK_SIGNING_SECRET"), slack_users=[u.strip() for u in env("SLACK_USERS").split(",") if u.strip()], alerts=alerts, extensions=extensions,
                      old={r: env(f"{r.upper()}_TOKEN_OLD") for r in ("admin", "worker", "agent")})
    if any(env(f"{r}_TOKEN_OLD") for r in ("ADMIN", "WORKER", "AGENT")):
        print("An old token still works too. When everything uses the new one, take ROWHAWK_..._TOKEN_OLD out and start again")
    if os.environ.get("ROWHAWK_WEBHOOK_URL"):
        from .control.webhook import start
        start(srv.store, os.environ["ROWHAWK_WEBHOOK_URL"], env("WEBHOOK_SECRET"))
        print("Finished runs are sent to ROWHAWK_WEBHOOK_URL")
    print(f"Control plane at http://{a.host}:{srv.server_port} (press Ctrl+C to stop)")
    for page in (p for e in extensions for p in e.pages):
        print(f"Open http://{'127.0.0.1' if a.host in ('0.0.0.0', '::') else a.host}:{srv.server_port}{page} in your browser")
    if a.host not in ("127.0.0.1", "localhost", "::1"):
        print("Other computers can reach it now. Put it behind HTTPS, because tokens travel with each call")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


def cmd_worker(a):
    from .data.worker import Worker, load_config
    cfg = load_config(pathlib.Path(a.config).read_text())
    w = Worker(Client.from_env(os.environ.get("ROWHAWK_URL") or cfg.get("control_url")), cfg)
    if a.once:
        done = w.drain()
        return 1 if any(r.status != "OK" for _, r in done) else 0
    print(f"Data plane '{w.name}' is asking for work (press Ctrl+C to stop)")
    try:
        w.forever()
    except KeyboardInterrupt:
        pass


def cmd_launcher(a):
    from .data.launch import Launcher
    from .data.worker import load_config
    cfg = load_config(pathlib.Path(a.config).read_text())
    w = Launcher(Client.from_env(os.environ.get("ROWHAWK_URL") or cfg.get("control_url")), cfg)
    if a.once:
        started = w.step()
        print("Started: " + ", ".join(started) if started else "No work is waiting, so nothing was started")
        return 1 if w.failed else 0
    print("The launcher starts your cloud jobs when work is waiting (press Ctrl+C to stop)")
    try:
        w.forever()
    except KeyboardInterrupt:
        pass


def cmd_push(a):
    changed = Client.from_env(a.url).call("PUT", "/v1/pipelines", {"rows": read_csv(a.control), "changed_by": a.by})["changed"]
    print("Changed: " + ", ".join(changed) if changed else "Nothing changed")


def cmd_trigger(a):
    c = Client.from_env(a.url)
    run = c.call("POST", "/v1/runs", {"pipelines": a.pipeline or None, "reload": a.reload, **({"key": a.key} if a.key else {})})["run_id"]
    if not a.wait:
        print(f"Started run {run}. A data plane picks it up when it next asks for work")
        return 0
    end = time.monotonic() + a.timeout * 60
    while (got := c.call("GET", f"/v1/runs/{run}"))["status"] == "RUNNING":
        if time.monotonic() > end:
            raise SystemExit(f"Run {run} is still not finished. Is a data plane running for its connection?")
        time.sleep(5)
    return show_run(got)


def cmd_runs(a):
    c = Client.from_env(a.url)
    if a.run_id:
        show_run(c.call("GET", f"/v1/runs/{a.run_id}"))
    else:
        table(c.call("GET", "/v1/runs")["runs"], ["run_id", "created_at", "pipelines", "ok", "failed", "skipped", "open", "cost"])


def show_why(why):
    if why:
        print(f"  Why: {why['title']}. {why['cause']}")
        for f in why["fix"]:
            print(f"    - {f}")


def cmd_trace(a):
    c = Client.from_env(a.url)
    runs = [] if a.run_id else c.call("GET", "/v1/runs")["runs"]
    if not a.run_id and not runs:
        raise SystemExit("Nothing has run yet")
    got = c.call("GET", f"/v1/runs/{a.run_id or runs[0]['run_id']}/trace")
    print(f"Run {got['run_id']}")
    for t in got["tasks"]:
        if a.pipeline and t["pipeline_id"] != a.pipeline:
            continue
        print(f"\n{t['pipeline_id']}: {t['status']}, {t['rows'] or 0} rows, {t['seconds'] or 0} s. {t['message'] or ''}".rstrip())
        x = t["trace"]
        show_why(t.get("why"))
        if not x:
            print("  No queries were recorded: it hasn't finished, it didn't start, the data plane is older than 0.7, or its settings say trace = false")
            continue
        for r in x["reads"]:
            print(f"  read   {r['table']}" + (f", {r['by']} from {r['from'] or 'the beginning'}" + (f" to {r['to']}" if r["to"] else "") if r["by"] else ""))
        print(f"  wrote  {x['writes']} ({x['load']})" if t["status"] == "OK" else f"  target {x['writes']}")
        for i, s in enumerate(x["steps"], 1):
            print(f"  {i}. {s['step']}, {s['seconds']} s, {'OK' if s['ok'] else 'FAILED: ' + (s['error'] or 'error')}" + (f", {x['engine']} id {s['id']}" if s["id"] else ""))
            print("\n".join("       " + line for line in s["sql"].splitlines()))
        if x["app"]:
            print(f"  Spark application {x['app']}")
        if x["left_out"]:
            print(f"  {x['left_out']} more statements are not shown")


COSTS = ["connection", "month", "cost", "budget", "action", "state", "seconds", "rows"]


def cmd_costs(a):
    table(Client.from_env(a.url).call("GET", "/v1/costs")["costs"], COSTS)
    print("Costs are estimates: run time x the price_per_hour in the data plane's settings. Your cloud bill is what counts")


def cmd_budget(a):
    table(Client.from_env(a.url).call("PUT", "/v1/budgets", {"connection": a.connection, "monthly": a.monthly, "action": a.action, "changed_by": a.by})["costs"], COSTS)


def show_issues(issues):
    table([{"level": "STOPPED" if i["level"] == "block" else "check", **{k: i[k] for k in ("pipeline", "rule", "message")}} for i in issues], ["level", "pipeline", "rule", "message"]) \
        if issues else print("Nothing needs attention")
    return 1 if any(i["level"] == "block" for i in issues) else 0


def cmd_govern(a):
    from . import govern
    if a.action == "import":
        if not a.connection:
            raise SystemExit("Add --connection, the name that your control table uses")
        rows, skipped = govern.from_privacyhawk(pathlib.Path(a.files[0]).read_text(encoding="utf-8"), a.connection, a.schema)
        with open(a.out or "catalog.csv", "x", encoding="utf-8", newline="") as f:
            f.write(govern.write_csv(rows))
        print(f"Wrote {len(rows)} labels to {a.out or 'catalog.csv'}. Read them, then add an owner for each table")
        if skipped:
            print(f"Left out {len(skipped)}: {', '.join(skipped[:5])}. If they have no schema in their name, add --schema")
        return 0
    if len(a.files) == 2:                                    # from files, without a control plane
        pipes, cat = check_set(read_csv(a.files[0])), govern.parse_catalog(read_csv(a.files[1]))
        every = parse_all(read_csv(a.files[0]))
        issues, page = [vars(i) for i in govern.check(pipes, cat, every)], lambda: govern.report(pipes, cat, every=every)
    elif not a.files or a.action == "push":
        c = Client.from_env(a.url)
        got = c.call("PUT", "/v1/catalog", {"rows": read_csv(a.files[0]), "changed_by": a.by}) if a.action == "push" and a.files else c.call("GET", "/v1/governance")
        issues, page = got["issues"], lambda: c.call("GET", "/v1/governance/report")["html"]
    else:
        raise SystemExit("Give the control table and the catalog, or neither to ask the control plane")
    if a.action == "report":
        out = pathlib.Path(a.out or "governance.html")
        out.write_text(page(), encoding="utf-8")
        print(f"Wrote {out}")
    return show_issues(issues)


def cmd_mcp(a):
    from .mcp import serve
    serve(Client.from_env(a.url))


def cmd_token(a):
    print(secrets.token_urlsafe(32))


def main(argv=None):
    p = argparse.ArgumentParser(prog="rowhawk", description="Add a data pipeline by adding a row.")
    p.add_argument("--version", action="version", version=f"rowhawk {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True, metavar="command")

    def add(name, fn, about):
        s = sub.add_parser(name, help=about, description=about)
        s.set_defaults(fn=fn)
        return s
    add("demo", cmd_demo, "See both planes work on made-up data")
    s = add("init", cmd_init, "Make a starter control table and settings file")
    s.add_argument("folder")
    s.add_argument("--medallion", action="store_true", help="a starter with layers: raw (bronze), silver and gold")
    add("check", cmd_check, "Check a control table without running it").add_argument("control")
    s = add("sql", cmd_sql, "Show the SQL without running it")
    s.add_argument("control")
    from .sqlgen import DIALECTS
    s.add_argument("--dialect", choices=DIALECTS, default="duckdb")
    s.add_argument("--pipeline")
    s = add("run", cmd_run, "Run a control table on this computer, with both planes in one process")
    s.add_argument("control")
    s.add_argument("--config", default="worker.toml")
    s.add_argument("--db", default="control.db", help="the run history")
    s.add_argument("--catalog", help="owners and labels (default: catalog.csv next to the control table)")
    s.add_argument("--load-raw", metavar="FOLDER", help="first load this folder's CSV files into DuckDB as raw tables")
    s.add_argument("--pipeline", action="append")
    s.add_argument("--reload", action="store_true", help="read everything again from the start")
    s = add("serve", cmd_serve, "Start the control plane")
    s.add_argument("--db", default="control.db")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s = add("worker", cmd_worker, "Start a data plane")
    s.add_argument("--config", default="worker.toml")
    s.add_argument("--once", action="store_true", help="stop when there is no work left")
    s = add("launcher", cmd_launcher, "Start your own cloud's jobs (Glue, Dataproc, Databricks, Data Factory) when work is waiting")
    s.add_argument("--config", default="worker.toml")
    s.add_argument("--once", action="store_true", help="look once, then stop: for a schedule")
    s = add("push", cmd_push, "Send a control table to the control plane")
    s.add_argument("control")
    s = add("trigger", cmd_trigger, "Start a run")
    s.add_argument("--key", help="a name for this start, such as a date. The same key never starts a second run, so a retry is safe")
    s.add_argument("--pipeline", action="append")
    s.add_argument("--reload", action="store_true")
    s.add_argument("--wait", action="store_true")
    s.add_argument("--timeout", type=int, default=120, help="minutes to wait")
    add("runs", cmd_runs, "List runs, or show one").add_argument("run_id", nargs="?")
    s = add("trace", cmd_trace, "Show every query of a run, and what it read and wrote")
    s.add_argument("run_id", nargs="?", help="default: the last run")
    s.add_argument("--pipeline", "-p")
    add("costs", cmd_costs, "This month's estimated cost, and the budgets")
    s = add("budget", cmd_budget, "Set a monthly budget for a connection")
    s.add_argument("connection")
    s.add_argument("monthly", type=float)
    s.add_argument("--action", choices=["warn", "block"], default="block")
    s = add("govern", cmd_govern, "Data governance: owners, sensitivity labels, lineage and an audit report")
    s.add_argument("action", choices=["check", "report", "push", "import"], help="import reads PrivacyHawk's data-map.csv")
    s.add_argument("files", nargs="*", help="pipelines.csv catalog.csv, or nothing to ask the control plane")
    s.add_argument("--out", "-o")
    s.add_argument("--connection", help="for import")
    s.add_argument("--schema", default="", help="for import: the schema of tables that have none in their name")
    add("mcp", cmd_mcp, "Let an AI agent ask questions, with the agent token (Model Context Protocol)")
    add("token", cmd_token, "Make a random token")
    from . import plugins
    first = next((x for x in (sys.argv[1:] if argv is None else argv) if not x.startswith("-")), "")
    if first not in ("worker", "launcher", "run", "token"):        # a data plane never uses an add-on
        for plug in plugins.load():
            plugins.ask(plug, "commands", add)
    for name in ("push", "trigger", "runs", "trace", "costs", "budget", "govern", "mcp"):
        sub.choices[name].add_argument("--url", help="the control plane's address (or set ROWHAWK_URL)")
    for name in ("push", "budget", "govern"):
        sub.choices[name].add_argument("--by", default=os.environ.get("USER") or os.environ.get("USERNAME") or "cli", help="your name, for the change history")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING if a.cmd in ("demo", "run") else logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("snowflake").setLevel(logging.WARNING)
    from .data.worker import ConfigError
    try:
        return a.fn(a) or 0
    except ControlError as e:
        print(f"The control table needs a fix. {e}", file=sys.stderr)
    except ConfigError as e:
        print(f"The settings file needs a fix. {e}", file=sys.stderr)
    except FileNotFoundError as e:
        print(f"This file isn't there: {e.filename}", file=sys.stderr)
    except ApiError as e:
        print(str(e), file=sys.stderr)
        if e.status == 202:
            return 0
    except sqlite3.Error as e:
        print(f"The history file can't be used: {e}. Check --db: the path, its permissions, and that it is RowHawk's own file", file=sys.stderr)
    except (OSError, json.JSONDecodeError) as e:
        print(f"That didn't work: {e}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
