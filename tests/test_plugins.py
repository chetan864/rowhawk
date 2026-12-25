import pytest
"""Add-ons plug in from outside; the core never names one."""
import json
import threading
import urllib.request

from test_planes import ADMIN, WORK

from rowhawk import cli, plugins
from rowhawk.client import ApiError, Client
from rowhawk.control.server import SENDS, make_server, openapi
from rowhawk.control.store import Store


def test_an_extension_adds_calls_and_pages():
    started = []
    ext = plugins.Extension(routes=[("GET", "/v1/x/things", "admin", "Things", lambda s, a, b: {"n": 1})], pages={"/x": ("<p>hi", "default-src 'none'")}, start=lambda: started.append(1))
    srv = make_server(Store(), ADMIN, WORK, port=0, quiet=True, extensions=[ext])
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}"
    try:
        assert started and Client(url, ADMIN).call("GET", "/v1/x/things") == {"n": 1}
        try:
            Client(url, WORK).call("GET", "/v1/x/things")
            raise AssertionError("the worker token must not open an admin call")
        except ApiError as e:
            assert e.status == 403
        with urllib.request.urlopen(url + "/x") as r:
            assert r.read() == b"<p>hi" and r.headers["Content-Security-Policy"] == "default-src 'none'" and r.headers["X-Frame-Options"] == "DENY"
        assert "/v1/x/things" in json.load(urllib.request.urlopen(url + "/openapi.json"))["paths"]
        assert "/v1/x/things" not in openapi()["paths"] and "GET /v1/x/things" not in SENDS
    finally:
        srv.shutdown()


def test_a_broken_add_on_stops_nothing(monkeypatch, capsys):
    class Bad:
        name = "bad"

        def load(self):
            raise RuntimeError("no")
    monkeypatch.setattr(plugins, "entry_points", lambda group: [Bad()])
    assert cli.main(["check", str(cli.SAMPLES / "pipelines.csv")]) == 0 and "'bad' could not start" in capsys.readouterr().err


def test_workers_describe_sources_only_when_asked(lab):
    heard = []
    lab.store.watchers.append(heard.append)
    assert lab.run() and heard[-1]["sources"] == {}
    lab.store.want_sources = True
    assert lab.run(reload=True)
    got = heard[-1]["sources"]
    assert set(got) == {"raw.orders", "raw.customers", "raw.products"} and set(got["raw.orders"]) >= {"order_id", "updated_at"} and all(got["raw.orders"].values())
    assert "ASHA" not in str(got).upper()


def test_a_load_that_breaks_still_describes_its_sources(lab):
    heard = []
    lab.store.watchers += [heard.append, lambda r: 1 / 0]          # a watcher that fails changes nothing
    lab.store.want_sources = True
    assert not lab.run(select_columns="o.order_id; o.gone AS gone; o.updated_at") and heard[-1]["status"] == "FAILED" and "order_id" in heard[-1]["sources"]["raw.orders"]


def test_add_ons_that_break_later_stop_nothing(monkeypatch, capsys):
    class Quits:
        name = "quits"

        def load(self):
            raise SystemExit(3)

    class Clash:
        name = "clash"

        def load(self):
            return self

        def commands(self, add):
            add("sql", None, "a name that is taken")
            raise ValueError("no")
    monkeypatch.setattr(plugins, "entry_points", lambda group: [Quits(), Clash()])
    assert cli.main(["check", str(cli.SAMPLES / "pipelines.csv")]) == 0
    err = capsys.readouterr().err
    assert "'quits' could not start" in err and "Clash" in err
    assert cli.main(["token"]) == 0 and capsys.readouterr().err == ""           # a data plane never even loads them


def test_values_never_travel_as_names_or_types():
    from rowhawk.data.engine import _type, describe
    from rowhawk.spec import parse_row, read_csv
    assert _type("ENUM('asha rao', 'it''s, ok)', 'x')") == "ENUM" or _type("ENUM('asha rao', 'it''s, ok)', 'x')") == "enum"
    assert "asha" not in _type("STRUCT(a ENUM('asha'), b INTEGER)")
    p = parse_row(next(r for r in read_csv(cli.SAMPLES / "pipelines.csv") if r["pipeline_id"] == "customers_clean"))

    class Csv:
        raw_format = "csv"
        cols = {"1": "int", "asha@example.com": "string"}

        def columns(self, table):
            return self.cols
    assert describe(p, Csv()) == {"raw.customers": {}}                          # the file has no header line
    Csv.cols = {"customer_id": "int", "new_name": "string"}
    assert describe(p, Csv()) == {"raw.customers": Csv.cols}
    Csv.cols = {f"c{n}": "x" * 5000 for n in range(1900)}
    Csv.raw_format = ""
    assert len(str(describe(p, Csv()))) < 400_000
    Csv.cols = {f"c{n}": "int" for n in range(2001)}
    assert describe(p, Csv()) == {"raw.customers": {}}


def test_a_refused_description_never_loses_the_result(monkeypatch):
    from rowhawk.data import worker
    from rowhawk.data.engine import Result
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    got = []

    class C:
        def report(self, task, lease, body):
            got.append(dict(body))
            if "sources" in body:
                raise RuntimeError("400")
            return True
    w = worker.Worker.__new__(worker.Worker)
    w.client = C()
    w._report({"task_id": "t", "lease": "l", "pipeline_id": "p"}, Result("OK", 5), {"a.b": {"c": "int"}})
    assert len(got) == 2 and "sources" not in got[1] and got[1]["rows"] == 5


def test_one_old_row_does_not_stop_the_others():
    import json

    from rowhawk.control.store import Store
    from rowhawk.spec import read_csv
    s = Store()
    s.save(read_csv(cli.SAMPLES / "pipelines.csv"), "t")
    row = next(p["row"] for p in s.pipelines() if p["id"] == "customers_clean")
    for name, on in (("old_off", "N"), ("old_on", "Y")):                        # as an older version could have saved them
        s.db.execute("INSERT INTO pipelines VALUES (?,1,?,'t','2026-01-01T00:00:00+00:00')",
                     (name, json.dumps({**row, "pipeline_id": name, "target": f"mart.{name}", "active": on, "run_order": "9", "select_columns": "c.city AS user"})))
    run = s.run(s.start())
    assert {t["pipeline_id"]: t["status"] for t in run["tasks"]} == {"customers_clean": "WAITING", "sales": "WAITING", "sales_by_city": "WAITING", "old_on": "FAILED"}
    assert "needs a fix" in next(t["message"] for t in run["tasks"] if t["pipeline_id"] == "old_on")
    assert s.save([{**row, "quality_checks": ""}], "t") == ["customers_clean"] and s.governance()["labels"] == 0


def test_steps_inside_steps_are_saved_together():
    from rowhawk.control.store import Store
    from rowhawk.spec import read_csv
    s = Store()
    s.save(read_csv(cli.SAMPLES / "pipelines.csv"), "t")
    with pytest.raises(ZeroDivisionError):
        with s.tx():
            s.start()
            1 / 0
    assert s.runs() == []
    with s.tx() as db:
        db.execute("INSERT INTO budgets VALUES ('a', 1, 'warn', 't', 't')")
        with pytest.raises(Exception):
            s.start(["nope"])
        s.start()
    assert len(s.runs()) == 1 and len(s.query("SELECT 1 FROM budgets")) == 1


def test_a_duckdb_memory_limit(tmp_path):
    from rowhawk.data.warehouse import connect
    from rowhawk.data.worker import load_config
    cfg = load_config(f"control_url='http://127.0.0.1:1'\n[allow]\nread=['raw.*']\nwrite=['mart.*']\n[connections.w]\ntype='duckdb'\npath='{(tmp_path / 'w.duckdb').as_posix()}'\nmemory_limit='1GB'\n")
    s = {k: v for k, v in cfg["connections"]["w"].items() if k in ("path", "memory_limit")}
    w = connect("duckdb", s)
    assert w.one("SELECT current_setting('memory_limit')").startswith("95") and w.one("SELECT current_setting('preserve_insertion_order')") is False
    w.close()


def test_the_same_key_starts_one_run():
    from rowhawk.control.store import Store
    from rowhawk.spec import ControlError, read_csv
    s = Store()
    s.save(read_csv(cli.SAMPLES / "pipelines.csv"), "t")
    a = s.start(key="2026-12-25")
    assert s.start(key="2026-12-25") == a and s.start(["sales"], key="2026-12-25") == a and len(s.runs()) == 1
    assert s.start(key="2026-12-26") != a and s.start() != s.start()
    for bad in ("", "x" * 201, 5):
        with pytest.raises(ControlError, match="key"):
            s.start(key=bad)
    with pytest.raises(ControlError):
        s.start(["nope"], key="k")                                # a start that is refused doesn't use up its key
    assert s.start(["sales"], key="k")
    s.db.execute("UPDATE starts SET at = '2020-01-01'")
    assert s.start(key="2026-12-25") != a


def test_the_medallion_starter(tmp_path, monkeypatch, capsys):
    duckdb = pytest.importorskip("duckdb")
    assert cli.main(["init", str(tmp_path / "m"), "--medallion"]) == 0
    monkeypatch.chdir(tmp_path / "m")
    assert cli.main(["check", "pipelines.csv"]) == 0 and "layer" not in capsys.readouterr().out
    for _ in range(2):
        assert cli.main(["run", "pipelines.csv", "--load-raw", "raw"]) == 0
    con = duckdb.connect("warehouse.duckdb")
    assert con.execute("SELECT SUM(orders) FROM gold.sales_by_city").fetchone() == con.execute("SELECT COUNT(*) FROM silver.orders").fetchone()
    assert con.execute("SELECT SUM(total_amount) FROM gold.sales_by_city").fetchone() == con.execute("SELECT SUM(total_amount) FROM gold.sales_by_product").fetchone()
    con.close()
    text = open("pipelines.csv").read()
    open("pipelines.csv", "w").write(text.replace("p=silver.products,p: o.product_id = p.product_id,,p.product_name", "p=raw.products,p: o.product_id = p.product_id,,p.product_name"))
    capsys.readouterr()
    assert cli.main(["check", "pipelines.csv"]) == 0 and "straight into gold" in capsys.readouterr().out


def test_people_can_sign_in_through_an_add_on():
    from rowhawk.control.server import Refused
    seen = []

    class Asha:
        name = "asha"

        def may(self, method, path):
            return None if method == "GET" or path == "/v1/pipelines" else "You may only look"

    def before(person, method, path, args, body):
        if person and method == "PUT":
            body["changed_by"] = person.name
            if len(body.get("rows", [])) > 1:
                raise Refused(202, "Waiting for a second person", waiting=7)
    ext = plugins.Extension(sign_in=lambda t: Asha() if t == "asha-key" else None, before=before, after=lambda *a: seen.append((a[0] and a[0].name, *a[1:3])),
                            raw={"GET /hello": lambda headers, query, body: (302, [("Location", "/x?" + query)], b"")})
    from rowhawk.spec import read_csv
    rows = read_csv(cli.SAMPLES / "pipelines.csv")
    srv = make_server(Store(), ADMIN, WORK, port=0, quiet=True, extensions=[ext])
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}"

    def refused(token, *call):
        try:
            Client(url, token).call(*call)
        except ApiError as e:
            return e.status, str(e)
    try:
        asha = Client(url, "asha-key")
        assert asha.call("PUT", "/v1/pipelines", {"rows": rows[:1], "changed_by": "someone else"})["changed"]
        assert asha.call("GET", "/v1/pipelines")["pipelines"][0]["changed_by"] == "asha"             # nobody can sign as another person
        assert refused("asha-key", "PUT", "/v1/pipelines", {"rows": rows}) == (202, "Waiting for a second person")
        assert refused("asha-key", "POST", "/v1/runs", {}) == (403, "You may only look")
        assert refused("asha-key", "POST", "/v1/worker/claim", {})[0] == 403 and refused("asha-key", "GET", "/v1/agent/runs")[0] == 403
        assert refused("wrong", "GET", "/v1/pipelines")[0] == 401 and refused(WORK, "GET", "/v1/pipelines")[0] == 403
        assert Client(url, ADMIN).call("POST", "/v1/runs", {})["run_id"]
        assert seen == [("asha", "PUT", "/v1/pipelines"), (None, "POST", "/v1/runs")]
        import http.client
        c = http.client.HTTPConnection("127.0.0.1", srv.server_port)
        c.request("GET", "/hello?a=1")
        r = c.getresponse()
        assert r.status == 302 and r.headers["Location"] == "/x?a=1"
    finally:
        srv.shutdown()


def test_a_wrong_setting_of_an_add_on_stops_the_start(monkeypatch):
    """Without this, a typing mistake would start the control plane without the add-on's checks, and nobody would notice."""
    class Plug:
        @staticmethod
        def control(store, env):
            raise SystemExit("fix this setting")
    with pytest.raises(SystemExit, match="fix this setting"):
        plugins.ask(Plug, "control", None, None)
    Plug.commands = staticmethod(lambda add: (_ for _ in ()).throw(SystemExit("no")))
    assert plugins.ask(Plug, "commands", None) is None
