import subprocess
import sys
import threading

import pytest
from conftest import ROW

from rowhawk.client import ApiError, Client
from rowhawk.control.server import make_server
from rowhawk.control.store import Store
from rowhawk.data.worker import ConfigError, Worker, load_config
from rowhawk.spec import ControlError

ADMIN, WORK = "a" * 24, "w" * 24
CFG = '[allow]\nread = ["raw.*"]\nwrite = ["mart.*"]\n[connections.c]\ntype = "duckdb"\npath = ":memory:"\n'
OK = {"status": "OK", "rows": 5, "watermark": "2026-12-21 09:00:00", "message": "", "seconds": 3, "cost": 2.5}


class Clock:
    t = 1000.0

    def __call__(self):
        return self.t


@pytest.fixture
def store():
    s = Store(clock=Clock())
    s.save([ROW], "asha")
    return s


@pytest.fixture
def api(store):
    srv = make_server(store, ADMIN, WORK, port=0, quiet=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


def test_the_planes_do_not_load_each_other():
    code = "import sys, {}; print([m for m in sys.modules if m.startswith('rowhawk.{}') or m.split('.')[0] in ('duckdb','pyspark','snowflake','psycopg')])"
    for mod, other in (("rowhawk.control.server", "data"), ("rowhawk.data.worker, rowhawk.data.lake, rowhawk.data.warehouse", "control")):
        assert subprocess.check_output([sys.executable, "-c", code.format(mod, other)], text=True).strip() == "[]"


def test_history_keeps_every_change(store):
    assert store.save([ROW], "ravi") == []
    store.save([{**ROW, "run_order": "3"}], "ravi")
    assert [(h["version"], h["changed_by"]) for h in store.history("sales")] == [(2, "ravi"), (1, "asha")]
    with pytest.raises(ControlError):
        store.save([{**ROW, "run_order": "4"}, {**ROW, "pipeline_id": "x", "mode": "bad"}], "ravi")
    assert store.pipelines()[0]["version"] == 2


def test_one_task_goes_to_one_data_plane(store):
    store.start()
    store.start()
    assert store.claim("w1", ["other_cloud"])["task"] is None
    assert store.claim("w1", ["c"])["task"]
    second = store.claim("w2", ["c"])                      # the same table is loading, so the second run waits
    assert second["task"] is None and second["waiting"] == 1


def test_a_lost_data_plane_cannot_report_late(store):
    run = store.start()
    t = store.claim("w1", ["c"])["task"]
    assert store.heartbeat(t["task_id"], t["lease"]) and not store.heartbeat(t["task_id"], "wrong")
    store.clock.t += 1000
    assert not store.heartbeat(t["task_id"], t["lease"]) and not store.report(t["task_id"], t["lease"], OK)
    assert store.run(run)["tasks"][0]["message"] == "The data plane stopped reporting"


def test_later_steps_are_skipped_after_a_failure(store):
    store.save([{**ROW, "pipeline_id": "next", "target": "mart.n", "run_order": "2"}], "x")
    run = store.start()
    t = store.claim("w", ["c"])["task"]
    assert store.claim("w", ["c"])["task"] is None
    store.report(t["task_id"], t["lease"], {"status": "FAILED", "rows": 0})
    assert [x["status"] for x in store.run(run)["tasks"]] == ["FAILED", "SKIPPED"] and store.run(run)["status"] == "FAILED"


def test_budget_blocks_or_warns(store):
    def go():
        run = store.start()
        t = store.claim("w", ["c"])["task"]
        if t:
            store.report(t["task_id"], t["lease"], OK)
        return store.run(run)["tasks"][0]
    store.set_budget("c", 3, "block", "x")
    assert go()["status"] == "OK" and store.costs()[0]["state"] == "near"
    assert go()["status"] == "OK" and store.costs()[0]["state"] == "over"
    stopped = go()
    assert stopped["status"] == "FAILED" and "Budget" in stopped["message"]
    store.set_budget("c", 3, "warn", "x")
    assert go()["status"] == "OK"
    for bad in ((-1, "warn"), ("5", "warn"), (5, "explode"), (float("nan"), "warn")):
        with pytest.raises(ControlError):
            store.set_budget("c", *bad, "x")


@pytest.mark.parametrize("bad", [{"rows": "5"}, {"rows": -1}, {"status": "MAYBE"}, {"cost": -1}, {"cost": float("nan")}, {"watermark": "x' OR 1=1"}])
def test_strange_reports_are_refused(store, bad):
    store.start()
    t = store.claim("w", ["c"])["task"]
    with pytest.raises(ControlError):
        store.report(t["task_id"], t["lease"], {**OK, **bad})


def test_api_roles_and_errors(api):
    boss, hand = Client(api, ADMIN), Client(api, WORK)
    assert boss.call("GET", "/v1/pipelines")["pipelines"][0]["id"] == "sales"
    for client, method, path, body, status in [
            (Client(api, "x" * 24), "GET", "/v1/pipelines", None, 401), (hand, "GET", "/v1/pipelines", None, 403), (hand, "PUT", "/v1/pipelines", {"rows": [ROW]}, 403),
            (boss, "POST", "/v1/worker/claim", {"connections": ["c"]}, 403), (boss, "GET", "/v1/nope", None, 404), (boss, "GET", "/v1/runs/abc", None, 404),
            (boss, "PUT", "/v1/pipelines", {"rows": [{**ROW, "target": "x"}]}, 400), (boss, "PUT", "/v1/pipelines", {"rows": "x"}, 400), (boss, "POST", "/v1/preview", {}, 400),
            (boss, "POST", "/v1/runs", {"pipelines": ["missing"]}, 400), (boss, "POST", "/v1/runs", {"pipelines": [{}]}, 400), (hand, "POST", "/v1/worker/claim", {}, 400),
            (hand, "POST", "/v1/worker/tasks/abc/heartbeat", {"lease": None}, 409)]:
        with pytest.raises(ApiError) as e:
            client.call(method, path, body)
        assert e.value.status == status, path
    assert "DELETE FROM mart.sales" in boss.call("POST", "/v1/preview", {"row": ROW, "dialect": "snowflake"})["sql"]
    import json
    import urllib.request
    assert "/v1/costs" in json.load(urllib.request.urlopen(api + "/openapi.json"))["paths"]


def test_tokens_must_be_strong_and_travel_safely(store):
    for a, w in ((None, WORK), ("short", WORK), (ADMIN, ADMIN)):
        with pytest.raises(SystemExit):
            make_server(store, a, w, port=0)
    with pytest.raises(ApiError, match="https"):
        Client("http://control.example.com", ADMIN)


def test_the_data_plane_has_the_last_word(api, store):
    """Even a control plane that was taken over can't make it read other tables or run other SQL."""
    w = Worker(Client(api, WORK), load_config(CFG))
    base = {"task_id": "x", "run_id": "r", "pipeline_id": "sales", "since": None, "lease": "l", "lease_seconds": 60}
    w._report = lambda *a: None
    for change, word in ((dict(sources="o=hr.salary; c=raw.customers; p=raw.products"), "may not use: hr.salary"), (dict(target="raw.x"), "may not use: raw.x"),
                         (dict(mode="ETL"), "can't use"), (dict(connection="zzz"), "no connection"), (dict(filter_condition="o.id IN (SELECT 1)"), "ControlError")):
        r = w.do({**base, "row": {**ROW, **change}})
        assert r.status == "FAILED" and word in r.message, r


def test_nothing_loads_when_the_control_plane_is_gone():
    class Gone:
        def heartbeat(self, *a):
            raise OSError("network down")

    class Engine:
        loaded = False
        newest = stage = check = lambda *a: 0

        def load(self, p):
            self.loaded = True

        def close(self):
            pass
    w, e = Worker(Gone(), load_config(CFG)), Engine()
    w.engine, w._report = lambda c: e, lambda *a: None
    assert w.do({"task_id": "x", "pipeline_id": "sales", "row": ROW, "lease": "l", "lease_seconds": 60}).status == "FAILED" and not e.loaded


@pytest.mark.parametrize("text", ["", CFG.replace("read", "red"), CFG + 'password = "hunter2"\n', CFG + "price_per_hour = -1\n", CFG.replace("duckdb", "oracle"), CFG.replace(":memory:", "C:\\Users\\x")])
def test_bad_settings_are_refused(text):
    with pytest.raises(ConfigError):
        load_config(text)
