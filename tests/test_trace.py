"""What ran: every query of a run, for people who look for a problem."""
import json

import pytest
from conftest import ROW

from rowhawk.cli import LocalClient, load_raw, SAMPLES
from rowhawk.control.store import Store
from rowhawk.data.worker import Worker, load_config
from rowhawk.spec import read_csv
from rowhawk.trace import Trace, clean


def once(tmp_path, rows, more="", store=None):
    db = tmp_path / "w.duckdb"
    if store is None:
        load_raw(SAMPLES / "raw", str(db))
    store = store or Store()
    store.save(rows, "t")
    run = store.start()
    Worker(LocalClient(store), load_config(f'{more}\n[allow]\nread = ["raw.*", "mart.*"]\nwrite = ["mart.*"]\n[connections.warehouse]\ntype = "duckdb"\npath = "{db.as_posix()}"')).drain(patience=0)
    return store, store.trace(run)


def test_every_statement_in_order(tmp_path):
    store, got = once(tmp_path, read_csv(SAMPLES / "pipelines.csv"))
    t = next(t for t in got["tasks"] if t["pipeline_id"] == "sales")
    x = t["trace"]
    assert t["status"] == "OK" and x["engine"] == "duckdb" and x["writes"] == "mart.sales" and all(s["ok"] and s["seconds"] >= 0 for s in x["steps"])
    order = [s["step"] for s in x["steps"]]
    assert order == sorted(order, key=["source columns", "start point", "read", "check", "write"].index) and {"read", "check", "write"} <= set(order)
    assert [s["sql"] for s in x["steps"]][-1] == "COMMIT" and any(s["sql"].startswith("INSERT INTO mart.sales") for s in x["steps"])
    marked = [r for r in x["reads"] if r["by"]]
    assert len(marked) == 1 and marked[0]["from"] == ""
    _, again = once(tmp_path, read_csv(SAMPLES / "pipelines.csv"), store=store)
    assert next(r for r in next(t for t in again["tasks"] if t["pipeline_id"] == "sales")["trace"]["reads"] if r["by"])["from"]


def test_a_failure_shows_where_but_not_the_data(tmp_path):
    rows = [{**ROW, "connection": "warehouse", "sources": "o=raw.orders", "join_condition": "", "select_columns": "CAST(o.status AS INT) AS order_id; o.updated_at", "delete_condition": ""}]
    _, got = once(tmp_path, rows)
    x = got["tasks"][0]["trace"]
    assert got["tasks"][0]["status"] == "FAILED" and x["steps"][-1]["ok"] is False and x["steps"][-1]["step"] == "read" and x["steps"][-1]["error"] == "ConversionException"
    assert "CANCELLED" not in json.dumps(got) and "SHIPPED" not in json.dumps(got).upper().replace(json.dumps(rows).upper(), "")


def test_it_can_be_switched_off(tmp_path):
    _, got = once(tmp_path, read_csv(SAMPLES / "pipelines.csv"), "trace = false")
    assert all(t["trace"] is None and t["status"] == "OK" for t in got["tasks"])


def test_only_the_last_hundred_are_kept(tmp_path):
    s = Store()
    s.save([ROW], "t")
    for _ in range(105):
        run = s.start()
        t = s.claim("w", ["c"])["task"]
        s.report(t["task_id"], t["lease"], {"status": "OK", "rows": 1, "trace": {"steps": [{"sql": "x"}]}})
    assert s.query("SELECT COUNT(*) AS n FROM traces")[0]["n"] == 100 and s.trace(run)["tasks"][0]["trace"]["steps"][0]["sql"] == "x"


@pytest.mark.parametrize("odd", [None, [], "x", {}, {"steps": 5}, {"steps": [5, None]}, {"steps": [{"sql": {"a": 1}, "seconds": "1", "ok": 1}], "reads": {"a": 1}, "left_out": -1}, {"steps": [{"sql": "a" * 10**6}] * 500}])
def test_an_odd_trace_never_stops_a_result(odd):
    s = Store()
    s.save([ROW], "t")
    run = s.start()
    t = s.claim("w", ["c"])["task"]
    assert s.report(t["task_id"], t["lease"], {"status": "OK", "rows": 1, "trace": odd})
    assert s.run(run)["status"] == "OK" and len(json.dumps(s.trace(run))) < 1_500_000
    assert clean({"steps": [{"seconds": float("nan")}]})["steps"][0]["seconds"] == 0


def test_a_failed_statement_is_never_left_out():
    t = Trace("x")
    for _ in range(100):
        with t.timed("a"):
            pass
    with pytest.raises(ValueError), t.timed("b"):
        raise ValueError("secret")
    assert len(t.steps) == 81 and t.left_out == 20 and t.steps[-1]["error"] == "ValueError" and "secret" not in str(t.steps)
