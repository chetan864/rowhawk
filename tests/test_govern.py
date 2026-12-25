import csv
import io

import pytest
from conftest import ROW
from test_planes import ADMIN, OK, WORK, api, store  # noqa: F401

from rowhawk import cli, govern
from rowhawk.client import ApiError, Client
from rowhawk.spec import ControlError, check_set, parse_row


def L(table, column="", cls="", owner="", con="c"):
    return {"connection": con, "table": table, "column": column, "class": cls, "owner": owner, "purpose": ""}


CAT = [L("raw.orders", cls="internal", owner="Sales"), L("raw.customers", cls="internal"), L("raw.customers", "customer_name", "restricted"),
       L("raw.products", cls="public"), L("mart.sales", cls="internal", owner="Finance")]
SAFE = {**ROW, "select_columns": "o.order_id; MASK(c.customer_name) AS customer; o.quantity * p.price AS amount; o.updated_at"}


def issues(rows, cat):
    return [(i.level, i.pipeline, i.rule) for i in govern.check(check_set(rows), govern.parse_catalog(cat))]


def test_sensitive_data_may_not_reach_a_lower_table():
    assert issues([ROW], CAT) == [("block", "sales", "sensitive data in a less protected table")]
    assert issues([SAFE], CAT) == []
    assert issues([ROW], CAT[:-1] + [L("mart.sales", cls="restricted", owner="Finance")]) == []
    assert issues([ROW], CAT[:-1] + [L("mart.sales", cls="internal", owner="Finance"), L("mart.sales", "customer", "restricted")]) == []


def test_the_label_follows_the_data_from_table_to_table():
    """The second pipeline copies a column whose table nobody labelled. The label still comes from the first source."""
    second = {**ROW, "pipeline_id": "b", "sources": "s=mart.sales", "join_condition": "", "select_columns": "s.order_id; s.customer AS person; s.updated_at", "watermark_column": "s.updated_at",
              "delete_condition": "", "target": "mart.public_list", "run_order": "2"}
    cat = [r for r in CAT if r["table"] != "mart.sales"] + [L("mart.public_list", cls="public", owner="x")]
    found = issues([ROW, second], cat)
    assert ("block", "b", "sensitive data in a less protected table") in found and ("warn", "sales", "sensitive data in a table with no label") in found
    assert not [i for i in issues([SAFE, second], cat[:-1] + [L("mart.public_list", cls="internal", owner="x")]) if i[0] == "block"]


@pytest.mark.parametrize("expr,how,carries", [("c.customer_name", "copied", "restricted"), ("UPPER(c.customer_name)", "changed", "restricted"), ("MASK(c.customer_name)", "masked", "internal"),
                                              ("MASK(c.customer_name, 4)", "last 4", "confidential"), ("CONCAT('x', c.customer_name)", "changed", "restricted"),
                                              ("CASE WHEN c.customer_name = 'Asha' THEN 1 ELSE 0 END", "changed", "restricted")])
def test_how_a_column_is_shown(expr, how, carries):
    row = {**ROW, "select_columns": f"o.order_id; {expr} AS x; o.updated_at"}
    x = govern.lineage(check_set([row]), govern.parse_catalog(CAT))[1]
    assert (x["how"], x["carries"], x["sources"]) == (how, carries, ["raw.customers.customer_name"])


def test_counts_are_safe_but_a_maximum_is_not():
    row = {**ROW, "load_type": "full", "merge_keys": "", "watermark_column": "", "delete_condition": "", "quality_checks": "", "select_columns": "p.product_id; COUNT(c.customer_name) AS n; MAX(c.customer_name) AS m"}
    got = {x["column"]: x["carries"] for x in govern.lineage(check_set([row]), govern.parse_catalog(CAT))}
    assert got["n"] == "internal" and got["m"] == "restricted"


@pytest.mark.parametrize("bad", ["MASK()", "MASK(c.customer_name, 9)", "MASK(c.a, 4, 4)", "MASK('x')", "UPPER(MASK(c.a))", "CONCAT(MASK(c.a), c.a)", "MASK(z.a)", "MASK((SELECT 1))"])
def test_bad_masks(bad):
    with pytest.raises(ControlError):
        parse_row({**ROW, "select_columns": f"o.order_id; {bad} AS x"})


def test_masks_only_in_select_and_never_a_key():
    for change in (dict(filter_condition="MASK(o.a) = '****'"), dict(select_columns="MASK(o.order_id) AS order_id; o.updated_at", delete_condition="")):
        with pytest.raises(ControlError):
            parse_row({**ROW, **change})


def test_the_control_plane_stops_it(store):  # noqa: F811
    assert store.save([{**ROW, "run_order": "2"}], "x")    # no catalog yet, so nothing is checked
    got = store.save_catalog(CAT, "meera")
    assert got["issues"][0]["level"] == "block"
    run = store.run(store.start())                         # a label that came later stops the pipeline that is already there
    assert run["status"] == "FAILED" and run["tasks"][0]["message"].startswith("Governance: mart.sales.customer")
    assert store.claim("w", ["c"])["task"] is None
    with pytest.raises(ControlError, match="governance"):
        store.save([{**ROW, "run_order": "3"}], "x")
    store.save([SAFE], "x")
    store.start()
    assert store.claim("w", ["c"])["task"] and store.changes()[0]["what"].startswith(("pipeline sales", "catalog"))


def test_one_blocked_pipeline_does_not_stop_the_others(store):  # noqa: F811
    store.save([{**ROW, "pipeline_id": "fine", "target": "mart.fine", "sources": "p=raw.products", "join_condition": "", "select_columns": "p.product_id", "load_type": "full", "merge_keys": "",
                 "watermark_column": "", "delete_condition": ""}], "x")
    store.save_catalog(CAT, "x")
    assert {t["pipeline_id"]: t["status"] for t in store.run(store.start())["tasks"]} == {"fine": "WAITING", "sales": "FAILED"}


@pytest.mark.parametrize("bad", [[{"table": "x"}], [L("x", cls="internal")], [L("a.b", cls="secret")], [L("a.b")], [L("a.b", cls="public"), L("A.B", cls="public")], ["x"], [{**L("a.b", cls="public"), "password": "x"}]])
def test_bad_catalogs(bad):
    with pytest.raises(ControlError):
        govern.parse_catalog(bad)


def test_api(api):  # noqa: F811
    boss = Client(api, ADMIN)
    assert boss.call("PUT", "/v1/catalog", {"rows": CAT})["issues"]
    assert len(boss.call("GET", "/v1/catalog")["rows"]) == 5 and boss.call("GET", "/v1/governance")["lineage"][1]["sources"] == ["raw.customers.customer_name"]
    assert "less protected table" in boss.call("GET", "/v1/governance/report")["html"]
    with pytest.raises(ApiError) as e:
        Client(api, WORK).call("GET", "/v1/catalog")
    assert e.value.status == 403


def test_the_report_is_safe_to_open():
    cat = [{**r, "owner": "<script>alert(1)</script>", "purpose": "<img src=x>"} for r in CAT]
    page = govern.report(check_set([ROW]), govern.parse_catalog(cat), [{"changed_at": "t", "changed_by": "<b>", "what": "w"}])
    assert "<script" not in page and "<img" not in page and "&lt;script" in page and "Those pipelines are stopped" in page


def test_import_from_privacyhawk(tmp_path, capsys):
    text = ("table,column,what,sensitivity,masked_examples\nwh:raw.customers,pan,PAN,high,XXXXXX6S\nwh:raw.customers,pan,Name,low,A\ncustomers.csv,email,Email,medium,a@x\n"
            "db:prod.raw.orders,phone,=cmd(),low,9\nwh:raw.x,bad name,PAN,high,1\n")
    rows, skipped = govern.from_privacyhawk(text, "c")
    assert [(r["table"], r["column"], r["class"]) for r in rows] == [("raw.customers", "pan", "restricted"), ("customers.csv", "email", "confidential"), ("raw.orders", "phone", "internal")]
    assert skipped == ["wh:raw.x.bad name"] and "XXXXXX6S" not in govern.write_csv(rows) and ",'=cmd()" in govern.write_csv(rows)
    govern.parse_catalog(csv.DictReader(io.StringIO(govern.write_csv(rows))))
    with pytest.raises(ControlError):
        govern.from_privacyhawk("a,b\n1,2\n", "c")


def test_the_samples_and_commands(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert cli.main(["init", "p"]) == 0
    assert cli.main(["govern", "check", "p/pipelines.csv", "p/catalog.csv"]) == 0 and "Nothing needs attention" in capsys.readouterr().out
    text = (tmp_path / "p/catalog.csv").read_text().replace("mart.customers,,confidential", "mart.customers,,public")
    (tmp_path / "p/catalog.csv").write_text(text)
    assert cli.main(["govern", "report", "p/pipelines.csv", "p/catalog.csv", "-o", "g.html"]) == 1
    assert "STOPPED" in capsys.readouterr().out and "customer_name" in (tmp_path / "g.html").read_text()
