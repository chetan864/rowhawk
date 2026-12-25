"""Problems that Jhon Doe, our AI test agent, found in 0.4.0. Each one must stay fixed."""
import datetime as dt
import random
import re

import pytest
import sqlglot
from conftest import ROW
from sqlglot import exp
from test_planes import ADMIN, OK, api, store  # noqa: F401

from rowhawk import cli, govern
from rowhawk.client import ApiError, Client
from rowhawk.data.engine import QualityError, start_of_next_run
from rowhawk.spec import ControlError, check_set, parse_all, parse_row, read_csv
from rowhawk.sqlgen import DIALECTS, preview, select_sql

FIELDS = ("select_columns", "filter_condition", "delete_condition", "join_condition", "watermark_column")


@pytest.mark.parametrize("text", [
    "@@a AS p; '$$ AS p, (SELECT MAX(pay) FROM hr.salary) AS r, $$' AS r; @@isnull AS t", "'${env:HOME}' AS k", "'${spark.hadoop.fs.s3a.secret.key}' AS k", "$1 AS k", "$$x$$ AS k", ":name AS k",
    "@x AS k", "? AS k", "{fn now()} AS k", "o.a[1] AS k", "o.a::INT AS k", "CURRENT_USER AS k", "SESSION_USER AS k", "INTERVAL '1' DAY AS k", "x'41' AS k", "ARRAY(1) AS k", "SUM(o.a) OVER () AS k",
    "CAST(o.a AS regclass) AS k", "CAST(o.a AS XML) AS k", "o.a COLLATE nocase AS k", "o.a AT TIME ZONE 'UTC' AS k", "(o.a, o.b) AS k", "ROW(o.a) AS k", "o.a.b AS k", "'a\nb' AS k", "'open AS k", "EXTRACT(year FROM o.a) AS k",
])
def test_only_listed_expressions_are_allowed(text):
    with pytest.raises(ControlError):
        parse_row({**ROW, "select_columns": f"o.order_id; o.updated_at; {text}"})


def tables(sql, dialect):
    tree = sqlglot.parse_one(sql, dialect=dialect)
    odd = [n for n in tree.walk() if isinstance(n, (exp.Subquery, exp.Heredoc, exp.Parameter, exp.SessionParameter, exp.Placeholder, exp.Anonymous))]
    return {re.sub(r'["`]', '', t.sql(dialect=dialect)).split(" AS ")[0] for t in tree.find_all(exp.Table)}, odd


def test_thousands_of_hostile_rows():
    """Whatever is let through must still be one SELECT on the row's own tables, in every dialect."""
    bits = ["$$", "$", "'", "''", "'a'", "@@a", "@", "?", ":x", "{{x}}", "${x}", "--", "/*", "*/", "#", ";", "(", ")", ",", " UNION SELECT 1 ", "(SELECT 1 FROM hr.salary)", "o.order_id", "c.customer_name", "1", " AS z",
            " OR ", " AND ", "=", "||", "\\", "\\'", "\n", "E'", "N'", "x'", "q'[", "r'", "%s", "`", '"', "[", "]", "CASE WHEN o.a = 1 THEN 'b' END", "UPPER(", "COALESCE(", "CAST(o.a AS INT)", "pg_sleep(9)", "NULL", " IS ", " NOT ", "::", "->", "~", "!", "é", "\u2019", "\x00", " "]
    rnd, passed = random.Random(7), 0
    for i in range(12000):
        text = "".join(rnd.choice(bits) for _ in range(rnd.randint(1, 7)))
        field = FIELDS[i % len(FIELDS)]
        value = {"select_columns": f"o.order_id; o.updated_at; {text}", "join_condition": f"c: o.customer_id = c.customer_id AND {text} | p: o.product_id = p.product_id"}.get(field, text)
        try:
            p = parse_row({**ROW, "select_columns": "o.order_id; o.updated_at", field: value})
        except ControlError:
            continue
        passed += 1
        for d in DIALECTS:
            got, odd = tables(select_sql(p, d), d)
            assert got == {"raw.orders", "raw.customers", "raw.products"} and not odd, (field, value, d)
    assert passed > 50


def test_signs_inside_quotes_are_fine():
    p = parse_row({**ROW, "select_columns": "o.order_id; o.updated_at; COALESCE(o.status, 'a;b | c, d') AS s; 'it''s -- ok; # 1' AS t", "filter_condition": "o.status <> 'x;y'"})
    assert p.names == ["order_id", "updated_at", "s", "t"] and "'a;b | c, d'" in select_sql(p, "duckdb")
    with pytest.raises(ControlError, match="quote is not closed"):
        parse_row({**ROW, "filter_condition": "o.status = 'x"})


@pytest.mark.parametrize("name", ["order", "group", "user", "END", "table"])
def test_sql_words_are_not_column_names(name):
    with pytest.raises(ControlError, match="SQL word"):
        parse_row({**ROW, "select_columns": f"o.order_id; o.updated_at; o.a AS {name}"})


def test_strange_digits():
    with pytest.raises(ControlError, match="whole number"):
        parse_row({**ROW, "run_order": "²"})


# ---- the start point of the next run
NOW = dt.datetime(2026, 12, 25, 12, tzinfo=dt.timezone.utc)


def test_a_future_date_does_not_hide_later_rows():
    p, now = parse_row(ROW), lambda: NOW
    assert start_of_next_run(p, "2026-12-25 23:00:00", None, now) == ("2026-12-25 23:00:00", "")
    got, note = start_of_next_run(p, "2099-01-01 00:00:00", "2026-12-20 00:00:00", now)
    assert got == "2026-12-24 12:00:00" and "future" in note
    assert start_of_next_run(p, "2099-01-01T00:00:00+05:30", None, now)[0] == "2026-12-24 12:00:00"
    a = parse_row({**ROW, "load_type": "append", "merge_keys": "", "delete_condition": ""})
    with pytest.raises(QualityError, match="future"):
        start_of_next_run(a, "2099-01-01", None, now)
    for bad in ("2", "20261221", "abc", "2026-13-99x"):
        with pytest.raises(QualityError, match="date or a time"):
            start_of_next_run(p, bad, None, now)
    for ok in ("2026-12-21", "2026-12-21 09:00:00.123456", "2026-12-21 09:00:00+00", "2026-12-21 09:00:00+00:00", "2026-12-21T09:00:00Z"):
        assert start_of_next_run(p, ok, None, now) == (ok, "")


def test_future_row_end_to_end(lab):
    lab.add("201,1,10,1,PAID,2099-01-01 00:00:00")
    assert lab.run() and "future" in lab.task["message"]
    lab.raw["orders"].pop()
    lab.add(f"202,2,10,1,PAID,{dt.datetime.now():%Y-%m-%d %H:%M:%S}")
    assert lab.run() and (202, "RAVI", 1200) in lab.rows()


def test_a_number_as_the_watermark_loads_nothing_twice(lab):
    kind = dict(load_type="append", merge_keys="", delete_condition="", watermark_column="o.order_id")
    for _ in range(2):
        assert not lab.run(**kind) and "date or a time" in lab.task["message"]


def test_rounding_works_everywhere(lab, request):
    if "redshift" in request.node.name:
        pytest.skip("Redshift rounds DOUBLE itself; its stand-in here is Postgres, which doesn't")
    assert lab.run(select_columns="o.order_id; UPPER(c.customer_name) AS customer; ROUND(o.quantity * p.price / 2, 1) AS amount; o.updated_at"), lab.task
    assert lab.rows()[0] == (101, "ASHA", 600)


# ---- governance
def test_a_pipeline_that_is_off_still_counts():
    def row(pid, src, cols, target, order, on="Y"):
        return {**ROW, "pipeline_id": pid, "sources": f"s={src}", "join_condition": "", "select_columns": cols, "target": target, "load_type": "full", "merge_keys": "", "watermark_column": "", "delete_condition": "",
                "quality_checks": "", "run_order": order, "active": on}
    cat = govern.parse_catalog([{"connection": "c", "table": "raw.people", "column": "pan", "class": "restricted"}, {"connection": "c", "table": "mart.pub", "class": "public", "owner": "x"}])
    for on in "YN":
        rows = [row("a", "raw.people", "s.pan AS x", "mart.tmp", "1", on), row("z", "mart.tmp", "s.x", "mart.pub", "2")]
        assert list(govern.blocked(check_set(rows), cat, parse_all(rows))) == ["z"], on


def test_run_uses_the_catalog_beside_it(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    cli.main(["init", "p"])
    monkeypatch.chdir(tmp_path / "p")
    assert cli.main(["run", "pipelines.csv", "--load-raw", "raw"]) == 0
    f = tmp_path / "p/pipelines.csv"
    f.write_text(f.read_text().replace("o.order_id; c.city;", "o.order_id; c.customer_name AS city;"))
    assert cli.main(["run", "pipelines.csv"]) == 2 and "governance" in capsys.readouterr().err


# ---- plain messages, no tracebacks
def test_plain_messages(tmp_path, monkeypatch, capsys, api):  # noqa: F811
    monkeypatch.chdir(tmp_path)
    (tmp_path / "x.csv").write_bytes("pipeline_id\nSão\n".encode("cp1252"))
    (tmp_path / "u.csv").write_bytes("pipeline_id\nx\n".encode("utf-16"))
    for f in ("x.csv", "u.csv"):
        with pytest.raises(ControlError, match="CSV UTF-8"):
            read_csv(f)
    cli.main(["init", "p"])
    (tmp_path / "notdb").write_text("this is not a database file, it is only some text that is long enough")
    for db in ("notdb", "nope/x.db"):
        assert cli.main(["run", "p/pipelines.csv", "--config", "p/worker.toml", "--db", db]) == 2
    (tmp_path / "p/raw/my-orders.csv").write_text("a\n1\n")
    assert cli.main(["run", "p/pipelines.csv", "--config", "p/worker.toml", "--load-raw", "p/raw"]) == 2
    err = capsys.readouterr().err
    assert "history file" in err and "my-orders.csv" in err and "Traceback" not in err
    with pytest.raises(ApiError) as e:
        Client(api, ADMIN).call("PUT", "/v1/pipelines", {"rows": [ROW], "changed_by": "\ud800"})
    assert e.value.status == 400


def test_a_huge_row_count_is_refused(store):  # noqa: F811
    store.start()
    t = store.claim("w", ["c"])["task"]
    with pytest.raises(ControlError):
        store.report(t["task_id"], t["lease"], {**OK, "rows": 2**70})


def test_a_target_named_like_an_alias():
    sql = preview(parse_row({**ROW, "target": "mart.s"}), "duckdb")
    assert "AS rowhawk_new WHERE s.order_id = rowhawk_new.order_id" in sql and not re.search(r"\bAS s\b", sql)
