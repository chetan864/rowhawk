import pytest
from conftest import ROW

from rowhawk.spec import ControlError, check_set, parse_row


@pytest.mark.parametrize("change", [
    dict(filter_condition="1=1; DROP TABLE mart.t"), dict(filter_condition="o.id IN (SELECT id FROM hr.salary)"),
    dict(filter_condition="EXISTS (SELECT 1 FROM hr.salary)"), dict(filter_condition="o.id = 1 -- hide"),
    dict(filter_condition="o.id = 1 # hide"), dict(filter_condition="o.id = 'a\\' OR 1=1"), dict(filter_condition="hr.o.id = 1"),
    dict(select_columns="o.order_id; read_text('/etc/passwd') AS x"), dict(select_columns="o.order_id; pg_sleep(100) AS x"),
    dict(select_columns="o.order_id; z.secret"), dict(select_columns="o.*"), dict(select_columns="o.order_id; o.a AS order_id"),
    dict(select_columns="o.order_id; 1 AS rowhawk_deleted"), dict(target="mart.t; DROP TABLE x"), dict(target="mart.t\nx"),
    dict(sources="o=raw.orders; c=(SELECT 1); p=raw.products"), dict(target="raw.orders"), dict(target="RAW.ORDERS"),
    dict(join_condition="c: 1 = 1 | p: o.product_id = p.product_id"), dict(join_condition="c: c.a = c.b | p: o.x = p.x"),
    dict(join_condition="c: o.a = c.a OR 1 = 1 | p: o.x = p.x"), dict(join_condition="c: o.a > c.a | p: o.x = p.x"), dict(join_condition=""),
    dict(merge_keys=""), dict(merge_keys="nope"), dict(load_type="append", merge_keys="", watermark_column="", delete_condition=""),
    dict(load_type="full", merge_keys=""), dict(quality_checks="unique:nope"), dict(quality_checks="min_rows:1 OR 1"), dict(mode="X"),
    dict(connection=""), dict(lookback_minutes="-5"), dict(active="maybe"), dict(pipeline_id="a b"),
    dict(select_columns="o.order_id; COUNT(*) AS n"),        # a total from only the new rows would be wrong
])
def test_bad_rows_are_refused(change):
    with pytest.raises(ControlError):
        parse_row({**ROW, **change})


def test_unknown_columns_and_odd_input():
    for bad in ({**ROW, "password": "x"}, [], None, {}):
        with pytest.raises(ControlError):
            parse_row(bad)


def test_the_table_is_checked_as_a_whole():
    later = {**ROW, "pipeline_id": "b", "sources": "s=mart.sales", "join_condition": "", "select_columns": "s.order_id; s.updated_at",
             "watermark_column": "s.updated_at", "delete_condition": "", "target": "mart.b"}
    with pytest.raises(ControlError, match="run_order"):
        check_set([ROW, later])
    assert [p.id for p in check_set([{**later, "run_order": "2"}, ROW])] == ["sales", "b"]
    with pytest.raises(ControlError, match="target"):
        check_set([ROW, {**ROW, "pipeline_id": "other"}])
    assert check_set([ROW, {**ROW, "pipeline_id": "other", "active": "N"}])


def test_merge_latest_and_the_tip(tmp_path, capsys):
    import csv as c

    from rowhawk import cli
    from rowhawk.spec import read_csv
    rows = read_csv(cli.SAMPLES / "pipelines.csv")
    sales = next(r for r in rows if r["pipeline_id"] == "sales")
    a, b = parse_row(sales), parse_row({**sales, "load_type": "merge_latest"})
    assert (b.load, b.latest, a.latest) == ("merge", True, False) and a.fingerprint != b.fingerprint
    with pytest.raises(ControlError, match="newest"):
        parse_row({**sales, "load_type": "merge_latest", "watermark_column": "", "lookback_minutes": ""})
    with pytest.raises(ControlError):
        parse_row({**sales, "select_columns": sales["select_columns"] + "; o.quantity AS rowhawk_at"})
    assert cli.main(["check", str(cli.SAMPLES / "pipelines.csv")]) == 0
    out = capsys.readouterr().out
    assert "customers_clean reads the whole source" in out and "sales_by_city read" not in out
    with open(tmp_path / "p.csv", "w", newline="") as f:
        w = c.DictWriter(f, rows[0])
        w.writeheader()
        w.writerow(sales)
    assert cli.main(["check", str(tmp_path / "p.csv")]) == 0 and "Tip" not in capsys.readouterr().out
