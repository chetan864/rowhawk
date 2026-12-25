"""Turn one checked pipeline into SQL for a warehouse or for Spark. ETL and ELT start from the same SELECT.

The engines still differ in small ways, such as how CAST rounds and how UPPER treats ß. The README lists them.
"""
import datetime as dt

import sqlglot
from sqlglot import exp

from .spec import DELETED, unmask

DIALECTS = ("duckdb", "postgres", "redshift", "snowflake", "bigquery", "spark")


def _x(text, dialect):
    tree = unmask(sqlglot.parse_one(text))
    if dialect == "postgres":        # Postgres can only round to decimals when the number is exact
        for r in list(tree.find_all(exp.Round)):
            if r.args.get("decimals") is not None:
                r.set("this", exp.cast(r.this.copy(), "decimal"))
    return tree.sql(dialect=dialect)


def start_point(p, since):
    if since and p.lookback:
        return str(dt.datetime.fromisoformat(since) - dt.timedelta(minutes=p.lookback))
    return since


def select_sql(p, dialect, table=lambda t: t, since=None, until=None):
    x = lambda t: _x(t, dialect)
    first = next(iter(p.sources))
    cols = [f"{x(e)} AS {n}" for e, n in p.columns]
    if p.delete_when:
        cols.append(f"CASE WHEN {x(p.delete_when)} THEN 1 ELSE 0 END AS {DELETED}")
    if p.latest:
        cols.append(f"{p.watermark} AS rowhawk_at")
    lines = [("SELECT DISTINCT " if p.latest else "SELECT ") + ",\n       ".join(cols), f"FROM {table(p.sources[first])} AS {first}"]
    lines += [f"{j.kind.upper()} JOIN {table(p.sources[j.alias])} AS {j.alias} ON {x(j.on)}" for j in p.joins]
    where = [f"({x(p.where)})"] if p.where else []
    since = start_point(p, since)
    if p.watermark and since:
        # A merge reads the last moment again, so rows that share a timestamp are not missed.
        where.append(f"{p.watermark} {'>=' if p.load == 'merge' else '>'} '{since}'")
    if p.load == "append" and until:
        where.append(f"{p.watermark} <= '{until}'")          # rows that arrive while we run wait for the next run
    if where:
        lines.append("WHERE " + " AND ".join(where))
    if p.group_by:
        lines.append("GROUP BY " + ", ".join(x(g) for g in p.group_by))
    if p.latest:
        # RANK, not ROW_NUMBER: two different rows with the same time both stay, and then merge_keys_unique stops the load.
        names = ", ".join([*p.names, *([DELETED] if p.delete_when else [])])
        return (f"SELECT {names}\nFROM (SELECT rowhawk_all.*, RANK() OVER (PARTITION BY {', '.join(p.keys)} "
                "ORDER BY CASE WHEN rowhawk_at IS NULL THEN 1 ELSE 0 END, rowhawk_at DESC) AS rowhawk_rank\nFROM (\n"
                + "\n".join(lines) + "\n) AS rowhawk_all) AS rowhawk_new\nWHERE rowhawk_rank = 1")
    return "\n".join(lines)


def newest_sql(p, table=lambda t: t):
    """Read before the load, so rows that arrive meanwhile are read next time and not skipped."""
    alias, _, col = p.watermark.partition(".")
    return f"SELECT MAX({alias}.{col}) FROM {table(p.sources[alias])} AS {alias}"


def all_checks(p):
    """The row's own checks, plus what every merge needs: keys that are filled in and not repeated."""
    return ([("merge_keys_filled", p.keys), ("merge_keys_unique", p.keys)] if p.keys else []) + list(p.checks)


def check_sql(p, kind, value, staged):
    """Counts the rows that break the check, so 0 means it passed."""
    live = f"{staged} WHERE {DELETED} = 0" if p.delete_when else f"{staged} WHERE 1 = 1"
    if kind == "merge_keys_filled":
        return f"SELECT COUNT(*) FROM {staged} WHERE " + " OR ".join(f"{k} IS NULL" for k in value)
    if kind == "merge_keys_unique":
        k = ", ".join(value)
        return f"SELECT COUNT(*) FROM (SELECT {k} FROM {staged} GROUP BY {k} HAVING COUNT(*) > 1) AS d"
    if kind == "not_null":
        return f"SELECT COUNT(*) FROM {live} AND {value} IS NULL"
    if kind == "unique":
        return f"SELECT COUNT({value}) - COUNT(DISTINCT {value}) FROM {live}"
    return f"SELECT CASE WHEN COUNT(*) < {value} THEN 1 ELSE 0 END FROM {live}"


def stage_name(p, dialect):
    name = f"rowhawk_stg_{p.id}"
    return f"{p.target.split('.')[0]}.{name}" if dialect in ("snowflake", "bigquery") else name


def _key(kms, more=""):
    """BigQuery's options for a table that uses the customer's own key. The key's name was checked when the settings were read."""
    options = ", ".join(x for x in (more, f"kms_key_name = '{kms}'" if kms else "") if x)
    return f" OPTIONS ({options})" if options else ""


def stage_sql(p, dialect, since=None, until=None, kms=""):
    name, body = stage_name(p, dialect), select_sql(p, dialect, since=since, until=until)
    if dialect == "bigquery":        # a temporary table would need a session; this one deletes itself after a day
        return [f"CREATE OR REPLACE TABLE {name}{_key(kms, 'expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)')} AS\n{body}"]
    if dialect == "snowflake":
        return [f"CREATE OR REPLACE TEMPORARY TABLE {name} AS\n{body}"]
    return [f"DROP TABLE IF EXISTS {name}", f"CREATE TEMP TABLE {name} AS\n{body}"]


def create_sql(p, dialect, kms=""):
    staged, cols = stage_name(p, dialect), ", ".join(p.names)
    empty = f"SELECT {cols} FROM {staged} WHERE 1 = 0"
    if dialect == "redshift":        # Redshift has no CREATE TABLE IF NOT EXISTS ... AS
        return [f"DROP TABLE IF EXISTS {staged}_shape", f"CREATE TEMP TABLE {staged}_shape AS {empty}",
                f"CREATE TABLE IF NOT EXISTS {p.target} (LIKE {staged}_shape)"]
    return [f"CREATE TABLE IF NOT EXISTS {p.target}{_key(kms)} AS {empty}"]


def merge_sql(p, target, staged):
    """One MERGE command, for BigQuery and for Iceberg tables on Spark."""
    cols = ", ".join(p.names)
    live, gone = (f" AND s.{DELETED} = 0", f"WHEN MATCHED AND s.{DELETED} = 1 THEN DELETE\n") if p.delete_when else ("", "")
    return (f"MERGE INTO {target} AS t USING {staged} AS s ON " + " AND ".join(f"t.{k} = s.{k}" for k in p.keys) + "\n" + gone
            + "WHEN MATCHED THEN UPDATE SET " + ", ".join(f"{n} = s.{n}" for n in p.names)
            + f"\nWHEN NOT MATCHED{live} THEN INSERT ({cols}) VALUES ({', '.join('s.' + n for n in p.names)})")


def mark_table(p):
    """A table with one value: the newest row that an append has loaded. It sits next to the target."""
    return f"{p.target.split('.')[0]}.rowhawk_mark_{p.fingerprint}"


def create_mark_sql(p, dialect, kms=""):
    return f"CREATE TABLE IF NOT EXISTS {mark_table(p)} (mark {'STRING' if dialect == 'bigquery' else 'VARCHAR(64)'}){_key(kms)}"


def load_sql(p, dialect, mark=None):
    """Runs in one transaction: other people see the old rows or the new rows, never a mix.

    mark is saved in the same transaction, so an append always knows what it has loaded, also when its report got lost."""
    staged, cols, table = stage_name(p, dialect), ", ".join(p.names), p.target.split(".")[1]
    out = []
    if p.load == "full":
        out.append(f"DELETE FROM {p.target}" + (" WHERE TRUE" if dialect == "bigquery" else ""))
    elif p.load == "merge" and dialect == "bigquery":
        return [merge_sql(p, p.target, staged)]
    elif p.load == "merge":
        out.append(f"DELETE FROM {p.target} USING {staged} AS rowhawk_new WHERE " + " AND ".join(f"{table}.{k} = rowhawk_new.{k}" for k in p.keys))
    out.append(f"INSERT INTO {p.target} ({cols}) SELECT {cols} FROM {staged}" + (f" WHERE {DELETED} = 0" if p.delete_when else ""))
    if mark:                                                 # it was checked to be a date or a time
        out += [f"DELETE FROM {mark_table(p)}" + (" WHERE TRUE" if dialect == "bigquery" else ""), f"INSERT INTO {mark_table(p)} (mark) VALUES ('{mark}')"]
    return out


def preview(p, dialect):
    """The whole job as text, for people to read before it runs."""
    if dialect == "spark":
        return select_sql(p, dialect) + ";\n"
    steps = stage_sql(p, dialect) + create_sql(p, dialect) + ["BEGIN TRANSACTION" if dialect == "bigquery" else "BEGIN"] \
        + load_sql(p, dialect) + ["COMMIT TRANSACTION" if dialect == "bigquery" else "COMMIT"]
    return ";\n".join(steps) + ";\n"
