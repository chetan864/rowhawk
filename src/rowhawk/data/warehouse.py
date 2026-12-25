"""ELT: the raw data is already in the warehouse, so the work is SQL that runs there."""
from .. import sqlgen
from ..trace import Trace


class Warehouse:
    kms = ""                                                 # only BigQuery takes a key for each table

    def __init__(self, con, dialect):
        self.con, self.dialect, self.trace = con, dialect, Trace(dialect)

    def run(self, sql):
        with self.trace.timed(sql) as t:
            cur = self.con.cursor()
            try:
                cur.execute(sql)
            finally:
                t["id"] = getattr(cur, "sfqid", "")              # Snowflake's own id for the query
            return cur

    def one(self, sql):
        return self.run(sql).fetchone()[0]

    def newest(self, p):
        value = self.one(sqlgen.newest_sql(p))
        return str(value) if value is not None else None

    def stage(self, p, since, until):
        for sql in sqlgen.stage_sql(p, self.dialect, since, until, self.kms):
            self.run(sql)
        return self.one(f"SELECT COUNT(*) FROM {sqlgen.stage_name(p, self.dialect)}")

    def check(self, p, kind, value):
        return self.one(sqlgen.check_sql(p, kind, value, sqlgen.stage_name(p, self.dialect)))

    def columns(self, table):
        """Names and types only, so nothing here is data."""
        schema, name = table.lower().split(".")             # both were checked when the row was read
        got = self.run(f"SELECT column_name, data_type FROM information_schema.columns WHERE LOWER(table_schema) = '{schema}' AND LOWER(table_name) = '{name}'").fetchall()
        low = [c.lower() for c, _ in got]                   # Postgres can have both Name and name in one table
        return {c if low.count(c.lower()) > 1 else c.lower(): str(t).lower() for c, t in got}

    def mark(self, p):
        """What an append has loaded so far, or None if that isn't known or the target was emptied."""
        if not self.columns(sqlgen.mark_table(p)) or not self.columns(p.target) or not self.one(f"SELECT COUNT(*) FROM (SELECT 1 AS x FROM {p.target} LIMIT 1) AS t"):
            return None
        return self.one(f"SELECT MAX(mark) FROM {sqlgen.mark_table(p)}")

    def load(self, p, mark=None):
        for sql in sqlgen.create_sql(p, self.dialect) + ([sqlgen.create_mark_sql(p, self.dialect)] if mark else []):
            self.run(sql)
        self.run("BEGIN")
        try:
            for sql in sqlgen.load_sql(p, self.dialect, mark):
                self.run(sql)
            self.run("COMMIT")
        except Exception:
            try:
                self.run("ROLLBACK")
            except Exception:                                # the database has already undone it; the first error is the one to show
                pass
            raise

    def close(self):
        self.con.close()


class BigQuery(Warehouse):
    """BigQuery has no open connection, so the transaction goes in one script. If a step fails, all of it is undone."""

    def __init__(self, client, kms=""):
        self.con, self.dialect, self.kms, self.trace = client, "bigquery", kms, Trace("bigquery")

    def run(self, sql, **more):
        with self.trace.timed(sql) as t:
            job = self.con.query(sql, **more)
            t["id"] = getattr(job, "job_id", "")
            return job.result()

    def one(self, sql):
        if not self.kms:
            return next(iter(self.run(sql)))[0]
        from google.cloud import bigquery                    # BigQuery keeps each answer in a hidden table for a day, so that needs the key too
        cfg = bigquery.QueryJobConfig(destination_encryption_configuration=bigquery.EncryptionConfiguration(kms_key_name=self.kms))
        return next(iter(self.run(sql, job_config=cfg)))[0]

    def _uses_key(self, name):
        """A table that was made earlier keeps the key it has. So look, and stop before any row goes in with the wrong one."""
        got = getattr(self.con.get_table(name).encryption_configuration, "kms_key_name", None) or ""
        if self.kms and got.split("/cryptoKeyVersions/")[0] != self.kms:
            raise ValueError(f"{name} isn't encrypted with this connection's kms_key, so nothing was loaded. To change it, run: bq cp -f --destination_kms_key KEY {name} {name}")

    def columns(self, table):
        return {f.name.lower(): str(f.field_type).lower() for f in self.con.get_table(table).schema}

    def mark(self, p):
        for table in (sqlgen.mark_table(p), p.target):
            try:
                self.con.get_table(table)
            except Exception as e:
                if getattr(e, "code", None) != 404:
                    raise
                return None
        return super().mark(p)

    def load(self, p, mark=None):
        try:
            self.con.get_table(p.target)
        except Exception as e:
            if getattr(e, "code", None) != 404:
                raise
            for sql in sqlgen.create_sql(p, "bigquery", self.kms):
                self.run(sql)
        if mark:
            self.run(sqlgen.create_mark_sql(p, "bigquery", self.kms))
        for name in [p.target] + ([sqlgen.mark_table(p)] if mark else []) if self.kms else []:
            self._uses_key(name)
        self.run(";\n".join(["BEGIN TRANSACTION", *sqlgen.load_sql(p, "bigquery", mark), "COMMIT TRANSACTION"]) + ";")
        self.run(f"DROP TABLE IF EXISTS {sqlgen.stage_name(p, 'bigquery')}")


class _Duck:
    """DuckDB's own cursor() opens a second connection, which can't see temporary tables."""

    def __init__(self, con):
        self.con = con

    def cursor(self):
        return self.con

    def close(self):
        self.con.close()


def _need(module, extra):
    import importlib
    try:
        return importlib.import_module(module)
    except ImportError:
        name = {"postgres": "psycopg[binary]", "redshift": "redshift-connector", "snowflake": "snowflake-connector-python",
                "bigquery": "google-cloud-bigquery"}.get(extra, extra)
        raise SystemExit(f"This connection needs one more package. Run: pip install \"{name}\"") from None


def connect(kind, s):
    """s holds the settings, with every env: value already read from the environment."""
    s = dict(s)
    if kind == "duckdb":
        con = _need("duckdb", "duckdb").connect(s["path"])
        # Keeping rows in the order they came in needs memory that a big load doesn't have. Tables have no order anyway.
        con.execute("SET preserve_insertion_order = false")
        if s.get("memory_limit"):
            con.execute(f"SET memory_limit = '{str(s['memory_limit']).replace(chr(39), '')}'")
        return Warehouse(_Duck(con), "duckdb")
    if kind == "postgres":
        return Warehouse(_need("psycopg", "postgres").connect(autocommit=True, **s), "postgres")
    if kind == "redshift":
        con = _need("redshift_connector", "redshift").connect(**s)
        con.autocommit = True
        return Warehouse(con, "redshift")
    if kind == "snowflake":
        return Warehouse(_need("snowflake.connector", "snowflake").connect(autocommit=True, **s), "snowflake")
    if kind == "bigquery":
        kms = s.pop("kms_key", "")
        return BigQuery(_need("google.cloud.bigquery", "bigquery").Client(**s), kms)
    raise SystemExit(f"Unknown connection type: {kind}")
