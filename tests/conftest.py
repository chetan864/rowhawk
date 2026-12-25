"""The same tests run on every engine, so ETL and ELT must give the same answers.

duckdb, spark      the real thing
postgres           a real Postgres server, with Postgres SQL and again with the SQL made for Redshift
snowflake          the real Snowflake connector, talking to fakesnow (a local stand-in)
bigquery           CI only: the BigQuery client talking to the bigquery-emulator (a local stand-in)
iceberg            CI only: real Spark with real Iceberg tables
"""
import csv
import os
import pathlib

import pytest

from rowhawk import spec
from rowhawk.control.store import Store
from rowhawk.cli import LocalClient
from rowhawk.data.worker import Worker, load_config

RAW = pathlib.Path(spec.__file__).parent / "samples/raw"
TYPES = {"order_id": "INT", "customer_id": "INT", "product_id": "INT", "quantity": "INT", "price": "INT", "updated_at": "TIMESTAMP"}
ROW = dict(pipeline_id="sales", mode="ELT", connection="c", sources="o=raw.orders; c=raw.customers; p=raw.products",
           join_condition="c: o.customer_id = c.customer_id | left p: o.product_id = p.product_id", filter_condition="",
           select_columns="o.order_id; UPPER(c.customer_name) AS customer; o.quantity * p.price AS amount; o.updated_at",
           target="mart.sales", load_type="merge", merge_keys="order_id", watermark_column="o.updated_at", lookback_minutes="",
           delete_condition="o.status = 'CANCELLED'", quality_checks="min_rows:1", run_order="1", active="Y")
ENGINES = ["duckdb", "spark", "postgres", "redshift", "snowflake"] + [e for e in ("bigquery", "iceberg") if os.environ.get(f"ROWHAWK_TEST_{e.upper()}")]


def read_raw():
    return {f.stem: list(csv.DictReader(open(f))) for f in RAW.glob("*.csv")}


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession
    b = SparkSession.builder.master("local[2]").config("spark.ui.enabled", False).config("spark.sql.shuffle.partitions", 2)
    if os.environ.get("ROWHAWK_TEST_ICEBERG"):
        b = b.config("spark.jars.packages", os.environ["ROWHAWK_TEST_ICEBERG"]) \
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
            .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog").config("spark.sql.catalog.lake.type", "hadoop") \
            .config("spark.sql.catalog.lake.warehouse", str(tmp_path_factory.mktemp("ice")))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


class Lab:
    """A small company: raw tables we can change, a control plane and a data plane."""

    def __init__(self, kind, tmp, spark, monkeypatch):
        self.kind, self.tmp, self.spark = kind, tmp, spark
        self.raw, self.store = read_raw(), Store(str(tmp / "control.db"))
        self.mode = "ETL" if kind in ("spark", "iceberg") else "ELT"
        con = {"duckdb": f'type = "duckdb"\npath = "{tmp.as_posix()}/w.db"', "spark": f'type = "spark"\nroot = "{tmp.as_posix()}/lake"\nraw_format = "csv"',
               "iceberg": 'type = "spark"\ntable_format = "iceberg"\ncatalog = "lake"',
               "bigquery": 'type = "bigquery"'}.get(kind)
        if kind in ("postgres", "redshift"):
            con = f'type = "postgres"\nconninfo = "{os.environ["ROWHAWK_TEST_PG"]}"'
        if kind == "snowflake":
            con = 'type = "snowflake"\ndatabase = "DB"\nschema = "PUBLIC"'
        self.cfg = load_config(f'[allow]\nread = ["raw.*", "mart.*"]\nwrite = ["mart.*"]\n[connections.c]\n{con}\nprice_per_hour = 3600\n')
        self.worker = Worker(LocalClient(self.store), self.cfg, spark)
        real = self.worker.engine

        def engine(name):
            if kind == "bigquery":
                from google.api_core.client_options import ClientOptions
                from google.auth.credentials import AnonymousCredentials
                from google.cloud import bigquery
                from rowhawk.data.warehouse import BigQuery
                client = bigquery.Client("test", credentials=AnonymousCredentials(), client_options=ClientOptions(api_endpoint=os.environ["ROWHAWK_TEST_BIGQUERY"]))
                ask = client.query
                client.query = lambda sql: ask(sql, retry=None, job_retry=None, timeout=20)      # show the first error, don't retry for ten minutes
                return BigQuery(client)
            e = real(name)
            if kind == "redshift":
                e.dialect = "redshift"
            return e
        self.worker.engine = engine
        if self.mode == "ELT":
            e = engine("c")
            for s in ("raw", "mart"):
                if kind == "bigquery":               # each test gets a fresh stand-in, see bigquery.yml
                    e.con.create_dataset(s)
                    continue
                e.run(f"DROP SCHEMA IF EXISTS {s} CASCADE")
                e.run(f"CREATE SCHEMA {s}")
            e.close()
        if kind == "iceberg":
            spark.sql("DROP TABLE IF EXISTS lake.mart.sales")
        self.write_raw()

    def write_raw(self):
        if self.kind == "spark":
            (self.tmp / "lake/raw").mkdir(parents=True, exist_ok=True)
            for t, rows in self.raw.items():
                with open(self.tmp / f"lake/raw/{t}.csv", "w", newline="") as f:
                    w = csv.DictWriter(f, rows[0])
                    w.writeheader()
                    w.writerows(rows)
            return
        e = self.worker.engine("c") if self.mode == "ELT" else None
        run = e.run if e else self.spark.sql
        for t, rows in self.raw.items():
            kinds = {c: TYPES.get(c, "STRING" if self.kind in ("bigquery", "iceberg") else "VARCHAR(50)") for c in rows[0]}
            if self.kind == "bigquery":
                kinds = {c: k.replace("INT", "INT64") for c, k in kinds.items()}
            name = f"lake.raw.{t}" if self.kind == "iceberg" else f"raw.{t}"
            bq = self.kind == "bigquery"
            if not bq:
                run(f"DROP TABLE IF EXISTS {name}")
            values = ", ".join("(" + ", ".join("NULL" if v == "" else f"TIMESTAMP '{v}'" if kinds[c] == "TIMESTAMP" else v if "INT" in kinds[c] else f"'{v}'" for c, v in r.items()) + ")" for r in rows)
            run(f"CREATE {'OR REPLACE ' if bq else ''}TABLE {name} (" + ", ".join(f"{c} {k}" for c, k in kinds.items()) + ")" + (" USING iceberg" if self.kind == "iceberg" else ""))
            run(f"INSERT INTO {name} VALUES {values}")
        if e:
            e.close()

    def add(self, *lines):
        keys = list(self.raw["orders"][0])
        self.raw["orders"] += [dict(zip(keys, x.split(","))) for x in lines]
        self.write_raw()

    def run(self, reload=False, **change):
        self.store.save([{**ROW, "mode": self.mode, **change}], "test")
        rid = self.store.start(reload=reload)
        self.worker.drain(patience=0)
        self.task = self.store.run(rid)["tasks"][0]
        return self.task["status"] == "OK"

    def rows(self, sql="SELECT order_id, customer, amount FROM {} ORDER BY 1"):
        if self.mode == "ELT":
            e = self.worker.engine("c")
            cur = e.run(sql.format("mart.sales"))
            got = [tuple(r) for r in (cur if self.kind == "bigquery" else cur.fetchall())]
            e.close()
        else:
            self.worker.engine("c").read("mart.sales").createOrReplaceTempView("t")
            got = [tuple(r) for r in self.spark.sql(sql.format("t")).collect()]
        return [tuple(int(v) if not isinstance(v, str) and v is not None else v for v in r) for r in got]


@pytest.fixture(params=ENGINES)
def lab(request, tmp_path, monkeypatch):
    kind = request.param
    if kind in ("postgres", "redshift") and not os.environ.get("ROWHAWK_TEST_PG"):
        pytest.skip("set ROWHAWK_TEST_PG to a Postgres address")
    fake = None
    if kind == "snowflake":
        fakesnow = pytest.importorskip("fakesnow")
        fake = fakesnow.patch(db_path=str(tmp_path), create_database_on_connect=True, create_schema_on_connect=True)
        fake.__enter__()
    try:
        yield Lab(kind, tmp_path, request.getfixturevalue("spark") if kind in ("spark", "iceberg") else None, monkeypatch)
    finally:
        if fake:
            fake.__exit__(None, None, None)
