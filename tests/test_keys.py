"""The customer's own encryption key (CMEK, SSE-KMS)."""
import os
import types

import pytest
from conftest import ROW

from rowhawk import sqlgen
from rowhawk.data.worker import ConfigError, load_config
from rowhawk.spec import parse_row

GOOGLE = "projects/p-1/locations/asia-south1/keyRings/r/cryptoKeys/k_1"
AWS = "arn:aws:kms:ap-south-1:111122223333:key/0a1b2c3d-0000-1111-2222-333344445555"


def config(text):
    return load_config(f'[allow]\nread = ["raw.*"]\nwrite = ["mart.*"]\n[connections.c]\n{text}')


@pytest.mark.parametrize("text", [f'type = "bigquery"\nkms_key = "{GOOGLE}"', f'type = "spark"\nroot = "s3://b/d"\nkms_key = "{AWS}"', f'type = "spark"\nroot = "s3a://b"\nkms_key = "{AWS}"', f'type = "spark"\nroot = "gs://b"\nkms_key = "{GOOGLE}"'])
def test_right_settings(text):
    assert config(text)


@pytest.mark.parametrize("text,say", [
    ('type = "snowflake"\nkms_key = "x"', "Tri-Secret"), ('type = "redshift"\nkms_key = "x"', "whole cluster"), ('type = "postgres"\nkms_key = "x"', "whole database"), ('type = "duckdb"\npath = "x"\nkms_key = "x"', "disk"),
    ('type = "spark"\nroot = "abfss://c@a.dfs.core.windows.net/d"\nkms_key = "x"', "encryption scope"), ('type = "spark"\nroot = "/tmp/x"\nkms_key = "x"', "s3:// or gs://"),
    (f'type = "bigquery"\nkms_key = "{GOOGLE}\') AS SELECT 1 --"', "full name"), (f'type = "bigquery"\nkms_key = "{GOOGLE}/cryptoKeyVersions/1"', "full name"), (f'type = "bigquery"\nkms_key = "{AWS}"', "full name"), ('type = "bigquery"\nkms_key = ""', "full name"),
    ('type = "spark"\nroot = "s3://b"\nkms_key = "arn:aws:kms:ap-south-1:111122223333:alias/my"', "alias"), ('type = "bigquery"\nkms_key = 5', "full name")])
def test_wrong_settings_say_what_to_do(text, say):
    with pytest.raises(ConfigError, match=say):
        config(text)


def test_every_table_that_is_made_gets_the_key():
    p = parse_row(ROW)
    made = sqlgen.stage_sql(p, "bigquery", kms=GOOGLE) + sqlgen.create_sql(p, "bigquery", GOOGLE) + [sqlgen.create_mark_sql(p, "bigquery", GOOGLE)]
    assert len(made) == 3 and all(s.startswith("CREATE") and s.count(f"kms_key_name = '{GOOGLE}'") == 1 for s in made)
    assert not any("kms" in s for d in sqlgen.DIALECTS if d != "spark" for s in [*sqlgen.stage_sql(p, d), *sqlgen.create_sql(p, d), sqlgen.create_mark_sql(p, d)])


class Google:
    """A BigQuery client that remembers what it was asked."""

    def __init__(self, key):
        self.key, self.asked = key, []

    def query(self, sql, job_config=None):
        self.asked.append((sql, job_config))
        return types.SimpleNamespace(result=lambda: iter([[1]]))

    def get_table(self, name):
        return types.SimpleNamespace(encryption_configuration=types.SimpleNamespace(kms_key_name=self.key) if self.key else None)


def test_bigquery_answers_use_the_key_too():
    pytest.importorskip("google.cloud.bigquery")
    from rowhawk.data.warehouse import BigQuery
    g = Google(GOOGLE + "/cryptoKeyVersions/3")
    b = BigQuery(g, GOOGLE)
    b.stage(parse_row(ROW), None, None)
    b.load(parse_row(ROW))
    assert all("kms_key_name" in s for s, _ in g.asked if s.startswith("CREATE"))
    assert [c.destination_encryption_configuration.kms_key_name for s, c in g.asked if s.startswith("SELECT")] == [GOOGLE]


@pytest.mark.parametrize("key", [None, "", GOOGLE + "2"])
def test_a_table_with_another_key_is_not_loaded(key):
    from rowhawk.data.warehouse import BigQuery
    g = Google(key)
    with pytest.raises(ValueError, match="nothing was loaded"):
        BigQuery(g, GOOGLE).load(parse_row(ROW))
    assert not any("INSERT" in s for s, _ in g.asked)


def test_spark_files_without_the_key_never_go_live(spark, tmp_path):
    from rowhawk.data.lake import Lake
    (tmp_path / "raw").mkdir()
    (tmp_path / "raw/orders.csv").write_text("order_id,amount\n1,5\n")
    p = parse_row({**dict.fromkeys(ROW, ""), "pipeline_id": "a", "mode": "ETL", "connection": "c", "sources": "o=raw.orders", "select_columns": "o.order_id; o.amount", "target": "mart.a", "load_type": "full", "run_order": "1", "active": "Y"})
    seen = []
    for key in ("another", AWS):
        lake = Lake(spark, str(tmp_path), raw_format="csv", kms_key=AWS)
        lake._key_of = lambda path, key=key: seen.append(path) or key
        lake.stage(p, None, None)
        if key != AWS:
            with pytest.raises(ValueError, match="Readers still see the old table"):
                lake.load(p)
            assert lake.current("mart.a") is None
        else:
            lake.load(p)
            assert lake.read("mart.a").count() == 1
        lake.close()
    assert seen and all("/part-" in s for s in seen)


@pytest.mark.skipif(not os.environ.get("ROWHAWK_TEST_S3"), reason="CI only: Spark's real S3 driver against a stand-in for S3")
@pytest.mark.parametrize("fmt", ["parquet", "iceberg"])
def test_s3_on_spark_really_gets_the_key(fmt, tmp_path):
    import boto3
    from pyspark.sql import SparkSession

    from rowhawk.data.lake import Lake
    s3, url = boto3.client("s3"), os.environ["AWS_ENDPOINT_URL"]
    s3.create_bucket(Bucket=fmt)
    s3.put_object(Bucket=fmt, Key="d/raw/orders.csv", Body=b"order_id,amount\n1,5\n2,7\n")
    spark = (SparkSession.builder.master("local[2]").config("spark.jars.packages", os.environ["ROWHAWK_TEST_S3"]).config("spark.hadoop.fs.s3a.endpoint", url).config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions").config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lake.type", "hadoop").config("spark.sql.catalog.lake.warehouse", "s3a://iceberg/w").getOrCreate())
    row = {**dict.fromkeys(ROW, ""), "pipeline_id": "a", "mode": "ETL", "connection": "c", "sources": "o=raw.orders", "select_columns": "o.order_id; o.amount", "target": "mart.a", "load_type": "merge", "merge_keys": "order_id", "run_order": "1", "active": "Y"}
    p = parse_row({k: v for k, v in row.items() if k in ROW})
    for _ in range(2):
        lake = Lake(spark, f"s3a://{fmt}/d", raw_format="csv", table_format=fmt, catalog="lake" if fmt == "iceberg" else "", kms_key=AWS)
        if fmt == "iceberg":
            spark.createDataFrame([(1, 5), (2, 7)], "order_id int, amount int").createOrReplaceTempView("orders")
            lake.read = lambda t: spark.table("orders")
        lake.stage(p, None, None)
        lake.load(p)
        lake.close()
    made = [o["Key"] for o in s3.list_objects_v2(Bucket=fmt)["Contents"] if o["Key"].endswith(".parquet")]
    assert made and {s3.head_object(Bucket=fmt, Key=k).get("SSEKMSKeyId") for k in made} == {AWS}
