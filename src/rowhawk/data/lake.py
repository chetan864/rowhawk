"""ETL on Spark, wherever Spark runs: AWS Glue or EMR, Google Dataproc, Databricks, Azure, or a laptop.

table_format = "parquet": each load writes a new version folder, then moves a small pointer file to it. Readers never
see a half-written table, and a failed load leaves the old one in place. The whole target is rewritten each time.
table_format = "iceberg": MERGE INTO changes only the files it must. Use this for big tables.
"""
import json
import uuid

from .. import sqlgen
from ..spec import DELETED
from ..trace import Trace


class Lake:
    def __init__(self, spark, root="", raw_format="parquet", table_format="parquet", catalog="", kms_key=""):
        self.spark, self.root, self.raw_format, self.iceberg = spark, root.rstrip("/"), raw_format, table_format == "iceberg"
        self.catalog, self.kms = catalog, kms_key
        if kms_key and self.root.startswith("s3"):
            self._use_key(spark)
        self.df = None
        self.trace = Trace("spark")
        self.trace.app = getattr(spark.sparkContext, "applicationId", "")
        # Spark 3 turns a bad value into an empty one without a word. Fail instead, as the warehouses do.
        spark.conf.set("spark.sql.ansi.enabled", "true")
        # Without this, ${...} in a text value could read this machine's settings and passwords.
        spark.conf.set("spark.sql.variable.substitute", "false")

    # ---- the customer's own encryption key
    def _use_key(self, spark):
        conf = spark._jsc.hadoopConfiguration()
        for k, v in {"fs.s3a.encryption.algorithm": "SSE-KMS", "fs.s3a.encryption.key": self.kms,                             # Hadoop's own S3 driver
                     "fs.s3a.server-side-encryption-algorithm": "SSE-KMS", "fs.s3a.server-side-encryption.key": self.kms,     # the same, before 3.3.2
                     "fs.s3.enableServerSideEncryption": "true", "fs.s3.serverSideEncryption.kms.keyId": self.kms,             # Glue and EMR
                     "fs.s3.impl.disable.cache": "true", "fs.s3a.impl.disable.cache": "true"}.items():                        # a driver that is already open would not see the key
            conf.set(k, v)
        if self.iceberg and self.catalog:
            for k, v in {"s3.sse.type": "kms", "s3.sse.key": self.kms}.items():
                spark.conf.set(f"spark.sql.catalog.{self.catalog}.{k}", v)

    def _key_of(self, path):
        """The key that a stored file really has, asked from the cloud itself."""
        bucket, _, name = path.split("://", 1)[1].partition("/")
        if path.startswith("s3"):
            import boto3
            return boto3.client("s3").head_object(Bucket=bucket, Key=name).get("SSEKMSKeyId") or ""
        from google.cloud import storage
        return (storage.Client().bucket(bucket).get_blob(name).kms_key_name or "").split("/cryptoKeyVersions/")[0]

    def _check_key(self, paths, done):
        """Don't trust the settings: look at what was written. A driver that doesn't know them would say nothing."""
        for path in paths if self.kms else []:
            if self._key_of(path) != self.kms:
                how = "Set this key as the bucket's default key" + (" (Google's Spark driver takes it only from there)" if path.startswith("gs") else "")
                raise ValueError(f"The new files don't have this connection's kms_key. {how}. {done}")

    def _files(self, folder):
        fs, path = self._fs(folder)
        return [str(f.getPath()) for f in fs.listStatus(path) if f.getPath().getName().startswith("part-")]

    # ---- where tables live
    def _folder(self, table):
        return f"{self.root}/{table.replace('.', '/')}"

    def _name(self, table):
        return f"{self.catalog}.{table}" if self.catalog else table

    def _fs(self, path):
        jpath = self.spark._jvm.org.apache.hadoop.fs.Path(path)
        return jpath.getFileSystem(self.spark._jsc.hadoopConfiguration()), jpath

    def current(self, table):
        """The live version folder of a table that RowHawk wrote, or None."""
        live = self._pointer(table)
        return f"{self._folder(table)}/{live['version']}" if live else None

    def _pointer(self, table):
        fs, path = self._fs(self._folder(table) + "/current.json")
        if not fs.exists(path):
            return None
        stream = fs.open(path)
        text = self.spark._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        stream.close()
        return json.loads(text)

    def read(self, table):
        if self.iceberg:
            return self.spark.table(self._name(table))
        live = self.current(table)
        if live:
            return self.spark.read.parquet(live)
        if self.raw_format == "csv":
            return self.spark.read.option("header", True).option("inferSchema", True).csv(self._folder(table) + ".csv")
        return self.spark.read.format(self.raw_format).load(self._folder(table))

    # ---- the five steps
    @staticmethod
    def _view(table):
        return "rowhawk_src_" + table.replace(".", "__")

    def _views(self, p):
        for t in set(p.sources.values()):
            self.read(t).createOrReplaceTempView(self._view(t))

    def columns(self, table):
        return {c.lower(): t for c, t in self.read(table).dtypes}

    def newest(self, p):
        self._views(p)
        # as text, so Spark's own time zone is used when it is read back
        sql = f"SELECT CAST(({sqlgen.newest_sql(p, self._view)}) AS STRING)"
        with self.trace.timed(sql):
            return self.spark.sql(sql).first()[0]

    def stage(self, p, since, until):
        self._views(p)
        sql = sqlgen.select_sql(p, "spark", self._view, since, until)
        with self.trace.timed(sql):
            self.df = self.spark.sql(sql).cache()
            self.df.createOrReplaceTempView(sqlgen.stage_name(p, "spark"))
            return self.df.count()

    def check(self, p, kind, value):
        sql = sqlgen.check_sql(p, kind, value, sqlgen.stage_name(p, "spark"))
        with self.trace.timed(sql):
            return self.spark.sql(sql).first()[0]

    def mark(self, p):
        """What an append has loaded so far, or None if that isn't known or the target was emptied."""
        if not self.iceberg:
            live = self._pointer(p.target) or {}
            return live.get("mark") if live.get("id") == p.fingerprint else None
        name = self._name(p.target)
        if not self.spark.catalog.tableExists(name) or not self.spark.table(name).limit(1).count():
            return None
        first = [r[1] for r in self.spark.sql(f"SHOW TBLPROPERTIES {name}").collect() if r[0] == f"rowhawk.{p.fingerprint}"]
        later = [r[0] for r in self.spark.sql(f"SELECT summary['rowhawk.{p.fingerprint}'] FROM {name}.snapshots").collect() if r[0]]
        return max(first + later, default=None)

    def load(self, p, mark=None):
        what = sqlgen.merge_sql(p, self._name(p.target), sqlgen.stage_name(p, "spark")) if self.iceberg and p.load == "merge" else ""
        with self.trace.timed(what or f"-- Spark writes {p.target} as {'Iceberg' if self.iceberg else 'a new Parquet version'}, {p.load}"):
            self._load(p, mark)

    def _load(self, p, mark):
        rows = self.df.where(f"{DELETED} = 0") if p.delete_when else self.df
        rows = rows.select(*p.names)
        if self.iceberg:
            return self._load_iceberg(p, rows, mark)
        live = self.current(p.target)
        if live and p.load != "full":
            before = self.spark.read.parquet(live)
            if p.load == "merge":
                before = before.join(self.df.select(*p.keys).distinct(), list(p.keys), "left_anti")
            rows = before.select(*p.names).unionByName(rows)
        version = f"v_{uuid.uuid4().hex}"
        rows.write.parquet(f"{self._folder(p.target)}/{version}")
        if self.kms:
            self._check_key(self._files(f"{self._folder(p.target)}/{version}"), "Readers still see the old table; the new files are not in use")
        fs, path = self._fs(self._folder(p.target) + "/current.json")
        stream = fs.create(path, True)
        stream.write(bytearray(json.dumps({"version": version, **({"mark": mark, "id": p.fingerprint} if mark else {})}), "utf-8"))
        stream.close()

    def _load_iceberg(self, p, rows, mark):
        name, staged = self._name(p.target), sqlgen.stage_name(p, "spark")
        if not self.spark.catalog.tableExists(name):
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {name.rsplit('.', 1)[0]}")
            new = rows.writeTo(name).using("iceberg")
            (new.tableProperty(f"rowhawk.{p.fingerprint}", mark) if mark else new).create()
        elif p.load == "append":
            rows.writeTo(name).option(f"snapshot-property.rowhawk.{p.fingerprint}", mark).append()        # saved together with the rows
        elif p.load == "full":
            from pyspark.sql.functions import lit
            rows.writeTo(name).overwrite(lit(True))
        else:
            self.spark.sql(sqlgen.merge_sql(p, name, staged))
        if self.kms:
            new = self.spark.sql(f"SELECT data_file.file_path FROM {name}.entries WHERE status = 1 "
                                 f"AND snapshot_id = (SELECT snapshot_id FROM {name}.snapshots ORDER BY committed_at DESC LIMIT 1)").collect()
            self._check_key([r[0] for r in new], "The rows are in the table, so fix the key and rewrite these files")

    def close(self):
        if self.df is not None:
            self.df.unpersist()
            self.df = None
