"""RowHawk on AWS Glue 5 (Spark). Two ways to run it:

1. On its own (start here). The control table, the settings and the run history are files in S3, and Glue is the only machine.
     --mode alone --control s3://BUCKET/rowhawk/pipelines.csv --config s3://BUCKET/rowhawk/worker.toml --history s3://BUCKET/rowhawk/control.db
2. As a data plane. A separate control plane gives it work.
     --mode worker --config s3://BUCKET/rowhawk/worker.toml --control_url https://... --token_secret NAME_IN_SECRETS_MANAGER

The CloudFormation file next to this one sets it all up. Keep the job's concurrency at 1.
"""
import logging
import os
import sys

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

from rowhawk.cli import LocalClient, table
from rowhawk.client import Client
from rowhawk.data.worker import Worker, load_config

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
s3 = boto3.client("s3")


def split(uri):
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    return {"Bucket": bucket, "Key": key}


def fetch(uri, path, needed=True):
    try:
        s3.download_file(**split(uri), Filename=path)
    except s3.exceptions.ClientError as e:
        if needed or e.response["Error"]["Code"] not in ("404", "NoSuchKey"):
            raise


mode = getResolvedOptions(sys.argv, ["mode"])["mode"]
names = ["control", "config", "history"] if mode == "alone" else ["config", "control_url", "token_secret"]
args = getResolvedOptions(sys.argv, names)
fetch(args["config"], "/tmp/worker.toml")
cfg = load_config(open("/tmp/worker.toml").read())
spark = SparkSession.builder.getOrCreate()

if mode == "worker":
    token = boto3.client("secretsmanager").get_secret_value(SecretId=args["token_secret"])["SecretString"]
    done = Worker(Client(args["control_url"], token), cfg, spark, name="aws-glue").drain()
else:
    from rowhawk.control.store import Store
    from rowhawk.spec import read_csv
    fetch(args["control"], "/tmp/pipelines.csv")
    fetch(args["history"], "/tmp/control.db", needed=False)          # the first run has no history yet
    store = Store("/tmp/control.db")
    store.save(read_csv("/tmp/pipelines.csv"), "glue")
    run = store.start()

    class SavedClient(LocalClient):
        """Save the history after every pipeline, so a stopped job loses as little as possible."""

        def __init__(self, store):
            super().__init__(store)

            def report(*a):
                ok = store.report(*a)
                s3.upload_file("/tmp/control.db", **split(args["history"]))
                return ok
            self.report = report

    done = Worker(SavedClient(store), cfg, spark, name="aws-glue").drain(patience=0)
    s3.upload_file("/tmp/control.db", **split(args["history"]))
    table(store.run(run)["tasks"], ["pipeline_id", "status", "rows", "seconds", "cost", "watermark", "message"])

if any(r.status != "OK" for _, r in done):
    raise RuntimeError("At least one pipeline failed. Look for ERROR lines in this job's log")
