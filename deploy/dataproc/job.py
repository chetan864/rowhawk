"""RowHawk's data plane on Google Dataproc Serverless. It takes work from your control plane, then stops.

gcloud dataproc batches submit pyspark job.py --region=REGION --version=2.3 --py-files=rowhawk.whl,sqlglot.whl \
  --files=worker.toml --properties=spark.dataproc.driverEnv.ROWHAWK_URL=https://... -- PROJECT SECRET_NAME
The token comes from Secret Manager, so it is never in the command.
"""
import logging
import os
import sys

from google.cloud import secretmanager
from pyspark.sql import SparkSession

from rowhawk.client import Client
from rowhawk.data.worker import Worker, load_config

logging.basicConfig(level=logging.INFO)
project, secret = sys.argv[1:3]
token = secretmanager.SecretManagerServiceClient().access_secret_version(name=f"projects/{project}/secrets/{secret}/versions/latest").payload.data.decode()
done = Worker(Client(os.environ["ROWHAWK_URL"], token), load_config(open("worker.toml").read()), SparkSession.builder.getOrCreate(), name="dataproc").drain()
sys.exit(1 if any(r.status != "OK" for _, r in done) else 0)
