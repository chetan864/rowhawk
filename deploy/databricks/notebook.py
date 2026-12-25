# Databricks notebook source
# RowHawk's data plane on Databricks (AWS, Azure or Google Cloud). Use a job cluster with single-user access,
# runtime 15.4 or newer. Put the token in a secret scope named "rowhawk".
# MAGIC %pip install rowhawk
# COMMAND ----------
import logging

from rowhawk.client import Client
from rowhawk.data.worker import Worker, load_config

logging.basicConfig(level=logging.INFO)
cfg = load_config(open("/Workspace/Shared/rowhawk/worker.toml").read())
done = Worker(Client(cfg["control_url"], dbutils.secrets.get("rowhawk", "worker-token")), cfg, spark, name="databricks").drain()  # noqa: F821
assert all(r.status == "OK" for _, r in done), "At least one pipeline failed"
