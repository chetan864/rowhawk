"""Start the customer's own cloud jobs, only when work is waiting, so no machine runs idle.

The launcher is part of the data plane. It runs in the customer's cloud with the customer's own sign-in, and calls that
cloud's API. The control plane never holds a cloud key. The job that starts is a normal RowHawk worker: it takes the work,
reports back and stops.
"""
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("rowhawk.launch")
NEEDS = {"aws-glue": ("job",), "gcp-dataproc": ("project", "region", "main_file"), "databricks": ("host", "job_id", "token"),
         "azure-data-factory": ("subscription", "resource_group", "factory", "pipeline"), "http": ("url", "token")}
MAY = {"aws-glue": ("region", "arguments"), "gcp-dataproc": ("args", "python_files", "files", "properties", "version", "service_account"),
       "databricks": (), "azure-data-factory": ("parameters",), "http": ()}
AGAIN = 900          # start again if the work is still waiting after this many seconds


class AlreadyRunning(Exception):
    pass


def check_launch(c):
    """Returns what is wrong, in words, or nothing."""
    if not isinstance(c, dict) or c.get("type") not in NEEDS:
        return f"type must be one of: {', '.join(NEEDS)}"
    kind = c["type"]
    missing = [k for k in NEEDS[kind] if not c.get(k)]
    extra = sorted(set(c) - set(NEEDS[kind]) - set(MAY[kind]) - {"type"})
    if missing or extra:
        return ("add: " + ", ".join(missing) if missing else "") + ("; " if missing and extra else "") + ("not known: " + ", ".join(extra) if extra else "")
    if "token" in c and not str(c["token"]).startswith("env:"):
        return 'token: don\'t write secrets in this file. Use token = "env:MY_VARIABLE"'
    where = c.get("url") or c.get("host")
    if where:
        u = urllib.parse.urlparse(where)
        if (u.scheme != "https" and u.hostname not in ("localhost", "127.0.0.1")) or not u.hostname:
            return "the address must start with https://"
    return ""


def _token(c):
    name = c["token"][4:]
    if not os.environ.get(name):
        raise ValueError(f"The environment variable {name} is not set")
    return os.environ[name]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def _post(url, token, body, headers=()):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json", **dict(headers)})
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=30) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        if e.code == 409:
            raise AlreadyRunning from None
        raise RuntimeError(f"{urllib.parse.urlparse(url).hostname} answered {e.code}") from None
    except ValueError:
        return {}                        # the answer isn't JSON, which is fine


def aws_glue(c, key):
    import boto3
    glue = boto3.client("glue", **({"region_name": c["region"]} if c.get("region") else {}))
    try:
        return glue.start_job_run(JobName=c["job"], **({"Arguments": c["arguments"]} if c.get("arguments") else {}))["JobRunId"]
    except glue.exceptions.ConcurrentRunsExceededException:
        raise AlreadyRunning from None


def gcp_dataproc(c, key):
    from google.api_core.exceptions import AlreadyExists
    from google.cloud import dataproc_v1 as dp
    client = dp.BatchControllerClient(client_options={"api_endpoint": f"{c['region']}-dataproc.googleapis.com:443"})
    batch = {"pyspark_batch": {"main_python_file_uri": c["main_file"], "args": c.get("args", []), "python_file_uris": c.get("python_files", []), "file_uris": c.get("files", [])},
             "runtime_config": {"version": c.get("version", "2.3"), "properties": c.get("properties", {})}}
    if c.get("service_account"):
        batch["environment_config"] = {"execution_config": {"service_account": c["service_account"]}}
    try:
        client.create_batch(request={"parent": f"projects/{c['project']}/locations/{c['region']}", "batch": batch, "batch_id": key})
    except AlreadyExists:
        raise AlreadyRunning from None
    return key


def databricks(c, key):
    return str(_post(c["host"].rstrip("/") + "/api/2.1/jobs/run-now", _token(c), {"job_id": int(c["job_id"]), "idempotency_token": key}).get("run_id", ""))


def azure_data_factory(c, key):
    from azure.identity import DefaultAzureCredential
    from azure.mgmt.datafactory import DataFactoryManagementClient
    client = DataFactoryManagementClient(DefaultAzureCredential(), c["subscription"])
    return client.pipelines.create_run(c["resource_group"], c["factory"], c["pipeline"], parameters=c.get("parameters") or {}).run_id


def http(c, key):
    _post(c["url"], _token(c), {"event": "work.waiting", "key": key}, {"Idempotency-Key": key})
    return key


START = {"aws-glue": aws_glue, "gcp-dataproc": gcp_dataproc, "databricks": databricks, "azure-data-factory": azure_data_factory, "http": http}


class Launcher:
    def __init__(self, client, cfg, clock=time.monotonic):
        self.client, self.clock, self.tried, self.failed = client, clock, {}, False
        self.jobs = {name: c["launch"] for name, c in cfg["connections"].items() if c.get("launch")}
        if not self.jobs:
            from .worker import ConfigError
            raise ConfigError("Add [connections.NAME.launch] to say which cloud job to start")

    def step(self):
        """Look once. Starts at most one job for each connection and each run."""
        started, self.failed = [], False
        for w in self.client.waiting(sorted(self.jobs)):
            name, run = w["connection"], w["run_id"]
            times, last = self.tried.get((name, run), (0, None))
            if name not in self.jobs or (last is not None and self.clock() - last < AGAIN):
                continue
            c = self.jobs[name]
            key = re.sub(r"[^a-z0-9-]", "-", f"rowhawk-{name}-{run}".lower())[-55:].strip("-") + (f"-{times}" if times else "")
            self.tried[(name, run)] = (times + 1, self.clock())
            try:
                job = START[c["type"]](c, key)
                log.info("%s: started %s %s for %s waiting pipelines", name, c["type"], job, w["pipelines"])
                started.append(name)
            except AlreadyRunning:
                log.info("%s: a job is already running", name)
            except ImportError as e:
                self.failed = True
                log.error("%s: a package is missing: %s", name, e.name)
            except Exception as e:
                self.failed = True
                log.error("%s: the cloud did not start the job: %s: %s", name, type(e).__name__, e)
        if len(self.tried) > 1000:
            self.tried = dict(list(self.tried.items())[-200:])
        return started

    def forever(self, poll=20):
        while True:
            try:
                self.step()
            except Exception as e:
                log.warning("Can't reach the control plane: %s", e)
            time.sleep(poll)
