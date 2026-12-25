"""Both directions: customer systems call RowHawk, and RowHawk calls the customer's cloud."""
import json
import sys
import threading
import types
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from conftest import ROW
from test_planes import ADMIN, OK, WORK, api, store  # noqa: F401

from rowhawk.client import Client
from rowhawk.control import webhook
from rowhawk.control.server import SENDS, openapi
from rowhawk.data.launch import AGAIN, Launcher, check_launch
from rowhawk.data.worker import ConfigError, load_config

SECRET = "s" * 24


@pytest.fixture
def inbox():
    """A stand-in for the customer's system. It keeps what it gets and answers with the next status."""
    got, answers = [], []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            got.append((self.path, dict(self.headers), body))
            self.send_response(answers.pop(0) if answers else 200)
            self.end_headers()
            self.wfile.write(b'{"run_id": 77}')

        def log_message(self, *a):
            pass
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield types.SimpleNamespace(url=f"http://127.0.0.1:{srv.server_port}", got=got, answers=answers)
    srv.shutdown()


def cfg(launch):
    return load_config('[allow]\nread = ["raw.*"]\nwrite = ["mart.*"]\n[connections.c]\ntype = "spark"\nroot = "s3://b"\n[connections.c.launch]\n' + launch)


def finish(store, status="OK"):
    t = store.claim("w", ["c"])["task"]
    store.report(t["task_id"], t["lease"], {**OK, "status": status})


# ---- RowHawk calls the customer's cloud
def test_databricks_starts_once_and_only_when_work_waits(api, store, inbox, monkeypatch):  # noqa: F811
    monkeypatch.setenv("DBX", "tok")
    clock = types.SimpleNamespace(t=0)
    w = Launcher(Client(api, WORK), cfg(f'type = "databricks"\nhost = "{inbox.url}"\njob_id = 5\ntoken = "env:DBX"\n'), lambda: clock.t)
    assert w.step() == [] and not inbox.got
    run = store.start()
    assert w.step() == ["c"] and w.step() == []
    path, headers, body = inbox.got[0]
    assert path == "/api/2.1/jobs/run-now" and headers["Authorization"] == "Bearer tok"
    assert json.loads(body) == {"job_id": 5, "idempotency_token": f"rowhawk-c-{run}"}
    clock.t += AGAIN + 1
    assert w.step() == ["c"] and json.loads(inbox.got[1][2])["idempotency_token"].endswith("-1")      # the first machine never came
    finish(store)
    clock.t += AGAIN + 1
    assert w.step() == [] and len(inbox.got) == 2


def test_any_other_system_over_http(api, store, inbox, monkeypatch):  # noqa: F811
    monkeypatch.setenv("T", "tok")
    w = Launcher(Client(api, WORK), cfg(f'type = "http"\nurl = "{inbox.url}/start"\ntoken = "env:T"\n'))
    store.start()
    inbox.answers.append(409)
    assert w.step() == [] and not w.failed                 # the customer's system says it is already running
    w.tried.clear()
    inbox.answers.append(500)
    assert w.step() == [] and w.failed
    assert inbox.got[0][1]["Idempotency-Key"].startswith("rowhawk-c-")


def test_aws_glue(api, store, monkeypatch):  # noqa: F811
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "x")
    with moto.mock_aws(config={"core": {"passthrough": {"urls": ["127.0.0.1"]}}}):
        from moto.moto_api import state_manager
        state_manager.set_transition("glue::job_run", {"progression": "manual", "times": 9})      # the first job is still running
        glue = boto3.client("glue", region_name="ap-south-1")
        glue.create_job(Name="rowhawk", Role="r", Command={"Name": "glueetl"}, ExecutionProperty={"MaxConcurrentRuns": 1})
        w = Launcher(Client(api, WORK), cfg('type = "aws-glue"\njob = "rowhawk"\nregion = "ap-south-1"\n[connections.c.launch.arguments]\n"--mode" = "worker"\n'))
        store.start()
        assert w.step() == ["c"] and not w.failed
        assert len(glue.get_job_runs(JobName="rowhawk")["JobRuns"]) == 1
        w.tried.clear()
        assert w.step() == [] and not w.failed             # Glue says it is already running


def test_google_dataproc_and_azure(api, store, monkeypatch):  # noqa: F811
    """These two use a stand-in for the cloud's own library, so only the call is checked."""
    calls = []

    class Exists(Exception):
        pass

    def mod(name, **kw):
        m = types.ModuleType(name)
        m.__dict__.update(kw)
        monkeypatch.setitem(sys.modules, name, m)
        return m

    class Batches:
        def __init__(self, client_options):
            calls.append(client_options["api_endpoint"])

        def create_batch(self, request):
            if any(isinstance(c, dict) and c["batch_id"] == request["batch_id"] for c in calls):
                raise Exists
            calls.append(request)
    mod("google.api_core.exceptions", AlreadyExists=Exists)
    dp = mod("google.cloud.dataproc_v1", BatchControllerClient=Batches)
    mod("google.cloud", dataproc_v1=dp)
    run = store.start()
    w = Launcher(Client(api, WORK), cfg('type = "gcp-dataproc"\nproject = "p"\nregion = "asia-south1"\nmain_file = "gs://b/job.py"\n'))
    assert w.step() == ["c"] and calls[1]["parent"] == "projects/p/locations/asia-south1" and calls[1]["batch_id"] == f"rowhawk-c-{run}"
    w.tried.clear()
    assert w.step() == [] and not w.failed

    class Factory:
        def __init__(self, cred, sub):
            self.pipelines = self

        def create_run(self, *a, parameters):
            calls.append(a)
            return types.SimpleNamespace(run_id="az1")
    mod("azure", identity=mod("azure.identity", DefaultAzureCredential=object))
    mod("azure.mgmt.datafactory", DataFactoryManagementClient=Factory)
    w = Launcher(Client(api, WORK), cfg('type = "azure-data-factory"\nsubscription = "s"\nresource_group = "g"\nfactory = "f"\npipeline = "p"\n'))
    assert w.step() == ["c"] and calls[-1] == ("g", "f", "p")


def test_no_machine_starts_for_blocked_or_over_budget_work(store):  # noqa: F811
    store.save([{**ROW, "pipeline_id": "next", "target": "mart.n", "run_order": "2", "connection": "other"}], "x")
    store.start()
    assert store.waiting(["other"]) == []                  # an earlier step in the first cloud isn't done
    assert store.waiting(["c", "other"])[0]["pipelines"] == 1
    finish(store)
    assert store.waiting(["other"])[0]["connection"] == "other"
    store.set_budget("other", 0, "block", "x")
    assert store.waiting(["other"]) == [] and "Budget" in str(store.run(store.runs()[0]["run_id"]))


@pytest.mark.parametrize("bad", [{}, {"type": "aws"}, {"type": "aws-glue"}, {"type": "aws-glue", "job": "x", "password": "y"},
                                 {"type": "databricks", "host": "https://x", "job_id": 1, "token": "dapi123"},
                                 {"type": "http", "url": "http://example.com", "token": "env:T"}, {"type": "http", "url": "https://", "token": "env:T"}])
def test_bad_launch_settings(bad):
    assert check_launch(bad)


def test_launcher_needs_something_to_start():
    with pytest.raises(ConfigError):
        Launcher(None, {"connections": {"c": {"type": "duckdb"}}})


# ---- RowHawk tells the customer's system
def test_webhook_is_signed_and_sent_once(store, inbox):  # noqa: F811
    store.start()
    finish(store)
    assert store.finished_unsent() == []                   # finished before the webhook was turned on
    run = store.start()
    assert store.finished_unsent() == []
    finish(store, "FAILED")
    assert store.finished_unsent() == [run]
    inbox.answers += [503, 200]
    store.mark_sent(run, webhook.send(inbox.url, SECRET, webhook.message(store, run), sleep=lambda s: None))
    assert store.finished_unsent() == [] and len(inbox.got) == 2
    _, headers, body = inbox.got[-1]
    said = json.loads(body)
    assert said["status"] == "FAILED" and said["pipelines"][0]["pipeline_id"] == "sales" and "row" not in said["pipelines"][0]
    sig = headers.get("X-RowHawk-Signature") or headers.get("X-Rowhawk-Signature")
    assert webhook.verify(SECRET, sig, body)
    for args in (("wrong", sig, body), (SECRET, sig, body + b" "), (SECRET, "", body), (SECRET, "t=1,v1=" + sig[-64:], body)):
        assert not webhook.verify(*args)


def test_webhook_gives_up_on_a_clear_no(inbox):
    inbox.answers.append(404)
    assert webhook.send(inbox.url, SECRET, {"event": "run.finished", "run_id": "r"}, sleep=lambda s: None) == "not sent: the address answered 404" and len(inbox.got) == 1


@pytest.mark.parametrize("url,secret", [("http://example.com", SECRET), ("https://example.com", "short"), ("https://example.com", None)])
def test_webhook_settings_must_be_safe(store, url, secret):  # noqa: F811
    with pytest.raises(SystemExit):
        webhook.start(store, url, secret)


# ---- the customer's system calls RowHawk
def test_the_api_description_is_complete():
    doc = openapi()
    ops = [(m, p, o) for p, ms in doc["paths"].items() for m, o in ms.items()]
    assert len({o["operationId"] for _, _, o in ops}) == len(ops)
    assert {f"{m.upper()} {p}" for m, p, _ in ops if m != "get"} == set(SENDS)


def test_the_example_client_agrees_with_rowhawk(api, store, monkeypatch):  # noqa: F811
    import importlib.util
    import pathlib
    import time
    spec = importlib.util.spec_from_file_location("ex", pathlib.Path(__file__).parent.parent / "deploy/connect/rowhawk_client.py")
    ex = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ex)
    for k, v in (("URL", api), ("TOKEN", ADMIN), ("WEBHOOK_SECRET", SECRET)):
        monkeypatch.setenv("ROWHAWK_" + k, v)
    assert store.run(ex.lambda_handler({}, None)["run_id"])
    t = str(int(time.time()))
    sig = f"t={t},v1={webhook.sign(SECRET, t, b'{}')}"
    assert ex.is_from_rowhawk(sig, b"{}") and not ex.is_from_rowhawk(sig, b"{ }") and not ex.is_from_rowhawk("", b"{}")
