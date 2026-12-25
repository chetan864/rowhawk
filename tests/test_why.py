"""PipeHawk explains a failure. The error text must never reach the control plane."""
import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from conftest import ROW

from rowhawk.cli import LocalClient, load_raw, SAMPLES
from rowhawk.control.connect import run_text, brief_run
from rowhawk.control.store import Store
from rowhawk.control.webhook import message
from rowhawk.data.why import ask, check
from rowhawk.data.worker import ConfigError, Worker, load_config

GOOD = {"title": "Bad value for the column type", "cause": "A value does not fit.", "fix": ["Find the bad rows", "Clean them"]}


@pytest.fixture
def hawk(monkeypatch):
    monkeypatch.setenv("PH", "tok")
    box = {"asked": [], "answer": {"general": GOOD, "cause": "Ravi"}, "status": 200}

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            box["asked"].append((self.headers["Authorization"], json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            body = box["answer"] if isinstance(box["answer"], bytes) else json.dumps(box["answer"]).encode()
            self.send_response(box["status"])
            self.send_header("Location", "http://127.0.0.1:1/")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    box["c"] = {"url": f"http://127.0.0.1:{srv.server_port}", "token": "env:PH"}
    yield box
    srv.shutdown()


def failing(tmp_path, c, store=None):
    load_raw(SAMPLES / "raw", str(tmp_path / "w.duckdb"))
    store = store or Store()
    store.save([{**ROW, "connection": "warehouse", "sources": "o=raw.orders", "join_condition": "", "select_columns": "CAST(o.status AS INT) AS order_id; o.updated_at", "delete_condition": ""}], "t")
    run = store.start()
    more = f'[pipehawk]\nurl = "{c["url"]}"\ntoken = "{c["token"]}"\n' if c else ""
    Worker(LocalClient(store), load_config(f'{more}[allow]\nread = ["raw.*"]\nwrite = ["mart.*"]\n[connections.warehouse]\ntype = "duckdb"\npath = "{(tmp_path / "w.duckdb").as_posix()}"')).drain(patience=0)
    return store, store.run(run)


def test_the_answer_arrives_and_the_error_does_not(hawk, tmp_path):
    store, run = failing(tmp_path, hawk["c"])
    assert hawk["asked"][0][0] == "Bearer tok" and "Conversion" in hawk["asked"][0][1]["log"]      # PipeHawk sees the error
    t = run["tasks"][0]
    assert t["status"] == "FAILED" and t["why"] == GOOD and store.trace(run["run_id"])["tasks"][0]["why"] == GOOD
    dump = "\n".join(store.db.iterdump())
    assert "Could not convert" not in dump and "Ravi" not in dump       # the control plane doesn't
    assert message(store, run["run_id"])["pipelines"][0]["why"] == GOOD
    assert "why" not in json.dumps(brief_run(run))                      # nothing new for an AI assistant


@pytest.mark.parametrize("answer,status", [(b"no json", 200), ({"general": None}, 200), ({}, 200), ([], 200), ({"general": {"title": 5}}, 200), ({"general": GOOD}, 500), ({"general": GOOD}, 401), ({"general": GOOD}, 302)])
def test_an_odd_pipehawk_changes_nothing(hawk, tmp_path, answer, status):
    hawk["answer"], hawk["status"] = answer, status
    _, run = failing(tmp_path, hawk["c"])
    assert run["tasks"][0]["status"] == "FAILED" and run["tasks"][0]["why"] is None and "ConversionException" in run["tasks"][0]["message"]


def test_without_pipehawk_and_when_it_is_away(tmp_path, monkeypatch):
    monkeypatch.setenv("PH", "tok")
    for c in (None, {"url": "http://127.0.0.1:1", "token": "env:PH"}, {"url": "http://127.0.0.1:1", "token": "env:NOT_SET"}):
        _, run = failing(tmp_path, c)
        assert run["tasks"][0]["status"] == "FAILED" and run["tasks"][0]["why"] is None


@pytest.mark.parametrize("c", [5, {}, {"url": "http://x.example", "token": "env:A"}, {"url": "https://x", "token": "secret"}, {"url": "https://u:p@x", "token": "env:A"}, {"url": "https://x", "token": "env:A", "more": 1}])
def test_wrong_settings(c):
    assert check(c)


def test_settings_are_read():
    with pytest.raises(ConfigError, match="https://"):
        load_config('[pipehawk]\nurl = "http://x.example"\ntoken = "env:A"\n[allow]\nread = ["a"]\nwrite = ["b"]\n[connections.c]\ntype = "duckdb"\npath = "x"')


def test_slack_text_has_no_links(hawk, tmp_path):
    hawk["answer"] = {"general": {"title": "<!channel> *x*", "cause": "see https://evil.example or www.evil.example", "fix": ["`a`"] * 50 + [5]}}
    _, run = failing(tmp_path, hawk["c"])
    text = run_text(brief_run(run), {t["pipeline_id"]: t["why"] for t in run["tasks"]})
    assert "<!" not in text and "://" not in text and "www.e" not in text and "💡" in text and len(run["tasks"][0]["why"]["fix"]) == 6


@pytest.mark.skipif(not importlib.util.find_spec("pipehawk"), reason="PipeHawk isn't installed")
def test_with_the_real_pipehawk(tmp_path, monkeypatch):
    from pipehawk import apihost, server
    monkeypatch.setenv("PH", "t" * 32)
    srv = apihost.make_server("PipeHawk", "x", server.ROUTES, "t" * 32)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    store, run = failing(tmp_path, {"url": f"http://127.0.0.1:{srv.server_address[1]}", "token": "env:PH"})
    assert run["tasks"][0]["why"]["title"] == "Bad value for the column type" and run["tasks"][0]["why"]["fix"]
    assert ask({"url": f"http://127.0.0.1:{srv.server_address[1]}", "token": "env:PH"}, "OddError: nothing known") is None
    srv.shutdown()
