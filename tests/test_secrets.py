"""Passwords from the environment, from files and from HashiCorp Vault (a local stand-in), and how they change."""
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from rowhawk.client import ApiError, Client
from rowhawk.control.server import make_server
from rowhawk.control.store import Store
from rowhawk.data import secret
from rowhawk.data.launch import check_launch
from rowhawk.data.worker import ConfigError, load_config, settings

A, W, OLD = "a" * 32, "w" * 32, "o" * 32


@pytest.fixture
def vault(monkeypatch, tmp_path):
    box = {"token": "t1", "asked": [], "data": {}}

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            box["asked"].append(self.path)
            got = box["data"].get(self.path[4:])
            status = 403 if self.headers.get("X-Vault-Token") != box["token"] else 404 if got is None else got if isinstance(got, int) else 200
            body = json.dumps(got if status == 200 else {"errors": ["secret detail"]}).encode()
            self.send_response(status)
            if status == 307:
                self.send_header("Location", "http://evil.example/")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    f = tmp_path / "vault-token"
    f.write_text("t1\n")
    monkeypatch.setenv("VAULT_ADDR", f"http://127.0.0.1:{srv.server_port}")
    monkeypatch.setenv("VAULT_TOKEN_FILE", str(f))
    box["file"] = f
    secret._kept.clear()
    yield box
    srv.shutdown()


def v2(**fields):
    return {"lease_id": "", "lease_duration": 0, "data": {"data": fields, "metadata": {"version": 1}}}


def test_a_changed_password_is_used_without_a_restart(vault):
    c = {"type": "postgres", "host": "h", "password": "vault:secret/data/db#password"}
    vault["data"]["secret/data/db"] = v2(password="one")
    assert settings(c) == {"host": "h", "password": "one"}
    vault["data"]["secret/data/db"] = v2(password="two")
    assert settings(c)["password"] == "two"
    vault["token"] = "t2"                                    # Vault Agent writes a new token
    with pytest.raises(ConfigError, match="refused this token"):
        settings(c)
    vault["file"].write_text("t2")
    assert settings(c)["password"] == "two"


def test_the_first_version_of_the_store_is_never_kept(vault):
    c = {"type": "postgres", "password": "vault:kv/db#password"}
    for word in ("one", "two"):
        vault["data"]["kv/db"] = {"lease_id": "", "lease_duration": 2764800, "data": {"password": word}}
        assert settings(c)["password"] == word


def test_a_login_made_by_vault_is_one_pair_and_is_used_again(vault, monkeypatch):
    vault["data"]["database/creds/etl"] = {"lease_id": "database/creds/etl/x", "lease_duration": 3600, "data": {"username": "u1", "password": "p1"}}
    c = {"type": "postgres", "user": "vault:database/creds/etl#username", "password": "vault:database/creds/etl#password"}
    for _ in range(3):
        assert settings(c) == {"user": "u1", "password": "p1"}
    assert len(vault["asked"]) == 1                          # not a new login for each pipeline
    vault["data"]["database/creds/etl"]["data"] = {"username": "u2", "password": "p2"}
    now = secret.time.monotonic()
    monkeypatch.setattr(secret._vault, "__defaults__", (lambda: now + 1801,))
    assert settings(c) == {"user": "u2", "password": "p2"} and len(vault["asked"]) == 2


@pytest.mark.parametrize("data,say", [(None, "nothing at this path"), (v2(other="x"), "no field password"), (307, "answered 307"), (500, "answered 500"), ([], "no field"), ({"data": None}, "no field")])
def test_vault_says_no(vault, data, say):
    vault["data"]["secret/data/db"] = data
    with pytest.raises(ConfigError, match=say) as e:
        settings({"type": "postgres", "password": "vault:secret/data/db#password"})
    assert "t1" not in str(e.value) and "secret detail" not in str(e.value)


def test_vault_address(vault, monkeypatch):
    for bad in ("", "http://vault.example.com", "ftp://x", "vault"):
        monkeypatch.setenv("VAULT_ADDR", bad)
        with pytest.raises(ConfigError, match="https://"):
            settings({"type": "postgres", "password": "vault:a/b#c"})


def test_files(tmp_path):
    f = tmp_path / "p"
    f.write_text("one\n")
    c = {"type": "postgres", "password": f"file:{f}"}
    assert settings(c)["password"] == "one"
    f.write_text(" two ")
    assert settings(c)["password"] == " two "
    for bad in ("", "\n"):
        f.write_text(bad)
        with pytest.raises(ConfigError, match="empty"):
            settings(c)
    with pytest.raises(ConfigError, match="can't be read"):
        settings({"type": "postgres", "password": "file:/no/such"})


@pytest.mark.parametrize("value", ["hunter2", "vault:x", "vault:../sys#a", "vault:a/../../sys/seal#x", "vault:a b#c", "vault:a?x=1#c"])
def test_written_wrongly(value):
    with pytest.raises(ConfigError):
        load_config(f'[allow]\nread = ["a"]\nwrite = ["b"]\n[connections.c]\ntype = "postgres"\npassword = "{value}"')
    assert check_launch({"type": "http", "url": "https://x.example", "token": value})


def test_old_and_new_tokens_side_by_side():
    srv = make_server(Store(), A, W, port=0, quiet=True, old={"worker": OLD, "admin": "", "agent": ""})
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}"
    for t in (W, OLD):
        Client(url, t).call("POST", "/v1/worker/claim", {"worker": "w", "connections": ["c"]})
        with pytest.raises(ApiError):                        # an old worker token doesn't become more than that
            Client(url, t).call("GET", "/v1/pipelines")
    srv.shutdown()
    for bad in ({"worker": "short"}, {"worker": A}, {"admin": W}, {"agent": OLD}, {"worker": OLD, "admin": OLD}):
        with pytest.raises(SystemExit):
            make_server(Store(), A, W, port=0, quiet=True, old=bad)
