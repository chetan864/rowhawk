"""Add-ons plug in from outside; the core never names one."""
import json
import threading
import urllib.request

from test_planes import ADMIN, WORK

from rowhawk import cli, plugins
from rowhawk.client import ApiError, Client
from rowhawk.control.server import SENDS, make_server, openapi
from rowhawk.control.store import Store


def test_an_extension_adds_calls_and_pages():
    started = []
    ext = plugins.Extension(routes=[("GET", "/v1/x/things", "admin", "Things", lambda s, a, b: {"n": 1})], pages={"/x": ("<p>hi", "default-src 'none'")}, start=lambda: started.append(1))
    srv = make_server(Store(), ADMIN, WORK, port=0, quiet=True, extensions=[ext])
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}"
    try:
        assert started and Client(url, ADMIN).call("GET", "/v1/x/things") == {"n": 1}
        try:
            Client(url, WORK).call("GET", "/v1/x/things")
            raise AssertionError("the worker token must not open an admin call")
        except ApiError as e:
            assert e.status == 403
        with urllib.request.urlopen(url + "/x") as r:
            assert r.read() == b"<p>hi" and r.headers["Content-Security-Policy"] == "default-src 'none'" and r.headers["X-Frame-Options"] == "DENY"
        assert "/v1/x/things" in json.load(urllib.request.urlopen(url + "/openapi.json"))["paths"]
        assert "/v1/x/things" not in openapi()["paths"] and "GET /v1/x/things" not in SENDS
    finally:
        srv.shutdown()


def test_a_broken_add_on_stops_nothing(monkeypatch, capsys):
    class Bad:
        name = "bad"

        def load(self):
            raise RuntimeError("no")
    monkeypatch.setattr(plugins, "entry_points", lambda group: [Bad()])
    assert cli.main(["token"]) == 0 and "'bad' could not start" in capsys.readouterr().err


def test_workers_describe_sources_only_when_asked(lab):
    heard = []
    lab.store.watchers.append(heard.append)
    assert lab.run() and heard[-1]["sources"] == {}
    lab.store.want_sources = True
    assert lab.run(reload=True)
    got = heard[-1]["sources"]
    assert set(got) == {"raw.orders", "raw.customers", "raw.products"} and set(got["raw.orders"]) >= {"order_id", "updated_at"} and all(got["raw.orders"].values())
    assert "ASHA" not in str(got).upper()


def test_a_load_that_breaks_still_describes_its_sources(lab):
    heard = []
    lab.store.watchers += [heard.append, lambda r: 1 / 0]          # a watcher that fails changes nothing
    lab.store.want_sources = True
    assert not lab.run(select_columns="o.order_id; o.gone AS gone; o.updated_at") and heard[-1]["status"] == "FAILED" and "order_id" in heard[-1]["sources"]["raw.orders"]
