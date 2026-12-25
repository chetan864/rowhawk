"""Talks to the control plane over HTTPS. Used by the data plane and by the command line."""
import json
import os
import urllib.error
import urllib.parse
import urllib.request


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None                      # a redirect would send the token to another address


class Client:
    def __init__(self, url, token):
        u = urllib.parse.urlparse(url)
        if u.scheme != "https" and u.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ApiError(0, "Use an https:// address for the control plane, because the token travels with each call")
        if not token:
            raise ApiError(0, "No token. Set ROWHAWK_TOKEN")
        self.url, self.token = url.rstrip("/"), token
        self.opener = urllib.request.build_opener(_NoRedirect)

    @classmethod
    def from_env(cls, url=None):
        return cls(url or os.environ.get("ROWHAWK_URL", "http://127.0.0.1:8080"), os.environ.get("ROWHAWK_TOKEN", ""))

    def call(self, method, path, body=None):
        req = urllib.request.Request(self.url + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
        try:
            with self.opener.open(req, timeout=30) as r:
                got = json.loads(r.read() or b"{}")
                if r.status == 202:                      # nothing is wrong, but it isn't done yet: it waits for an approval
                    raise ApiError(202, got.get("message", "This is waiting for an approval"))
                return got
        except urllib.error.HTTPError as e:
            try:
                msg = json.loads(e.read())["error"]
            except Exception:
                msg = f"The control plane answered {e.code}"
            raise ApiError(e.code, msg) from None

    # ---- the only calls the data plane makes
    def claim(self, worker, connections):
        return self.call("POST", "/v1/worker/claim", {"worker": worker, "connections": connections})

    def waiting(self, connections):
        return self.call("POST", "/v1/worker/waiting", {"connections": connections})["waiting"]

    def _yes(self, path, body):
        try:
            self.call("POST", path, body)
            return True
        except ApiError as e:
            if e.status == 409:
                return False
            raise

    def heartbeat(self, task_id, lease):
        return self._yes(f"/v1/worker/tasks/{task_id}/heartbeat", {"lease": lease})

    def report(self, task_id, lease, body):
        return self._yes(f"/v1/worker/tasks/{task_id}/report", {"lease": lease, **body})
