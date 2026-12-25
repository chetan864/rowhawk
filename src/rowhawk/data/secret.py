"""Where passwords come from. Settings name a place, never the password itself, and the place is read again for each pipeline,
so a password that was changed there is used from the next pipeline on, without a restart.

env:NAME                an environment variable
file:/path              a file that Vault Agent, Kubernetes or a cloud's secret manager keeps up to date
vault:path#field        HashiCorp Vault itself, for example vault:secret/data/warehouse#password
"""
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

KINDS = ("env:", "file:", "vault:")
VAULT = re.compile(r"vault:([\w][\w./-]*)#([\w.-]+)")
_kept, _lock = {}, threading.Lock()


class SecretError(ValueError):
    """The message never holds a secret."""


def is_place(value):
    return str(value).startswith(KINDS)


def problem(value):
    """What is wrong with how a place is written, or nothing. Nothing is read."""
    if str(value).startswith("vault:") and (not VAULT.fullmatch(value) or ".." in value):
        return "write it as vault:PATH#FIELD, for example vault:secret/data/warehouse#password"
    return ""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


def _file(path):
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read(65537)
    except (OSError, UnicodeDecodeError) as e:
        raise SecretError(f"The file {path} can't be read: {type(e).__name__}") from None
    text = text.rstrip("\r\n")
    if not text or len(text) > 65536:
        raise SecretError(f"The file {path} is empty or too big")
    return text


def _ask_vault(path):
    addr, ns = os.environ.get("VAULT_ADDR", "").rstrip("/"), os.environ.get("VAULT_NAMESPACE", "")
    u = urllib.parse.urlparse(addr)
    if not u.hostname or u.scheme != "https" and not (u.scheme == "http" and u.hostname in ("localhost", "127.0.0.1", "::1")):
        raise SecretError("Set VAULT_ADDR to your Vault's address. It must start with https://")
    token = _file(os.environ["VAULT_TOKEN_FILE"]) if os.environ.get("VAULT_TOKEN_FILE") else os.environ.get("VAULT_TOKEN", "")
    if not token:
        raise SecretError("Set VAULT_TOKEN_FILE to the file that Vault Agent keeps, or VAULT_TOKEN")
    req = urllib.request.Request(f"{addr}/v1/{path}", headers={"X-Vault-Token": token, "X-Vault-Request": "true", **({"X-Vault-Namespace": ns} if ns else {})})
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=10) as r:
            got = json.loads(r.read(1_000_000))
    except urllib.error.HTTPError as e:
        why = {403: "it refused this token. Check that the token is still valid and may read this path",
               404: "there is nothing at this path. With version 2 of the key/value store, the path has data/ after the store's name"}.get(e.code, f"it answered {e.code}")
        raise SecretError(f"Vault, {path}: {why}") from None
    except (OSError, ValueError) as e:
        raise SecretError(f"Vault can't be reached: {type(e).__name__}") from None
    data = got.get("data") if isinstance(got, dict) else None
    if isinstance(data, dict) and isinstance(data.get("data"), dict) and "metadata" in data:
        data = data["data"]                                  # version 2 of the key/value store
    return (data if isinstance(data, dict) else {}), (got if isinstance(got, dict) else {})


def _vault(path, clock=time.monotonic):
    """A login that Vault makes for us (a lease) is used again for half of its life. Everything else is asked for each time."""
    with _lock:
        have = _kept.get(path)
        if have and have[0] > clock():
            return have[1]
        data, got = _ask_vault(path)
        _kept.pop(path, None)
        if got.get("lease_id") and isinstance(got.get("lease_duration"), int) and got["lease_duration"] > 0:
            _kept[path] = (clock() + got["lease_duration"] / 2, data)
        return data


def read(value, seen=None):
    """seen keeps what one connection has read, so a user name and its password always come from the same answer."""
    value, seen = str(value), {} if seen is None else seen
    if value.startswith("env:"):
        if not os.environ.get(value[4:]):
            raise SecretError(f"The environment variable {value[4:]} is not set")
        return os.environ[value[4:]]
    if value.startswith("file:"):
        return _file(value[5:])
    if problem(value):
        raise SecretError(problem(value))
    path, field = VAULT.fullmatch(value).groups()
    if path not in seen:
        seen[path] = _vault(path)
    if seen[path].get(field) in (None, ""):
        raise SecretError(f"Vault, {path}: there is no field {field}")
    return str(seen[path][field])
