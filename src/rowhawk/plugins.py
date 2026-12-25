"""Add-ons. A package that has an entry point in the group "rowhawk.plugins" can add to RowHawk without changing it.

The entry point is an object with any of these:
  commands(add)         more commands; add(name, function, about) returns the argparse parser of the new command
  control(store, env)   more for the control plane; returns an Extension

An add-on runs with the same rights as RowHawk, so install only ones that you trust. A data plane never uses one.
"""
import sys
from dataclasses import dataclass, field
from importlib.metadata import entry_points


@dataclass
class Extension:
    routes: list = field(default_factory=list)      # the same shape as control.server.ROUTES
    sends: dict = field(default_factory=dict)       # the same shape as control.server.SENDS
    pages: dict = field(default_factory=dict)       # path: (html, content security policy). Open to anyone, so never put data in one
    start: object = None                            # called once, when the server starts
    # For people with their own sign-in. A person is an object with a name and may(method, path): None, or why not.
    sign_in: object = None                          # sign_in(token): the person, or None if this add-on doesn't know the token
    before: object = None                           # before(person, method, path, args, body), after the checks and before the call. May change body or raise Refused
    after: object = None                            # after(person, method, path, args, body, answer), only for calls that change something
    raw: dict = field(default_factory=dict)         # "GET /path": fn(headers, query, body) returns (status, headers, bytes). No token is checked, so check it yourself


def load():
    found = []
    for ep in sorted(entry_points(group="rowhawk.plugins"), key=lambda e: e.name):
        try:
            found.append(ep.load())
        except (Exception, SystemExit) as e:        # a broken add-on must never stop the pipelines
            _say(ep.name, e)
    return found


def _say(name, e):
    kind = type(e).__name__ + ": " if isinstance(e, BaseException) else ""
    print(f"The add-on '{name}' could not start: {kind}{e}", file=sys.stderr)


def ask(plug, hook, *args):
    """Call one hook of an add-on. If it breaks, say so and go on without it."""
    try:
        return getattr(plug, hook)(*args) if hasattr(plug, hook) else None
    except SystemExit:
        if hook == "control":                       # a wrong setting: say it and don't start, so that nobody works without the add-on's checks unnoticed
            raise
        _say(getattr(plug, "__name__", type(plug).__name__), "it stopped by itself")
    except Exception as e:
        _say(getattr(plug, "__name__", type(plug).__name__), e)
