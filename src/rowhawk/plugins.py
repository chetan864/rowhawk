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


def load():
    found = []
    for ep in sorted(entry_points(group="rowhawk.plugins"), key=lambda e: e.name):
        try:
            found.append(ep.load())
        except Exception as e:                      # a broken add-on must never stop the pipelines
            print(f"The add-on '{ep.name}' could not start: {type(e).__name__}: {e}", file=sys.stderr)
    return found
