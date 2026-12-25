"""What a data plane did for one pipeline: each statement, in order, for people who look for a problem.

The SQL holds only what the control table says, and dates. Rows never go in here, and of an error only its kind, because its text can quote data.
"""
import time
from contextlib import contextmanager

MOST, LONG = 80, 8000


class Trace:
    def __init__(self, engine):
        self.engine, self.app, self.step, self.window, self.steps, self.left_out = engine, "", "", (None, None), [], 0

    @contextmanager
    def timed(self, sql):
        """Yields the entry, so the caller can add the warehouse's own id for the query."""
        e, began = {"step": self.step, "sql": str(sql)[:LONG], "ok": True, "seconds": 0, "id": ""}, time.monotonic()
        try:
            yield e
        except BaseException as x:
            e["ok"], e["error"] = False, type(x).__name__
            raise
        finally:
            e["seconds"], e["id"] = round(time.monotonic() - began, 3), str(e["id"] or "")[:200]
            if len(self.steps) < MOST or not e["ok"]:
                self.steps.append(e)
            else:
                self.left_out += 1

    def report(self, p):
        since, until = self.window
        first = p.watermark.split(".")[0] if p.watermark else ""
        reads = [{"table": t, "from": str(since or "") if a == first else "", "to": str(until or "") if a == first and p.load == "append" else "", "by": p.watermark.partition(".")[2] if a == first else ""} for a, t in p.sources.items()]
        return {"engine": self.engine, "app": str(self.app)[:200], "reads": reads, "writes": p.target, "load": p.load, "steps": self.steps, "left_out": self.left_out}


def clean(got):
    """What a control plane keeps of a report. Anything odd is left out; it never stops the result from being saved."""
    if not isinstance(got, dict) or not isinstance(got.get("steps"), list):
        return None
    text = lambda x, n=200: x[:n] if isinstance(x, str) else ""  # noqa: E731
    size = lambda x: x if isinstance(x, (int, float)) and not isinstance(x, bool) and 0 <= x < 1e9 else 0  # noqa: E731
    return {**{k: text(got.get(k)) for k in ("engine", "app", "writes", "load")}, "left_out": size(got.get("left_out")),
            "reads": [{k: text(r.get(k)) for k in ("table", "from", "to", "by")} for r in (got.get("reads") if isinstance(got.get("reads"), list) else [])[:200] if isinstance(r, dict)],
            "steps": [{**{k: text(s.get(k)) for k in ("step", "id", "error")}, "sql": text(s.get("sql"), LONG), "seconds": size(s.get("seconds")), "ok": s.get("ok") is True} for s in got["steps"][:MOST * 2] if isinstance(s, dict)]}


def clean_why(got):
    """PipeHawk's general answer: a title, a cause and what to do. None if it isn't one."""
    if not isinstance(got, dict) or not isinstance(got.get("title"), str) or not got["title"].strip():
        return None
    text = lambda x, n: " ".join(x.split())[:n] if isinstance(x, str) else ""  # noqa: E731
    fix = got.get("fix") if isinstance(got.get("fix"), list) else []
    return {"title": text(got["title"], 200), "cause": text(got.get("cause"), 600), "fix": [text(x, 400) for x in fix[:6] if isinstance(x, str) and x.strip()]}
