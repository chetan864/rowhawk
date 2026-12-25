"""Run one pipeline with an engine. An engine has: newest, stage, check, load and close."""
from dataclasses import dataclass

from ..sqlgen import all_checks


@dataclass
class Result:
    status: str
    rows: int = 0
    watermark: str = ""
    message: str = ""        # goes to the control plane, so it never holds data
    detail: str = ""         # stays in the data plane's own log
    seconds: float = 0
    cost: float = 0          # an estimate: time x the price per hour in the data plane's settings


class QualityError(Exception):
    pass


class LostTask(Exception):
    """The control plane gave up on this task, so we must not load."""


def run_pipeline(p, engine, since=None, before_load=lambda: None):
    rows = 0
    try:
        newest = engine.newest(p) if p.watermark else None
        rows = engine.stage(p, since, newest)
        idle = p.watermark and since and rows == 0
        if not idle:
            broken = [kind if kind.startswith("merge_keys") else f"{kind}:{value}"
                      for kind, value in all_checks(p) if engine.check(p, kind, value)]
            if broken:
                raise QualityError("Quality check failed, target not changed: " + ", ".join(broken))
            before_load()
            engine.load(p)
        return Result("OK", rows, newest or since or "", "Nothing new" if idle else "")
    except QualityError as e:
        return Result("FAILED", rows, "", str(e), str(e))
    except LostTask as e:
        return Result("LOST", rows, "", str(e), str(e))
    except Exception as e:
        # Database errors often quote the bad value, so the control plane only gets the kind of error.
        return Result("FAILED", rows, "", f"{type(e).__name__}. The full message is in the data plane's log", f"{type(e).__name__}: {e}")
