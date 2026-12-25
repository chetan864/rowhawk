"""Run one pipeline with an engine. An engine has: newest, stage, check, load and close."""
import datetime as dt
from dataclasses import dataclass

from ..spec import MOMENT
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


def start_of_next_run(p, newest, since, now=lambda: dt.datetime.now(dt.timezone.utc)):
    """Where the next run starts, and a note. One row dated years ahead must not hide every row that comes after it."""
    if newest is None:
        return None, ""
    if not MOMENT.match(newest):
        raise QualityError("watermark_column must be a date or a time, so nothing was loaded")
    text = newest.replace("Z", "+00:00")
    stamp = dt.datetime.fromisoformat(text[:26] if len(text) > 26 and "+" not in text and text.count("-") < 3 else text)
    stamp = stamp.replace(tzinfo=dt.timezone.utc) if stamp.tzinfo is None else stamp
    if stamp <= now() + dt.timedelta(days=1):                # a day of room for time zones
        return newest, ""
    if p.load == "append":
        raise QualityError("a row in the source is dated in the future, and later rows would be missed. Fix its date. Nothing was loaded")
    safe = (now() - dt.timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    return max(safe, since or ""), "A row in the source is dated in the future. Please check it"


def describe(p, engine, most=500):
    """The column names and types of each source, for spotting a source that changed. A problem here never stops a load."""
    out = {}
    for t in sorted(set(p.sources.values())):
        try:
            out[t] = dict(sorted(engine.columns(t).items())[:most])
        except Exception:
            out[t] = {}
    return out


def run_pipeline(p, engine, since=None, before_load=lambda: None):
    rows = 0
    try:
        newest = engine.newest(p) if p.watermark else None
        next_start, note = start_of_next_run(p, newest, since)
        rows = engine.stage(p, since, newest)
        idle = p.watermark and since and rows == 0
        if not idle:
            broken = [kind if kind.startswith("merge_keys") else f"{kind}:{value}"
                      for kind, value in all_checks(p) if engine.check(p, kind, value)]
            if broken:
                raise QualityError("Quality check failed, target not changed: " + ", ".join(broken))
            before_load()
            engine.load(p)
        return Result("OK", rows, next_start or since or "", note or ("Nothing new" if idle else ""))
    except QualityError as e:
        return Result("FAILED", rows, "", str(e), str(e))
    except LostTask as e:
        return Result("LOST", rows, "", str(e), str(e))
    except Exception as e:
        # Database errors often quote the bad value, so the control plane only gets the kind of error.
        return Result("FAILED", rows, "", f"{type(e).__name__}. The full message is in the data plane's log", f"{type(e).__name__}: {e}")
