"""Run one pipeline with an engine. An engine has: newest, mark, stage, check, load and close."""
import datetime as dt
import json
import re
from dataclasses import dataclass

from ..spec import MOMENT
from ..sqlgen import all_checks, start_point
from ..trace import Trace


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


def _type(text):
    """An ENUM's type lists its values, and those are data. Only the word enum is kept."""
    return re.sub(r"enum\s*\([?,\s]*\)", "enum", re.sub(r"'(?:[^']|'')*'", "?", str(text)), flags=re.I)[:100]


def _used(p, alias):
    texts = [e for e, _ in p.columns] + [j.on for j in p.joins] + [p.where, p.watermark, p.delete_when]
    return {c.lower() for t in texts for c in re.findall(rf"\b{re.escape(alias)}\.(\w+)", t, re.I)}


def describe(p, engine, most=2000, room=400_000):
    """The column names and types of each source, for spotting a source that changed. A problem here never stops a load.

    A source that can't be described safely is sent empty: too many columns, or a CSV file without a header line, whose
    first row of data would look like column names.
    """
    out = {}
    for alias, t in sorted(p.sources.items(), key=lambda x: x[1]):
        try:
            cols = {str(c)[:200]: _type(k) for c, k in sorted(engine.columns(t).items())}
            if getattr(engine, "raw_format", "") == "csv" and not _used(p, alias) & {c.lower() for c in cols}:
                cols = {}
            size = len(json.dumps(cols))
            if len(cols) > most or size > room:
                cols = {}
            else:
                room -= size
            out[t] = cols or out.get(t, {})
        except Exception:
            out.setdefault(t, {})
    return out


def run_pipeline(p, engine, since=None, before_load=lambda: None):
    rows, trace = 0, getattr(engine, "trace", None) or Trace("")
    try:
        trace.step = "start point"
        if p.load == "append":                               # the target itself knows best what it holds, so no row is added twice
            loaded = engine.mark(p)
            since = max(x for x in (since, loaded) if x) if since or loaded else None
        newest = engine.newest(p) if p.watermark else None
        next_start, note = start_of_next_run(p, newest, since)
        trace.step, trace.window = "read", (start_point(p, since), newest)
        rows = engine.stage(p, since, newest)
        trace.step = "check"
        idle = p.watermark and since and rows == 0
        if not idle:
            broken = [kind if kind.startswith("merge_keys") else f"{kind}:{value}"
                      for kind, value in all_checks(p) if engine.check(p, kind, value)]
            if broken:
                raise QualityError("Quality check failed, target not changed: " + ", ".join(broken))
            before_load()
            trace.step = "write"
            engine.load(p, next_start if p.load == "append" else None)
        return Result("OK", rows, next_start or since or "", note or ("Nothing new" if idle else ""))
    except QualityError as e:
        return Result("FAILED", rows, "", str(e), str(e))
    except LostTask as e:
        return Result("LOST", rows, "", str(e), str(e))
    except Exception as e:
        # Database errors often quote the bad value, so the control plane only gets the kind of error.
        return Result("FAILED", rows, "", f"{type(e).__name__}. The full message is in the data plane's log", f"{type(e).__name__}: {e}")
