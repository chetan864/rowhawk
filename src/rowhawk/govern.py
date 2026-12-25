"""Data governance, worked out from the control table.

The catalog says who owns each table and how sensitive each column is. The control table already says where every column
comes from. Together they show where sensitive data goes, and stop it from reaching a table where it doesn't belong.
Only names and labels are kept here, never data.
"""
import csv
import datetime as dt
import html
import io
from dataclasses import dataclass

import sqlglot
from sqlglot import exp

from .spec import NAME, TABLE, ControlError, is_mask

CLASSES = ("public", "internal", "confidential", "restricted")
FIELDS = ("connection", "table", "column", "class", "owner", "purpose")
RANK = {c: i for i, c in enumerate(CLASSES)}
BLOCK, WARN = "block", "warn"


@dataclass(frozen=True)
class Issue:
    level: str
    rule: str
    pipeline: str
    message: str


def parse_catalog(rows):
    """Checks the catalog. A row without a column labels the whole table."""
    out = {}
    for i, raw in enumerate(rows, 1):
        if not isinstance(raw, dict) or set(raw) - set(FIELDS):
            raise ControlError(f"catalog row {i}: the columns are {', '.join(FIELDS)}")
        r = {k: str(raw.get(k) if raw.get(k) is not None else "").strip() for k in FIELDS}
        r["class"] = r["class"].lower()
        at = f"catalog row {i} ({r['table'][:80]}{'.' + r['column'][:80] if r['column'] else ''})"
        if not NAME.match(r["connection"]) or not TABLE.match(r["table"]) or (r["column"] and not NAME.match(r["column"])):
            raise ControlError(f"{at}: write a connection, a table as schema.table, and one column name or nothing")
        if r["class"] and r["class"] not in RANK:
            raise ControlError(f"{at}: class must be one of: {', '.join(CLASSES)}")
        if not r["class"] and not r["owner"]:
            raise ControlError(f"{at}: give it a class, an owner, or both")
        if any(len(r[k]) > 300 for k in FIELDS):
            raise ControlError(f"{at}: keep each cell under 300 characters")
        key = (r["connection"], r["table"].lower(), r["column"].lower())
        if key in out:
            raise ControlError(f"{at}: this is in the catalog twice")
        out[key] = r
    return out


def label(cat, con, table, column=""):
    """The column's own class, or else its table's. An empty answer means nobody has labelled it."""
    for col in ([column.lower()] if column else []) + [""]:
        r = cat.get((con, table.lower(), col))
        if r and r["class"]:
            return r["class"]
    return ""


def owner(cat, con, table):
    r = cat.get((con, table.lower(), ""))
    return r["owner"] if r else ""


def column_sources(p):
    """For each output column: (name, [(table, column)], how it is shown: copied, masked, last 4, counted or totalled)."""
    out = []
    for text, name in p.columns:
        tree = sqlglot.parse_one(text)
        cols = sorted({(p.sources[c.table], c.name) for c in tree.find_all(exp.Column)})
        inner = tree.unnest()
        if is_mask(inner):
            how = "last 4" if len(inner.expressions) > 1 else "masked"
        elif isinstance(inner, exp.Count):
            how = "counted"
        elif inner.find(exp.AggFunc):
            how = "totalled"
        else:
            how = "copied" if isinstance(inner, exp.Column) else "changed"
        out.append((name, cols, how))
    return out


def _flow(p, cat, known):
    def cls(table, col):
        said, came = label(cat, p.connection, table, col), known.get((p.connection, table.lower(), col.lower()), "")
        return max((c for c in (said, came) if c), key=RANK.get, default="")
    for name, sources, how in column_sources(p):
        top = max((c for c in (cls(t, c) for t, c in sources) if c), key=RANK.get, default="")
        carries = ("public" if top else "") if how == "masked" else "internal" if how == "counted" and top in ("confidential", "restricted") else "confidential" if how == "last 4" and top == "restricted" else top
        yield name, sources, how, top, carries


def lineage(pipes, cat, every=()):
    """One line for each output column. The class follows the data from table to table, in any order.

    every holds all pipelines, also the ones that are switched off, because the data that they wrote is still there.
    """
    known, again = {}, True
    while again:                     # a class can only go up, so this ends
        again = False
        for p in [*every, *pipes]:
            for name, _, _, _, carries in _flow(p, cat, known):
                key = (p.connection, p.target.lower(), name.lower())
                if carries and RANK[carries] > RANK.get(known.get(key, ""), -1):
                    known[key], again = carries, True
    return [{"pipeline": p.id, "connection": p.connection, "target": p.target, "column": name, "sources": [f"{t}.{c}" for t, c in sources], "how": how, "source_class": top,
             "carries": carries, "target_class": label(cat, p.connection, p.target, name)} for p in pipes for name, sources, how, top, carries in _flow(p, cat, known)]


def check(pipes, cat, every=()):
    """What is wrong. 'block' stops the pipeline. 'warn' goes in the report."""
    issues = []
    if not cat:
        return issues
    for x in lineage(pipes, cat, every):
        where = f"{x['target']}.{x['column']}"
        if x["carries"] and x["target_class"] and RANK[x["carries"]] > RANK[x["target_class"]]:
            issues.append(Issue(BLOCK, "data in a less protected table", x["pipeline"],
                                f"{where} is labelled {x['target_class']}, but it gets {x['carries']} data from {', '.join(x['sources'])}. Mask it with MASK(...), leave it out, or label the target {x['carries']}"))
        elif not x["target_class"] and x["carries"] in ("confidential", "restricted"):
            issues.append(Issue(WARN, "sensitive data in a table with no label", x["pipeline"], f"{where} gets {x['carries']} data from {', '.join(x['sources'])}. Label it in the catalog"))
    for p in pipes:
        for t in sorted(set(p.sources.values())):
            if not any(k[0] == p.connection and k[1] == t.lower() and r["class"] for k, r in cat.items()) and all(q.target.lower() != t.lower() for q in [*pipes, *every]):
                issues.append(Issue(WARN, "source with no label", p.id, f"nobody has said how sensitive {t} is"))
        if not owner(cat, p.connection, p.target):
            issues.append(Issue(WARN, "no owner", p.id, f"nobody owns {p.target}"))
    return issues


def blocked(pipes, cat, every=()):
    """pipeline -> the first reason that it must not run"""
    out = {}
    for i in check(pipes, cat, every):
        if i.level == BLOCK:
            out.setdefault(i.pipeline, i.message)
    return out


def from_privacyhawk(text, connection, schema=""):
    """Turn PrivacyHawk's data-map.csv into catalog rows. The masked examples in that file are left behind."""
    rows, skipped = {}, []
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")))
    if not {"table", "column", "sensitivity", "what"} <= set(reader.fieldnames or []):
        raise ControlError("this isn't PrivacyHawk's data-map.csv")
    for r in reader:
        table = (r["table"] or "").rsplit(":", 1)[-1]
        parts = [x for x in table.split(".") if x]
        table = ".".join(parts[-2:]) if len(parts) > 1 else f"{schema}.{table}"
        level = {"high": "restricted", "medium": "confidential", "low": "internal"}.get((r["sensitivity"] or "").lower())
        if not level or not TABLE.match(table) or not NAME.match(r["column"] or ""):
            skipped.append(f"{r['table']}.{r['column']}")
            continue
        old = rows.get((table.lower(), r["column"].lower()))
        if not old or RANK[level] > RANK[old["class"]]:
            rows[(table.lower(), r["column"].lower())] = {"connection": connection, "table": table, "column": r["column"], "class": level, "owner": "", "purpose": f"{r['what']} (found by PrivacyHawk)"[:300]}
    return list(rows.values()), skipped


def write_csv(rows):
    out = io.StringIO()
    w = csv.DictWriter(out, FIELDS, lineterminator="\n")
    w.writeheader()
    for r in rows:             # a cell that starts with = + - @ could run as a formula in a spreadsheet
        w.writerow({k: "'" + str(r.get(k, "")) if str(r.get(k, ""))[:1] in tuple("=+-@\t\r") else r.get(k, "") for k in FIELDS})
    return out.getvalue()


def report(pipes, cat, changes=(), when=None, every=()):
    """One HTML page for an auditor. It has no scripts and loads nothing from the internet."""
    e = lambda x: html.escape(str(x))
    lines, issues = lineage(pipes, cat, every), check(pipes, cat, every)
    stop = [i for i in issues if i.level == BLOCK]
    chip = lambda c: f'<span class="c {e(c) or "none"}">{e(c) or "no label"}</span>'

    def tbl(head, rows, none):
        if not rows:
            return f"<p>{none}</p>"
        return '<div class="t"><table><thead><tr>' + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>" + "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + "</tbody></table></div>"
    sens = [x for x in lines if x["source_class"] in ("confidential", "restricted")]
    verdict = f"{len(stop)} column{'s go' if len(stop) > 1 else ' goes'} to a table with a lower label. Those pipelines are stopped." if stop else "No column goes to a table with a lower label." if cat else "There is no catalog yet, so nothing could be checked."
    when = when or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>Data governance report</title><style>:root{{color-scheme:light dark;--bg:light-dark(#fbfcfd,#11151d);--ink:light-dark(#1b2230,#e9edf4);--mid:light-dark(#505c70,#a5b0c2);--line:light-dark(#d9dfe8,#2f3848)}}
body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}}main{{max-width:1100px;margin:auto;padding:36px 20px 60px}}h1{{margin:0 0 6px;font-size:32px;letter-spacing:-.02em}}h2{{margin:36px 0 8px;font-size:22px}}p{{max-width:75ch;margin:0 0 10px}}.m{{color:var(--mid)}}
.v{{font-size:20px;border:2px solid;border-radius:10px;padding:14px 18px;margin:18px 0;max-width:none}}.v.bad{{color:light-dark(#a3231b,#ff9d94)}}.v.ok{{color:light-dark(#1a6b43,#79d6a4)}}.t{{overflow-x:auto}}table{{border-collapse:collapse;width:100%;min-width:680px}}th,td{{text-align:left;padding:8px 12px 8px 0;border-bottom:1px solid var(--line);vertical-align:top;overflow-wrap:break-word}}td:first-child{{min-width:84px}}th{{color:var(--mid);font-size:14px}}
.c{{display:inline-block;padding:1px 9px;border-radius:99px;border:1px solid;font-size:14px;white-space:nowrap}}.restricted{{color:light-dark(#a3231b,#ff9d94)}}.confidential{{color:light-dark(#8a4b00,#f2bd6b)}}.internal{{color:light-dark(#3b4fa0,#a9b8ff)}}.public,.none{{color:var(--mid)}}@media print{{main{{padding:0}}}}</style></head><body><main>
<h1>Data governance report</h1><p class="m">Made by RowHawk on {e(when)}. It holds names and labels, not data.</p><p class="v {'bad' if stop or not cat else 'ok'}">{e(verdict)}</p>
<h2>What needs attention</h2>{tbl(["Level", "Pipeline", "What", "Details"], [("<b>Stopped</b>" if i.level == BLOCK else "Check", e(i.pipeline), e(i.rule), e(i.message)) for i in sorted(issues, key=lambda i: i.level)], "Nothing.")}
<h2>Where sensitive data goes</h2>{tbl(["From", "Its label", "To", "How", "Label there"], [(e(", ".join(x["sources"])), chip(x["source_class"]), e(f"{x['target']}.{x['column']}"), e(x["how"]), chip(x["target_class"])) for x in sens], "No confidential or restricted column is read by a pipeline.")}
<h2>Every column, and where it comes from</h2>{tbl(["Pipeline", "Column", "Comes from", "How", "Label"], [(e(x["pipeline"]), e(f"{x['target']}.{x['column']}"), e(", ".join(x["sources"]) or "a fixed value"), e(x["how"]), chip(x["target_class"])) for x in lines], "There is no active pipeline.")}
<h2>Catalog</h2>{tbl(["Connection", "Table", "Column", "Label", "Owner", "Why it is kept"], [(e(r["connection"]), e(r["table"]), e(r["column"] or "whole table"), chip(r["class"]), e(r["owner"]), e(r["purpose"])) for _, r in sorted(cat.items())], "Empty.")}
<h2>Who changed what</h2>{tbl(["When (UTC)", "Who", "What"], [(e(c["changed_at"]), e(c["changed_by"]), e(c["what"])) for c in changes], "Make this report from the control plane to see the changes.")}
<h2>What this report does not cover</h2><p>It covers the pipelines in RowHawk's control table only. Other jobs, manual queries and exports are not seen. Joins and filters can use a sensitive column without copying it, and are not listed. The labels are as good as the people or the scan that made them. This is a working record, not legal advice or proof of compliance.</p></main></body></html>"""
