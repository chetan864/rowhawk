"""One row of the control table, checked.

A row holds pieces of SQL, so it is treated as untrusted. Each piece is parsed, and only plain expressions on the row's
own sources are allowed. The control plane checks a row when it is saved, and the data plane checks it again before it runs.
"""
import collections
import csv
import functools
import hashlib
import io
import json
import re
from dataclasses import dataclass

import sqlglot
from sqlglot import exp

FIELDS = ("pipeline_id", "mode", "connection", "sources", "join_condition", "filter_condition", "select_columns", "target",
          "load_type", "merge_keys", "watermark_column", "lookback_minutes", "delete_condition", "quality_checks",
          "run_order", "active")
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,99}\Z")
TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,99}\.[A-Za-z_][A-Za-z0-9_]{0,99}\Z")
CHECKS = {"not_null", "unique", "min_rows"}
DELETED = "rowhawk_deleted"
FUNCTIONS = (exp.Sum, exp.Count, exp.Avg, exp.Min, exp.Max, exp.Coalesce, exp.Upper, exp.Lower, exp.Trim,
             exp.Round, exp.Abs, exp.Cast, exp.Case, exp.If, exp.Concat)
PARTS = (exp.Column, exp.Identifier, exp.Literal, exp.Null, exp.Boolean, exp.Alias, exp.Paren, exp.And, exp.Or, exp.Not, exp.EQ, exp.NEQ, exp.GT, exp.GTE,
         exp.LT, exp.LTE, exp.Is, exp.In, exp.Between, exp.Like, exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.Neg, exp.DPipe, exp.Distinct,
         exp.DataType, exp.DataTypeParam)
_T = exp.DataType.Type
TYPES = {_T.INT, _T.BIGINT, _T.SMALLINT, _T.DECIMAL, _T.DOUBLE, _T.FLOAT, _T.VARCHAR, _T.TEXT, _T.BOOLEAN, _T.DATE, _T.TIMESTAMP, _T.TIMESTAMPTZ}
# Words that at least one engine refuses as a plain name.
RESERVED = set("""all alter analyse analyze and any array as asc asymmetric authorization between binary both by case cast check collate column connect constraint create cross cube current
 current_date current_role current_time current_timestamp current_user default deferrable delete desc describe distinct do drop else end end_exec enum except exclude exists explain extract false
 fetch following for foreign freeze from full grant group grouping groups hash having if ignore ilike in increment initially inner insert intersect interval into is isnull join lateral leading left
 like limit localtime localtimestamp lookup merge minus natural new no not notnull null nulls of off offset old on only open or order outer over overlaps partition placing preceding primary proto
 qualify range recursive references regexp respect returning revoke right rlike rollup row rows sample select session_user set similar snapshot some start struct symmetric sysdate table tablesample
 tag then to top trailing treat trigger true unbounded union unique unnest unpivot update user using values variadic verbose when whenever where window with within""".split())
MOMENT = re.compile(r"\d{4}-\d\d-\d\d([ T]\d\d:\d\d(:\d\d(\.\d{1,9})?)?( ?[+-]\d\d(:?\d\d)?|Z)?)?\Z")


class ControlError(ValueError):
    """A control row is wrong. The message says which pipeline and which column to fix."""


@dataclass(frozen=True)
class Join:
    kind: str
    alias: str
    on: str


@dataclass(frozen=True)
class Pipeline:
    id: str
    mode: str
    connection: str
    sources: dict           # alias -> schema.table; the first one drives the join
    joins: tuple
    where: str
    columns: tuple          # (expression, output name)
    target: str
    load: str
    keys: tuple
    watermark: str
    lookback: int
    delete_when: str
    checks: tuple
    order: int
    latest: bool = False    # merge_latest: of the rows with the same keys, only the newest counts

    @property
    def names(self):
        return [n for _, n in self.columns]

    @property
    def group_by(self):
        parsed = [sqlglot.parse_one(e) for e, _ in self.columns]
        if not any(p.find(exp.AggFunc) for p in parsed):
            return []
        return [e for (e, _), p in zip(self.columns, parsed) if not p.find(exp.AggFunc)]

    @property
    def fingerprint(self):
        """The start point of the last run counts only while this stays the same.

        If a merge changes, everything is read again, which is safe. An append would repeat rows, so only its target
        and watermark count.
        """
        parts = [self.connection, self.target, self.load, self.watermark]
        if self.load == "merge":
            parts += [self.sources, [(j.kind, j.alias, j.on) for j in self.joins], self.where, self.columns, self.keys, self.delete_when] + (["latest"] if self.latest else [])
        return hashlib.sha256(json.dumps(parts).encode()).hexdigest()[:16]


def _split(text, sep=";"):
    """Splits on the sign, but not inside quotes."""
    return [x.strip() for x in re.findall(r"(?:'(?:[^']|'')*'|[^" + re.escape(sep) + r"])+", text or "") if x.strip()]


def plain_name(name):
    return bool(NAME.match(name or "")) and name.lower() not in RESERVED


def is_mask(node):
    return isinstance(node, exp.Anonymous) and node.name.upper() == "MASK"


def unmask(tree):
    """MASK(x) becomes **** and MASK(x, 4) keeps the last 4 characters of a value with 8 or more."""
    def swap(node):
        if not is_mask(node):
            return node
        x = node.expressions[0].sql()
        long = f"WHEN LENGTH(CAST({x} AS VARCHAR)) >= 8 THEN CONCAT('****', RIGHT(CAST({x} AS VARCHAR), 4)) " if len(node.expressions) > 1 else ""
        return sqlglot.parse_one(f"CASE WHEN {x} IS NULL THEN NULL {long}ELSE '****' END")
    return tree.transform(swap)


def _outside_quotes(text):
    return re.sub(r"'(?:[^']|'')*'", "''", text)


def _expression(text, where, aliases, masks=False):
    """Allows only what is on the list. Everything else is refused, including things that nobody has thought of yet."""
    if re.search(r'[$\\`"\x00-\x1f\x7f]', text):
        raise ControlError(f"{where}: $, backslashes, backticks, double quotes and line breaks are not allowed: {text}")
    plain = _outside_quotes(text)
    if "'" in plain.replace("''", ""):
        raise ControlError(f"{where}: a quote is not closed: {text}")
    if any(x in plain for x in (";", "--", "/*", "#", "@", "?", ":", "{", "[")):
        raise ControlError(f"{where}: comments and the signs ; # @ ? : {{ [ are not allowed outside quotes: {text}")
    try:
        parts = sqlglot.parse(text)
    except (sqlglot.errors.SqlglotError, RecursionError):
        raise ControlError(f"{where}: this is not a valid expression: {text}") from None
    if len(parts) != 1 or parts[0] is None:
        raise ControlError(f"{where}: write one expression: {text}")
    tree = parts[0]
    for node in tree.walk():
        if masks and is_mask(node):
            a = node.expressions
            top = node.parent is None or (isinstance(node.parent, exp.Alias) and node.parent.parent is None)
            if not (top and len(a) in (1, 2) and isinstance(a[0], exp.Column) and (len(a) == 1 or a[1].sql() == "4")):
                raise ControlError(f"{where}: write MASK(o.card) or MASK(o.card, 4), on its own: {text}")
            continue
        if isinstance(node, exp.Star) and isinstance(node.parent, exp.Count):
            continue
        if isinstance(node, exp.Func) and type(node) not in FUNCTIONS and type(node) not in PARTS:
            raise ControlError(f"{where}: this function is not on the allowed list: {node.sql()}")
        if type(node) not in FUNCTIONS and type(node) not in PARTS:
            raise ControlError(f"{where}: this is not allowed in a control row: {node.sql()[:80] or text[:80]}")
        if isinstance(node, exp.Alias) and (not masks or node.parent):
            raise ControlError(f"{where}: AS belongs only at the end of a select column: {text}")
        if isinstance(node, exp.Binary) and (node.this is None or node.expression is None):
            raise ControlError(f"{where}: this is not a valid expression: {text}")
        if isinstance(node, exp.Column) and (node.table not in aliases or node.args.get("db") or isinstance(node.this, exp.Star)):
            raise ControlError(f"{where}: write the source before the column, for example o.order_id: {node.sql()}")
        if isinstance(node, exp.Identifier) and not NAME.match(node.name):
            raise ControlError(f"{where}: names may have letters, numbers and _ only: {node.name[:80]}")
        if isinstance(node, exp.DataType) and node.this not in TYPES:
            raise ControlError(f"{where}: CAST to one of INT, BIGINT, DECIMAL, DOUBLE, VARCHAR, BOOLEAN, DATE or TIMESTAMP: {node.sql()}")
    return tree


def _whole(row, col, at, default):
    text = str(row.get(col) or "").strip()
    if not text:
        return default
    if not re.fullmatch(r"[0-9]{1,7}", text):
        raise ControlError(f"{at(col)}: use a whole number")
    return int(text)


def parse_row(raw):
    if not isinstance(raw, dict):
        raise ControlError("a control row must be a set of named columns")
    unknown = sorted(str(k) for k in raw if k not in FIELDS)
    if unknown:
        raise ControlError(f"these columns are not known: {', '.join(unknown)[:200]}")
    return _parsed(tuple(str(raw.get(k) if raw.get(k) is not None else "").strip() for k in FIELDS))


@functools.lru_cache(maxsize=8192)                   # the control plane reads its whole table each time a run starts
def _parsed(values):
    row = dict(zip(FIELDS, values))
    if any(len(v) > 20000 for v in row.values()):
        raise ControlError("one column is too long (the limit is 20,000 characters)")
    pid = row["pipeline_id"]
    if not NAME.match(pid):
        raise ControlError(f"pipeline_id must be a simple name, such as sales_fact: {pid[:60]!r}")

    def at(col):
        return f"pipeline '{pid}', {col}"

    mode = row["mode"].upper()
    if mode not in ("ETL", "ELT"):
        raise ControlError(f"{at('mode')}: use ETL or ELT")
    if not NAME.match(row["connection"]):
        raise ControlError(f"{at('connection')}: write the name of a connection in the data plane's settings")
    sources = {}
    for item in _split(row["sources"]):
        alias, _, table = (x.strip() for x in item.partition("="))
        if not plain_name(alias) or not TABLE.match(table) or alias.lower() in {x.lower() for x in sources}:
            raise ControlError(f"{at('sources')}: write alias=schema.table, each alias once, and no SQL word such as order as an alias: {item}")
        sources[alias] = table
    if not sources:
        raise ControlError(f"{at('sources')}: at least one source is needed")

    joins, seen = [], {next(iter(sources))}
    for item in _split(row["join_condition"], "|"):
        head, _, on = item.partition(":")
        words = head.split()
        kind, alias = ("inner", words[0]) if len(words) == 1 else (words[0].lower(), words[1]) if len(words) == 2 else ("", "")
        if kind not in ("inner", "left") or alias not in sources or alias in seen:
            raise ControlError(f"{at('join_condition')}: write 'c: o.id = c.id' or 'left c: o.id = c.id': {item}")
        seen.add(alias)
        tree = _expression(on.strip(), at("join_condition"), seen)
        must = list(tree.flatten()) if isinstance(tree, exp.And) else [tree]     # an OR would let every row through
        used = [{c.table for c in m.find_all(exp.Column)} for m in must if isinstance(m.unnest(), exp.EQ)]
        if not any(alias in u and len(u) > 1 for u in used):
            raise ControlError(f"{at('join_condition')}: match '{alias}' to another source with '=', or every row joins every row")
        joins.append(Join(kind, alias, tree.sql()))
    if seen != set(sources):
        raise ControlError(f"{at('join_condition')}: no join is given for: {', '.join(sorted(set(sources) - seen))}")

    where = _expression(row["filter_condition"], at("filter_condition"), sources).sql() if row["filter_condition"] else ""
    columns, aggregates = [], False
    for item in _split(row["select_columns"]):
        tree = _expression(item, at("select_columns"), sources, masks=True)
        name = tree.alias_or_name
        if name and NAME.match(name) and name.lower() in RESERVED:
            raise ControlError(f"{at('select_columns')}: '{name}' is an SQL word, so some databases refuse it as a column name. Use another name with AS: {item}")
        if not NAME.match(name or "") or name.lower() in (DELETED, "rowhawk_at", "rowhawk_rank"):
            raise ControlError(f"{at('select_columns')}: give this a simple name with AS: {item}")
        aggregates = aggregates or bool(tree.find(exp.AggFunc))
        columns.append(((tree.this if isinstance(tree, exp.Alias) else tree).sql(), name))
    names = [n for _, n in columns]
    if not names or len({n.lower() for n in names}) != len(names):
        raise ControlError(f"{at('select_columns')}: each output column needs its own name")

    target = row["target"]
    if not TABLE.match(target) or target.lower() in {t.lower() for t in sources.values()}:
        raise ControlError(f"{at('target')}: write schema.table, and not one of the sources")
    load = row["load_type"].lower()
    latest = load == "merge_latest"
    load = "merge" if latest else load
    if load not in ("full", "append", "merge"):
        raise ControlError(f"{at('load_type')}: use full, append, merge or merge_latest")
    keys = tuple(_split(row["merge_keys"]))
    if (load == "merge") != bool(keys) or not set(keys) <= set(names):
        raise ControlError(f"{at('merge_keys')}: a merge needs keys that are in select_columns; other loads leave this empty")
    if any(n in keys and is_mask(sqlglot.parse_one(x)) for x, n in columns):
        raise ControlError(f"{at('merge_keys')}: a masked column can't be a key, because different rows would look the same")
    mark = row["watermark_column"]
    if mark:
        tree = _expression(mark, at("watermark_column"), sources)
        if not isinstance(tree, exp.Column):
            raise ControlError(f"{at('watermark_column')}: write one date or time column, for example o.updated_at")
        if load == "full":
            raise ControlError(f"{at('watermark_column')}: a full load replaces the target, so it can't read only new rows")
        if aggregates:
            raise ControlError(f"{at('watermark_column')}: a total made from only the new rows would be wrong. Use a full load for totals")
        mark = tree.sql()
    if load == "append" and not mark:
        raise ControlError(f"{at('watermark_column')}: an append needs it, or a second run would add the same rows again")
    if latest and not mark:
        raise ControlError(f"{at('watermark_column')}: merge_latest needs it, to know which row is the newest")
    lookback = _whole(row, "lookback_minutes", at, 0)
    if lookback and not (load == "merge" and mark):
        raise ControlError(f"{at('lookback_minutes')}: only a merge with a watermark can read earlier rows again safely")
    gone = _expression(row["delete_condition"], at("delete_condition"), sources).sql() if row["delete_condition"] else ""
    if gone and (load != "merge" or aggregates):
        raise ControlError(f"{at('delete_condition')}: only a merge without totals can remove rows")
    checks = []
    for item in _split(row["quality_checks"]):
        kind, _, value = (x.strip() for x in item.partition(":"))
        if kind not in CHECKS or (value not in names if kind != "min_rows" else not re.fullmatch(r"\d{1,12}", value)):
            raise ControlError(f"{at('quality_checks')}: use not_null:column, unique:column or min_rows:number: {item}")
        checks.append((kind, value))
    if row["active"].upper() not in ("Y", "N"):
        raise ControlError(f"{at('active')}: use Y or N")
    return Pipeline(pid, mode, row["connection"], sources, tuple(joins), where, tuple(columns), target, load, keys, mark,
                    lookback, gone, tuple(checks), _whole(row, "run_order", at, 1), latest)


def is_active(row):
    return str(row.get("active") or "").strip().upper() == "Y"


def parse_all(rows):
    """Every row, on or off. Governance needs the ones that are off too: the data they wrote is still there."""
    return [parse_row(r) for r in rows]


def check_set(rows):
    """Check a whole control table. Returns the active pipelines in the order they run."""
    parsed = [(parse_row(r), is_active(r)) for r in rows]
    ids = [p.id.lower() for p, _ in parsed]
    pipes = [p for p, on in parsed if on]
    targets = [(p.connection, p.target.lower()) for p in pipes]
    for what, values in (("pipeline_id", ids), ("target", targets)):
        twice = sorted({str(v if isinstance(v, str) else v[1]) for v, n in collections.Counter(values).items() if n > 1})
        if twice:
            raise ControlError(f"{what} is used by more than one row: {', '.join(twice)}")
    made_at = {(p.connection, p.target.lower()): p for p in pipes}
    for p in pipes:
        for table in p.sources.values():
            maker = made_at.get((p.connection, table.lower()))
            if maker and maker.order >= p.order:
                raise ControlError(f"pipeline '{p.id}', run_order: it reads {table}, so its number must be higher than '{maker.id}' ({maker.order})")
    return sorted(pipes, key=lambda p: (p.order, p.id))


def read_csv(path):
    with open(path, "rb") as f:
        raw = f.read()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ControlError(f"{path} isn't saved as UTF-8. In Excel, use Save As and pick 'CSV UTF-8 (Comma delimited)'") from None
    rows = list(csv.DictReader(io.StringIO(text, newline="")))
    if any(None in r for r in rows):
        raise ControlError("the CSV has a row with too many columns. Put quotes around text that holds a comma")
    return rows
