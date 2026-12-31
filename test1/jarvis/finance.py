"""R12 pilot, one day, local candidates only. No formal acceptance or trading.

Raw record addresses use 1-based CSV ending line numbers and 0-based JSON
pointers. Daily eligibility is limited to the supplied XQ universe. A match
is evidence of a candidate market, not a dated security master. No row is
PIT eligible. Download and production publication belong to the outer Hub.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, localcontext
from functools import lru_cache
import csv
import hashlib
import io
import json
from pathlib import Path
import re

XQ_HEADER = ("股票代碼 交易日期 主力買張 主力賣張 分公司淨買超金額家數 分公司淨賣超金額家數 "
             "主力平均買超成本 吉尼係數 分公司交易家數 官股券商買賣超張數 地緣券商買賣超張數 "
             "散戶買張 散戶賣張 分公司買進家數 分公司賣出家數 買進特大單金額 賣出特大單金額 "
             "買進大單金額 賣出大單金額").split()
RUN_HEADER = "股票代碼 階段 設定起日 設定迄日 首日 末日 資料列數 缺格數 有缺值列數 其中錯日格數 版本".split()
MARKET = {"twse": ("證券代號", "收盤價", "TSE"), "tpex": ("代號", "收盤", "OTC")}
RULE = "R12_LINK_PILOT_1"
NUMBER = re.compile(r"[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?")
MISSING = re.compile(r"-99999999(?:\.0+)?$")


def _json(record):
    return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _row(stage, parents, day, symbol, **attrs):
    item = dict(parents=parents, day=day, symbol=symbol, rule=RULE, **attrs)
    return dict(id=stage + ":" + hashlib.sha256(_json(item).encode()).hexdigest(), **item)


@lru_cache(maxsize=8192)
def _date(text):
    if not re.fullmatch("[0-9]{8}", text):
        raise ValueError("INVALID_DATE")
    return datetime.strptime(text, "%Y%m%d").date()


def _csv(blob, header):
    try:
        text = blob.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = blob.decode("cp950")
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    found = False
    for values in reader:
        row = [v.strip() for v in values]
        if not any(row):
            continue
        if not found:
            if row == header:
                found = True
            elif len(row) != 1 or reader.line_num > 10:
                raise ValueError("HEADER_DRIFT")
            continue
        if len(row) != len(header) or row == header:
            raise ValueError("CSV_WIDTH_OR_HEADER")
        yield reader.line_num, row
    if not found:
        raise ValueError("NO_HEADER")


def _symbol(name):
    code = name.removesuffix(".TW")
    if not re.fullmatch("[0-9A-Z]{2,12}", code):
        raise ValueError("INVALID_SYMBOL")
    return code


def _number(value, field):
    if not value or MISSING.fullmatch(value) or value in {"--", "---", "----", "N/A", "除權", "除息"}:
        return None, "MISSING"
    if not NUMBER.fullmatch(value) or len(value) > 32:
        return None, "FORMAT"
    x = Decimal(value.replace(",", ""))
    if field not in {"X08", "X09"} and x < 0:
        return None, "RANGE"
    if field == "X06" and x > 1:
        return None, "RANGE"
    if field in {"P05", "X03", "X04", "X07", "X12", "X13"} and x != x.to_integral_value():
        return None, "NON_INTEGER"
    if field == "P04" and x == 0:
        return None, "NO_CLOSE"
    return format(x, "f"), None


def _fields(pairs):
    values, reasons = {}, {}
    for field, token in pairs:
        values[field], reason = _number(token, field)
        if reason:
            reasons[field] = reason
    return dict(values=values, null_reasons=reasons)


def _market(source, blob, day, parent):
    doc = json.loads(blob)
    if str(doc["date"]) != day or doc["stat"].upper() != "OK":
        raise ValueError("MARKET_STATUS_OR_DATE")
    code, close, label = MARKET[source]
    required = (code, close, "成交股數")
    options = []
    for i, table in enumerate(doc["tables"]):
        cols = [field.strip() for field in table.get("fields", [])]
        if all(cols.count(name) == 1 for name in required) and "每日收盤行情" in table.get("title", ""):
            options.append((i, table, cols))
    if len(options) != 1:
        raise ValueError("PRICE_TABLE_NOT_UNIQUE")
    n, table, cols = options[0]
    dt = _date(day)
    roc = f"{dt.year-1911}/{dt.month:02}/{dt.day:02}"
    if table.get("date", roc) not in (roc, day):
        raise ValueError("TABLE_DATE")
    match = re.search(r"(\d+)年(\d+)月(\d+)日", table["title"])
    if match and tuple(map(int, match.groups())) != (dt.year - 1911, dt.month, dt.day):
        raise ValueError("TABLE_DATE")
    if not table["data"]:
        raise ValueError("EMPTY_PRICE_TABLE")
    for i, vals in enumerate(table["data"]):
        if len(vals) != len(cols):
            raise ValueError("JSON_WIDTH")
        native = {key: str(vals[cols.index(key)]).strip() for key in required}
        symbol = _symbol(native[code])
        yield _row("raw", [parent], day, symbol, source=source, market=label, native=native,
                   locator=f"/tables/{n}/data/{i}",
                   **_fields([("P04", native[close]), ("P05", native["成交股數"])]))


def _batch(data, run, day, parents, issue, observe=None):
    """Reconcile the whole pair before admitting the requested daily slice."""
    bounds, reports, seen = set(), defaultdict(list), defaultdict(set)
    counts, misses, partial = Counter(), Counter(), Counter()
    invalid = set()
    for line, row in _csv(run, RUN_HEADER):
        name, phase, start, end = row[:4]
        _symbol(name)
        if _date(start) > _date(end) or row[10] != "R12":
            raise ValueError("RUN_RANGE_OR_VERSION")
        reports[name].append((line, row))
        bounds.add((start, end))
    if len(bounds) != 1:
        raise ValueError("RUN_MIXED_OR_EMPTY")
    start, end = next(iter(bounds))
    days={day} if isinstance(day,str) else day
    if not any(start<=d<=end for d in days):
        raise ValueError("DAY_OUTSIDE_RUN")
    target = []
    for line, row in _csv(data, XQ_HEADER):
        name, trade_day = row[:2]
        _symbol(name)
        _date(trade_day)
        if not start <= trade_day <= end or trade_day in seen[name]:
            invalid.add(name)
            issue("DUPLICATE_OR_DATE", _symbol(name), source="xq_data", line=line, observation=trade_day)
        seen[name].add(trade_day)
        if observe is not None: observe(line, row)
        miss = sum(1 for x in row[2:] if not x or (x.startswith("-99999999") and MISSING.fullmatch(x)))
        counts[name] += 1
        misses[name] += miss
        partial[name] += int(miss > 0)
        if trade_day in days:
            target.append((line, row))
    for name in sorted(reports.keys() | counts.keys()):
        events = reports[name]
        actual = [min(seen[name], default=""), max(seen[name], default=""),
                  str(counts[name]), str(misses[name]), str(partial[name]), "0"]
        phases = ["START", "END" if counts[name] else "NO_ROWS"]
        if [r[1] for _, r in events] != phases or events[-1][1][4:10] != actual:
            invalid.add(name)
            issue("RUN_MISMATCH_OR_WRONG_DAY", _symbol(name), source="xq_run",
                  lines=[n for n, _ in events], calculated=actual)
    for line, row in target:
        name = row[0]
        yield _row("raw", parents, row[1], _symbol(name), source="xq_data", locator=f"line:{line}",
                   run_lines=[n for n, _ in reports[name]], run_valid=name not in invalid,
                   native=dict(zip(XQ_HEADER, row)),
                   **_fields((f"X{i:02}", v) for i, v in enumerate(row[2:], 1)))


def process(files: dict[str, str], day: str, out_dir: str, cache=None) -> dict:
    """Write one deterministic pilot partition into an empty staging directory."""
    _date(day)
    folder = Path(out_dir)
    layers = {"raw": [], "silver": [], "gold": [], "issues": []}
    if any((folder / (key + ".jsonl")).exists() for key in layers):
        raise FileExistsError("use a new staging directory")
    sources, hashes = {}, {}

    def issue(reason, symbol=None, **detail):
        layers["issues"].append(dict(day=day, symbol=symbol, reason=reason, **detail))

    for source in ("twse", "tpex", "xq_data", "xq_run"):
        if not files.get(source):
            issue("INPUT_MISSING", source=source)
            continue
        # Snapshot bytes once. The outer receipt maps these digests to Drive revisions.
        data = Path(files[source]).read_bytes()
        hashes[source] = "sha256:" + hashlib.sha256(data).hexdigest()
        sources[source] = data
    for source in MARKET:
        if source not in sources:
            continue
        try:
            rows = list(_market(source, sources[source], day, hashes[source]))
        except (ValueError, KeyError, AttributeError, TypeError) as exc:
            issue("MARKET_INVALID", source=source, detail=str(exc)[:120])
            continue
        layers["raw"].extend(rows)
    if {"xq_data", "xq_run"} <= sources.keys():
        try:
            parents=[hashes["xq_data"],hashes["xq_run"]]
            if cache is not None:
                rows=cache.get(sources,parents,day,issue)
            else:
                rows=list(_batch(sources["xq_data"],sources["xq_run"],day,parents,issue))
            if not rows:
                issue("NO_XQ_FOR_DAY", source="xq_data")
            layers["raw"].extend(rows)
        except (ValueError, csv.Error) as exc:
            issue("XQ_INVALID", source="xq_data", detail=str(exc)[:120])

    official, xq = defaultdict(list), defaultdict(list)
    for row in layers["raw"]:
        (xq if row["source"] == "xq_data" else official)[row["symbol"]].append(row)
    matches = Counter()
    joint = ratio_rows = 0
    for code, group in sorted(xq.items()):
        prices = official[code]
        if len(group) != 1 or not group[0]["run_valid"]:
            issue("XQ_QUARANTINED", code, parents=[r["id"] for r in group])
            continue
        q = group[0]
        if len(prices) != 1:
            issue("NO_MARKET_MATCH" if not prices else "AMBIGUOUS_MARKET", code,
                  parents=[q["id"]] + [r["id"] for r in prices])
            continue
        m = prices[0]
        matches[m["source"]] += 1
        values = q["values"] | m["values"]
        reasons = q["null_reasons"] | m["null_reasons"]
        if reasons:
            issue("FIELD_GAP", code, fields=reasons, parents=[q["id"], m["id"]])
        flags = dict(market=m["market"], known_at=None, pit_ready=False,
                     status="CANDIDATE_ONLY", hold=["NO_DATED_MASTER", "NO_PIT_EVIDENCE"])
        silver = _row("silver", [q["id"], m["id"]], day, code, values=values,
                      null_reasons=reasons, **flags)
        layers["silver"].append(silver)
        if values["X01"] is None or values["X02"] is None:
            continue
        with localcontext() as ctx:
            ctx.prec = 40
            net = Decimal(values["X01"]) - Decimal(values["X02"])
            volume = Decimal(values["P05"]) if values["P05"] is not None else None
            ratio = None
            if volume is not None and volume > 0:
                ratio = format(net * 1000 / volume, ".12f")
                ratio_rows += 1
                joint += int(values["P04"] is not None)
            else:
                issue("NO_POSITIVE_VOLUME", code, parents=[silver["id"]])
        layers["gold"].append(_row("gold", [silver["id"]], day, code,
                                   net_lots=format(net, "f"), net_volume_ratio=ratio,
                                   formula="X01-X02; (X01-X02)*1000/P05", shares_per_lot_assumed=1000,
                                   **flags))
    for layer, records in layers.items():
        with (folder / (layer + ".jsonl")).open("x", encoding="utf-8", newline="\n") as stream:
            for row in records:
                stream.write(_json(row) + "\n")
    return {**{name: len(rows) for name, rows in layers.items()},
            "day": day, "input_hashes": hashes, "xq_rows": sum(map(len, xq.values())),
            "twse_matches": matches["twse"], "tpex_matches": matches["tpex"],
            "net_rows": len(layers["gold"]), "ratio_rows": ratio_rows, "joint_rows": joint,
            "pit_rows": 0, "issue_counts": dict(Counter(r["reason"] for r in layers["issues"])),
            "rule": RULE, "research_status": "HOLD"}
