"""Byte-bound candidate checks. Never infer an expected population from observations."""

import csv, io, json, hashlib, re, gzip, math, zipfile
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import PurePosixPath
from . import inspect_file, qa006, market
from .qa005 import strict
from .qa007_policy import intake
from .qa007_store import digest, need, sha, encode, LANES

PRIORITY = (
    "TaiwanStockInstitutionalInvestorsBuySellWide",
    "TaiwanStockPriceAdj",
    "TaiwanStockPriceLimit",
    "TaiwanStockMarginPurchaseShortSale",
    "TaiwanStockMarketValue",
    "TaiwanStockShareholding",
)
PRICE = "TaiwanStockPrice"
BACK = "FinMind_Backer"
PAIR = re.compile(
    r"^(D1|R3)_(\w+)_(\d{4}-\d\d(?:-\d\d)?)_(?:([a-f0-9]{16})_)?([a-f0-9]{64})\.(json|csv|html|zip)$"
)


def identify(x, registered):
    n = PurePosixPath(x["relative_path"]).name
    if x["scope"] == "delta":
        parts = x["relative_path"].split("/")
        if len(parts) == 4 and parts[1] in LANES and re.fullmatch(r"\d{4}", parts[0]):
            x.update(source=parts[1], folder_period=parts[2], folder_year=parts[0])
        x["dataset"] = "UNCLASSIFIED"
        match = PAIR.fullmatch(n)
        if match:
            v, k, t, key, h, _ = match.groups()
            x.update(dataset=k, expected_date=t)
            if h != x["stored_sha256"] or t[:7] != x["folder_period"]:
                x["pre"].append("DATE_OR_HASH")
            if v == "D1" and intake(x["relative_path"], h) != "D1_CONTENT_CHECK":
                x["pre"].append("D1_SCOPE")
            if v == "R3":
                q = registered.get(x["destination"], {})
                if (
                    q.get("sha256") != h
                    or q.get("parent") != x["live"]["parent"]
                    or q.get("request_key", "")[:16] != key
                ):
                    x["pre"].append("R3_UNBOUND")
                x["session"] = q.get("scope", "")
        elif x["source"] == BACK and n.split("__")[0] in qa006.KEYS:
            x["dataset"] = n.split("__")[0]
        else:
            x["pre"].append("DELTA_NEEDS_ORIGIN")
        if "PILOT" in n.upper():
            x["pre"].append("PILOT_NO_ADOPTION")
    if not x.get("dataset"):
        x["dataset"] = next(
            (
                v
                for t, v in [
                    ("revenue", "revenue"),
                    ("options", "options"),
                    ("futures", "futures"),
                    ("distribution", "distribution"),
                    ("bulk", "market_bundle"),
                    ("historical", "historical"),
                    ("source_rows", "extracted"),
                ]
                if t in n.lower()
            ),
            "original",
        )
    x["task_key"] = digest(["occurrence", x["file_id"]])
    return x


def iso(v):
    try:
        return date.fromisoformat(str(v)).isoformat()
    except (ValueError, TypeError):
        return ""


def finite(x):
    if type(x) in (int, Decimal) and Decimal(x).is_finite():
        return Decimal(x)
    return None


def field_coverage(required, old, new):
    if required is None or old is None or new is None:
        return None
    return set(required) - (set(old) | set(new))


def check_fm(x, b):
    ds = x["dataset"]
    group, cols = qa006.KEYS[ds]
    if b.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
            raw = f.read(64000001)
        need(len(raw) <= 64000000, "DECOMPRESS_LIMIT")
    else:
        raw = b
    obj = strict(raw)
    rows = obj["data"]
    need(obj["status"] == 200 and isinstance(rows, list), "VENDOR_STATUS")
    name = PurePosixPath(x["relative_path"]).name
    bits = name.split("__")
    start = end = x.get("expected_date", "")
    mode = "DAILY"
    if len(bits) in (5, 6):
        mode, start, end = bits[1:4]
    issues = Counter()
    days = Counter()
    schemas = Counter()
    keys = set()
    seen = hashlib.sha256()
    if len(bits) not in (5, 6) and not PAIR.fullmatch(name):
        issues["NAME_UNBOUND"] += 1
    if not rows:
        issues["EMPTY_UNPROVEN"] += 1
    if not iso(start) or not iso(end) or start > end:
        issues["WINDOW_UNPROVEN"] += 1
    for a in rows:
        if not isinstance(a, dict):
            issues["NOT_ROW"] += 1
            continue
        schemas[tuple(sorted(a))] += 1
        key = tuple(a.get(c) for c in cols)
        if any(
            type(q) not in (str, int, Decimal, bool) or str(q).strip() == ""
            for q in key
        ):
            issues["KEY_INCOMPLETE"] += 1
            continue
        if key in keys:
            issues["DUPLICATE_OR_DIMENSION"] += 1
        keys.add(key)
        dt = iso(a.get("date"))
        if "date" in cols and not dt:
            issues["DATE_INVALID"] += 1
        if dt:
            days[dt] += 1
            if (
                iso(start)
                and iso(end)
                and mode != "SNAPSHOT"
                and not start <= dt <= end
            ):
                issues["OUTSIDE_WINDOW"] += 1
        if "stock_id" in cols and not isinstance(a.get("stock_id"), str):
            issues["ID_COERCION"] += 1
        if ds in (PRICE, PRICE + "Adj"):
            v = [finite(a.get(k)) for k in market.FM_FIELDS]
            if any(y is None or y < 0 for y in v[4:]):
                issues["ACTIVITY_INVALID"] += 1
            if any(y is None or y <= 0 for y in v[:4]):
                issues["NULL_PRICE_REVIEW"] += 1
            elif not v[2] <= min(v[0], v[3]) <= max(v[0], v[3]) <= v[1]:
                issues["OHLC"] += 1
        elif ds.endswith("BuySellWide"):
            pairs = [k[:-4] for k in a if k.lower().endswith("_buy")]
            if not pairs:
                issues["FLOW_LAYOUT"] += 1
            for stem in pairs:
                buy, sell = finite(a.get(stem + "_buy")), finite(a.get(stem + "_sell"))
                if buy is None or sell is None or min(buy, sell) < 0:
                    issues["FLOW_AMOUNT"] += 1
                elif stem + "_diff" in a and finite(a[stem + "_diff"]) != buy - sell:
                    issues["FLOW_NET"] += 1
        elif ds.endswith("PriceLimit"):
            lo, hi = finite(a.get("limit_down")), finite(a.get("limit_up"))
            if lo is None or hi is None or not 0 < lo <= hi:
                issues["LIMIT_OR_LAYOUT"] += 1
        elif ds.endswith("MarketValue"):
            val = finite(a.get("market_value"))
            if val is None or val < 0:
                issues["VALUE_OR_LAYOUT"] += 1
        elif ds.endswith("MarginPurchaseShortSale"):
            for root in ("MarginPurchase", "ShortSale"):
                vs = [
                    finite(a.get(root + i))
                    for i in ("TodayBalance", "YesterdayBalance", "Buy", "Sell")
                ]
                if any(v is None or v < 0 for v in vs):
                    issues["CREDIT_AMOUNT"] += 1
        elif ds.endswith("Shareholding"):
            q = [
                finite(v)
                for k, v in a.items()
                if "ratio" in k.lower() or "per" in k.lower()
            ]
            if not q or any(v is None or not 0 <= v <= 100 for v in q):
                issues["HOLDING_SCALE"] += 1
        elif ds in qa006.FILINGS:
            if finite(a.get("value")) is None:
                issues["FILING_VALUE"] += 1
            if not a.get("create_time"):
                issues["VINTAGE_UNKNOWN"] += 1
        elif ds == qa006.REV and (
            finite(a.get("revenue")) is None or not a.get("create_time")
        ):
            issues["REVENUE_OR_TIME"] += 1
        elif ds.endswith("BuySell") and any(
            finite(a.get(k)) is None or a[k] < 0 for k in ("buy", "sell")
        ):
            issues["FLOW_AMOUNT"] += 1
        if any(v is None for v in a.values()):
            issues["NULL_APPLICABILITY"] += 1
        seen.update(encode([str(c) for c in key]) + b"\n")
    return dict(
        family=group,
        diagnostics=dict(issues),
        layouts=[dict(fields=list(k), count=v) for k, v in schemas.items()][:16],
        request=[mode, start, end],
        observed=dict(days),
        rows=len(rows),
        distinct=len(keys),
        key_hash=seen.hexdigest(),
        window_cross_month=start[:7] != end[:7],
        expanded=sha(raw),
        key_fields=cols,
    )


def official(x, b):
    issues = Counter()
    details = Counter()
    if x["source"] in ("TWSE", "TPEx") and b.lstrip(b"\xef\xbb\xbf \n\r\t")[:1] in (
        b"{",
        b"[",
    ):
        j = strict(b.decode("utf-8-sig"))
        if isinstance(j, list):
            return dict(array_rows=len(j), issues=["ARRAY_CONTRACT_REQUIRED"])
        day = iso(j.get("date", ""))
        t = x.get("expected_date")
        if t and day and not day.startswith(t):
            issues["WRONG_DAY"] += 1
        if t and not day:
            issues["NO_ASOF"] += 1
        for table in j.get("tables") or [j]:
            h = table.get("fields", [])
            data = table.get("data", [])
            if not data:
                continue
            for c in ["totalCount", "total"]:
                if str(table.get(c, "")).isdigit() and int(table[c]) != len(data):
                    issues["PAGE_COUNT"] += 1
            if table.get("nextPageToken") or table.get("hasMore"):
                issues["PAGE_MISSING"] += 1
            if not h:
                issues["NO_HEADER"] += 1
                continue
            ids = set()
            for row in data:
                if not isinstance(row, list) or len(row) != len(h):
                    issues["WIDTH"] += 1
                    continue
                if h[0] in ("代號", "證券代號", "股票代號"):
                    code = str(row[0]).strip()
                    if not code or code in ids:
                        issues["SYMBOL_DIMENSION"] += 1
                    ids.add(code)
                if x["dataset"] == "institutional":
                    for i in range(2, len(h) - 2):
                        if (
                            "買進" in h[i]
                            and "賣出" in h[i + 1]
                            and "買賣超" in h[i + 2]
                        ):
                            try:
                                a, c, d = [
                                    int(str(q).replace(",", "")) for q in row[i : i + 3]
                                ]
                                details["net_checked"] += 1
                                if a - c != d:
                                    issues["NET_FLOW"] += 1
                            except ValueError:
                                issues["NET_TYPE"] += 1
            details["rows"] += len(data)
        return dict(day=day, issues=dict(issues), checks=dict(details))
    if x["source"] == "TAIFEX" and not b.startswith(b"PK"):
        for codec in ("utf-8-sig", "cp950"):
            try:
                t = b.decode(codec)
                break
            except UnicodeError:
                continue
        else:
            return dict(issues=["ENCODING"])
        rows = csv.reader(io.StringIO(t))
        h = [v.strip() for v in next(rows, [])]
        if "交易日期" in h and "成交量" in h and "開盤價" in h:
            p = h.index("開盤價")
            i = h.index("成交量")
            seen = set()
            days = set()
            exceptions = []
            for row in rows:
                if len(row) <= max(i, p + 3):
                    issues["WIDTH"] += 1
                    continue
                k = tuple(v.strip() for v in row[:p]) + tuple(
                    row[l] for l, n in enumerate(h) if "時段" in n and l < len(row)
                )
                if k in seen:
                    issues["CONTRACT_SESSION_DUP"] += 1
                seen.add(k)
                d = iso(row[0].replace("/", "-"))
                if d:
                    days.add(d + ("/opt" if "履約價" in h else "/fut"))
                if not d or (x.get("expected_date") and d != x["expected_date"]):
                    issues["TRADING_DAY"] += 1
                if any(v.strip() in ("", "-", "--") for v in row[p : p + 4]):
                    if row[i].strip().isdigit() and int(row[i]) > 0:
                        issues["VOLUME_WITHOUT_OHLC"] += 1
                        exceptions.append(digest(k))
                details["contracts"] += 1
            details["key_hash"] = digest(sorted(seen))
            return dict(
                issues=dict(issues),
                checks=dict(details),
                contract_days=sorted(days),
                review_keys=exceptions,
            )
    return {}


def analyse(x, b, wrong):
    if (
        not b
        or not x["live"]
        or len(b) != int(x["live"]["size"])
        or sha(b) != x["live"]["sha"]
    ):
        raise Stop("LIVE_DIGEST")
    review = inspect_file.inspect_blob(b, x)
    r = dict(
        inspection=review,
        issues=sorted(set(x["pre"] + review["issues"])),
        bytes=len(b),
        sha256=sha(b),
    )
    if x["file_id"] in wrong:
        r["issues"].append("WRONG_PERIOD_RECHECK")
    if review["status"] == "ERROR":
        return r
    if x["source"] == BACK and x["dataset"] in qa006.KEYS:
        r["fm"] = check_fm(x, b)
        r["issues"] += list(r["fm"]["diagnostics"])
    else:
        r["official"] = official(x, b)
        r["issues"] += list(r["official"].get("issues", []))
    if x["source"] in ("TWSE", "TPEx") or x["dataset"] == PRICE:
        quotes = market.inspect_market(b, x)
        r["quote_issues"] = quotes["issues"]
        hist = defaultdict(list)
        for row in quotes["rows"]:
            if row[8] and Decimal(row[8]) > 0:
                hist[row[0]].append(row[1:])
        r["quote_days"] = {t: [len(v), digest(v)] for t, v in hist.items()}
        if x["file_id"] in wrong:
            r["quote_days"] = {}
    r["issues"] = sorted(set(r["issues"]))
    return r


from .inventory import Stop
