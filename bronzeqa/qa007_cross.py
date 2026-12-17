"""Independent recomputation of price differences, using non-reversible cell digests."""

from .qa007_scope import *
from . import market
from decimal import Decimal, InvalidOperation
from collections import defaultdict


def six_years(d, tasks):
    from .storage import PREV

    p = descend(d, tasks, PREV)
    sub = descend(d, p, "Round2_CrossSource_20261215_1953_TW")
    p5 = descend(d, tasks, "FD-BRONZE-QA-005")

    def fetch(n):
        return child(d, p if n.startswith("09_") else sub, n, five.ROWS[n][0])

    out = {"z5": unzip(child(d, p5, "QA005_RUN_" + six.BASE + ".zip", six.C))}
    _, totals = six.equity(fetch, out)
    return dict(
        years=totals,
        conflicts=out["field_conflicts.csv"].decode("utf-8-sig"),
        status="CANDIDATES_ONLY",
        source=five.ROWS,
    )


def match_plan(work, prior):
    wanted = {
        v["key"]: v
        for v in prior["units"]
        if v["dataset"] in ("prices", "prices_indices", "valuation")
    }
    for x in work:
        g = prior["register"].get(x["destination"], {})
        if g.get("task_key") in wanted:
            q = wanted[g["task_key"]]
            x["comparison"] = [q["source"], q["dataset"], q["period"]]
        elif x["source"] == BACK and x["dataset"] == PRICE:
            n = Path(x["relative_path"]).name
            v = market.FM_TITLE.match(n)
            if (
                v
                and v[1] == "MARKET_DAY"
                and "2026-10-01" <= v[2] == v[3] <= "2026-12-16"
            ):
                x["comparison"] = ["FM", PRICE, v[2]]
    work.sort(key=lambda x: 0 if x.get("priority") else 1 if "comparison" in x else 2)


def fingerprint(v, idx, period, code):
    try:
        x = Decimal(str(v).strip().replace(",", ""))
    except InvalidOperation:
        return None
    if not x.is_finite() or (idx < 4 and x <= 0):
        return None
    if x == 0:
        x = Decimal(0)
    canonical = format(x, "f")
    if "." in canonical:
        canonical = canonical.rstrip("0").rstrip(".")
    return digest([period, code, idx, canonical])


def compare_input(q, b):
    s, k, t = q
    if b.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
            b = f.read(64000001)
        need(len(b) <= 64000000, "EXPANSION")
    doc = five.strict(b.decode("utf-8-sig"))
    out = {}
    if s == "FM":
        need(doc["status"] == 200 and doc["data"], "PRICE_STATUS")
        for v in doc["data"]:
            code = v["stock_id"].strip()
            need(code and v["date"] == t and code not in out, "VENDOR_KEY")
            out[code] = [
                fingerprint(v[n], i, t, code) for i, n in enumerate(market.FM_FIELDS)
            ]
    else:
        need(str(doc["date"]).replace("/", "") == t.replace("-", ""), "ASOF")
        target = (
            []
            if k == "valuation"
            else (
                [
                    "開盤價",
                    "最高價",
                    "最低價",
                    "收盤價",
                    "成交股數",
                    "成交金額",
                    "成交筆數",
                ]
                if s == "TWSE"
                else [
                    "開盤",
                    "最高",
                    "最低",
                    "收盤",
                    "成交股數",
                    "成交金額(元)",
                    "成交筆數",
                ]
            )
        )
        tables = [
            (tab, [n.strip() for n in tab["fields"]])
            for tab in doc.get("tables") or [doc]
            if tab.get("fields") and tab.get("data")
        ]
        table, head = next((tab, h) for tab, h in tables if set(target) <= set(h))
        cols = [head.index(n) for n in target]
        need(
            int(table.get("totalCount", len(table["data"]))) == len(table["data"])
            and not table.get("hasMore"),
            "PARTIAL_PRICE",
        )
        for row in table["data"]:
            code = row[0].strip()
            need(code and code not in out and len(row) == len(head), "OFFICIAL_KEY")
            out[code] = [digest(row[1].strip())] + [
                fingerprint(row[n], i, t, code) for i, n in enumerate(cols)
            ]
    return out


def cross_result(index, expected):
    out = []
    review = []
    for a in expected:
        t = a["day"]
        s = a["source"]
        q = [
            (s, "valuation", t),
            (s, "prices" if s == "TPEx" else "prices_indices", t),
            ("FM", PRICE, t),
        ]
        subsets = [index.get(k, {}) for k in q]
        evidence = [list(z) for z in subsets]
        if any(len(z) != 1 for z in subsets):
            out.append(
                dict(
                    day=t,
                    reason="PRICE_VERSION_OR_SCOPE",
                    sources=evidence,
                    matched=False,
                )
            )
            continue
        names, prices, other = [next(iter(x.values())) for x in subsets]
        stats = Counter()
        for code, label in names.items():
            if code not in prices or prices[code][:1] != label:
                stats["unconfirmed"] += 1
                continue
            for i, (v, u) in enumerate(
                zip(prices[code][1:], other.get(code, [None] * 7))
            ):
                kind = (
                    "official_na"
                    if v is None
                    else (
                        "official_only"
                        if u is None
                        else "equal" if u == v else "difference"
                    )
                )
                stats[kind] += 1
                if kind != "equal":
                    review.append([t, code, market.FM_FIELDS[i], kind, v, u])
        ok = (
            len(names) == int(a["reference_rows"])
            and not stats["unconfirmed"]
            and all(
                stats[n] == int(a[n])
                for n in ("difference", "equal", "official_na", "official_only")
            )
        )
        out.append(dict(day=t, counts=stats, sources=evidence, matched=ok))
    return dict(
        replayed=sum(r["matched"] for r in out),
        days=out,
        flagged=review,
        disposition="HOLD_SESSION_UNITS_IDENTITY",
        raw_authorized=False,
    )


def replay_index(results):
    index = defaultdict(dict)
    for a in results.values():
        if a.get("comparison") and a.get("cells"):
            index[tuple(a["comparison"])][a["sha256"]] = a["cells"]
    return index
