"""Content tests are distinct from historical-universe admission."""

from .access import require, sha, encode, BACK, FREE
from .adapters import DAILY, decode
from .quality import number
import collections, re, json, csv, io


def native(s, k, t, b, v, known=None):
    codes = []
    rows = []
    fields = []
    missing = collections.Counter()
    sessions = collections.Counter()
    if s in DAILY:
        j = json.loads(b)
        tables = [
            r
            for r in j.get("tables") or [j]
            if r.get("fields") == v["fields"] and len(r.get("data", [])) == v["rows"]
        ]
        require(len(tables) == 1, "AMBIGUOUS_TABLE")
        table = tables[0]
        fields = table["fields"]
        rows = table["data"]
        require(
            int(table.get("totalCount", len(rows))) == len(rows)
            and not j.get("nextPageToken"),
            "INCOMPLETE_PAGE",
        )
        idx = 1 if fields[0].strip() in ("排行", "排名") else 0
        for r in rows:
            code = str(r[idx]).strip()
            if s == "TWSE" and k == "lending" and not code and r[1].strip() == "合計":
                code = "TOTAL:NOT_A_SECURITY"
            require(code, "NO_SECURITY")
            if k != "indices":
                require(
                    not re.search(r"[購售]\d{1,2}$", str(r[idx + 1]).strip()),
                    "MIXED_WARRANT",
                )
            codes.append(code)
            for a, x in enumerate(r):
                if x is None or str(x).strip() in ("", "--", "---", "----", "N/A"):
                    missing[str(a)] += 1
            if k in ("prices_indices", "prices"):
                labels = (
                    ["開盤價", "最高價", "最低價", "收盤價", "成交股數"]
                    if s == "TWSE"
                    else ["開盤", "最高", "最低", "收盤", "成交股數"]
                )

                def numeric(label):
                    variants = [label]
                    if s == "TPEx":
                        variants += (
                            [label + "價"]
                            if label != "成交股數"
                            else ["成交股數(股)", "成交股數（股）"]
                        )
                    cols = [
                        i for i, field in enumerate(fields) if field.strip() in variants
                    ]
                    require(len(cols) == 1, "PRICE_COLUMN")
                    val = r[cols[0]]
                    result = number(val)
                    require(
                        result is not None
                        or val is None
                        or str(val).strip()
                        in (
                            "",
                            "-",
                            "--",
                            "---",
                            "----",
                            "N/A",
                            "除權",
                            "除息",
                            "除權息",
                        ),
                        "PRICE_FORMAT",
                    )
                    return result

                op, hi, lo, cl, vol = map(numeric, labels)
                require(vol is None or vol >= 0, "NEGATIVE_VOLUME")
                if all(x is not None and x > 0 for x in (op, hi, lo, cl)):
                    require(lo <= min(op, cl) <= max(op, cl) <= hi, "OHLC")
                else:
                    missing["trade_applicability"] += 1
    elif s == "TAIFEX":
        a = csv.reader(io.StringIO(decode(b)))
        fields = [x.strip() for x in next(a)]
        cols = [
            fields.index(x)
            for x in ("契約", "到期月份(週別)", "交易時段")
            + (("履約價", "買賣權") if k == "opt" else ())
        ]
        for row in a:
            if not any(row):
                continue
            key = tuple(row[i].strip() for i in cols)
            require(all(key), "CONTRACT_FIELDS")
            sessions[key[2]] += 1
            codes.append(key)
            for a, x in enumerate(row):
                if x.strip() in ("", "-", "--"):
                    missing[str(a)] += 1
            volume = number(row[fields.index("成交量")])
            require(volume is None or volume >= 0, "NEGATIVE_VOLUME")
        require(len(codes) == v["rows"], "SESSION_COUNT")
    elif s in (BACK, FREE):
        j = json.loads(b)
        rows = j["data"]
        fields = v["fields"]
        require(not j.get("next_page") and not j.get("has_more"), "INCOMPLETE_PAGE")
        for r in rows:
            codes.append(str(r["stock_id"]).strip())
            if k == "TaiwanStockPER":
                for col in ("PER", "PBR", "dividend_yield"):
                    require(col in r, "PER_SCHEMA")
                    if number(r[col]) is None:
                        missing[col] += 1
    elif s == "MOPS":
        codes = list(v["issuers"])
        fields = v["fields"]
        sessions = {
            "issued": v["issued"],
            "partition": v["partition"],
            "unit": v["unit"],
            "content_sha": v["content_sha"],
        }
    else:
        raise ValueError("NO_CONTENT_RULE")
    require(
        len(codes) == len(set(codes)) and len(codes) == v["rows"] > 0,
        "DUPLICATE_OR_COUNT",
    )
    return dict(
        period=t,
        rows=len(codes),
        keys_sha=sha(encode(sorted(codes))),
        schema_sha=sha(encode(fields)),
        missing=dict(missing),
        sessions=dict(sessions),
        row_range=[1, len(codes)],
        historical_universe_verified=bool(
            known and set(known) == set(codes) and not missing
        ),
    )


def applicability(r, trade=None):
    # A blank trade field needs market/session and identity evidence. Null is never zero.
    field = r["欄位"]
    if trade is None:
        return "NEED_IDENTITY_SESSION"
    if not trade.get("identity"):
        return "NEED_HISTORICAL_IDENTITY"
    if not trade.get("same_session"):
        return "SESSION_REVIEW"
    if field in ("open", "max", "min", "close") and trade.get("volume") == 0:
        return "NO_TRADE_PRICE_NOT_APPLICABLE"
    if number(r["官方"]) is None:
        return "OFFICIAL_BLANK_REVIEW"
    return "VALUE_OR_UNIT_REVIEW"
