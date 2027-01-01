"""Independent market-price reconciliation against a second official GET.

Hub must save a distinct reference request receipt, never set independent_fetch
on a candidate, and audit partition ancestry first. No converter import here.
The result covers only security rows and five fields of the requested route.
"""
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
import re
from urllib.parse import parse_qs, urlsplit

_RULE = "J099_V2_REFERENCE_OHLCV_1"
_PRICE = "NATIVE_PER_SHARE"
_MISSING = {"--", "---", "----"}
_SCOPE = {
    ("TWSE", "prices_indices"): ("TSE:", "證券代號", "價", "www.twse.com.tw", "/rwd/zh/afterTrading/MI_INDEX"),
    ("TPEx", "prices"): ("OTC:", "代號", "", "www.tpex.org.tw", "/www/zh-tw/afterTrading/dailyQuotes"),
}


class Mismatch(ValueError):
    pass


def _require(test, code):
    if not test:
        raise Mismatch(code)


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs), "DUPLICATE_JSON_KEY")
    return obj


def _bad_number(value):
    raise Mismatch("NONFINITE_VALUE")


def _decimal(value):
    s = str(value).strip()
    _require(len(s) <= 32 and re.fullmatch(r"(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?", s),
             "MALFORMED_NUMBER")
    return Decimal(s.replace(",", ""))


def _date(s):
    text = str(s).strip()
    if re.fullmatch(r"[0-9]{8}", text):
        return datetime.strptime(text, "%Y%m%d").date()
    y, m, d = re.split(r"[-/]", text)
    return date(int(y) + (1911 if len(y) < 4 else 0), int(m), int(d))


def _route(task, response, target, host, path):
    _require(response.get("independent_fetch") is True, "SEPARATE_REQUEST_REQUIRED")
    _require(response.get("status") == 200 and response.get("complete") is True
             and not response.get("truncated") and response.get("observed_at"), "REFERENCE_UNAVAILABLE")
    url = response["request_url"]
    endpoint = urlsplit(url)
    _require(url == task["request_url"] and endpoint.scheme == "https" and endpoint.netloc == host
             and endpoint.path == path and not endpoint.fragment, "REFERENCE_ROUTE")
    expected = {"response": ["json"]}
    if task["provider"] == "TWSE":
        expected.update(date=[target.strftime("%Y%m%d")], type=["ALLBUT0999"])
    else:
        expected.update(date=[target.strftime("%Y/%m/%d")])
    _require(parse_qs(endpoint.query, keep_blank_values=True, strict_parsing=True) == expected,
             "REFERENCE_QUERY")


def _extract(task, response):
    spec = _SCOPE.get((task["provider"], task["dataset"]))
    _require(spec is not None, "REFERENCE_NOT_BOUND")
    prefix, symbol, suffix, host, path = spec
    target = date.fromisoformat(task["period"])
    _route(task, response, target, host, path)
    obj = json.loads(response["body"].decode("utf-8-sig"), object_pairs_hook=_unique,
                     parse_float=Decimal, parse_constant=_bad_number)
    _require(str(obj["stat"]).lower() == "ok" and _date(obj["date"]) == target, "REFERENCE_DATE")
    if obj.get("params", {}).get("date"):
        _require(_date(obj["params"]["date"]) == target, "REFERENCE_REQUEST_DATE")
    tables = obj["tables"]
    if prefix == "TSE:":
        matches = [tab for tab in tables if "每日收盤行情" in tab.get("title", "")]
    else:
        matches = [tab for tab in tables if tab.get("title") == "上櫃股票行情"]
        _require(all(tab.get("title") == "上櫃股票行情" or
                     (tab.get("title") == "管理股票" and tab.get("data") == []
                      and str(tab.get("totalCount")) == "0") for tab in tables),
                 "REFERENCE_SECONDARY_TABLE")
    _require(len(matches) == 1, "PRICE_TABLE_AMBIGUOUS")
    table = matches[0]
    if table.get("date"):
        _require(_date(table["date"]) == target, "REFERENCE_TABLE_DATE")
    for stamp in re.findall(r"(\d{2,4})年(\d{1,2})月(\d{1,2})日", table["title"]):
        _require(_date("/".join(stamp)) == target, "REFERENCE_TITLE_DATE")
    headers = [s.strip() for s in table["fields"]]
    prices = ["開盤" + suffix, "最高" + suffix, "最低" + suffix, "收盤" + suffix]
    _require(len(set(headers)) == len(headers) and {symbol, "成交股數", *prices} <= set(headers),
             "REFERENCE_FIELDS")
    data = table["data"]
    _require(isinstance(data, list) and data and str(table.get("totalCount", len(data))) == str(len(data)),
             "REFERENCE_COUNT")
    result = {}
    for values in data:
        _require(isinstance(values, list) and len(values) == len(headers), "REFERENCE_WIDTH")
        row = dict(zip(headers, values))
        code = row[symbol].strip()
        _require(re.fullmatch("[A-Z0-9]{2,12}", code), "REFERENCE_CODE")
        key = (target.strftime("%Y%m%d"), prefix + code)
        _require(key not in result, "DUPLICATE_REFERENCE_KEY")
        volume = _decimal(row["成交股數"])
        _require(volume == volume.to_integral_value(), "NONINTEGER_VOLUME")
        facts = {"VOLUME": (volume, "SHARE")}
        numbers = [str(row[name]).strip() for name in prices]
        if not all(x in _MISSING for x in numbers):
            opening, high, low, close = map(_decimal, numbers)
            _require(0 < low <= min(opening, close) and max(opening, close) <= high, "REFERENCE_OHLC")
            facts.update(OPEN=(opening, _PRICE), HIGH=(high, _PRICE), LOW=(low, _PRICE), CLOSE=(close, _PRICE))
        result[key] = facts
    return result


def _reconcile(task, response, saved, meta):
    ref = _extract(task, response)
    meta.update(reference_rows=len(ref), reference_sha256=sha256(response["body"]).hexdigest(),
                reference_observed_at=response["observed_at"], reference_facts=sum(map(len, ref.values())),
                missing_ohlc_rows=sum("CLOSE" not in v for v in ref.values()))
    _require(saved["status"] in {"CANDIDATE", "PARTIAL_CANDIDATE"} and len(saved["bronze"]) == 1,
             "PARTITION_NOT_ELIGIBLE")
    source, = saved["bronze"]
    _require(source["provider"] == task["provider"] and source["dataset_hint"] == task["dataset"],
             "PARTITION_SCOPE")
    meta["input_revision"] = source["revision"]
    got, seen = {}, set()
    for idx, day, security, facts in saved["silver"]:
        _require(type(idx) is int and 0 <= idx < len(saved["raw"]) and idx not in seen, "RAW_PARENT")
        _require(saved["raw"][idx][3:] == [day, security, facts], "RAW_SILVER_MISMATCH")
        seen.add(idx)
        key = (day, security)
        _require(key not in got, "DUPLICATE_PARTITION_KEY")
        got[key] = {field: (_decimal(value), unit) for field, (value, unit) in facts.items()}
    _require(len(got) == len(saved["raw"]) == saved["raw_rows"], "UNREACHABLE_INPUT")
    common = ref.keys() & got.keys()
    meta.update(partition_rows=len(got), missing_keys=len(ref) - len(common), extra_keys=len(got) - len(common),
                changed_rows=sum(got[k] != ref[k] for k in common))
    _require(got.keys() == ref.keys(), "REFERENCE_KEY_DIFFERENCE")
    _require(got == ref, "REFERENCE_VALUE_OR_UNIT_DIFFERENCE")
    return len(ref)


def verify(task, response, saved):
    """Check one decoded, already-audited partition against separate official bytes."""
    meta = dict(rule=_RULE, scope="SECURITY_ROWS_OHLCV", research=False, financial_coverage=None)
    try:
        n = _reconcile(task, response, saved, meta)
        return dict(status="ACCEPTED", reason="REFERENCE_OHLCV_MATCH", period=task["period"],
                    row_count=n, children=[], meta=meta)
    except Mismatch as error:
        reason = str(error)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, InvalidOperation, OverflowError, RecursionError):
        reason = "MALFORMED_REFERENCE_OR_PARTITION"
    return dict(status="HOLD", reason=reason, period=task.get("period"), row_count=0, children=[], meta=meta)
