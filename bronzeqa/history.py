"""Historical market-day checks on immutable monthly evidence only.

Caller owns networking, retention and read-back. VERIFIED means all requested
close observations are present. Historical identity and research eligibility
always require separate review. No normalized price rows are exported.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import json
import re
from decimal import Decimal
from typing import Callable
from urllib.parse import urlencode

_COLUMNS = ("優先組", "市場", "月份", "歷史代碼", "候選日數", "官方活動日之間候選日數",
            "官方活動日之間日期", "同組其他待查日期", "原因", "執行前提")
_FIELDS = ("open", "high", "low", "close", "volume", "amount", "trades")
_NO_VALUE = {"", "-", "--", "---", "----", "-----", "—"}
_NUMBER = re.compile(r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?")
_ROC_DATE = re.compile(r"([0-9]{2,3})/([0-9]{1,2})/([0-9]{1,2})[*＊]?")


class _Issue(ValueError):
    """Use only fixed codes, never put untrusted values into logs."""


def _require(condition, code):
    if not condition:
        raise _Issue(code)


def _dates(values, month, allow_empty=False):
    _require(isinstance(values, (list, tuple)) and len(values) <= 31, "INVALID_DATE_LIST")
    _require(allow_empty or bool(values), "EMPTY_DATE_LIST")
    for d in values:
        _require(isinstance(d, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", d)
                 and d[:7] == month, "DATE_OUTSIDE_MONTH")
        try:
            day = dt.date.fromisoformat(d)
        except ValueError:
            raise _Issue("INVALID_DATE") from None
        # The early Taiwan trading calendar includes Saturdays.
        _require(day.weekday() != 6, "SUNDAY_NOT_IN_HISTORICAL_CALENDAR")
    _require(len(set(values)) == len(values), "DUPLICATE_TARGET_DATE")
    return sorted(values)


def _validate(group, *, request=False):
    m, mo, code = (group.get(k) for k in ("market", "month", "stock_id"))
    _require(m in ("TWSE", "TPEx"), "UNKNOWN_MARKET")
    _require(isinstance(mo, str) and re.fullmatch(
        r"(?:1999|200[0-4])-(?:0[1-9]|1[0-2])", mo), "UNSUPPORTED_PERIOD")
    pattern = r"(?!91)[1-9][0-9]{3}" if request else r"[1-9][0-9]{3}[A-Z]?"
    _require(isinstance(code, str) and re.fullmatch(pattern, code), "INVALID_SECURITY")
    key = f"{m}_{mo}_{code}"
    _require(group.get("key", key) == key, "KEY_MISMATCH")
    dates = _dates(group.get("dates"), mo)
    priority = _dates(group.get("priority_dates", []), mo, allow_empty=True)
    _require(set(priority).issubset(dates), "INVALID_PRIORITY_DATES")
    return key, dates


def groups(csv_bytes: bytes) -> list[dict]:
    """Read the pinned priority schedule without inferring any new trading day."""
    reader = csv.reader(io.StringIO(csv_bytes.decode("utf-8-sig"), newline=""), strict=True)
    _require(tuple(next(reader, [])) == _COLUMNS, "QUEUE_HEADER")
    seen, result = set(), []
    for cells in reader:
        _require(len(cells) == len(_COLUMNS), "QUEUE_WIDTH")
        tier, m, mo, code, n, inside, a, b, reason, pre = cells
        _require(pre == "VERIFY_IDENTITY_AND_EXISTING_FILES_FIRST", "PREREQUISITE")
        _require(mo[:4] in {"2000", "2001", "2002", "2003", "2004"}, "QUEUE_PERIOD")
        priority, other = a.split(), b.split()
        _require(str(len(priority)) == inside and str(len(priority)+len(other)) == n,
                 "QUEUE_COUNT")
        expected = ("A1" if mo[:4] in {"2001", "2002", "2003"} else "A2") if priority else "B"
        _require(tier == expected and bool(reason.strip()), "QUEUE_TIER")
        entry = dict(tier=tier, market=m, month=mo, stock_id=code,
                     dates=sorted(priority+other), priority_dates=sorted(priority))
        key, _ = _validate(entry, request=True)
        _require(key not in seen, "QUEUE_DUPLICATE")
        seen.add(key)
        entry["key"] = key
        result.append(entry)
    _require(bool(result), "EMPTY_QUEUE")
    return result


def url_for(group: dict) -> str:
    """Use only fixed official endpoints, never a URL supplied by a response."""
    _validate(group, request=True)
    code, month = group["stock_id"], group["month"]
    if group["market"] == "TWSE":
        return "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY_AVG?" + urlencode(
            {"date": month.replace("-", "")+"01", "stockNo": code, "response": "csv"})
    return "https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock?" + urlencode(
        {"code": code, "date": month.replace("-", "/")+"/01", "response": "json"})


def is_allowed_url(url: str) -> bool:
    """Exact history route check for a shared HTTP client; redirects remain disabled."""
    if not isinstance(url, str):
        return False
    return bool(re.fullmatch(
        r"https://(?:www\.twse\.com\.tw/rwd/zh/afterTrading/STOCK_DAY_AVG\?"
        r"date=(?:1999|200[0-4])(?:0[1-9]|1[0-2])01&stockNo=(?!91)[1-9][0-9]{3}&response=csv"
        r"|www\.tpex\.org\.tw/www/zh-tw/afterTrading/tradingStock\?"
        r"code=(?!91)[1-9][0-9]{3}&date=(?:1999|200[0-4])%2F(?:0[1-9]|1[0-2])%2F01&response=json)",
        url))


def _day(label, mo):
    match = _ROC_DATE.fullmatch(str(label).strip())
    _require(match, "NON_DAILY_ROW")
    year, month, day = map(int, match.groups())
    try:
        val = dt.date(year+1911, month, day)
    except ValueError:
        raise _Issue("BAD_ROC_DATE") from None
    _require(val.isoformat()[:7] == mo, "RESPONSE_PERIOD_MISMATCH")
    _require(val.weekday() != 6, "RESPONSE_SUNDAY")
    return val.isoformat()


def _number(value, *, integer=False):
    if value is None:
        return None
    text = str(value).strip()
    if text in _NO_VALUE:
        return None
    _require(len(text) <= 48 and _NUMBER.fullmatch(text), "INVALID_NUMERIC_FIELD")
    number = Decimal(text.replace(",", ""))
    _require(not integer or number == number.to_integral_value(), "NONINTEGER_QUANTITY")
    return number


def _twse(blob, group):
    mo, code = group["month"], group["stock_id"]
    try:
        content = blob.decode("utf-8-sig")
    except UnicodeDecodeError:
        content = blob.decode("cp950")
    raw = csv.reader(io.StringIO(content, newline=""), strict=True)
    title = next(raw, [])
    _require(title and not any(title[1:]), "TWSE_TITLE")
    title_match = re.fullmatch(r"([0-9]{2,3})年([0-9]{1,2})月\s+([0-9A-Z]+)\s+.+?\s+日收盤價及月平均收盤價",
                               title[0].strip())
    _require(title_match, "TWSE_TITLE")
    y, m, stock = title_match.groups()
    _require(stock == code and f"{int(y)+1911}-{int(m):02}" == mo, "REPORT_KEY_MISMATCH")
    header = next(raw, [])
    _require(header[:2] == ["日期", "收盤價"] and not any(header[2:]), "TWSE_COLUMNS")
    footer = False
    entries = {}
    for line, r in enumerate(raw, 3):
        if not r or not any(r):
            continue
        if r[0].strip() == "月平均收盤價":
            _require(not footer and len(r) >= 2 and not any(r[2:]), "TWSE_FOOTER")
            footer = True
            continue
        if footer:
            _require(len(r) == 1 and not _ROC_DATE.fullmatch(r[0].strip()), "ROW_AFTER_FOOTER")
            continue
        _require(len(r) >= 2 and not any(r[2:]), "TWSE_WIDTH")
        d = _day(r[0], mo)
        _require(d not in entries, "DUPLICATE_DAY")
        entries[d] = (line, {"close": _number(r[1])})
    _require(footer, "TWSE_TRUNCATED")
    return entries, "CLOSE_ONLY", "TWSE_MARKET_TIME"


def _unique_pairs(items):
    obj = {}
    for name, val in items:
        _require(name not in obj, "DUPLICATE_JSON_KEY")
        obj[name] = val
    return obj


def _tpex(blob, group):
    mo, code = group["month"], group["stock_id"]
    obj = json.loads(blob.decode("utf-8-sig"), object_pairs_hook=_unique_pairs,
                     parse_float=Decimal)
    _require(isinstance(obj, dict) and str(obj.get("stat", "")).lower() == "ok", "TPEX_STATUS")
    tables = obj.get("tables")
    _require(isinstance(tables, list) and len(tables) == 1, "TPEX_TABLE")
    t = tables[0]
    _require(isinstance(t, dict) and t.get("title") == "個股日成交資訊", "TPEX_TITLE")
    expected = mo.replace("-", "")+"01"
    _require(obj.get("code") == code and obj.get("date") == t.get("date") == expected,
             "REPORT_KEY_MISMATCH")
    subtitle = re.fullmatch(r"([0-9A-Z]+)\s+.+?\s+([0-9]{2,3})年([0-9]{1,2})月",
                            str(t.get("subtitle", "")).strip())
    _require(subtitle and subtitle[1] == code and
             f"{int(subtitle[2])+1911}-{int(subtitle[3]):02}" == mo, "REPORT_KEY_MISMATCH")
    names = ["".join(str(f).split()) for f in t.get("fields", [])]
    _require(len(names) == 9 and names[0] == "日期" and
             names[3:] == ["開盤", "最高", "最低", "收盤", "漲跌", "筆數"], "TPEX_COLUMNS")
    units = {("成交仟股", "成交仟元"): "THOUSAND_SHARES_THOUSAND_TWD",
             ("成交千股", "成交千元"): "THOUSAND_SHARES_THOUSAND_TWD",
             ("成交股數", "成交金額(元)"): "SHARES_TWD"}.get(tuple(names[1:3]))
    _require(units, "TPEX_UNIT_UNKNOWN")
    data = t.get("data")
    _require(isinstance(data, list) and str(len(data)) == str(t.get("totalCount")), "TPEX_ROW_COUNT")
    entries = {}
    for line, r in enumerate(data, 1):
        _require(isinstance(r, list) and len(r) == len(names), "TPEX_WIDTH")
        d = _day(r[0], mo)
        _require(d not in entries, "DUPLICATE_DAY")
        entries[d] = (line, {field: _number(r[idx], integer=idx in (1, 2, 8))
                             for field, idx in zip(_FIELDS, (3, 4, 5, 6, 1, 2, 8))})
    scope = ("TPEX_EXCLUDING_BLOCK" if any("不含上櫃股票鉅額交易" in str(msg)
                                              for msg in t.get("notes", [])) else "UNCONFIRMED")
    return entries, units, scope


def verify(group: dict, blob: bytes) -> dict:
    """Return evidence locators (1-based CSV record / JSON data row) and counts.

    Unlisted dates, including possible suspensions, always remain unclassified.
    """
    key, dates = _validate(group)
    evidence = dict(key=key, market=group["market"], month=group["month"],
                    stock_id=group["stock_id"], sha256=hashlib.sha256(blob).hexdigest(),
                    size=len(blob), status="ERROR", identity_verified=False, admissible=False,
                    target_count=len(dates), covered_count=0, covered_dates=[],
                    pending_dates=dates, field_counts=dict.fromkeys(_FIELDS, 0),
                    evidence_only=True, issues=[])
    try:
        _require(0 < len(blob) <= 2*1024*1024, "EMPTY_OR_OVERSIZE_RESPONSE")
        _require(not blob.lstrip().lower().startswith(b"<"), "HTML_OR_XML_RESPONSE")
        parse = _twse if group["market"] == "TWSE" else _tpex
        entries, unit, scope = parse(blob, group)
    except _Issue as exc:
        evidence["issues"] = [str(exc)]
        return evidence
    except (UnicodeError, ValueError, TypeError, csv.Error, RecursionError):
        evidence["issues"] = ["UNPARSEABLE_MONTH"]
        return evidence
    flags = {"HISTORICAL_IDENTITY_PENDING"}
    if unit == "CLOSE_ONLY":
        flags.add("CLOSE_ONLY")
    if unit == "THOUSAND_SHARES_THOUSAND_TWD":
        flags.add("LIMITED_DISPLAY_PRECISION")
    if scope == "UNCONFIRMED":
        flags.add("TRADE_SCOPE_PENDING")
    covered, missing, unpriced, invalid_range, locators, seven = [], [], [], [], {}, []
    for date in dates:
        if date not in entries:
            missing.append(date)
            continue
        position, row = entries[date]
        locators[date] = position
        if not row["close"]:
            unpriced.append(date)
            if any(row.get(f) for f in _FIELDS[4:]):
                flags.add("ACTIVITY_WITHOUT_CLOSE")
            continue
        if row.get("high") and row.get("low") and not (
                row["low"] <= row["close"] <= row["high"] and
                (not row.get("open") or row["low"] <= row["open"] <= row["high"])):
            invalid_range.append(date)
            continue
        covered.append(date)
        for f, value in row.items():
            if value:
                evidence["field_counts"][f] += 1
        if all(row.get(f) for f in _FIELDS):
            seven.append(date)
        elif unit != "CLOSE_ONLY":
            flags.add("PARTIAL_FIELDS")
    if missing:
        flags.add("NO_DAILY_ROW")
    if unpriced:
        flags.add("NO_POSITIVE_CLOSE")
    if invalid_range:
        flags.add("PRICE_RANGE_REVIEW")
    pending = sorted(missing + unpriced + invalid_range)
    status = "REVIEW" if not covered else ("PARTIAL" if pending else "VERIFIED")
    evidence.update(status=status, issues=sorted(flags), unit=unit, trade_scope=scope,
                    covered_dates=covered, covered_count=len(covered), pending_dates=pending,
                    no_row_dates=missing, no_price_dates=unpriced, range_hold_dates=invalid_range,
                    seven_displayed_dates=seven, source_rows=locators, scope="CLOSE_EVIDENCE_ONLY")
    return evidence


def fetch_one(group: dict, get: Callable[[str], bytes]) -> tuple[dict, bytes]:
    """Make one request. Caller appends original bytes to a private archive and rechecks."""
    url = url_for(group)
    _require(is_allowed_url(url), "ROUTE_NOT_ALLOWED")
    blob = get(url)
    result = verify(group, blob)
    result["url"] = url
    return result, blob
