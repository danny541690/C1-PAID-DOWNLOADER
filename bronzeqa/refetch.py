"""One public GET for an independently identified Bronze object or single member.

URLs are rebuilt locally. The injected transport must prohibit redirects, attach no
credentials, enforce time/byte limits and implement shared per-source rate control.
A member response is never represented as the original ZIP. Never writes files.
"""
import datetime as dt
import hashlib
import html
import io
import json
import re
import urllib.parse as up
import zipfile

# Pinned v093_three_year_repair.DAILY. Historical route templates only.
_ROUTES = {
    "TWSE": {
        "prices_indices": ("afterTrading/MI_INDEX", "type=ALLBUT0999"),
        "institutional": ("fund/T86", "selectType=ALLBUT0999"),
        "margin": ("marginTrading/MI_MARGN", "selectType=ALL"),
        "valuation": ("afterTrading/BWIBBU_d", "selectType=ALL"),
        "lending": ("marginTrading/TWT93U", ""),
        "foreign_holdings": ("fund/MI_QFIIS", "selectType=ALLBUT0999"),
    },
    "TPEx": {
        "prices": ("afterTrading/dailyQuotes", ""),
        "institutional": ("insti/dailyTrade", "type=Daily&sect=AL"),
        "margin": ("margin/balance", ""),
        "lending": ("margin/sbl", ""),
        "foreign_holdings": ("insti/qfii", ""),
        "marketcap": ("afterTrading/dailyMarktVal", ""),
        "valuation": ("afterTrading/peQryDate", "cate="),
        "indices": ("afterTrading/indexSummary", ""),
    },
}
_BASE = {"TWSE": "https://www.twse.com.tw/rwd/zh/", "TPEx": "https://www.tpex.org.tw/www/zh-tw/"}
_FLOOR = {"prices_indices": "2004-02-11", "institutional": "2012-05-02", "margin": "2001-01-01",
          "valuation": "2005-09-02", "lending": "2005-07-01", "foreign_holdings": "2004-02-11"}
_MOPS = "https://mopsov.twse.com.tw/nas/t21/"
_HEX = r"[0-9a-f]{64}"
_BLOCK = {"FinMind_Backer": "AUTHENTICATED_REQUEST_RECEIPT_REQUIRED",
          "TDCC": "CURRENT_MENU_AND_FORM_REQUIRED",
          "TAIFEX": "HISTORICAL_FORM_AND_SCOPE_REQUIRED",
          "NDC": "SOURCE_ATTACHMENT_AND_MONTH_PROOF_REQUIRED"}
_MAX = 48 * 1024 * 1024


class _Review(Exception):
    pass


def _need(ok, why):
    if not ok:
        raise _Review(why)


def _sha(blob):
    return hashlib.sha256(blob).hexdigest()


def _day(value):
    day = dt.date.fromisoformat(value)
    _need(day.isoformat() == value and day <= dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date(),
          "DATE_UNPROVEN")
    return day


def _build(source, cat, period):
    if source == "MOPS":
        match = re.fullmatch(r"revenue_(sii|otc)_([01])", cat)
        _need(match, "MOPS_CATEGORY_UNPROVEN")
        month = _day(period + "-01")
        _need(period < dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y-%m")
              and month.year >= 2000, "MONTH_NOT_CLOSED")
        return f"{_MOPS}{match[1]}/t21sc03_{month.year-1911}_{month.month}_{match[2]}.html"
    day = _day(period)
    if source == "TWSE" and cat == "sample2330":
        _need(day.year == 2024 and day.day == 2, "SAMPLE_SCOPE")
        return _BASE[source] + "afterTrading/STOCK_DAY?date=" + day.strftime("%Y%m%d") + "&stockNo=2330&response=json"
    _need(cat in _ROUTES[source], "CATEGORY_NOT_ALLOWED")
    _need(period >= (_FLOOR[cat] if source == "TWSE" else "2007-04-21"), "HISTORICAL_ROUTE_REQUIRED")
    path, extra = _ROUTES[source][cat]
    day_key = day.strftime("%Y%m%d" if source == "TWSE" else "%Y/%m/%d")
    return (_BASE[source] + path + "?" + up.urlencode({"date": day_key, "response": "json"})
            + ("&" + extra if extra else ""))


def _same_url(a, b):
    if not isinstance(a, str) or len(a) > 512 or re.search(r"[^!-~]|[#]", a):
        return False
    path, _, query = a.partition("?")
    target, _, canonical = b.partition("?")
    return (
        path == target and a.count("?") == b.count("?")
        and sorted(query.split("&")) == sorted(canonical.split("&")))


def is_allowed_url(url: str) -> bool:
    """Exact HTTPS paths, query cardinality, date form and fixed selectors. No credentials."""
    try:
        if not isinstance(url, str) or len(url) > 512:
            return False
        m = re.fullmatch(re.escape(_MOPS) + r"(sii|otc)/t21sc03_([0-9]{2,3})_([0-9]{1,2})_([01])[.]html", url)
        if m:
            return url == _build("MOPS", "revenue_" + m[1] + "_" + m[4], f"{1911+int(m[2])}-{int(m[3]):02d}")
        for source, base in _BASE.items():
            if not url.startswith(base):
                continue
            params = up.parse_qs(up.urlsplit(url).query, keep_blank_values=True, max_num_fields=6)
            date = params.get("date", [""])[0]
            iso = dt.datetime.strptime(date, "%Y%m%d" if source == "TWSE" else "%Y/%m/%d").date().isoformat()
            routes = list(_ROUTES[source].items())
            if source == "TWSE":
                routes.append(("sample2330", ("afterTrading/STOCK_DAY", "")))
            for cat, (path, _) in routes:
                if url.startswith(base + path + "?"):
                    return _same_url(url, _build(source, cat, iso))
    except (ValueError, TypeError, _Review):
        pass
    return False


def _unique(items):
    obj = dict(items)
    _need(len(obj) == len(items), "AMBIGUOUS_JSON")
    return obj


def _request(meta, evidence):
    source = meta["source"]
    _need(source in ("TWSE", "TPEx", "MOPS"), _BLOCK.get(source, "UNSUPPORTED_SOURCE"))
    sha = meta["stored_sha256"]
    _need(re.fullmatch(_HEX, sha) and int(meta["stored_bytes"]) >= 0, "STORED_IDENTITY_UNPROVEN")
    period = meta["folder_period"]
    _day(period + "-01")
    parts = meta["relative_path"].split("/")
    _need(len(parts) == 4 and parts[:3] == [period[:4], source, period] and
          re.fullmatch(r"[A-Za-z0-9_.-]+", parts[-1]), "PATH_SCOPE_UNPROVEN")
    name = parts[-1]
    if meta["archive_kind"] == "zip" and name.endswith(".zip"):
        # Do not trust a corrupted archive to specify which request to send.
        _need(evidence and len(evidence) == int(meta["stored_bytes"]) and _sha(evidence) == sha,
              "AUTHENTIC_SINGLE_MEMBER_RECEIPT_REQUIRED")
        with zipfile.ZipFile(io.BytesIO(evidence)) as archive:
            entries = archive.infolist()
            _need(len(entries) == 2 and len({a.filename for a in entries}) == 2, "MULTI_UNIT_OR_MISSING_RECEIPT")
            info = archive.getinfo("manifest.json")
            _need(info.file_size <= 2_000_000, "MANIFEST_SIZE_LIMIT")
            manifest = json.loads(archive.read(info), object_pairs_hook=_unique)
            units = manifest.get("units")
            _need(isinstance(units, list) and len(units) == 1 and "receipts" not in manifest,
                  "MULTI_UNIT_OR_MISSING_RECEIPT")
            row = units[0]
            _need(manifest.get("source", source) == row["source"] == source
                  and manifest.get("month", period) == row.get("month", period) == period,
                  "RECEIPT_SCOPE_MISMATCH")
            _need(row["file"] != "manifest.json" and re.fullmatch(r"[A-Za-z0-9_.-]+", row["file"]),
                  "MEMBER_PATH_UNPROVEN")
            member = archive.getinfo(row["file"])
            _need(re.fullmatch(_HEX, row["sha256"]) and 0 < member.file_size <= _MAX
                  and member.file_size == int(row.get("bytes", member.file_size)),
                  "MEMBER_IDENTITY_UNPROVEN")
            if "bytes" not in row:
                _need(_sha(archive.read(member)) == row["sha256"], "MEMBER_UNPROVEN")
            cat, date = row["category"], row["period"]
            _need(date[:7] == period and row.get("date", date) == date and not row.get("params")
                  and row.get("method", "GET") == "GET", "RECEIPT_PERIOD_OR_METHOD")
            url = _build(source, cat, date)
            _need(_same_url(row["url"], url) and _same_url(row.get("final_url", url), url),
                  "RECEIPT_URL_MISMATCH")
            return cat, date, url, row["sha256"]
    # Pinned annual_actual_firstpass.py defines these *exact* sample filenames for 2024.
    _need(meta["archive_kind"] == "plain" and period.startswith("2024-"), "ORIGINAL_REQUEST_UNPROVEN")
    otc = re.fullmatch(r"OTC_DAILY_QUOTES_(0[1-7])[.]json", name)
    rev = re.fullmatch(r"MONTHLY_REVENUE_(sii|otc)[.]html", name)
    if source == "TPEx" and otc:
        cat, date = "prices", period + "-" + otc[1]
    elif source == "TWSE" and name == "STOCK_DAY_2330.json":
        cat, date = "sample2330", period + "-02"
    elif source == "MOPS" and rev:
        cat, date = "revenue_" + rev[1] + "_0", period
    else:
        raise _Review("ORIGINAL_REQUEST_UNPROVEN")
    return cat, date, _build(source, cat, date), None


def _validate(source, cat, date, raw):
    if source == "MOPS":
        for enc in ("utf-8-sig", "cp950", "big5hkscs"):
            try:
                text = raw.decode(enc)
                break
            except UnicodeDecodeError:
                continue
        else:
            raise _Review("ENCODING_UNPROVEN")
        y, m = map(int, date.split("-"))
        plain = html.unescape(re.sub("<[^>]+>", " ", text))
        _need(re.search(str(y - 1911) + r"\s*年\s*0?" + str(m) + r"\s*月", plain)
              and re.search("<table", text, re.I) and re.search(r"<td[^>]*>\s*[1-9][0-9]{3}\s*</td>", text, re.I)
              and "營業收入" in plain, "MOPS_PERIOD_OR_TABLE_UNPROVEN")
        return
    obj = json.loads(raw, object_pairs_hook=_unique)
    _need(isinstance(obj, dict) and str(obj.get("stat", "")).lower() == "ok", "API_STATUS_UNPROVEN")
    d = str(obj.get("date", "")).replace("/", "").replace("-", "")
    if cat == "sample2330":
        _need(d[:6] == date[:7].replace("-", "") and "2330" in obj.get("title", ""), "STOCK_MONTH_MISMATCH")
    else:
        _need(d == date.replace("-", ""), "RESPONSE_DATE_MISMATCH")
    tables = obj.get("tables") or [obj]
    valid = False
    for tab in tables:
        header, data = tab.get("fields"), tab.get("data")
        if not data or not header:
            continue
        _need(isinstance(header, list) and isinstance(data, list)
              and all(isinstance(r, list) and len(r) == len(header) for r in data), "TABLE_SHAPE")
        if cat in ("prices", "prices_indices"):
            if not ({"代號", "證券代號", "股票代號"} & set(header) and {"收盤價", "收盤"} & set(header)):
                continue
        valid = True
    _need(valid, "EMPTY_OR_UNPROVEN_TABLE")


def refetch(meta: dict, get, evidence: bytes = b"") -> tuple[dict, bytes]:
    """At most one GET. Opaque or unsupported inputs remain REVIEW, never guessed."""
    try:
        cat, date, url, member_hash = _request(meta, evidence)
        _need(is_allowed_url(url), "ROUTE_NOT_ALLOWED")
    except _Review as exc:
        return {"status": "REVIEW", "issues": [str(exc)]}, b""
    except Exception:
        return {"status": "REVIEW", "issues": ["REQUEST_BINDING_INVALID"]}, b""
    result = {"source_url": url, "category": cat, "period": date,
              "scope": "ZIP_MEMBER_ONLY" if member_hash else "ORIGINAL_RESPONSE"}
    try:
        raw = get(url)
    except Exception as exc:
        code = getattr(exc, "code", None)
        reason = "HTTP_" + str(code) if type(code) is int and 100 <= code <= 599 else "TRANSPORT_ERROR"
        if str(exc) in {"ACCESS_PAUSED", "CIRCUIT_OPEN", "EXHAUSTED", "HTTP_REVIEW",
                        "INVALID_SIZE", "RETRY_LATER", "URL_NOT_APPROVED"}:
            reason = str(exc)
        return dict(result, status="ERROR", issues=[reason]), b""
    if not isinstance(raw, bytes) or not raw or len(raw) > _MAX:
        return dict(result, status="ERROR", issues=["RESPONSE_MISSING_OR_LIMIT"]), b""
    digest = _sha(raw)
    result.update(sha256=digest, bytes=len(raw))
    try:
        _validate(meta["source"], cat, date, raw)
    except _Review as exc:
        return dict(result, status="REVIEW", issues=[str(exc)]), b""
    except Exception:
        return dict(result, status="ERROR", issues=["RESPONSE_NOT_VALID"]), b""
    if member_hash:
        result.update(original_member_sha256=member_hash, member_sha_match=(digest == member_hash))
        return dict(result, status="CANDIDATE", issues=["MEMBER_ONLY_RECHECK_REQUIRED"]), raw
    exact = digest == meta["stored_sha256"] and len(raw) == int(meta["stored_bytes"])
    return dict(result, status="EXACT" if exact else "CANDIDATE",
                issues=[] if exact else ["NEW_VERSION_REVIEW_REQUIRED"]), raw
