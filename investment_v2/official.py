"""Official-source Bronze planning & offline acceptance. Only Hub may fetch or commit."""
import csv
import datetime as dt
import hashlib
import io
import re

from bronze_auto import coverage
from bronze_auto import sources as src


NDC_INDEX = ("https://www.ndc.gov.tw/News_Content.aspx?"
             "n=9D32B61B1E56E558&s=C367F13BF38C5711&sms=9D3CAFD318C60877")
# TWSE holidaySchedule queryYear 115, 116. Scheduling hints, not proof of publication.
_CLOSED = {
    2026: "01-01 02-12 02-13 02-16 02-17 02-18 02-19 02-20 02-27 04-03 04-06 05-01 06-19 09-25 09-28 10-09 10-26 12-25",
    2027: "01-01 02-02 02-03 02-04 02-05 02-08 02-09 02-10 03-01 04-05 04-06 04-30 06-09 09-15 09-28 10-11 10-25 12-24 12-31",
}
_OPT_HEADER = ("交易日期,契約,到期月份(週別),履約價,買賣權,開盤價,最高價,最低價,收盤價,成交量,"
               "結算價,未沖銷契約數,最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,"
               "是否因訊息面暫停交易,交易時段,漲跌價,漲跌%,契約到期日").split(",")


def is_trading_day(day):
    day = dt.date.fromisoformat(str(day)[:10])
    return day.weekday() < 5 and str(day)[5:] not in _CLOSED.get(day.year, "").split()


def plan(begin, now):
    """Inclusive ISO start, Taipei clock. Snapshot request date is never the observation date."""
    first, today = dt.date.fromisoformat(begin), now.date()
    if first > today:
        raise ValueError("START_AFTER_TAIPEI_TODAY")
    tasks, unknown, reg = [], [], src.SourceRegistry()
    specs = [s for s in src.default_specs() if s["provider"] in {"TWSE", "TPEx", "TAIFEX", "MOPS", "TDCC"}]
    specs.append(dict(reg.discovery_specs()[0], entity="open_data", request_url=NDC_INDEX))
    for spec in specs:
        provider = spec["provider"]
        lo, hi = first, today
        if provider in {"TWSE", "TPEx", "TAIFEX"}:
            cutoff = 20 if spec["dataset"] in {"margin", "foreign_holdings", "lending"} else {
                "TWSE": 16, "TPEx": 17, "TAIFEX": 18}[provider]
            if now.hour < cutoff:
                hi -= dt.timedelta(days=1)
            if hi < lo:
                continue
        elif provider == "MOPS":
            # Monthly publication can lag. Revisit the last completed month even on day 1.
            hi = today.replace(day=1) - dt.timedelta(days=1)
            recent = hi.replace(day=1) - dt.timedelta(days=1) if today.day <= 10 else hi
            lo = min(first, recent).replace(day=1)
        else:
            lo = hi = today
        batch = reg.plan(spec, str(lo), str(hi))
        if provider == "MOPS":
            for item in batch["tasks"]:
                item["publication_cutoff"] = str(today)
        tasks.extend(t for t in batch["tasks"] if provider not in {"TWSE", "TPEx", "TAIFEX"}
                     or is_trading_day(t["period"]))
        unknown.extend(u for u in batch["unknown"] if u["code"] not in {
            "OFFICIAL_POPULATION_NOT_FROZEN", "SNAPSHOT_ENDPOINT_CANNOT_BACKFILL_HISTORY"})
    return tasks, unknown


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _out(status, reason, period=None, row_count=0, children=None, **meta):
    return dict(status=status, reason=reason, period=period, row_count=row_count,
                children=children or [], meta=meta)


def _discover(task, raw):
    url = task["request"]["url"]
    if url != NDC_INDEX:
        return _out("HOLD", "NDC_UNRECOGNIZED_CATALOG")
    doc = src.discover_ndc_downloads(raw, url)
    choices = [d for d in doc["downloads"] if d["extension"] == "zip"
               and re.search("景氣指標及燈號|新聞稿附件數列", d["title"])]
    if len(choices) != 1:
        return _out("HOLD", "NDC_ATTACHMENT_MISSING_OR_AMBIGUOUS")
    item = choices[0]
    cutoff = task["requested_cutoff"]
    spec = dict(provider="NDC", dataset="business", api_mode="PUBLISHED_BUNDLE", frequency="MONTH",
                entity="all", request_url=item["url"], catalog_entry_id=_sha(item["url"].encode()),
                catalog_evidence={"source_url": url, "source_sha256": _sha(raw)},
                published_period_hint=src._announcement_period(item["title"]))
    kids = src.SourceRegistry().plan(spec, cutoff, cutoff)["tasks"]
    if len(kids) != 1:
        return _out("HOLD", "NDC_UNVERIFIED_ATTACHMENT")
    return _out("DISCOVERY", "NDC_CATALOG_ONLY", children=kids, sha256=_sha(raw))


def _parse(task, raw, response):
    # Both adjustments affect only the parser's view. Persist the unchanged official bytes.
    body, variant = raw, "NATIVE"
    if task["provider"] == "TPEx" and task["dataset"] == "prices":
        obj = src._json(raw)
        tables = obj.get("tables", []) if isinstance(obj, dict) else []
        if len(tables) == 2:
            primary, extra = tables
            if (primary.get("title") == "上櫃股票行情" and extra.get("title") == "管理股票"
                    and extra.get("fields") == primary.get("fields")
                    and extra.get("data") == [] and str(extra.get("totalCount")) == "0"):
                body = src._encode(dict(obj, tables=[primary]))
                variant = "TPEX_EMPTY_MANAGED_TABLE"
    elif task["provider"] == "TAIFEX" and task["dataset"] == "opt":
        first, sep, rest = raw.partition(b"\n")
        header = first.rstrip(b"\r")
        if sep and header.endswith(b",") and src._decode(header)[0].split(",") == _OPT_HEADER + [""]:
            body = header[:-1] + first[len(header):] + sep + rest
            variant = "OPT_HEADER_ONLY_TRAILING_COMMA"
    parsed = src.inspect_payload(task, body, response)
    return parsed, variant


def _read_opt(raw, parsed, period):
    """Independent strict DictReader checks all values, including the missing header-only cell."""
    reader = csv.DictReader(io.StringIO(src._decode(raw)[0]), strict=True)
    if reader.fieldnames != _OPT_HEADER + [""]:
        raise ValueError("OPT_HEADER")
    keys = set()
    for idx, row in enumerate(reader):
        if row.pop("") is not None or None in row or any(v is None for v in row.values()):
            raise ValueError("OPT_WIDTH")
        if src._day(row["交易日期"]) != period or dict(row, __period=period) != parsed["rows"][idx]:
            raise ValueError("OPT_CELL_MISMATCH")
        key = tuple(row[_OPT_HEADER[i]].strip() for i in (0, 1, 2, 3, 4, 17))
        if not all(key) or key in keys:
            raise ValueError("OPT_KEY")
        keys.add(key)
    return len(keys)


def _check(task, response, readback=None):
    raw = response.get("body")
    code = response.get("status")
    if code != 200:
        transient = code in (408, 425, 429) or isinstance(code, int) and 500 <= code < 600
        return _out("RETRY" if transient else "EMPTY" if code in (204, 404) else "HOLD", "HTTP_" + str(code))
    if response.get("request_url", task["request_url"]) != task["request_url"]:
        return _out("HOLD", "RESPONSE_URL_MISMATCH")
    if response.get("complete") is not True or response.get("truncated"):
        return _out("RETRY", "INCOMPLETE_RESPONSE")
    if not isinstance(raw, bytes) or not raw.strip():
        return _out("EMPTY", "EMPTY_NOT_PROOF_OF_ABSENCE")
    if readback is not None and (not isinstance(readback, bytes) or raw != readback):
        return _out("HOLD", "READBACK_MISMATCH")
    if task["provider"] == "NDC" and task["dataset"] == "publication_catalog":
        return _discover(task, raw)
    if task["provider"] not in {"TWSE", "TPEx", "TAIFEX", "TDCC", "MOPS", "NDC"}:
        return _out("HOLD", "UNKNOWN_OFFICIAL_PROVIDER")
    parsed, variant = _parse(task, raw, response)
    problems = [d["code"] for d in parsed["diagnostics"] if d.get("severity") == "HOLD"]
    if problems or not parsed.get("eligible_for_acceptance") or parsed.get("status") != "PARSED":
        why = problems[0] if problems else "NATIVE_VALIDATION_FAILED"
        empty = why in {"EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE", "OFFICIAL_ERROR_OR_EMPTY_UNPROVEN"}
        return _out("EMPTY" if empty else "HOLD", why)
    period, n = parsed["observed_latest"], parsed["row_count"]
    if variant == "OPT_HEADER_ONLY_TRAILING_COMMA" and parsed.get("csv_trailing_empty_fields"):
        return _out("HOLD", "OPT_UNEXPECTED_DATA_WIDTH")
    meta = dict(sha256=_sha(raw), variant=variant, native_key_sha256=parsed["native_key_sha256"],
                actual_period=period, observed_first=parsed["period_start"],
                request_period=task["period"], financial_coverage=None, research=False,
                readback_verified=readback is not None)
    if task["provider"] == "MOPS":
        if task.get("publication_cutoff") and parsed["issued"] > task["publication_cutoff"]:
            return _out("HOLD", "MOPS_FUTURE_ISSUE")
        meta.update(issued=parsed["issued"], partition=parsed["partition"], unit=parsed["unit"])
    if task["provider"] == "NDC":
        meta.update(publication_freshness=parsed["publication_freshness"],
                    vintage=parsed["vintage"], source_count_unit=parsed["parser_count_unit"])
    if readback is not None:
        if variant == "OPT_HEADER_ONLY_TRAILING_COMMA":
            count = _read_opt(readback, parsed, period)
        else:
            contract = dict(parsed["coverage_contract"], raw_sha256=_sha(raw))
            count = len(coverage.parse_records(parsed["coverage_scope"], readback, contract))
        if count != n and not (task["provider"] == "NDC" and count > n):
            return _out("HOLD", "READBACK_RECORD_COUNT_MISMATCH")
        meta["native_readback_count"] = count
    return _out("ACCEPTED", "BRONZE_READBACK_OK" if readback is not None else "CANDIDATE_ONLY",
                period, n, **meta)


def inspect(task, response):
    """Candidate validation only. Never promote this result without verify()."""
    try:
        return _check(task, response)
    except Exception as exc:
        return _out("HOLD", "INSPECT_" + src._error_code(exc))


def verify(task, response, readback):
    """Independently parse the persisted raw bytes, fail closed without affecting another lane."""
    if not isinstance(readback, bytes):
        return _out("HOLD", "READBACK_REQUIRED")
    try:
        return _check(task, response, readback)
    except Exception as exc:
        return _out("HOLD", "VERIFY_" + src._error_code(exc))
