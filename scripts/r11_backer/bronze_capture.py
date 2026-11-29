"""Verify FinMind capture integrity and describe data quality without altering the original."""

from collections import Counter
from datetime import date, datetime
import gzip
import json
from math import isfinite

from .bulk_manifest import RD_OPTIONS_VERSION, RD_SOURCE_VERSION, check_window
from .integration_pilot import digest, encode
from .release_rehearsal import RehearsalError, require
from .v2_registry import check_parameters, key_value, observation_date

POLICY = "R12_V26RB_BRONZE_CAPTURE_V01_V07"
VERIFIED = "BRONZE_CAPTURE_VERIFIED"
PAGE_MARKERS = {"next", "next_page", "next_cursor", "nextPage", "nextPageToken", "next_token", "cursor",
                "has_more", "has_next", "hasMore", "hasNext", "total_pages", "totalPages", "pagination"}


def observation(rule, row):
    value = row.get(rule.date_field)
    if not isinstance(value, str):
        return None
    try:
        if rule.date_format == "month" and len(value) == 7:
            return str(date.fromisoformat(value + "-01"))
        if rule.date_format == "daily_timestamp":
            return str(observation_date(rule.dataset, value))
        return str(date.fromisoformat(value))
    except (AttributeError, TypeError, ValueError):
        try:
            return str(datetime.fromisoformat(value).date())
        except ValueError:
            return None


def page_response(item, params, raw):
    """A successful full native envelope can contain unknown or changing row shapes."""
    rule = check_window(item)
    first, last = check_parameters(rule, params)
    base = {key: value for key, value in params.items() if rule.page_field is None or key != rule.cursor_parameter}
    require(base == item["parameters"], "BRONZE_WRONG_QUERY_PARAMETERS")
    require(type(raw) is bytes and 0 < len(raw) <= item["raw_limit"], "BRONZE_RESPONSE_SIZE")
    try:
        reply = json.loads(raw)
    except (ValueError, UnicodeError) as error:
        raise RehearsalError("BRONZE_INVALID_JSON") from error
    require(isinstance(reply, dict) and type(reply.get("status")) is int and reply["status"] == 200 and
            isinstance(reply.get("data"), list), "BRONZE_API_NOT_SUCCESSFUL")
    if reply.get("dataset") is not None:
        require(reply["dataset"] == item["dataset"], "BRONZE_WRONG_RESPONSE_DATASET")
    for label in ("parameters", "query"):
        echoed = reply.get(label)
        if isinstance(echoed, dict):
            require(all(key not in echoed or echoed[key] == value for key, value in params.items()),
                    "BRONZE_WRONG_RESPONSE_QUERY")
    require(not (reply.get("truncated") or reply.get("partial") or reply.get("is_truncated")), "BRONZE_TRUNCATED_BODY")
    require(not ((PAGE_MARKERS & reply.keys()) - {rule.page_field}), "BRONZE_UNDOCUMENTED_PAGINATION")
    cursor = None
    if rule.page_field:
        require(rule.page_field in reply, "BRONZE_MISSING_PAGE_TERMINATOR")
        cursor = reply[rule.page_field]
        require(cursor is None or key_value(cursor), "BRONZE_INVALID_PAGE_TOKEN")
    rows = reply["data"]
    objects = [row for row in rows if isinstance(row, dict)]
    identities = [row[rule.identity_field] for row in objects if rule.identity_field in row and key_value(row[rule.identity_field])]
    entity_mismatch = sum(str(value) != str(params["data_id"]) for value in identities) if "data_id" in params else 0
    require(not identities or entity_mismatch < len(identities), "BRONZE_WRONG_RESPONSE_ENTITY")
    if item["dataset"] == "TaiwanStockTotalReturnIndex" and item["mode"] == "SERIES_RANGE":
        require(not entity_mismatch, "BRONZE_WRONG_RESPONSE_ENTITY")
    dates = [day for row in objects if rule.date_field and (day := observation(rule, row)) is not None]
    latest = last or first if rule.query_mode == "single_day" else last
    outside = sum(bool(first and day < first or latest and day > latest) for day in dates)
    if item["source_version"] in {RD_SOURCE_VERSION, RD_OPTIONS_VERSION}:
        require(not outside and (not rows or len(dates) == len(rows)), "RD_RESPONSE_OUTSIDE_REVISED_WINDOW")
    require(not dates or outside < len(dates) or rule.grain not in {"daily", "daily_observation"},
            "BRONZE_WRONG_RESPONSE_PERIOD")
    fields = sorted({field for row in objects for field in row})
    required = set(rule.fields)
    missing = sorted({field for row in objects for field in required - row.keys()})
    issues = {}
    if len(objects) != len(rows):
        issues["HISTORICAL_ROW_SHAPE"] = len(rows) - len(objects)
    if missing:
        issues["MISSING_SOURCE_COLUMNS"] = missing
    if rule.date_field and len(dates) < len(objects):
        issues["MISSING_OR_HISTORICAL_DATE_FORMAT"] = len(objects) - len(dates)
    if outside or entity_mismatch:
        issues["MIXED_SCOPE_ROWS"] = {"outside_date_range": outside, "outside_entity_scope": entity_mismatch}
    nonfinite = sum(isinstance(value, float) and not isfinite(value) for row in objects for value in row.values())
    if nonfinite:
        issues["NONFINITE_SOURCE_VALUE"] = nonfinite
    if extra := sorted(reply.keys() - {"status", "msg", "data", rule.page_field}):
        issues["SOURCE_ENVELOPE_VARIANT"] = extra
    return cursor, rows, {"fields": fields, "actual_start": min(dates, default=None), "actual_end": max(dates, default=None),
                          "issues": issues}


def logical_keys(item, rows):
    rule = check_window(item)
    if item["mode"] == "SNAPSHOT":
        version = item["capture_at"]
    else:
        version = None
    keys, occurrences = set(), Counter()
    for row in rows:
        if rule.key_policy == "native_unique":
            if not isinstance(row, dict):
                continue
            key = [row.get(field) for field in rule.key_fields]
            if not key or not all(map(key_value, key)):
                continue
            if rule.date_field in rule.key_fields and (day := observation(rule, row)):
                key[rule.key_fields.index(rule.date_field)] = day
        else:
            body = digest(encode(row))
            occurrences[body] += 1
            key = [body, occurrences[body]]
        keys.add(digest(encode([item["dataset"], version, key])))
    return keys


def quality_differences(item, rows, reference):
    from .v26_acceptance import compare_captured_rows

    return compare_captured_rows(item, rows, reference)


def capture_proof(item, page_records, originals, reference=None):
    """Verify the ordered byte capture. Coverage and cross-source findings remain informational."""
    require(page_records and len(page_records) == len(originals) <= item["max_pages"], "BRONZE_INCOMPLETE_PAGINATION")
    rule = check_window(item)
    expected, visited = None, set()
    joined, parts, fields, issues, dates = [], [], set(), {}, []
    for position, (page, (raw, packed)) in enumerate(zip(page_records, originals, strict=True)):
        params = page["params"]
        incoming = params.get(rule.cursor_parameter) if rule.page_field else None
        require(page["position"] == position and incoming == expected and incoming not in visited and
                (position == 0 or incoming is not None), "BRONZE_INVALID_PAGE_CHAIN")
        visited.add(incoming)
        require(page["raw_sha"] == digest(raw) and page["packed_sha"] == digest(packed) and
                page["raw_bytes"] == len(raw) and page["bytes"] == len(packed) and gzip.decompress(packed) == raw,
                "BRONZE_ORIGINAL_SHA_OR_SIZE_MISMATCH")
        expected, rows, observed = page_response(item, params, raw)
        require(expected == page["next"], "BRONZE_PAGE_CURSOR_READBACK")
        joined.extend(rows)
        fields.update(observed["fields"])
        dates.extend(day for day in (observed["actual_start"], observed["actual_end"]) if day)
        for code, detail in observed["issues"].items():
            issues.setdefault(code, []).append({"position": position, "detail": detail})
        parts.append({"rows": len(rows), "raw_sha": page["raw_sha"], "packed_sha": page["packed_sha"]})
    require(expected is None, "BRONZE_INCOMPLETE_PAGINATION")
    differences, compared = quality_differences(item, joined, reference)
    issues.update(differences)
    empty = None
    if not joined:
        empty = "CONFIRMED_EMPTY" if compared == "CONFIRMED_EMPTY" else "EMPTY_UNCLASSIFIED"
        if empty == "EMPTY_UNCLASSIFIED":
            issues[empty] = {"request": item["parameters"]}
    quality = "QUALITY_PENDING" if issues or compared == "NOT_CHECKED" else "PARTIAL_CHECK_ONLY"
    return {"status": VERIFIED, "policy": POLICY, "rows": len(joined), "bytes": sum(p["bytes"] for p in page_records),
            "raw_sha": page_records[0]["raw_sha"], "packed_sha": page_records[0]["packed_sha"], "pages": parts,
            "first_sha": digest(encode(joined[0])) if joined else None, "last_sha": digest(encode(joined[-1])) if joined else None,
            "fields": sorted(fields), "actual_start": min(dates, default=None), "actual_end": max(dates, default=None),
            "empty_classification": empty, "quality_state": quality, "comparison_state": compared, "issues": issues,
            "historical_coverage": "OBSERVED_ONLY" if joined else empty, "request_id": item["request_id"],
            "contract_version": item["contract_version"], "capture_at": item["capture_at"],
            "coverage_sha256": digest(encode(item["coverage"])),
            "checks": {"V01": "QUERY_BOUND", "V02": "API_SUCCESS_COMPLETE_PAGE_CHAIN", "V03": "RAW_SHA256", "V04": "GZIP_SHA256" ,
                       "V05": "ORIGINAL_METADATA"}}, joined
