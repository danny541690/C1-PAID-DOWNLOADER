"""Incremental legacy readback and request-candidate reconciliation.

``reconcile_batch(imported, readback, cursor=None, max_items=32)`` is pure apart
from the supplied read-only callback. ``readback(asset)`` must perform the existing
Drive get/read/get revision check and return bytes, or {body: bytes, ref: metadata}.
The coordinator persists next_cursor, events and results together before the next
batch. No official HTTP request, remote write, permission change or acceptance is
performed here. Input blobs and original ticket evidence remain addressed by hash.

Returned ``reuse_candidates`` point to an existing official/vendor capture whose
hash and parsed dates have been rechecked. They still require independent source
scope/acceptance; current-official comparison is explicitly pending. ``candidates``
are safe-to-enroll request specifications with inherited counters, never new
three-attempt replacements for unresolved old work.
"""
from __future__ import annotations

import copy
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import re
from collections import defaultdict

from .legacy import LegacyImportError, _period, _public_url

MAX_ASSET_BYTES = 100_000_000
MAX_BATCH_ITEMS = 512
HARD_ROUTE_WARNINGS = {"EARLIER_ALTERNATIVE_ROUTE_REQUIRED", "SNAPSHOT_ENDPOINT_CANNOT_BACKFILL_HISTORY",
                       "NDC_CURRENT_PUBLICATION_LINK_RECHECK_REQUIRED", "FREE_REQUIRES_PROVEN_OFFICIAL_GAP"}


def _encode(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def _need(ok, code):
    if not ok: raise LegacyImportError(code)


def _code(exc):
    text = str(exc)
    return text if re.fullmatch("[A-Z][A-Z_0-9]{1,100}", text) else type(exc).__name__.upper()


def _native_day(value):
    value = str(value).strip()
    if _period(value): return value
    if re.fullmatch(r"\d{7,8}", value):
        y, m, d = int(value[:-4]), int(value[-4:-2]), int(value[-2:])
    else:
        match = re.fullmatch(r"(\d{2,4})[/年.-](\d{1,2})[/月.-](\d{1,2})日?", value)
        _need(match, "NATIVE_DATE_FORMAT")
        y, m, d = map(int, match.groups())
    return dt.date(y + 1911 if y < 1911 else y, m, d).isoformat()


def _probe_dates(raw, source):
    """Observe explicit native dates; no filename, folder or query-date fallback."""
    _need(len(raw) <= MAX_ASSET_BYTES, "ASSET_SIZE_LIMIT")
    payload = raw
    if raw[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as z:
            payload = z.read(MAX_ASSET_BYTES + 1)
        _need(len(payload) <= MAX_ASSET_BYTES, "ASSET_EXPANSION_LIMIT")
    if payload[:2] == b"PK":
        raise LegacyImportError("ARCHIVE_MEMBER_CONTRACT_REQUIRED")
    text = None
    for enc in ("utf-8-sig", "cp950"):
        try: text = payload.decode(enc); break
        except UnicodeDecodeError: pass
    _need(text is not None, "CONTENT_ENCODING_UNSUPPORTED")
    stripped = text.lstrip()
    dates = []
    if stripped.startswith(("{", "[")):
        def pairs(items):
            out = {}
            for key, value in items:
                _need(key not in out, "CONTENT_DUPLICATE_FIELD"); out[key] = value
            return out
        obj = json.loads(text, object_pairs_hook=pairs)
        if source.startswith("FinMind"):
            _need(isinstance(obj, dict) and obj.get("status") == 200, "VENDOR_STATUS_UNPROVEN")
            rows = obj.get("data")
            _need(isinstance(rows, list) and rows and all(isinstance(r, dict) and "date" in r for r in rows), "CONTENT_DATE_PARSER_REQUIRED")
            dates = [_native_day(r["date"]) for r in rows]
        elif source == "TDCC":
            _need(isinstance(obj, list) and obj and all(isinstance(r, dict) and "資料日期" in r for r in obj), "CONTENT_DATE_PARSER_REQUIRED")
            dates = [_native_day(r["資料日期"]) for r in obj]
        elif source in ("TWSE", "TPEx"):
            _need(isinstance(obj, dict) and obj.get("stat") in ("ok", "OK"), "OFFICIAL_STATUS_UNPROVEN")
            tables = obj.get("tables", [obj]); _need(isinstance(tables, list) and tables, "CONTENT_TABLE_REQUIRED")
            for table in tables:
                if isinstance(table, dict) and table.get("data") and table.get("date"):
                    dates.append(_native_day(table["date"]))
            if obj.get("date") and (obj.get("data") or any(isinstance(t, dict) and t.get("data") for t in tables)):
                dates.append(_native_day(obj["date"]))
            _need(len(set(dates)) == 1, "CONTENT_DATE_MISSING_OR_CONFLICT")
        else:
            raise LegacyImportError("CONTENT_DATE_PARSER_REQUIRED")
    elif source == "TAIFEX":
        rows = list(csv.DictReader(io.StringIO(text)))
        _need(rows, "CONTENT_TABLE_REQUIRED")
        field = next((k for k in ("交易日期", "日期") if k in rows[0]), None)
        _need(field and all(r.get(field) for r in rows), "CONTENT_DATE_PARSER_REQUIRED")
        dates = [_native_day(r[field]) for r in rows]
    else:
        raise LegacyImportError("CONTENT_DATE_PARSER_REQUIRED")
    _need(dates, "CONTENT_PERIOD_UNPROVEN")
    return {"actual_periods": sorted(set(dates)), "payload_sha256": _sha(payload),
            "parser": "NATIVE_DATE_OBSERVATION_ONLY", "accepted": False}


def inherited_counters(task):
    """Preserve lifetime and current-incident numbers as separate quantities."""
    download = task.get("download_attempts")
    repair = task.get("repair_attempts")
    generation = task.get("recovery_generation", 1)
    incident_download = task.get("incident_download_attempts", download)
    incident_repair = repair if generation == 1 else task.get("incident_repair_attempts")
    closed = (task.get("kind") == "DAILY" and task.get("history_complete") is True
              and all(type(v) is int and v >= 0 for v in (download, repair, incident_download, incident_repair))
              and task.get("binding_status") == "BOUND")
    values = {"download": download, "repair": repair, "incident_download": incident_download,
              "incident_repair": incident_repair, "generation": generation,
              "legacy_task_key": task["task_key"], "legacy_request_key": task.get("request_key"),
              "legacy_ticket": task.get("ticket"), "history_complete": closed,
              "legacy_attempts": task.get("legacy_attempts"), "evidence": task.get("evidence", [])}
    return {"inherited_attempts": values, "attempt_limit": task.get("download_limit") or 3,
            "budget_closed": closed, "legacy_attempts_unknown": not closed}


def _spec(task):
    out = copy.deepcopy(task.get("request_spec"))
    if not out: return None
    counters = inherited_counters(task)
    out.update(counters, legacy_task_key=task["task_key"], legacy_request_key=task.get("request_key"),
               legacy_ticket=task.get("ticket"), legacy_evidence=task.get("evidence", []))
    return out


def _rank_period(periods):
    return max([int(re.sub("[^0-9]", "", p).ljust(8, "0")[:8]) for p in periods if _period(p)] or [0])


def prepare_workset(imported):
    """Prepare the frozen historical index once per invocation, not per batch."""
    _need(isinstance(imported, dict), "IMPORT_INDEX_SHAPE")
    assets = imported.get("assets", []); tasks = imported.get("tasks", [])
    _need(isinstance(assets, list) and isinstance(tasks, list), "IMPORT_INDEX_SHAPE")
    task_by_key = {t["task_key"]: t for t in tasks}
    by_request = defaultdict(list)
    for task in tasks:
        if task.get("request_key"): by_request[task["request_key"]].append(task)
    receipts = defaultdict(list)
    for item in imported.get("attempt_history", []):
        if item.get("kind") == "DOWNLOAD" and item.get("file_id"):
            receipts[item["file_id"]].append(item)
    asset_tasks = {}; task_assets = defaultdict(list)
    for asset in assets:
        possible = {k for k in asset.get("legacy_task_keys", []) if k in task_by_key}
        possible.update(t["task_key"] for t in by_request.get(asset.get("request_key"), []))
        possible.update(r["task_key"] for r in receipts[asset["asset_id"]] if r["task_key"] in task_by_key)
        asset_tasks[asset["asset_id"]] = sorted(possible)
        for key in possible: task_assets[key].append(asset["asset_id"])
    ordered_assets = sorted(assets, key=lambda a: (
        not bool(receipts[a["asset_id"]]), -_rank_period(a.get("legacy_content_periods", [])), a["asset_id"]))
    ordered_tasks = sorted(tasks, key=lambda t: (
        not inherited_counters(t)["budget_closed"], -_rank_period([t.get("period")]), t["task_key"]))
    identity = _sha(_encode({"blobs": [(b["name"], b["sha256"]) for b in imported.get("blobs", [])],
        "assets": [(a["asset_id"], a.get("sha256"), a.get("source"), a.get("dataset"),
                    a.get("legacy_task_keys"), a.get("request_key")) for a in ordered_assets],
        "tasks": [(t["task_key"], t.get("request_key"), t.get("download_attempts"), t.get("repair_attempts"),
                   t.get("request_spec"), t.get("history_complete"), t.get("recovery_generation"),
                   t.get("incident_download_attempts"), t.get("incident_repair_attempts"),
                   t.get("hold_reasons"), t.get("binding_warnings")) for t in ordered_tasks]}))
    return dict(imported=imported, assets=assets, tasks=tasks, task_by_key=task_by_key,
                receipts=receipts, asset_tasks=asset_tasks, task_assets=task_assets,
                ordered_assets=ordered_assets, ordered_tasks=ordered_tasks, identity=identity)


def reconcile_batch(imported, readback, *, cursor=None, max_items=32, inspect=None, prepared=None):
    """Read a bounded, resumable batch and return JSON-compatible evidence.

    The sole coordinator commits results and cursor together. A prepared index
    is an invocation-local cache of the same frozen object, never a new scope.
    """
    _need(isinstance(imported, dict) and callable(readback), "IMPORT_AND_READER_REQUIRED")
    _need(type(max_items) is int and 1 <= max_items <= MAX_BATCH_ITEMS, "BATCH_BOUND")
    work = prepared or prepare_workset(imported)
    _need(work.get('imported') is imported, "PREPARED_WORKSET_BINDING")
    assets, tasks = work['assets'], work['tasks']
    task_by_key, receipts = work['task_by_key'], work['receipts']
    asset_tasks, task_assets = work['asset_tasks'], work['task_assets']
    ordered_assets, ordered_tasks = work['ordered_assets'], work['ordered_tasks']
    identity = work['identity']
    if inspect is None:
        from .sources import inspect_payload
        inspect = inspect_payload
    cursor = cursor or {"workset_sha256": identity, "asset_offset": 0, "task_offset": 0}
    _need(cursor.get("workset_sha256") == identity, "LEGACY_WORKSET_CHANGED")
    ai, ti = cursor.get("asset_offset"), cursor.get("task_offset")
    _need(type(ai) is int and type(ti) is int and 0 <= ai <= len(assets) and 0 <= ti <= len(tasks), "CURSOR_RANGE")
    result = {"workset_sha256": identity, "start_cursor": dict(cursor), "readbacks": [], "reuse_candidates": [],
              "candidates": [], "holds": [], "events": [], "external_writes": 0, "source_requests": 0}
    candidate_keys = set(); reused_keys = set(); failed_assets = set()

    def hold(key, code, evidence, **extra):
        result["holds"].append({"task_key": key, "code": code, "evidence": evidence, **extra})

    def network_candidate(task, reason):
        if task["task_key"] in candidate_keys or task["task_key"] in reused_keys: return
        counter = inherited_counters(task); spec = _spec(task)
        blockers = HARD_ROUTE_WARNINGS.intersection(task.get("binding_warnings", []))
        if not spec or not counter["budget_closed"] or blockers:
            hold(task["task_key"], "REQUEST_MAPPING_OR_COUNTERS_REQUIRE_RECONCILIATION", task.get("evidence", []),
                 inherited=counter, route_blockers=sorted(blockers)); return
        count = counter["inherited_attempts"]
        if count["incident_download"] >= counter["attempt_limit"]:
            hold(task["task_key"], "OLD_DOWNLOAD_LIMIT_REACHED", task.get("evidence", []), inherited=counter); return
        if any(r in task.get("hold_reasons", []) for r in ("LEGACY_IDENTITY_OR_RECEIPT_CONFLICT", "PRIOR_REQUEST_RESULT_UNCERTAIN", "REQUEST_ROUTE_CHANGED_RECONCILE_FIRST")):
            hold(task["task_key"], "PRIOR_REQUEST_RECONCILIATION_PENDING", task.get("evidence", [])); return
        spec["legacy_reconciliation"] = reason
        spec["source_comparison_required"] = True
        result["candidates"].append(spec); candidate_keys.add(task["task_key"])

    selected_assets = ordered_assets[ai: ai + max_items]
    for asset in selected_assets:
        keys = asset_tasks[asset["asset_id"]]
        ref = {"id": asset["file_id"], "parent": asset.get("parent"), "version": asset.get("version"),
               "sha256": asset.get("sha256"), "size": asset.get("bytes")}
        record = {"asset_id": asset["asset_id"], "legacy_task_keys": sorted(set(asset.get("legacy_task_keys", []) + keys)),
                  "existing_ref": ref, "evidence": asset.get("evidence", []), "accepted": False}
        try:
            _need(asset.get("status") != "CONFLICT", "ASSET_VERSION_CONFLICT")
            _need(asset.get("bytes") is None or asset["bytes"] <= MAX_ASSET_BYTES, "ASSET_SIZE_LIMIT")
            returned = readback(asset)
            if isinstance(returned, bytes): raw = returned
            else:
                _need(isinstance(returned, dict) and isinstance(returned.get("body"), bytes), "READBACK_CALLBACK_CONTRACT")
                raw = returned["body"]
                current = returned.get("ref", {})
                _need(isinstance(current, dict), "READBACK_REFERENCE_CONTRACT")
                _need(current.get("id", asset["file_id"]) == asset["file_id"], "READBACK_FILE_ID_CHANGED")
                _need(current.get("sha256") in (None, _sha(raw)), "READBACK_REFERENCE_HASH_MISMATCH")
                _need(current.get("size") is None or str(current["size"]) == str(len(raw)), "READBACK_REFERENCE_SIZE_MISMATCH")
                if current: ref.update(current)
            _need(len(raw) <= MAX_ASSET_BYTES and _sha(raw) == asset.get("sha256"), "LEGACY_CONTENT_HASH_MISMATCH")
            _need(asset.get("bytes") is None or len(raw) == asset["bytes"], "LEGACY_CONTENT_SIZE_MISMATCH")
            record.update(physical_verified=True, bytes=len(raw), content_sha256=_sha(raw))
            matching = [task_by_key[k] for k in keys if task_by_key[k].get("request_spec")]
            # Multiple different scopes may name one object; do not guess ownership.
            _need(len(matching) <= 1, "MULTIPLE_LEGACY_SCOPE_BINDINGS")
            parsed = None; task = matching[0] if matching else None
            if task:
                parsed = inspect(task["request_spec"], raw, None)
                if parsed.get("status") != "PARSED":
                    diagnostics = parsed.get("diagnostics", [])
                    code = diagnostics[0].get("code") if diagnostics and isinstance(diagnostics[0], dict) else "NATIVE_CONTRACT_NOT_PARSED"
                    raise LegacyImportError(code or "NATIVE_CONTRACT_NOT_PARSED")
                dates = parsed.get("actual_periods", [])
                _need(dates and all(_period(p) for p in dates), "CONTENT_PERIOD_UNPROVEN")
                record.update(content_periods=sorted(set(dates)), native_schema_parsed=True,
                              rows=parsed.get("row_count"), native_key_sha256=parsed.get("native_key_sha256"))
            else:
                probe = _probe_dates(raw, asset.get("source") or "")
                record.update(content_periods=probe["actual_periods"], native_schema_parsed=False,
                              payload_sha256=probe["payload_sha256"], parser=probe["parser"])
            record["status"] = "CONTENT_INDEXED_PENDING_ACCEPTANCE"
            proof_body = {k: v for k, v in record.items() if k != "readback_evidence_sha256"}
            record["readback_evidence_sha256"] = _sha(_encode(proof_body))
            if task:
                proof = [r for r in receipts[asset["asset_id"]] if r["task_key"] == task["task_key"]
                         and r.get("sha256") == asset["sha256"] and r.get("reason") == "CAPTURED"
                         and r.get("http") == 200 and r.get("sent") is True and r.get("request_url")]
                if proof:
                    receipt = max(proof, key=lambda r: r["lifetime_attempt"])
                    _need(_public_url(receipt["request_url"]) == _public_url(task["request_spec"]["request"]["url"]), "SOURCE_ROUTE_PROVENANCE_CHANGED")
                    reused = {"task": _spec(task), "existing_ref": copy.deepcopy(ref),
                              "readback": copy.deepcopy(record), "original_capture": receipt,
                              "source_comparison": "CURRENT_OFFICIAL_COMPARISON_PENDING", "accepted": False}
                    result["reuse_candidates"].append(reused); reused_keys.add(task["task_key"])
                else:
                    hold(task["task_key"], "SOURCE_CAPTURE_PROVENANCE_REQUIRED", asset.get("evidence", []), asset_id=asset["asset_id"])
                    network_candidate(task, "EXISTING_CONTENT_INDEXED_REQUIRES_OFFICIAL_COMPARISON")
            else:
                hold(None, "CONTENT_INDEXED_REQUEST_SCOPE_UNRESOLVED", asset.get("evidence", []), asset_id=asset["asset_id"])
        except Exception as exc:
            code = _code(exc); record.update(status="HOLD", error=code)
            failed_assets.add(asset["asset_id"])
            hold(keys[0] if len(keys) == 1 else None, code, asset.get("evidence", []), asset_id=asset["asset_id"])
            for key in keys: network_candidate(task_by_key[key], "LEGACY_READBACK_OR_NATIVE_CHECK_FAILED")
        result["readbacks"].append(record)
        result["events"].append({"type": "LEGACY_READBACK", "asset_id": asset["asset_id"], "result": record["status"],
                                 "evidence_sha256": _sha(_encode(record)), "legacy_task_keys": record["legacy_task_keys"]})

    selected_tasks = ordered_tasks[ti: ti + max_items]
    for task in selected_tasks:
        if task["task_key"] in reused_keys or task["task_key"] in candidate_keys: continue
        existing = task_assets[task["task_key"]]
        if existing and any(fid not in failed_assets for fid in existing):
            # That asset's own future batch emits its reuse/compare candidate.
            hold(task["task_key"], "EXISTING_ASSET_READBACK_PENDING", task.get("evidence", []), asset_ids=existing)
        else:
            network_candidate(task, "KNOWN_LEGACY_REQUEST_NO_REUSABLE_ASSET")
    result["next_cursor"] = {"workset_sha256": identity, "asset_offset": ai + len(selected_assets),
                             "task_offset": ti + len(selected_tasks)}
    result["finished_scan"] = result["next_cursor"]["asset_offset"] == len(assets) and result["next_cursor"]["task_offset"] == len(tasks)
    result["events"].append({"type": "LEGACY_BATCH_CURSOR", "from": dict(cursor), "to": result["next_cursor"],
                             "scope": "CONTENT_RECONCILIATION_ONLY", "accepted_assets": 0})
    result["summary"] = {"readbacks": len(result["readbacks"]), "reuse_candidates": len(result["reuse_candidates"]),
                         "request_candidates": len(result["candidates"]), "holds": len(result["holds"]),
                         "remaining_assets": len(assets) - result["next_cursor"]["asset_offset"],
                         "remaining_tasks": len(tasks) - result["next_cursor"]["task_offset"], "accepted": 0}
    return result
