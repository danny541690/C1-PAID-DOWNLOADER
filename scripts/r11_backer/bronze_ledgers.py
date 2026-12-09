"""Persist Bronze Receipts, download repairs, and downstream quality findings."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.client import IncompleteRead
from time import time

from . import bulk_batch, executable_manifest_v26 as manifest
from .bronze_capture import POLICY, VERIFIED
from .bulk_manifest import SNAPSHOT_ZONE, page_label, receipt_id
from .drive_pilot import ensure, find
from .drive_retry import error_class, map_context, operation_scope, reserved_id, submit, transient
from .integration_pilot import digest, encode, verify_private_folder
from .live_bronze_admission import advance
from .live_recovery_canary import read_json_file, write_json
from .release_rehearsal import RehearsalError, require

TERMINAL = {VERIFIED, "REPAIR", "BLOCKED", "REUSED"}
FINAL = {"COMPLETE_BRONZE", "COMPLETE_WITH_DOWNLOAD_GAPS"}
REPORTS = ("DOWNLOAD_LEDGER.json", "DATA_QUALITY_LEDGER.json", "B09_RESULTS.json", "COVERAGE_REPORT.json",
           "RAW_HANDOVER_QUEUE.json", "SILVER_HANDOVER_QUEUE.json")


def query_key(item):
    if item["mode"] == "SNAPSHOT" or item.get("publication_revision"):
        return item["request_id"]
    return manifest.exact_query_key(item["parameters"])


def accept_original(batch, item, task, access, reference):
    from . import rd_large, rd_upload

    key, parent = item["request_id"], item["destination"]
    with operation_scope("B10", key):
        if rd_large.enabled(item):
            return rd_large.receipt(batch, item, task, access)
        proof, packed_pages = bulk_batch.accepted_proof(batch, item, task, access, reference)
        files = []
        for page, packed in zip(task["pages"], packed_pages, strict=True):
            position = page["position"]
            fixed = item["destination_ids"][position]
            label = page_label(item, position)
            if "rd_policy" in batch and len(packed) > rd_upload.THRESHOLD:
                file_id = rd_upload.resumable(batch["stage"], parent, label, bulk_batch.GZIP, access, packed,
                                             file_id=fixed, item=item, raw_sha=page["raw_sha"],
                                             control_ids=item["upload_control_ids"][position] if "upload_control_ids" in item else None)
            else:
                file_id = ensure(parent, label, bulk_batch.GZIP, access, packed, create=True, file_id=fixed)
            raw, actual = bulk_batch.read_blob(file_id, item, access)
            require(actual == packed and digest(raw) == page["raw_sha"], "BRONZE_DRIVE_READBACK_MISMATCH")
            files.append({key: page[key] for key in ("position", "params", "raw_sha", "packed_sha", "raw_bytes", "bytes",
                                                     "transport_content_encoding")} | {"file_id": file_id})
        proof["checks"].update({"V06": "DRIVE_FILE_ID_AND_BYTE_READBACK", "V07": "RECEIPT_BOUND_TO_REQUEST_AND_CHECKPOINT"})
        ledger_id = receipt_id(key, [p["file_id"] for p in files], [p["raw_sha"] for p in files], [p["packed_sha"] for p in files])
        return {"request_id": key, "receipt_id": ledger_id, "file_id": files[0]["file_id"], "files": files,
                "contract_version": item["contract_version"], "folder_id": parent, "anchor_month": item["anchor_month"],
                "covered_months": item["coverage"]["requested_months"], "coverage_ids": item["coverage"]["coverage_ids"],
                "capture_at": item["capture_at"], "dataset": item["dataset"], "proof": proof}


def audit_reference(item, reference):
    if not reference:
        return None
    try:
        return reference(item)
    except (KeyError, TypeError, ValueError, OSError, RuntimeError):
        return {"kind": "UNREADABLE_OFFICIAL_REFERENCE"}


def accept_batch(batch, record, journal, access, destination, capacity, reference, *, audit=False):
    bulk_batch.check_batch(batch, record)
    tasks, work, parent_by_month = dict(record["state"]["tasks"]), [], {}
    for item in batch["items"]:
        task = tasks[item["task_id"]]
        if task["status"] != (VERIFIED if audit else "STAGED") or task.get("accept_retry_at", 0) > int(time()):
            continue
        amount = sum(page["bytes"] for page in task["pages"])
        if capacity and not audit and not capacity.check(0, amount, reserve=True)["can_admit"]:
            continue
        anchor = item["anchor_month"]
        if anchor not in parent_by_month:
            parent_by_month[anchor] = destination(item, access, create=False)
            verify_private_folder(parent_by_month[anchor], access)
        require(item["destination"] == parent_by_month[anchor], "BRONZE_DESTINATION_ID_MISMATCH")
        work.append((item, task))

    def accept_one(entry):
        item, task = entry
        try:
            receipt = accept_original(batch, item, task, access, audit_reference(item, reference))
            require(not audit or task["receipt"] == receipt, "BRONZE_RECEIPT_CHANGED")
            return {key: value for key, value in task.items() if key not in {"reason", "accept_retry_at"}} | {
                "status": VERIFIED, "receipt": receipt}
        except (OSError, IncompleteRead, ValueError, RuntimeError, TypeError, KeyError) as error:
            if audit:
                raise
            attempt = task.get("accept_attempts", 0) + 1
            reason = str(error) if isinstance(error, RehearsalError) else error_class(error)
            again = transient(error) and attempt < bulk_batch.ATTEMPTS
            return task | {"status": "STAGED" if again else "REPAIR", "accept_attempts": attempt,
                           "accept_retry_at": int(time()) + 2 ** attempt, "reason": reason,
                           "accept_history": task.get("accept_history", []) + [{"attempt": attempt, "reason": reason, "at": int(time())}]}

    with ThreadPoolExecutor(max_workers=8) as pool:
        for (item, _), result in zip(work, map_context(pool, accept_one, work), strict=True):
            tasks[item["task_id"]] = result
    if tasks != record["state"]["tasks"]:
        return advance(journal, record, tasks=tasks)
    return record


def remember(parent, item, receipt, access):
    name = f"REQUEST_{query_key(item)}.json"
    if reserved_id(parent, name) is None and find(parent, name, access):
        existing = read_json_file(parent, name, access)
        require(existing["receipt"]["receipt_id"] == receipt["receipt_id"], "BRONZE_EXISTING_QUERY_RECEIPT_COLLISION")
        return
    write_json(parent, name, {"query_key": query_key(item), "item": item, "receipt": receipt}, access)


def known_capture(parent, item, access):
    name = f"REQUEST_{query_key(item)}.json"
    if not find(parent, name, access):
        return None
    value = read_json_file(parent, name, access)
    from .full_release_evidence import actual_receipt_readback
    from . import rd_large

    require(value["query_key"] == query_key(value["item"]) == query_key(item), "BRONZE_EXISTING_QUERY_IDENTITY")
    saved = value["item"]
    receipt = value["receipt"]
    if rd_large.enabled(saved):
        require(len(receipt["files"]) == 1 and receipt["request_id"] == saved["request_id"] and
                receipt["contract_version"] == saved["contract_version"], "RD_STREAM_EXISTING_RECEIPT_BINDING")
        first = receipt["files"][0]
        packed, shape = rd_large.readback(saved["destination"], page_label(saved, 0), first["file_id"], saved, access)
        try:
            require(first["raw_sha"] == shape["raw_sha"] and first["packed_sha"] == packed.gzip_sha and
                    receipt["receipt_id"] == receipt_id(saved["request_id"], [first["file_id"]], [first["raw_sha"]],
                                                        [first["packed_sha"]]), "RD_STREAM_EXISTING_RECEIPT_SHA")
        finally:
            packed.close()
    else:
        actual_receipt_readback(saved, receipt, access)
    return value["receipt"]


def finding(item, task, code, detail, when, owner):
    receipt = task.get("receipt") or {}
    proof = receipt.get("proof") or {}
    pages = receipt.get("files") or task.get("pages", [])
    state = "DOWNLOAD_FAILURE" if owner == "Bronze" else "QUALITY_PENDING"
    return {"error_id": digest(encode([POLICY, item["request_id"], code, owner])), "classification": state,
            "code": code, "dataset": item["dataset"], "source": item["endpoint"], "query": item["parameters"],
            "requested_range": [item["start"], item["end"]], "observed_range": [proof.get("actual_start"), proof.get("actual_end")],
            "task_id": item["task_id"], "request_id": item["request_id"], "legacy_task_id": item.get("legacy_task_id"),
            "receipt_id": receipt.get("receipt_id"), "file_id": receipt.get("file_id"),
            "evidence": [{"file_id": row.get("file_id", row.get("staging_id")), "raw_sha256": row.get("raw_sha"),
                          "gzip_sha256": row.get("packed_sha")} for row in pages], "original_message": detail,
            "confirmed_observation": code, "inferred_cause": None, "cause_to_confirm": "UPSTREAM_OR_TRANSPORT_DETAILS",
            "detected_at": when, "retry_and_recovery": task.get("history", []) + task.get("accept_history", []),
            "responsible_layer": owner}


def summarize(batch, execution, folder, request_index, access, *, master_sequence):
    rows = execution["state"]["tasks"]
    require(all(row["status"] in TERMINAL for row in rows.values()), "BRONZE_OPEN_DOWNLOAD_BATCH")
    quality, download, receipts, repairs, coverage = {}, {}, {}, {}, {}
    reused = 0
    for item in batch["items"]:
        key = item["task_id"]
        task = rows[key]
        quality_ids, repair_id = [], None
        if task["status"] == VERIFIED:
            receipt = task["receipt"]
            receipts[key] = receipt
            proof = receipt["proof"]
            when = datetime.fromtimestamp(task.get("history", [{}])[-1].get("at", batch["created_at"]), SNAPSHOT_ZONE).isoformat()
            for code, detail in proof["issues"].items():
                layer = "Silver" if code in {"SOURCE_VALUE_OR_ROW_DIFFERENCE", "REFERENCE_EVIDENCE_UNUSABLE", "NONFINITE_SOURCE_VALUE"} else "RAW"
                incident = finding(item, task, code, detail, when, layer)
                quality[incident["error_id"]] = incident
                quality_ids.append(incident["error_id"])
            if proof["comparison_state"] == "NOT_CHECKED":
                incident = finding(item, task, "NOT_CHECKED", "NO_INDEPENDENT_COMPARISON_PERFORMED", when, "Silver")
                quality[incident["error_id"]] = incident
                quality_ids.append(incident["error_id"])
            coverage[key] = {"query": item["parameters"], "receipt_id": receipt["receipt_id"],
                             "files": receipt["files"], "dataset": item["dataset"], "coverage_status": proof["historical_coverage"],
                             "observed_key_count": proof["observed_key_count"], "observed_key_set_sha256": proof["observed_key_set_sha256"],
                             "observed_range": [proof["actual_start"], proof["actual_end"]], "capture_at": item["capture_at"]}
        elif task["status"] == "REUSED":
            reused += 1
        else:
            when = datetime.fromtimestamp(batch["created_at"], SNAPSHOT_ZONE).isoformat()
            incident = finding(item, task, task["reason"], task["reason"], when, "Bronze")
            repair_id = incident["error_id"]
            repairs[repair_id] = incident
        download[key] = {"request_id": item["request_id"], "coverage_ids": item["coverage"]["coverage_ids"],
                         "exact_query_key": query_key(item), "disposition": task["status"], "query": item["parameters"],
                         "legacy_task_id": item.get("legacy_task_id"), "receipt": task.get("receipt"), "error_id": repair_id,
                         "quality_error_ids": quality_ids, "quality_state": task.get("receipt", {}).get("proof", {}).get("quality_state"),
                         "history": task.get("history", []), "last_checkpoint_sequence": execution["sequence"]}
    binding = {"policy": POLICY, "batch": batch["batch_number"], "commit_master_sequence": master_sequence,
               "manifest_sha256": batch["index_sha256"], "batch_journal_sha256": digest(encode(execution))}
    artifacts = {
        "DOWNLOAD_LEDGER.json": {"requests": download, "b00_attempts": execution["state"]["events"]},
        "DATA_QUALITY_LEDGER.json": {"findings": quality, "state": "QUALITY_PENDING"},
        "B09_RESULTS.json": {"download_repairs": repairs, "exhausted_or_nonretryable": len(repairs)},
        "RAW_HANDOVER_QUEUE.json": {"error_ids": [key for key, row in quality.items() if row["responsible_layer"] == "RAW"]},
        "SILVER_HANDOVER_QUEUE.json": {"error_ids": [key for key, row in quality.items() if row["responsible_layer"] == "Silver"]},
        "COVERAGE_REPORT.json": {"rows": coverage, "global_denominator": None,
            "logical_union": "UNION_OF_CANONICAL_NATIVE_KEYS_REPRODUCIBLE_FROM_BOUND_ORIGINALS",
            "duplicate_physical_windows_add_no_logical_coverage": True},
    }
    refs = {}
    # Independent immutable per-request index entries support recovery and cross-mode reuse.
    work = [(item, receipts[item["request_id"]]) for item in batch["items"] if item["request_id"] in receipts]
    # ContextVars do not propagate automatically to executor threads.
    # Each job needs its own copy of the controller recovery policy.
    require(set(artifacts) == set(REPORTS), "BRONZE_REPORT_ROSTER_CHANGED")
    with ThreadPoolExecutor(max_workers=8) as pool:
        artifact_jobs = {name: submit(pool, write_json, folder, name, binding | value, access)
                         for name, value in artifacts.items()}
        index_jobs = [submit(pool, remember, request_index, *pair, access) for pair in work]
        for job in index_jobs:
            job.result()
        for name, value in artifacts.items():
            refs[name] = {"file_id": artifact_jobs[name].result(),
                          "sha256": digest(encode(binding | value))}
    return {"states": dict(Counter(row["status"] for row in rows.values())), "receipts": receipts, "reused_count": reused,
            "b09_records": len(repairs), "quality_findings": len(quality), "quality_pending": len(receipts),
            "empty_unclassified": sum(row["coverage_status"] == "EMPTY_UNCLASSIFIED" for row in coverage.values()),
            "source_requests": len(execution["state"]["events"]), "b09_requests": sum(x["lane"] == "B09" for x in execution["state"]["events"]),
            "request_outcomes_unconfirmed": sum(x["unconfirmed"] for x in execution["state"]["events"]),
            "artifacts": refs, "observed_coverage_separate_from_verified_requests": True}


def close_state(control):
    counts = control["totals"]
    if control.get("first_receipt_verified") is False:
        return "HOLD_ENGINE"
    if counts.get("BLOCKED", 0) + counts.get("REPAIR", 0) + control.get("unmapped_legacy_repairs", 0):
        return "COMPLETE_WITH_DOWNLOAD_GAPS"
    return "COMPLETE_BRONZE"
