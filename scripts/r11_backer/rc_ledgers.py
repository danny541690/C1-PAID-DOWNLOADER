"""Reconcile immutable batch ledgers before advancing the authoritative Master."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from . import autonomous_quota as quota, bronze_ledgers
from .bronze_capture import VERIFIED
from .bulk_manifest import receipt_id
from .drive_retry import map_context
from .integration_pilot import digest, encode
from .live_recovery_canary import write_json
from .quota import HOUR_MS, TOTAL_LIMIT
from .rc_schedule import LANES
from .release_rehearsal import require

REPORTS = (*[f"{lane}_LEDGER.json" for lane in LANES], "B09_ERROR_LEDGER.json", "B10_ACCEPTANCE_LEDGER.json",
           "COVERAGE_LEDGER.json", "COVERAGE_REUSE_REPORT.json", "QUOTA_JOURNAL.json", "LANE_LEDGER_RECONCILIATION.json",
           "RETRY_ERROR_HISTORY.json", "THROUGHPUT_REPORT.json", "B00_LATENCY_BREAKDOWN.json",
           "EIGHT_LANE_LOAD_BALANCING_REPORT.json", "MASTER_RECONCILIATION_REPORT.json")


def rows_for(batch, execution, result):
    entries = {item["task_id"]: item for item in batch["items"]}
    states, events = execution["state"]["tasks"], execution["state"]["events"]
    expected = set(entries)
    require(len(expected) == len(batch["items"]) and expected == set(states), "RC_MASTER_LANE_TASK_SET")
    reservations, by_task = set(), {key: [] for key in expected}
    for event in events:
        rid, key = event["request_id"], event["task_id"]
        require(rid not in reservations and key in expected, "RC_QUOTA_ATTEMPT_IDENTITY")
        reservations.add(rid)
        by_task[key].append(event | {"reservation_id": rid, "attempt_id": rid, "request_id": entries[key]["request_id"]})
    verified = {key for key, task in states.items() if task["status"] == VERIFIED}
    require(verified == set(result["receipts"]), "RC_B10_MASTER_TASK_SET")
    artifacts = {f"{lane}_LEDGER.json": {"tasks": {}, "executed_attempts": []} for lane in LANES}
    for attempts in by_task.values():
        for attempt in attempts:
            if (permit := attempt.get("permit")) and permit["execution_lane"] in LANES:
                require(permit["attempt_id"] == attempt["reservation_id"] and permit["request_id"] == attempt["request_id"] and
                        permit["commit_sha256"] and permit["worker_id"], "RD_EXECUTION_LINEAGE")
                artifacts[f"{permit['execution_lane']}_LEDGER.json"]["executed_attempts"].append(attempt)
    errors, acceptance, coverage = {}, {}, {}
    file_ids = set()
    receipt_ids = set()
    query_keys = set()
    all_requests = set()
    metrics = {}
    for key, item in entries.items():
        task = states[key]
        lane = item["lane"]
        if lane == "B09" and item.get("rc_prior_repair"):
            lane = item.get("rc_original_lane", "B08")
        require(lane in LANES or lane == "B09", "RC_UNKNOWN_DOWNLOAD_LANE")
        rid = item["request_id"]
        require(rid not in all_requests, "RC_DUPLICATE_REQUEST_ID")
        all_requests.add(rid)
        error_ids = []
        for retry in task.get("rc_errors", []):
            error_id = digest(encode({"request_id": rid, "stage": retry["stage"], "attempt": retry["attempt"],
                                      "reservation_id": retry["reservation_id"], "at": retry["at"]}))
            require(error_id not in errors, "RC_DUPLICATE_ERROR_ID")
            errors[error_id] = retry | {"error_id": error_id, "final_disposition": task["status"]}
            error_ids.append(error_id)
        if item.get("rc_prior_repair"):
            prior = item["rc_prior_repair"]
            errors[prior["error_id"]] = prior | {"final_disposition": task["status"]}
            error_ids.append(prior["error_id"])
        if task["status"] in {"REPAIR", "BLOCKED"}:
            error_id = digest(encode({"request_id": rid, "status": task["status"], "reason": task["reason"]}))
            errors[error_id] = {"error_id": error_id, "task_id": key, "request_id": rid, "at": batch["created_at"],
                                "error_class": task["reason"], "final_disposition": task["status"],
                                "history": task.get("history", []), "linked_error_ids": list(error_ids)}
            error_ids.append(error_id)
        receipt = task.get("receipt")
        ledger = {"task_id": key, "request_id": rid, "dataset": item["dataset"], "query": item["parameters"],
                  "coverage_ids": item["coverage"]["coverage_ids"], "checkpoint": execution["sequence"],
                  "status": task["status"], "attempts": by_task[key], "receipt_id": (receipt or {}).get("receipt_id"),
                  "file_ids": [row.get("file_id") for row in (receipt or {}).get("files", [])],
                  "error_ids": error_ids, "staged_recovered": task.get("recovered", False),
                  "legacy_task_id": item.get("legacy_task_id")}
        if "rd_policy" in batch:
            ledger["logical_lane"] = item["lane"]
            ledger["execution"] = task.get("rd_execution")
            ledger["repair_parent"] = item.get("rd_repair_parent")
            ledger["revised_from_request"] = item.get("rd_parent_request_id")
            if task.get("rd_capture_reuse"):
                ledger["capture_reuse"] = task["rd_capture_reuse"]
            if task.get("rd_external_stage"):
                ledger["capture_reuse"] = {"state": "COVERED_BY_EXISTING_CAPTURE", **task["rd_external_stage"]}
        if lane in LANES:
            artifacts[f"{lane}_LEDGER.json"]["tasks"][key] = ledger
        else:
            metrics.setdefault("B09_tasks", {})[key] = ledger
        if key not in verified:
            continue
        files = receipt["files"]
        ids = [part["file_id"] for part in files]
        identity = receipt_id(rid, ids, [part["raw_sha"] for part in files], [part["packed_sha"] for part in files])
        query = bronze_ledgers.query_key(item)
        require(receipt["request_id"] == rid and receipt["receipt_id"] == identity and identity not in receipt_ids and
                len(ids) == len(set(ids)) == len(files) > 0 and not file_ids.intersection(ids) and
                query not in query_keys and set(receipt["proof"]["checks"]) == {f"V{i:02d}" for i in range(1, 8)} and
                ids == item["destination_ids"][:len(ids)] and receipt["folder_id"] == item["destination"],
                "RC_B10_DRIVE_RECEIPT_IDENTITY")
        receipt_ids.add(identity)
        file_ids.update(ids)
        query_keys.add(query)
        acceptance[key] = receipt | {"task_id": key, "lane": lane, "checkpoint": execution["sequence"], "error_ids": error_ids}
        proof = receipt["proof"]
        coverage[key] = {"task_id": key, "request_id": rid, "receipt_id": identity, "coverage_ids": ledger["coverage_ids"],
                         "coverage_state": proof["historical_coverage"], "actual_start": proof["actual_start"],
                         "actual_end": proof["actual_end"], "native_keys": proof["observed_key_count"],
                         "native_key_set_sha256": proof["observed_key_set_sha256"]}
    all_lanes = [item for lane in LANES for item in artifacts[f"{lane}_LEDGER.json"]["tasks"]] + list(metrics.get("B09_tasks", {}))
    require(len(all_lanes) == len(set(all_lanes)) and set(all_lanes) == expected and set(coverage) == set(acceptance) == verified,
            "RC_LANE_B10_B00_RECONCILIATION")
    artifacts["B09_ERROR_LEDGER.json"] = {"errors": errors, "supplemental_tasks": metrics.get("B09_tasks", {})}
    if "rd_policy" in batch:
        artifacts["B09_ERROR_LEDGER.json"]["executed_attempts"] = [event for events in by_task.values() for event in events
                                                                 if event.get("permit", {}).get("execution_lane") == "B09"]
    artifacts["B10_ACCEPTANCE_LEDGER.json"] = {"receipts": acceptance}
    artifacts["COVERAGE_LEDGER.json"] = {"observations": coverage, "historical_denominator": None}
    if "rd_policy" in batch:
        artifacts["COVERAGE_REUSE_REPORT.json"] = {"exact_verified_capture_reuse":
             {key: task["rd_capture_reuse"] for key, task in states.items() if task.get("rd_capture_reuse")},
             "verified_broad_historical_coverage": None}
    return artifacts, {"task_ids": sorted(expected), "receipt_ids": sorted(receipt_ids), "file_ids": sorted(file_ids),
                       "reservation_ids": sorted(reservations), "error_ids": sorted(errors),
                       "recovered_staging": sorted(key for key, task in states.items() if task.get("recovered")),
                       "lanes": {lane: dict(Counter(x["status"] for x in artifacts[f"{lane}_LEDGER.json"]["tasks"].values()))
                                 for lane in LANES},
                       "execution_lanes": {lane: len(artifacts[f"{lane}_LEDGER.json"]["executed_attempts"]) for lane in LANES}}


def quota_snapshot(account, *, parallel):
    latest, book, _ = quota.open_book(account, parallel=parallel)
    rolling = [event for event in book["events"] if event["charge"] > book["time_ms"] - HOUR_MS]
    actual = [x for x in rolling if x.get("started") is not None]
    uncertain = [x for x in rolling if not x.get("known") and x.get("status") != "NOT_SENT"]
    return {"account_folder_id": account.parent, "sequence": latest["sequence"],
        "checkpoint_sha256": digest(encode(latest)), "as_of_ms": book["time_ms"], "rolling_reservations": rolling,
        "confirmed_source_calls": len(actual), "unknown_reservations": len(uncertain),
        "utilization_of_1600": round(len(actual) / TOTAL_LIMIT, 4), "rebalance": book["rebalance"]}


def commit(batch, execution, result, folder, account, access, master, *, frozen_quota=None):
    artifacts, identities = rows_for(batch, execution, result)
    snapshot = frozen_quota if frozen_quota is not None else quota_snapshot(account, parallel="rd_policy" in batch)
    require(snapshot["account_folder_id"] == account.parent, "B10_QUOTA_SNAPSHOT_ACCOUNT")
    rolling, actual = snapshot["rolling_reservations"], snapshot["confirmed_source_calls"]
    binding = {"batch": batch["batch_number"], "batch_checkpoint_sha256": digest(encode(execution)),
               "manifest_sha256": batch["index_sha256"], "previous_master_sha256": digest(encode(master)),
               "expected_master_sequence": master["sequence"] + 1}
    artifacts["QUOTA_JOURNAL.json"] = snapshot
    artifacts["LANE_LEDGER_RECONCILIATION.json"] = identities
    artifacts["RETRY_ERROR_HISTORY.json"] = artifacts["B09_ERROR_LEDGER.json"]
    artifacts["THROUGHPUT_REPORT.json"] = {
        "runs": execution["state"].get("rc_run_metrics", {}), "approved_hourly_ceiling": TOTAL_LIMIT,
        "hourly_volume_target": 1280, "rolling_actual_at_last_account_event": actual,
        "counts_by_state": result["states"], "new_packed_bytes": sum(r["proof"]["bytes"] for r in result["receipts"].values()),
        "observed_rows_without_dedup": sum(r["proof"]["rows"] for r in result["receipts"].values()),
        "capacity": execution["state"].get("capacity_guard")}
    if "rd_policy" in batch:
        artifacts["B00_LATENCY_BREAKDOWN.json"] = {"runs": execution["state"].get("rc_run_metrics", {}),
                                                   "rolling_reservations": len(rolling), "rolling_confirmed": actual,
                                                   "account_last_event_at_ms": snapshot["as_of_ms"]}
        artifacts["EIGHT_LANE_LOAD_BALANCING_REPORT.json"] = {
            "execution_lanes": identities["execution_lanes"], "logical_lanes": identities["lanes"]}
    artifacts["MASTER_RECONCILIATION_REPORT.json"] = {
        "receipt_set_sha256": digest(encode(identities["receipt_ids"])), "tasks": len(identities["task_ids"]),
        "receipts": len(identities["receipt_ids"]), "files": len(identities["file_ids"]),
        "actual_or_conservatively_charged": len(identities["reservation_ids"]),
        "staging_recoveries": len(identities["recovered_staging"]), "states": result["states"]}

    def write(entry):
        name, value = entry
        content = binding | value
        return name, {"file_id": write_json(folder, name, content, access), "sha256": digest(encode(content))}

    if "rd_policy" in batch:
        require(set(artifacts) == set(REPORTS), "BRONZE_AUDIT_ROSTER_CHANGED")
    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(map_context(pool, write, artifacts.items()))
