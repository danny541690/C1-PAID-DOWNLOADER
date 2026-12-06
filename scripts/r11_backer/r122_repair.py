"""Execute the explicitly approved R12.2 delta with the production Backer broker."""

import argparse
from collections import Counter
from datetime import date
import json
import os
from pathlib import Path
from time import time

from . import autonomous_quota, bronze_ledgers, bulk_batch, rc_pipeline, rd_contracts, rd_quota
from .bronze_capture import POLICY
from .cross_run_ledger import DriveJournal
from .drive_pilot import ROOT, find, token
from .drive_retry import recovery_policy
from .executable_manifest_v26 import exact_query_key
from .full_release_evidence import Sealed
from .integration_pilot import digest, encode
from .live_bronze_admission import advance, fetch_native_payload
from .live_recovery_canary import month_folder, read_json_file, write_json
from .r122_drive_archive import private_dir
from .r122_intake import Drive, LOCK_SHA, PLAN_SHA, STATE, TASK, VERIFIED, require, roots, taipei_time
from .r122_verify import group_txo_missing, read_capture
from .release_probes import Task
from .test_archive import GitHub
from .v25_account import FinMindTransport
from .v24_account import inventory
from .v26_capacity import CapacityGuard, observed_drive

CAMPAIGN = "R12_2_BRONZE_GAP_RECOVERY_M517"
OLD_WORKFLOW = "r12-v26r-production-full-history.yml"
ENGINE = "R12_2_B09_B10_INCREMENTAL"
APPROVAL = "R12_2_TXO_RELEASE_"
EXPECTED_SOURCE = "CONFIRMED_NO_EXISTING_TXO_CAPTURE_FOR_OFFICIAL_DATE"


def read_release(drive, work, commit):
    ref = drive.child(work, f"{APPROVAL}{commit}.json")
    raw = drive.raw(ref["id"])
    release = json.loads(raw)
    require(release["task_id"] == TASK and release["campaign"] == CAMPAIGN and
            release["authorized_mode"] == "CONFIRMED_NEVER_CAPTURED_TXO_DATES_ONLY" and
            release["deploy_commit"] == commit and release["lock_sha256"] == LOCK_SHA and release["plan_sha256"] == PLAN_SHA and
            release["user_start_instruction"] == "開始執行 將BACKER下載資料做完整處理與驗收", "R12_2_DELTA_RELEASE")
    baseline = drive.checked(release["master"]["id"], release["master"]["sha256"])
    anchor = baseline["state"][STATE]
    require(baseline["sequence"] == 517 and not anchor["active"], "R12_2_RELEASE_MASTER")
    meta = drive.meta(release["master"]["id"])
    require(meta["parents"] == [release["master_folder_id"]] and meta["shared"] is False, "R12_2_MASTER_LOCATION")
    require(DriveJournal(release["master_folder_id"], drive.access).head() == baseline, "R12_2_MASTER_ADVANCED")
    audit = release["audit"]
    require(drive.meta(audit["file_id"])["parents"] == [audit["folder_id"]], "R12_2_VERIFICATION_LOCATION")
    reports = drive.checked(audit["file_id"], audit["sha256"])
    require(reports["run_id"] == audit["run_id"] and reports["attempt"] == audit["attempt"] and reports["commit"] == audit["commit"] and
            reports["phase"] == "verification" and reports["lock_sha256"] == LOCK_SHA, "R12_2_AUDIT_BINDING")
    recorded = reports["files"]
    require(recorded["GAP_QUEUE.json"] == release["gap_queue"], "R12_2_RELEASE_QUEUE_CHANGED")
    queue = drive.checked(release["gap_queue"]["file_id"], release["gap_queue"]["sha256"])
    coverage = recorded["TXO_COVERAGE.json"]
    txo = drive.checked(coverage["file_id"], coverage["sha256"])
    require(not txo["readback_errors"] and txo["affected_parents"], "R12_2_TXO_OVERLAP_AUDIT_INCOMPLETE")
    targets = group_txo_missing(txo["days"])
    require(targets and targets == queue["txo_new_physical_queries"], "R12_2_VERIFIED_GAP_LIST_MISMATCH")
    require(release["authorized_requests"] == len(targets) and release["maximum_source_attempts"] == len(targets) * rc_pipeline.RC_ATTEMPTS,
            "R12_2_RELEASE_REQUEST_LIMIT")
    return release, digest(raw), ref["id"], anchor, txo, coverage, targets


def check_provider_isolation(run):
    github = GitHub()
    result = github.json("/actions/workflows/" + OLD_WORKFLOW)
    require(result["state"] == "disabled_manually", "R12_2_OLD_WORKFLOW_MUST_REMAIN_FROZEN")
    runs = github.json("/actions/workflows/" + OLD_WORKFLOW + "/runs?per_page=10")["workflow_runs"]
    require(all(run["status"] == "completed" for run in runs), "R12_2_OLD_WORKFLOW_ACTIVE")
    context = type("InventoryContext", (), {"run": run})()
    reviewed = inventory(context, broker_workflow="r12-2-bronze-final-reconciliation.yml", entry_module="r122_repair")
    require(not reviewed["active_peer_runs"], "R12_2_COMPETING_BACKER_RUN_ACTIVE")
    return {"id": result["id"], "state": result["state"], "latest_run": runs[0]["id"],
            "known_consumer_workflows": reviewed["same_repository_secret_workflows"],
            "branches_checked": reviewed["branches_checked"], "inventory_sha256": reviewed["snapshot_sha256"]}


def compile_targets(targets, parents, verification_ref):
    result = []
    max_days = 7
    per_parent = Counter(row["parent_request_id"] for row in targets)
    done = Counter()
    covered = set()
    for row in targets:
        parent = parents[row["parent_request_id"]]
        params = parent["parameters"]
        days = row["days"]
        require(params["dataset"] == rd_contracts.OPTIONS and params["data_id"] == "TXO" and parent["mode"] == "ENTITY_RANGE" and
                parent["max_pages"] == 1 and params["start_date"] <= days[0] == row["start"] <= row["end"] == days[-1] <= params["end_date"] and
                len(days) <= max_days and len(days) == (date.fromisoformat(days[-1]) - date.fromisoformat(days[0])).days + 1 and
                all((date.fromisoformat(right) - date.fromisoformat(left)).days == 1 for left, right in zip(days, days[1:])) and
                not covered.intersection(days), "R12_2_PROPOSED_TXO_WINDOW")
        covered.update(days)
        repair = {"request_id": parent["request_id"], "original_status": "REPAIR", "original_query": params,
                  "evidence_file_id": verification_ref["file_id"], "evidence_sha256": verification_ref["sha256"]}
        witness = {"dataset": rd_contracts.OPTIONS, "revision": rd_contracts.OPTION_REPAIR,
                   "file_id": verification_ref["file_id"], "sha256": verification_ref["sha256"]}
        window = rd_contracts.revised(parent, params | {"start_date": row["start"], "end_date": row["end"]}, witness, repair=repair)
        n = done[parent["request_id"]]
        done[parent["request_id"]] += 1
        window |= {"legacy_repair": True, "approved_txo_dates": days,
                   "rd_fragment": {"index": n, "total": per_parent[parent["request_id"]],
                                   "parent_start": params["start_date"], "parent_end": params["end_date"]}}
        result.append(window)
    require(len(result) == len({exact_query_key(w["parameters"]) for w in result}), "R12_2_DELTA_QUERY_DUPLICATE")
    return result


def parent_items(drive, release, anchor):
    parents = {}
    expected = set(anchor["rd_repairs_acted"]) - set(anchor["rd_repairs_fixed"])
    require(len(expected) == 2 and len(release["parent_batch_plans"]) == 2, "R12_2_PARENT_PROVENANCE_COUNT")
    for ref in release["parent_batch_plans"]:
        plan = drive.checked(ref["file_id"], ref["sha256"])
        require(plan["campaign"] == "R12_1_PRODUCTION_FULL_HISTORY_V26", "R12_2_PARENT_CAMPAIGN")
        parents.update({row["request_id"]: row for row in plan["items"] if row["request_id"] in expected})
    require(set(parents) == expected, "R12_2_PARENT_ROSTER")
    return parents


def run_repair(drive, work, release_pack, *, run, attempt):
    release, release_sha, release_id, anchor, scope, witness, targets = release_pack
    isolation = check_provider_isolation(run)
    parents = parent_items(drive, release, anchor)
    windows = compile_targets(targets, parents, witness)
    root = private_dir(drive, work, "R12_2_GAP_RECOVERY_M517")
    ledger = DriveJournal(private_dir(drive, root, "B00_MASTER"), drive.access)
    stage = private_dir(drive, root, "STAGING")
    index = private_dir(drive, root, "VERIFIED_REQUEST_INDEX")
    journal = DriveJournal(private_dir(drive, root, "EXECUTION"), drive.access)
    bronze = drive.child(ROOT, "20_BRONZE", folder=True)["id"]
    global_account = release["b00_account_folder_id"]
    require(Sealed(drive.access).account_folder() == global_account, "R12_2_ACCOUNT_MUST_MATCH_R12_1")
    meta = drive.meta(global_account)
    require(meta["shared"] is False and not meta["trashed"], "R12_2_SHARED_ACCOUNT_FOLDER")
    book = DriveJournal(global_account, drive.access)
    require(book.head() is not None, "R12_2_CANNOT_INITIALIZE_ACCOUNT_QUOTA")

    inherited_batches_parent = drive.meta(anchor["last_batch"]["folder_id"])["parents"][0]
    legacy_requests = drive.child(inherited_batches_parent, "VERIFIED_REQUEST_INDEX", folder=True)["id"]

    def destination(item, access, *, create):
        return month_folder(bronze, Task(item["dataset"], item["start"], item["end"]), access, create=create)

    capacity = CapacityGuard(lambda: observed_drive(drive.access))
    ledger.initialize({"campaign": CAMPAIGN, "baseline_master": release["master"], "release_sha256": release_sha, "release_file_id": release_id})
    baseline = ledger.head()
    require(baseline["state"].get("campaign") == CAMPAIGN and baseline["state"].get("release_sha256") == release_sha,
            "R12_2_DELTA_ALREADY_BOUND_TO_DIFFERENT_RELEASE")
    basename = "TXO_DELTA_BATCH.json"
    if find(root, basename, drive.access):
        batch = read_json_file(root, basename, drive.access)
    else:
        require(capacity.check(0, 32 * 1024 * 1024, new_batch=True)["can_admit"], "R12_2_DRIVE_CAPACITY_HOLD")
        for item in windows:
            require(bronze_ledgers.known_capture(legacy_requests, item, drive.access) is None,
                    "R12_2_EXACT_CAPTURE_ALREADY_PRESENT_ON_SEALED_CAMPAIGN")
        batch = bulk_batch.prepare_windows(release["gap_queue"], windows, journal, drive.access, stage, destination,
                                          capture=True, durable_uploads=True)
        batch |= {"campaign": CAMPAIGN, "release_sha256": release_sha, "queue": "txo_verified_gap", "batch_number": 0,
                  "capture_policy": POLICY, "created_at": int(time()), "rd_policy": {"initial_circuit": {}, "engine": ENGINE}}
        batch = json.loads(encode(batch))
        write_json(root, basename, batch, drive.access)
    require(batch["release_sha256"] == release_sha and
            [r["task_id"] for r in batch["items"]] == [w["task_id"] for w in windows], "R12_2_REPAIR_BATCH_BINDING")
    if journal.head() is None:
        first = bulk_batch.initial(batch) | {"rd_circuit": {}}
        for row in first["tasks"].values():
            row["ready_at"] = batch["created_at"]
        journal.initialize(first)
    state = journal.head()
    job_book = None
    if any(row["status"] not in bronze_ledgers.TERMINAL for row in state["state"]["tasks"].values()):
        prior = autonomous_quota.open_book(book, parallel=True)
        broker = rd_quota.AccountBroker(book, f"{run}:{attempt}:{CAMPAIGN}", current_view=prior, coalesce=True)
        broker.acquire()
        try:
            transport = FinMindTransport(broker, os.environ["FINMIND_BACKER_TOKEN"], preflight=False, payload=fetch_native_payload)
            state = rc_pipeline.dispatch(batch, state, journal, drive.access, run, transport, capacity, destination,
                                         prior_book=prior[1], seconds=50 * 60, repair_only=True)
            job_book = {"provider_paused_until_ms": broker.book.get("paused"), "auth_hold": broker.book.get("auth_hold"),
                        "circuit": state["state"].get("rd_circuit")}
        finally:
            broker.close()
    bulk_batch.check_batch(batch, state)
    counts = Counter(row["status"] for row in state["state"]["tasks"].values())
    events = state["state"]["events"]
    require(len(events) <= release["maximum_source_attempts"], "R12_2_REPAIR_SOURCE_REQUEST_CEILING")
    final = all(status in bronze_ledgers.TERMINAL for status in counts)
    current = ledger.head()
    quota_master, quota_view, _ = autonomous_quota.open_book(book, parallel=True)
    value = {
        "task_id": TASK, "campaign": CAMPAIGN, "timestamp_taipei": taipei_time(), "run_id": run, "attempt": attempt,
        "commit": release["deploy_commit"], "release_id": release_id, "release_sha256": release_sha,
        "source_master": release["master"], "old_workflow": isolation, "repair_root": root,
        "b00_controller_released": quota_view["lease"] is None,
        "b00_head": {"sequence": quota_master["sequence"], "sha256": digest(encode(quota_master)),
                     "effective_hourly_limit": quota_view["limit"], "persisted_events_in_view": len(quota_view["events"])},
        "checkpoint": {"sequence": state["sequence"], "sha256": digest(encode(state))},
        "batch": {"number": 0, "sha256": digest(encode(batch)), "requests": len(windows), "states": counts},
        "ledger_events": len(events), "http_events": sum(e.get("source_disposition") == "HTTP_ATTEMPT" and not e["unconfirmed"] for e in events),
        "uncertain_events": sum(bool(e["unconfirmed"]) for e in events), "quota": job_book,
        "capacity": state["state"].get("capacity_guard"),
    }
    if final:
        if find(root, "TXO_B10_RECEIPTS.json", drive.access):
            result = read_json_file(root, "TXO_B10_RECEIPTS.json", drive.access)
            require(result["checkpoint"] == value["checkpoint"], "R12_2_ACCEPT_REPLAY")
        else:
            result = bronze_ledgers.summarize(batch, state, root, index, drive.access, master_sequence=current["sequence"] + 1)
            result |= {"checkpoint": value["checkpoint"], "release_sha256": release_sha}
            result = json.loads(encode(result))
            write_json(root, "TXO_B10_RECEIPTS.json", result, drive.access)
        recovered, pending, observed = audit_repaired_days(drive, batch, result, scope)
        value |= {"recovered_txo_days": recovered, "remaining_txo_days": pending, "b10_rollup": result["artifacts"],
                  "new_receipts": len(result["receipts"]), "b10_verified_observations": observed,
                  "status": "TXO_REPAIRED_B10_VERIFIED" if not pending else "COMPLETE_WITH_DOWNLOAD_GAPS"}
        entry = current["state"]
        if entry.get("final_checkpoint") != value["checkpoint"]:
            current = advance(ledger, current, final_checkpoint=value["checkpoint"], state=value["status"],
                              new_receipts=len(result["receipts"]), covered_txo_dates=len(recovered), open_txo_dates=len(pending))
        value["r12_2_master"] = {"sequence": current["sequence"], "sha256": digest(encode(current))}
    else:
        if (value["capacity"] or {}).get("can_admit") is False:
            status = "WAIT_CAPACITY"
        elif job_book and job_book["auth_hold"]:
            status = "STOP_AUTH"
        elif job_book and (job_book["provider_paused_until_ms"] or 0) > int(time()) * 1000:
            status = "WAIT_PROVIDER"
        else:
            status = "RUNNING_REPAIR"
        value |= {"status": status, "r12_2_master": {"sequence": current["sequence"], "sha256": digest(encode(current))}}
    head_ref = drive.child(ledger.parent, ledger.name(current["sequence"]))
    value["r12_2_master"]["file_id"] = head_ref["id"]
    value["r12_2_master"]["folder_id"] = ledger.parent
    return json.loads(encode(value))


def audit_repaired_days(drive, batch, result, scope):
    desired = {(row["parent_request_id"], row["date"]) for row in scope["days"] if row["state"] == EXPECTED_SOURCE}
    recovered, observations = set(), {}
    for item in batch["items"]:
        if receipt := result["receipts"].get(item["request_id"]):
            pseudo = {"receipt": receipt}
            dates = Counter(record["date"] for record in read_capture(drive, pseudo)
                            if isinstance(record, dict) and record.get("option_id") == "TXO" and record.get("date"))
            proved = set(dates) & set(item["approved_txo_dates"])
            parent = item["rd_repair_parent"]["request_id"]
            recovered.update((parent, day) for day in proved)
            observations[receipt["receipt_id"]] = {"request_id": receipt["request_id"], "file_id": receipt["file_id"],
                                                    "dates": dict(dates), "query": item["parameters"]}
    materialize = lambda rows: [{"parent_request_id": parent, "date": day} for parent, day in sorted(rows)]
    return materialize(recovered), materialize(desired - recovered), observations


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    drive = Drive(token())
    work, _ = roots(drive)
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    try:
        with recovery_policy():
            details = read_release(drive, work, os.environ["GITHUB_SHA"])
            result = run_repair(drive, work, details, run=run, attempt=attempt)
    except (OSError, ValueError, RuntimeError, TypeError, KeyError) as error:
        from urllib.error import HTTPError
        reason = str(error)
        label = reason if reason.isascii() and reason.replace("_", "").isalnum() and reason == reason.upper() and len(reason) <= 100 else type(error).__name__
        capacity = label == "R12_2_DRIVE_CAPACITY_HOLD"
        result = {"task_id": TASK, "campaign": CAMPAIGN, "timestamp_taipei": taipei_time(), "run_id": run, "attempt": attempt,
                  "status": "WAIT_CAPACITY" if capacity else "HOLD_ENGINE", "error": label,
                  "http_status": error.code if isinstance(error, HTTPError) else None}
    (args.output / "R12_2_TXO_REPAIR_REPORT.json").write_bytes(encode(result))
    print(result["status"], flush=True)


if __name__ == "__main__":
    main()
