"""Publish H-line evidence from the committed Bronze Master without source API access."""

from datetime import datetime
import os

from . import autonomous_quota as quota, bronze_ledgers, rb_governance as rb, rc_governance as rc, rd_governance as rd
from . import re_accept, re_governance as re
from .bronze_capture import POLICY, VERIFIED
from .bulk_manifest import SNAPSHOT_ZONE
from .final_readiness_v2 import TASK_ID, private_path
from .full_release_evidence import CAMPAIGN, INDEX_FILE, INDEX_SHA, WORKFLOW, checkout_sha
from .integration_pilot import digest, encode
from .live_recovery_canary import read_json_file, write_json
from .production_full_history import SUMMARY
from .release_rehearsal import require
from .test_archive import GitHub


def publish(runtime):
    require("FINMIND_BACKER_TOKEN" not in os.environ, "BRONZE_HANDOVER_MUST_NOT_USE_SOURCE_TOKEN")
    access = runtime.access
    master, control = runtime.state()
    action = runtime.next_action()
    current_rc = getattr(runtime, "rc", None)
    current_rd = getattr(runtime, "rd", None)
    current_re = getattr(runtime, "re", None)
    spec = rd.SPEC_SHA if current_rd else rc.SPEC_SHA if current_rc else rb.SPEC_SHA
    root = current_rd["evidence_folder_id"] if current_rd else rc.spec_folder(runtime.sealed) if current_rc else rb.version(runtime.sealed)
    if current_re:
        spec, root = re.SPEC_SHA, current_re["evidence_folder_id"]
    destination = private_path(access, root, "PRODUCTION", create=True)
    ledger, book, _ = quota.open_book(runtime.account(), parallel=bool(current_rd))
    counts = control["totals"]
    valid = counts.get(VERIFIED, 0)
    failed = counts.get("REPAIR", 0) + counts.get("BLOCKED", 0)
    reuse = counts.get("REUSED", 0)
    last = control["last_batch"]
    states = {"source_capture_verified": valid, "reused": reuse, "failed":[failed, control.get("unmapped_legacy_repairs", 0)],
              "quality_pending": control["quality_pending"], "quality_findings": control["quality_findings"],
              "historical_coverage_denominator": None, "historical_coverage_rate": None, "quality_verified_rate": None,
              "unknown_empty_captures": control["empty_unclassified"], "quality_state": "QUALITY_PENDING"}
    jobs = {row["name"]: {"id": row["id"], "conclusion": row["conclusion"]} for row in GitHub().pages(
        f"/actions/runs/{runtime.run}/attempts/{runtime.attempt}/jobs", "jobs")}
    value = {"task_id": TASK_ID, "spec_sha256": spec, "policy": POLICY, "campaign": CAMPAIGN,
        "run_id": runtime.run, "attempt": runtime.attempt, "jobs": jobs, "workflow": WORKFLOW, "commit": checkout_sha(),
        "state": action["state"], "full_download_release": "RELEASED", "release": control["release"],
        "manifest": {"file_id": INDEX_FILE, "sha256": INDEX_SHA, "planned_requests": runtime.sealed.index["planned_request_count"]},
        "master": {"folder_id": runtime.master.parent, "sequence": master["sequence"], "sha256": digest(encode(master)),
                   "legacy": master["state"].get("legacy_master")}, "latest_batch": last, "counting": states,
        "capacity": action.get("capacity"), "production_b00_commit": {"folder_id": runtime.account().parent, "sequence": ledger["sequence"],
             "sha256": digest(encode(ledger)), "rolling_limit": book["limit"], "last_rebalance": book["rebalance"]},
        "dispatch": action, "source_attempts_committed": control["source_requests"], "b09_source_attempts_included": control["b09_requests"],
        "reserved_or_source_outcome_unknown": control["unknown_requests"], "recorded_taipei": datetime.now(SNAPSHOT_ZONE).isoformat()}
    if current_rc:
        from .production_full_history import count_status

        batch, store = runtime.active_batch(control)
        active = store.head() if batch else None
        value["release_amendment"] = {k: current_rc[k] for k in ("file_id", "sha256", "qualification_run")}
        if maintenance := current_rc.get("maintenance"):
            value["release_maintenance"] = {k: maintenance[k] for k in ("file_id", "sha256", "qualification_run")}
        value["active_download"] = None if active is None else {
            "batch": batch["batch_number"], "checkpoint": active["sequence"], "sha256": digest(encode(active)),
            "states": count_status(active["state"]), "run_metrics": active["state"].get("rc_run_metrics", {}).get(str(runtime.run))}
        value["b00_actual_in_rolling_snapshot"] = sum(x.get("started") is not None for x in book["events"])
    if current_rd:
        value["rd_release"] = {k: current_rd[k] for k in ("file_id", "sha256", "qualification_run")}
        if series := current_rd.get("series"):
            value["rd_series_release"] = {k: series[k] for k in ("file_id", "sha256", "qualification_run")}
            value["native_index_revision"] = (control.get("rc_cursor") or {}).get("index_series_revision")
        value["rd_repairs_acted"] = len(control.get("rd_repairs_acted", []))
        value["rd_repairs_fixed"] = len(control.get("rd_repairs_fixed", []))
        value["rd_isolated_contract_shapes"] = sorted(k for k, v in control.get("rd_circuit", {}).items() if len(v["request_ids"]) >= 2)
    if current_re:
        value["re_release"] = {k: current_re[k] for k in ("file_id", "sha256", "qualification_run")}
        recovery = active["state"].get(re_accept.KEY) if active else None
        if recovery:
            value["accept_recovery"] = {"attempts": recovery["attempts"], "terminal": recovery["terminal"],
                                        "state": action["state"], "retry_at": action.get("retry_at")}
    progress = f"PRODUCTION_PROGRESS_{runtime.run}_{runtime.attempt}.json"
    progress_id = write_json(destination, progress, value, access)
    if last and control["first_receipt_verified"] and not any(counts.get(k, 0) for k in ("REUSED",)) and valid == 1:
        batch = read_json_file(last["folder_id"], SUMMARY, access)
        if capture := next(iter(batch["receipts"].values()), None):
            first = value | {"first_verified_receipt": capture, "first_batch_counts": batch["states"]}
            write_json(destination, f"PRODUCTION_RELEASE_REPORT_{runtime.run}_{runtime.attempt}.json", first, access)
    if action["state"] in bronze_ledgers.FINAL:
        write_json(destination, f"FINAL_DOWNLOAD_REPORT_{runtime.run}_{runtime.attempt}.json", value | {
            "bronze_receipt_rate_of_adjudicated_requests": (valid + reuse) / (valid + reuse + failed) if valid + reuse + failed else None,
            "historical_gap_sources": runtime.baseline().get("b09", {}), "source_originals_are_immutable": True}, access)
    if current_rc or last and last["accept_run"] == runtime.run or control["batch_number"] == 0 or action["state"] in bronze_ledgers.FINAL:
        event = {"task_id": TASK_ID, "spec_sha256": spec, "state": action["state"], "campaign": CAMPAIGN,
                 "run_id": runtime.run, "attempt": runtime.attempt, "commit": value["commit"], "master": value["master"],
                 "classification": "EVIDENCE", "progress_file_id": progress_id, "progress_sha256": digest(encode(value))}
        version = "RE" if current_re else "RD" if current_rd else "RC" if current_rc else "RB"
        if current_rc:
            write_json(destination, f"H_HISTORY_{runtime.run}_{runtime.attempt}.json", event | {
                "jobs": jobs, "active_download": value["active_download"], "paid_http_requests": 0}, access)
            write_json(destination, f"COVERAGE_REPORT_{runtime.run}_{runtime.attempt}.json",
                       event | {"counting": states, "latest_batch": last}, access)
        write_json(runtime.sealed.shared, f"HANDOVER_{TASK_ID}_V2_6_{version}_PRODUCTION_{runtime.run}_{runtime.attempt}.json", event, access)
    return {"state": action["state"], "recorded": True, "master_sequence": master["sequence"], "bronze_receipts": valid}
