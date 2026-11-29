"""One B00-controlled follow-up for the documented quarter that exceeded 24 MiB."""

import json
from urllib.error import HTTPError

from . import autonomous_quota as quota, bulk_manifest, rd_contracts, rd_governance as gov, rd_large, rd_upload
from .cross_run_ledger import DriveJournal
from .drive_pilot import find
from .final_readiness_v2 import original, private_path
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .release_rehearsal import require
from .v26_capacity import CapacityGuard

REPORT = "RD_BALANCE_LARGE_WITNESS.json"
FILE = "BALANCE_OFFICIAL_DAY_STREAMED.json.gz"


def profile(runtime):
    release, root = runtime.rd["stream"], runtime.rd["evidence_folder_id"]
    if find(root, REPORT, runtime.access):
        fid, raw = original(runtime.access, root, REPORT)
        value = json.loads(raw)
        require(value["stream_release_sha256"] == release["sha256"], "RD_STREAM_WITNESS_RELEASE")
        return value, {"dataset": rd_contracts.BALANCE, "revision": "MARKET_DAY_LARGE_STREAM", "file_id": fid,
                       "sha256": digest(raw), "reusable_capture": value["capture"]} if value["state"] == "VERIFIED" else None

    prior_id, prior_raw = original(runtime.access, root, "DATASET_CONTRACT_REPAIR_REPORT.json")
    prior = json.loads(prior_raw)
    require(prior["release_sha256"] == runtime.rd["sha256"] and
            prior["cases"]["balance-early-bound"]["outcome"].get("message") == "NATIVE_RESPONSE_LIMIT", "RD_LARGE_CAP_WITNESS")
    plan = gov.document(runtime.sealed, root, gov.PROBES, runtime.rd["canary_plan"])
    case = next(x for x in plan["cases"] if x["id"] == "balance-early-bound")
    original_item = case["item"]
    hold = {"file_id": prior_id, "sha256": digest(prior_raw), "dataset": rd_contracts.BALANCE, "revision": "MARKET_DAY_LARGE_STREAM"}
    item = rd_contracts.revised(original_item, original_item["parameters"], hold)
    scope = private_path(runtime.access, root, "BALANCE_STREAM_CANARY", create=True)
    journal = DriveJournal(private_path(runtime.access, scope, "EXECUTION", create=True), runtime.access)
    if not journal.head():
        journal.initialize({"initial_release_sha": release["sha256"], "state": "READY"})
    current = journal.head()
    require(current["state"]["initial_release_sha"] == release["sha256"], "RD_STREAM_CANARY_JOURNAL")

    def save(**fields):
        nonlocal current
        current = advance(journal, current, **fields)

    state = current["state"]
    if state["state"] == "READY":
        if not CapacityGuard(runtime.available).check(0, 2 * bulk_manifest.packed_limit(item), new_batch=True)["can_admit"]:
            return None, None
        file_id = journal.new_id()
        reservation = digest(encode([gov.SPEC_SHA, "balance-64MiB-probe", item["request_id"]]))
        save(state="CLAIMED", file_id=file_id, reservation_id=reservation, query=item["parameters"], run_id=runtime.run)
        with runtime.transport({"items": []}, case_probe=True) as transport:
            try:
                outcome, response = transport.fetch(item["parameters"], item["raw_limit"], identifier=reservation,
                                                    lane="B09", large_item=item)
            except quota.Deferred as error:
                if str(error) == "B00_NEXT_PACED_SLOT":
                    save(state="READY")
                    return None, None
                save(state="UNKNOWN", cause=str(error))
            else:
                if response is None:
                    save(state="SOURCE_REJECTED", outcome=outcome, observed_http=1)
                else:
                    body, shape = response
                    try:
                        save(state="UPLOADING", expected_raw=shape["raw_sha"], expected_gzip=body.gzip_sha,
                             encoding=body.encoding, observed_http=1)
                        rd_upload.resumable(scope, scope, FILE, rd_large.ARCHIVE_MIME, runtime.access, body,
                                           file_id=file_id, item=item, raw_sha=shape["raw_sha"])
                    finally:
                        body.close()

    state = current["state"]
    witness = None
    if state["state"] in {"CLAIMED", "UPLOADING", "SAVED"}:
        try:
            saved, layout = rd_large.readback(scope, FILE, state["file_id"], item, runtime.access)
        except HTTPError as error:
            if error.code != 404:
                raise
            save(state="UNKNOWN", cause="RD_STREAM_CANARY_FILE_NOT_COMMITTED")
        else:
            try:
                require(not state.get("expected_raw") or (state["expected_raw"], state["expected_gzip"]) ==
                        (layout["raw_sha"], saved.gzip_sha), "RD_LARGE_CANARY_READBACK")
                if layout["rows"]:
                    saved.encoding = state.get("encoding", "UNKNOWN_AFTER_INTERRUPTION")
                    pending = {"id": state["file_id"], "attempt": 1, "position": 0, "params": item["parameters"]}
                    witness = {"file_id": state["file_id"], "parent": scope, "name": FILE, "page": rd_large.page(item, pending, saved, layout),
                               "query": item["parameters"], "row_count": layout["rows"],
                               "observed_range": [layout["actual_start"], layout["actual_end"]],
                               "reservation_id": state["reservation_id"]}
            finally:
                saved.close()
            save(state="SAVED" if witness else "SOURCE_EMPTY_NO_CONTRACT_PROOF")
    result = {"task_id": gov.TASK_ID, "state": "VERIFIED" if witness else "HOLD_EVIDENCE", "dataset": rd_contracts.BALANCE,
              "stream_release_sha256": release["sha256"], "run_id": runtime.run, "source_day": item["start"],
              "source_report": {"file_id": prior_id, "sha256": digest(prior_raw)}, "cap_bytes": bulk_manifest.RD_LARGE_RAW,
              "observed_http_attempts": current["state"].get("observed_http", 0), "capture": witness,
              "checkpoint": current["sequence"], "disposition": current["state"]["state"], "outcome": current["state"].get("outcome")}
    fid = write_json(root, REPORT, result, runtime.access)
    return result, {"dataset": rd_contracts.BALANCE, "revision": "MARKET_DAY_LARGE_STREAM", "file_id": fid,
                    "sha256": digest(encode(result)), "reusable_capture": witness} if witness else None
