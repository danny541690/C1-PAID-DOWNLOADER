"""Check the real paused batch and inject two lost Drive responses in isolation."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from time import time
import unittest
from unittest.mock import patch
from urllib.error import URLError

from . import autonomous_quota as quota, bronze_dispatch, bulk_batch, drive_pilot, rc_governance as rc, rc_pipeline, rc_schedule
from .archive import compress_original
from .cross_run_ledger import DriveJournal
from .drive_retry import recovery_policy
from . import executable_manifest_v26 as manifest
from .final_readiness_v2 import original, private_path
from .full_release_evidence import Sealed, checkout_sha
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .production_download import management
from .release_rehearsal import require
from .test_archive import GitHub


def inject_post_loss(action):
    builder = drive_pilot.build_opener
    writes = []

    def wrapped(*args):
        session = builder(*args)

        class LoseSuccessfulResponse:
            def open(self, request, *options, **kwargs):
                result = session.open(request, *options, **kwargs)
                if request.get_method() == "POST" and not writes:
                    writes.append(result.status)
                    result.close()
                    raise URLError(ConnectionResetError("isolated connection reset after server wrote the object"))
                return result

        return LoseSuccessfulResponse()

    with patch.object(drive_pilot, "build_opener", wrapped):
        value = action()
    require(len(writes) == 1 and 200 <= writes[0] < 300, "RC_DRIVE_FAILURE_NOT_INJECTED")
    return value


def qualify():
    require("FINMIND_BACKER_TOKEN" not in os.environ, "RC_QUALIFICATION_SOURCE_TOKEN_FORBIDDEN")
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    tests = ("tests.test_r12_v26rc", "tests.test_r12_v26rb_bronze", "tests.test_r12_v26r_release",
             "tests.test_r12_v25_quota", "tests.test_r12_bulk_v24", "tests.test_r12_production_download")
    outcome = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames(tests))
    require(outcome.wasSuccessful() and outcome.testsRun >= 56, "RC_REGRESSION_FAILED")
    access = drive_pilot.token()
    sealed = Sealed(access)
    spec = rc.spec_folder(sealed)
    anchor = rc.baseline(sealed, spec)
    root = private_path(access, spec, f"{run}_{attempt}", create=True)
    if os.environ.get("R12R_DEPLOY_REF") == rc.TAG:
        qualify_maintenance(sealed, root, anchor, run, attempt, outcome.testsRun)
        return
    prior, _ = management(access, create=False)
    campaign = private_path(access, prior, rc.CAMPAIGN)
    live_master = DriveJournal(private_path(access, campaign, "B00_MASTER"), access)
    original_master = rc.anchored(live_master, anchor["master"])
    require(live_master.head() == original_master, "RC_PRODUCTION_MASTER_CHANGED_DURING_QUALIFICATION")
    active = original_master["state"]["full_history_v26"]["active"]
    require(active["ordinal"] == 19, "RC_INTERRUPTED_BATCH_ORIGIN")
    fid, data = original(access, active["folder_id"], "NATIVE_BATCH.json")
    require(fid == active["file_id"] and digest(data) == active["sha256"], "RC_INTERRUPTED_BATCH_PLAN")
    batch = json.loads(data)
    real_store = DriveJournal(private_path(access, active["folder_id"], "EXECUTION"), access)
    previous = rc.anchored(real_store, anchor["checkpoint"])
    require(real_store.head() == previous, "RC_EXECUTION_CHANGED_DURING_QUALIFICATION")
    _, book, _ = quota.open_book(DriveJournal(sealed.account_folder(), access))

    isolated = DriveJournal(private_path(access, root, "EXECUTION", create=True), access)
    isolated.initialize(previous["state"])
    replay = rc_pipeline.recover_pending(batch, isolated.head(), isolated, access, int(time()), book, run)
    staged = {key: task for key, task in replay["state"]["tasks"].items() if task["status"] == "STAGED"}
    require(len(staged) == 10 and sum(t.get("recovered", False) for t in staged.values()) == 1, "RC_STAGING_DISCREPANCY_UNRESOLVED")
    items = {item["task_id"]: item for item in batch["items"]}

    def readback(entry):
        key, task = entry
        item = items[key]
        checked = []
        with recovery_policy():
            for page in task["pages"]:
                pending = page | {"id": page["staging_id"]}
                raw, packed = bulk_batch.read_stage(batch, item, pending, access)
                require(bronze_dispatch.page_metadata(item, pending, raw, packed, page["transport_content_encoding"]) == page,
                        "RC_STAGING_READBACK_CHANGED")
                checked.append({"file_id": pending["id"], "raw_sha256": digest(raw), "gzip_sha256": digest(packed), "gzip_bytes": len(packed)})
        return {"task_id": item["task_id"], "request_id": item["request_id"], "was_unrecorded": task.get("recovered", False), "pages": checked}

    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(readback, staged.items()))
    selected, start, finish, _, _ = rc_schedule.render(sealed.index, sealed.read, batch["v26_next_cursor"], None, limit=256,
                                                      captured_at=sealed.index["as_of_taipei"])
    lanes = Counter(item["lane"] for item in selected)
    require(len(selected) == len({row["request_id"] for row in selected}) == 256 and len(lanes) > 1 and
            sum(finish["offsets"]) - sum(start["offsets"]) >= 256, "RC_SEALED_LANE_RENDER")
    require(not ({item["request_id"] for item in batch["items"]} & {row["request_id"] for row in selected}), "RC_SEALED_CURSOR_DUPLICATE")

    sandbox_stage = private_path(access, root, "FAULT_INJECTION", create=True)
    raw = encode({"status": 200, "data": [{"fixture": "lost acknowledgement"}]})
    packed, _, _ = compress_original(raw)
    fixed = isolated.new_id()
    item = next(iter(items.values()))
    pending = {"id": fixed, "position": 0, "attempt": 1}
    isolate_plan = {"stage": sandbox_stage}
    inject_post_loss(lambda: bulk_batch.stage_blob(isolate_plan, item, pending, packed, access))
    bulk_batch.stage_blob(isolate_plan, item, pending, packed, access)
    require(bulk_batch.read_stage(isolate_plan, item, pending, access) == (raw, packed), "RC_LOST_ACK_STAGE_READBACK")
    before = isolated.head()
    ghost = inject_post_loss(lambda: advance(isolated, before, isolated_master_commit={"spec": rc.SPEC_SHA}))
    require(ghost == isolated.head() and ghost["sequence"] == before["sequence"] + 1, "RC_LOST_ACK_JOURNAL_READBACK")
    require(live_master.head() == original_master and real_store.head() == previous, "RC_QUALIFICATION_PRODUCTION_MUTATION")
    jobs = list(GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs"))
    report = {"state": "READY_FOR_RC_RESUME", "task_id": rc.TASK_ID, "spec_sha256": rc.SPEC_SHA, "commit": checkout_sha(),
              "run_id": run, "attempt": attempt, "jobs": [{"name": row["name"], "id": row["id"]} for row in jobs],
              "tested_count": outcome.testsRun + 4, "unit_count": outcome.testsRun,
              "paid_http_requests": 0, "production_master": anchor["master"], "production_checkpoint": anchor["checkpoint"],
              "restored_staging_count": len(receipts), "staged_evidence": receipts, "lane_counts": dict(lanes),
              "workload_datasets": len({item["dataset"] for item in selected}),
              "isolated_stage_file_id": fixed, "isolated_commit_sequence": ghost["sequence"]}
    write_json(root, rc.REPORT, report, access)
    print(json.dumps({"report_sha256": digest(encode(report)), "tests": report["tested_count"],
                      "recovered_originals": len(receipts), "paid_requests": 0, "lanes": dict(lanes)}, sort_keys=True))


def qualify_maintenance(sealed, root, anchor, run, attempt, tested_count):
    access = sealed.access
    previous = DriveJournal(anchor["master"]["folder_id"], access)
    rc.anchored(previous, anchor["master"])
    current = previous.head()
    require(current and current["sequence"] >= anchor["master"]["sequence"], "RC_MAINTENANCE_MASTER_CHAIN")
    control = current["state"]["full_history_v26"]
    require(control["campaign"] == rc.CAMPAIGN and control["manifest_sha256"] == rc.INDEX_SHA, "RC_MAINTENANCE_CAMPAIGN")
    origin = manifest.origin(sealed.index, "exploration")
    rows, cursor, exhausted, holds = manifest.render(
        sealed.index, sealed.read, origin, limit=manifest.BATCH_LIMIT, capture_at=sealed.index["as_of_taipei"])
    require(exhausted and not holds and 0 < len(rows) == sealed.index["exploration_request_count"] and
            len({row["request_id"] for row in rows}) == len(rows) and cursor != origin,
            "RC_MAINTENANCE_EXPLORATION_RENDER")
    jobs = list(GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs"))
    report = {"state": "READY_FOR_RC_MAINTENANCE", "task_id": rc.TASK_ID, "spec_sha256": rc.SPEC_SHA, "commit": checkout_sha(),
              "run_id": run, "attempt": attempt, "jobs": [{"name": row["name"], "id": row["id"]} for row in jobs],
              "tested_count": tested_count + 1, "paid_http_requests": 0,
              "master_observed": {"sequence": current["sequence"], "sha256": digest(encode(current))},
              "sealed_exploration_count": len(rows), "normal_batch_range": [rc_schedule.INITIAL_BATCH, rc_schedule.MAX_BATCH],
              "legacy_renderer_batch_limit": manifest.BATCH_LIMIT}
    write_json(root, rc.MAINTENANCE_REPORT, report, access)
    print(json.dumps({"report_sha256": digest(encode(report)), "tested_count": report["tested_count"],
                      "sealed_exploration_count": len(rows), "paid_requests": 0}, sort_keys=True))


if __name__ == "__main__":
    with recovery_policy():
        qualify()
