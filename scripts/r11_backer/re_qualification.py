"""Exercise G01–G18 with synthetic failures and a private isolated Drive archive."""

import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from . import autonomous_quota as quota, bronze_ledgers, re_accept, re_governance as gov
from .cross_run_ledger import DriveJournal
from .drive_pilot import find, token
from .drive_retry import recovery_policy, reserved_id
from .final_readiness_v2 import private_path
from .full_release_evidence import Sealed, checkout_sha
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .rd_stream_qualification import captured_fixture
from .release_rehearsal import require
from .test_archive import GitHub

TESTS = {
    "G01": "test_transient_create_reuses_reserved_id",
    "G02": "test_drive_timeout_is_deferred_and_honors_service_wait",
    "G03": "test_finalization_replays_same_ids_quota_and_terminal_across_runs",
    "G04": "test_worker_context_keeps_parent_reservations_and_isolation",
    "G05": "test_lane_receipt_identity_mismatch_blocks_master",
    "G06": "test_committing_b10_and_the_cursor_is_atomic_and_a_retry_does_not_count_again",
    "G07": "test_readback_adopts_exact_id_and_keeps_only_charged_events",
    "G08": "test_recovery_does_not_touch_a_newer_batch",
    "G09": "test_watchdog_respects_deadline_budget_and_permanent_hold",
    "G10": "test_same_dispatch_and_accept_path_uses_all_execution_lanes",
    "G11": "test_retry_exhaustion_enters_b09_without_resetting_attempt_budget",
    "G12": "test_unknown_empty_is_saved_with_zero_verified_coverage",
    "G13": "test_large_capture_spools_the_original_in_chunks",
    "G14": "test_resume_never_recreates_the_sealed_requests",
    "G15": "test_wait_for_real_capacity_before_marking_runnable",
    "G16": "test_commits_old_results_and_new_permits_in_one_replayable_revision",
    "G17": "test_release_accepts_only_exact_idle_p2_master",
    "G18": "test_permanent_permission_error_is_not_retried_even_with_header",
}


class RecordedResults(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.passed = set()

    def addSuccess(self, test):
        super().addSuccess(test)
        self.passed.add(test.id().rsplit(".", 1)[-1])


def isolated_finalize(access, sandbox, source_receipt):
    folder = private_path(access, sandbox, "HOLDING", create=True)
    request_index = private_path(access, sandbox, "REQUEST_INDEX", create=True)
    terminal = DriveJournal(private_path(access, sandbox, "EXECUTION", create=True), access)
    master = DriveJournal(private_path(access, sandbox, "MASTER", create=True), access)
    account = DriveJournal(private_path(access, sandbox, "ACCOUNT", create=True), access)
    quota_state = quota.checkpoint(quota.initial(40_000, policy_evidence=gov.SPEC_SHA))
    account.initialize(quota_state)
    request = source_receipt["request_id"]
    active = {"folder_id": folder, "sha256": "fixture-plan", "ordinal": 7}
    batch = {"items": [{"mode": "SNAPSHOT", "request_id": request, "task_id": request}]}
    terminal.initialize({"tasks": {request: {"status": bronze_ledgers.VERIFIED}}, "events": []})
    master.initialize({"full_history_v26": {"active": active, "verified": 0}})
    initial, attempts = master.head(), []
    control = initial["state"]["full_history_v26"]

    def run_before(current, campaign, plan, checkpoint, *, frozen_quota):
        value = {"receipt": source_receipt["receipt_id"], "frozen_terminal": digest(encode(checkpoint)),
                 "quota": frozen_quota["checkpoint_sha256"]}
        name = "B10_MASTER_RECEIPTS.json"
        reserved = reserved_id(folder, name)
        ref = write_json(folder, name, value, access)
        require(ref == reserved, "RE_ISOLATED_RESERVED_ID")
        attempts.append((ref, value))
        if len(attempts) == 1:
            raise HTTPError("fixture", 500, "synthetic lost acknowledgement", {}, None)
        return value

    def finish(record, campaign, plan, summary):
        updated = advance(master, record, full_history_v26={"active": None, "last_batch": active, "verified": 1})
        return {"state": "MASTER_COMMITTED", "master_sequence": updated["sequence"]}

    runtime = SimpleNamespace(master=master, run=41, attempt=1, access=access, account=lambda: account,
                              request_index=lambda: request_index, commit_capture_receipts=run_before, commit_master=finish)
    with patch.object(re_accept, "time", return_value=500):
        try:
            re_accept.finalize(runtime, initial, control, batch, terminal, terminal.head())
        except HTTPError as failure:
            require(failure.code == 500, "RE_TEST_UNEXPECTED_FAILURE")
        else:
            require(False, "RE_REQUIRED_INJECTED_FAILURE")
    require(master.head() == initial, "RE_TEST_PREMATURE_MASTER")
    runtime.run = 42
    reopened = DriveJournal(terminal.parent, access)
    with patch.object(re_accept, "time", return_value=560):
        completed = re_accept.finalize(runtime, initial, control, batch, reopened, reopened.head())
    require(completed["master_sequence"] == 1 and attempts[0] == attempts[1] and len(attempts) == 2 and
            master.head()["state"]["full_history_v26"]["verified"] == 1 and
            quota.open_book(account)[1] == quota_state["book"] and
            find(folder, "B10_MASTER_RECEIPTS.json", access)["id"] == attempts[0][0], "RE_ACTUAL_DRIVE_REPLAY")
    return {"synthetic_fault": "HTTP_500_AFTER_PRIVATE_CREATE", "reserved_and_read_back_file_id": attempts[0][0],
            "restored_checkpoint_sequence": reopened.head()["sequence"], "confirmed_paid_calls": 0,
            "same_terminal_and_quota_sha256": True, "master_advances": 1}


def qualify():
    require("FINMIND_BACKER_TOKEN" not in os.environ, "RE_QUALIFICATION_SOURCE_FORBIDDEN")
    release = (Path(os.environ["RUNNER_TEMP"]) / "r12-private-release").read_text(encoding="ascii")
    require(release and not os.environ.get("R12R_ACTIVE_RELEASE_FILE_ID"), "RE_QUALIFICATION_RELEASE_PRIVACY")
    loader = unittest.defaultTestLoader
    suite = loader.discover("tests", pattern="test_r12*.py")
    result = unittest.TextTestRunner(resultclass=RecordedResults).run(suite)
    require(result.wasSuccessful() and set(TESTS.values()) <= result.passed and set(TESTS) == gov.GATES,
            "RE_REGRESSION_GATE_FAILURE")
    with recovery_policy():
        publish_qualification(result)


def publish_qualification(result):
    access = token()
    sealed = Sealed(access)
    root, _ = gov.spec_folder(sealed)
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    folder = private_path(access, root, f"{run}_{attempt}", create=True)
    _, receipt = captured_fixture(access, folder)
    recovery = isolated_finalize(access, folder, receipt)
    jobs = GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs")
    value = {"state": "READY_FOR_RE_RESUME", "task_id": gov.TASK_ID, "spec_sha256": gov.SPEC_SHA,
             "commit": checkout_sha(), "run_id": run, "attempt": attempt, "gates": {gate: "PASS" for gate in TESTS},
             "test_names": TESTS, "tests": result.testsRun + 2, "paid_api_requests": 0, "real_drive_isolation": recovery,
             "large_original_bytes": receipt["files"][0]["raw_bytes"],
             "job_ids": [job["id"] for job in jobs]}
    write_json(folder, gov.REPORT, value, access)
    print(json.dumps({"state": value["state"], "passed_gates": len(TESTS), "tests": value["tests"], "paid_api_requests": 0}))


if __name__ == "__main__":
    qualify()
