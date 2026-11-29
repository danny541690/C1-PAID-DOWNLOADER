"""Exercise a 25+ MiB native page through the released Drive and B10 paths."""

import json
import os
from tempfile import TemporaryFile
import unittest
from unittest.mock import patch

from . import bronze_capture, bronze_ledgers, bulk_batch, rd_governance as gov, rd_large
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import recovery_policy
from .final_readiness_v2 import original, private_path
from .full_release_evidence import Sealed, checkout_sha
from .integration_pilot import digest, encode
from .live_recovery_canary import write_json
from .release_rehearsal import require
from .test_archive import GitHub


def captured_fixture(access, sandbox):
    from tests.test_r12_v26rd_streaming import large_item

    root = private_path(access, sandbox, "DRIVE_STAGE", create=True)
    bronze = private_path(access, sandbox, "ISOLATED_BRONZE", create=True)
    ids = DriveJournal(root, access).new_ids(2)
    item = large_item() | {"destination": bronze, "destination_ids": [ids[1]]}
    payload = encode({"date": item["start"], "value": "synthetic-financial-line" * 43, "type": "Fixture"})

    class Response:
        status, headers = 200, {}

        def __init__(self, stream):
            self.stream = stream

        def read(self, count):
            require(0 <= count <= 128 * 1024, "RD_FIXTURE_READ_NOT_BOUNDED")
            return self.stream.read(count)

        def __enter__(self):
            return self

        def __exit__(self, *unused):
            return False

    with TemporaryFile() as raw:
        raw.write(b'{"status":200,"data":[')
        for _ in range(29_000):
            raw.write(payload + b",")
        raw.write(payload + b"]}")
        raw.seek(0)
        with patch.object(rd_large, "opener", return_value=Response(raw)):
            captured, shape = rd_large.capture("isolated-fixture", item)
    pending = {"id": ids[0], "attempt": 1, "position": 0, "params": item["parameters"]}
    page = rd_large.page(item, pending, captured, shape)
    batch = {"capture_policy": bronze_capture.POLICY, "stage": root, "rd_policy": {"isolated": True}}
    try:
        bulk_batch.stage_blob(batch, item, pending | {"expected_page": page}, captured, access)
    finally:
        captured.close()
    task = {"pages": [page]}
    receipt = bronze_ledgers.accept_original(batch, item, task, access, None)
    confirmation = bronze_ledgers.accept_original(batch, item, task, access, None)
    require(confirmation == receipt and receipt["files"][0]["file_id"] == ids[1] and
            receipt["proof"]["raw_sha"] == page["raw_sha"] and len(receipt["proof"]["checks"]) == 7 and
            page["raw_bytes"] > 24 * 1024**2, "RD_STREAM_FIXTURE_B10_MULTIPHASE")
    return page, receipt


def qualify():
    require("FINMIND_BACKER_TOKEN" not in os.environ, "RD_STREAM_QUALIFICATION_SOURCE_FORBIDDEN")
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    suite = unittest.defaultTestLoader.loadTestsFromNames(("tests.test_r12_v26rd_streaming", "tests.test_r12_v26rd",
         "tests.test_r12_v26r_release", "tests.test_r12_v26rc"))
    results = unittest.TextTestRunner(verbosity=1).run(suite)
    require(results.wasSuccessful() and results.testsRun >= 30, "RD_STREAM_REGRESSION_FAILED")
    access = token()
    sealed = Sealed(access)
    root, _ = gov.spec_folder(sealed)
    prior_id, prior_raw = original(access, root, "DATASET_CONTRACT_REPAIR_REPORT.json")
    prior = json.loads(prior_raw)
    require(prior["cases"]["balance-early-bound"]["outcome"]["message"] == "NATIVE_RESPONSE_LIMIT", "RD_LIVE_BALANCE_CAP_EVIDENCE")
    folder = private_path(access, root, f"{run}_{attempt}", create=True)
    page, receipt = captured_fixture(access, folder)
    jobs = list(GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs"))
    result = {"state": "READY_FOR_RD_STREAM_RESUME", "spec_sha256": gov.SPEC_SHA, "task_id": gov.TASK_ID,
              "run_id": run, "attempt": attempt, "commit": checkout_sha(), "tests": results.testsRun + 1, "paid_api_requests": 0,
              "streamed_raw_bytes": page["raw_bytes"], "fixture_receipt": receipt, "job_ids": [r["id"] for r in jobs],
              "observed_source_cap_failure": {"file_id": prior_id, "sha256": digest(prior_raw)}}
    write_json(folder, gov.STREAM_REPORT, result, access)
    print(json.dumps({"state": result["state"], "tests": result["tests"], "paid_api_requests": 0,
                      "streamed_raw_bytes": result["streamed_raw_bytes"], "sha256": digest(encode(result))}, sort_keys=True))


if __name__ == "__main__":
    with recovery_policy():
        qualify()
