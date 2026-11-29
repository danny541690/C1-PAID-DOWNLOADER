"""Run isolated RD checks with actual Drive acknowledgement recovery."""

import gzip
import json
import os
import random
import unittest
from unittest.mock import patch
from urllib.error import URLError

from . import autonomous_quota as quota, rd_governance as gov, rd_quota, rd_upload
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import recovery_policy
from .final_readiness_v2 import private_path
from .full_release_evidence import Sealed, checkout_sha
from .integration_pilot import digest, encode
from .live_recovery_canary import write_json
from .release_rehearsal import require
from .test_archive import GitHub


def quota_trial(access, folder):
    store = DriveJournal(private_path(access, folder, "ISOLATED_B00", create=True), access)
    now = 220_000
    store.initialize(quota.checkpoint(quota.initial(now, policy_evidence=gov.SPEC_SHA)))

    def clock():
        return now

    writer = rd_quota.AccountBroker(store, "isolated-writer-1", clock)
    writer.acquire()
    requests = [{"grant_id": f"attempt-{i}", "request_id": f"example-{i}", "lane": "B08", "logical_lane": "B08",
                 "execution_lane": f"B{i+1:02d}", "worker_id": f"isolated-{i}", "params": {"dataset": "IsolatedExample"}}
                for i in range(6)]
    sequence = writer.record["sequence"]
    reserved = writer.reserve_window(requests)
    first, *remaining = reserved.values()
    record, book, _ = quota.open_book(store, parallel=True)
    require(record["sequence"] == sequence + 1 and len(book["events"]) == 6 and digest(encode(record)) == first.commit_sha256,
            "RD_ISOLATED_RESERVATION_CAS")
    now = first.grant.planned
    grant, started = writer.consume(first)
    writer.result(grant, started, status="ISOLATED_RESPONSE", code=200)
    writer.close()
    other = rd_quota.AccountBroker(store, "isolated-writer-2", clock)
    other.acquire()
    now = remaining[0].grant.planned
    try:
        other.consume(remaining[0])
    except ValueError:
        pass
    else:
        require(False, "RD_ISOLATED_STALE_PERMIT_REUSED")
    other.close()
    latest, verified, _ = quota.open_book(store, parallel=True)
    require(len(verified["events"]) == 6 and sum(x["known"] for x in verified["events"]) == 1 and not verified["lease"],
            "RD_ISOLATED_CONSERVATIVE_CHARGE")
    return {"window_size": len(reserved), "reservation_record_sha256": first.commit_sha256,
            "isolation_journal_sequence": latest["sequence"], "unknown_preserved": 5}


def upload_trial(access, folder):
    directory = private_path(access, folder, "ISOLATED_UPLOAD", create=True)
    file_id = DriveJournal(directory, access).new_id()
    raw = random.Random(20261129).randbytes(6 * 1024 * 1024)
    packed = gzip.compress(raw, mtime=0)
    lost, resumed = [], []
    actual = rd_upload.status

    def inject(uri, auth, size, offset=None, body=b""):
        offset_after = actual(uri, auth, size, offset=offset, body=body)
        if offset == 0 and not lost:
            lost.append(offset_after)
            raise URLError(ConnectionResetError("isolated missing Drive acknowledgement"))
        if offset is not None:
            resumed.append(offset)
        return offset_after

    args = (directory, directory, "synthetic-lossless.bin.gz", "application/gzip", access, packed)
    binding = {"file_id": file_id, "item": {"task_id": "isolated-upload", "request_id": "isolated-upload"}, "raw_sha": digest(raw)}
    with patch.object(rd_upload, "status", side_effect=inject):
        try:
            rd_upload.resumable(*args, **binding)
        except URLError:
            require(lost == [rd_upload.CHUNK], "RD_ACK_FAULT_NOT_INJECTED")
        else:
            require(False, "RD_UPLOAD_FAULT_NOT_OBSERVED")
        require(rd_upload.resumable(*args, **binding) == file_id and resumed[0] == lost[0], "RD_UPLOAD_RANGE_RESUME")
    require(rd_upload.resumable(*args, **binding) == file_id, "RD_UPLOAD_IDEMPOTENT_ADOPTION")
    return {"gzip_bytes": len(packed), "gzip_sha256": digest(packed), "raw_sha256": digest(raw),
            "resumed_offset": resumed[0], "private_fixture_file_id": file_id}


def qualify():
    require("FINMIND_BACKER_TOKEN" not in os.environ, "RD_QUALIFICATION_SOURCE_FORBIDDEN")
    run = int(os.environ["GITHUB_RUN_ID"])
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    modules = ("tests.test_r12_v26rd", "tests.test_r12_v26rc", "tests.test_r12_v26rb_bronze", "tests.test_r12_v25_quota",
               "tests.test_r12_v26r_release", "tests.test_r12_bulk_v24", "tests.test_r12_production_download")
    result = unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromNames(modules))
    require(result.wasSuccessful() and result.testsRun >= 70, "RD_TEST_COUNT_OR_FAILURE")
    access = token()
    sealed = Sealed(access)
    root, _ = gov.spec_folder(sealed)
    folder = private_path(access, root, f"{run}_{attempt}", create=True)
    real_book, _, _ = quota.open_book(DriveJournal(sealed.account_folder(), access), parallel=True)
    quota_evidence = quota_trial(access, folder)
    upload_evidence = upload_trial(access, folder)
    jobs = list(GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs"))
    report = {"state": "READY_FOR_RD_CUTOVER", "spec_sha256": gov.SPEC_SHA, "task_id": gov.TASK_ID,
              "commit": checkout_sha(), "run_id": run, "attempt": attempt,
              "jobs": [{"id": x["id"], "name": x["name"]} for x in jobs], "tests": result.testsRun + 2,
              "paid_api_requests": 0, "production_account_read_only_sequence": real_book["sequence"],
              "quota_integration": quota_evidence, "upload_integration": upload_evidence}
    write_json(folder, gov.REPORT, report, access)
    print(json.dumps({"state": report["state"], "sha256": digest(encode(report)), "tests": report["tests"],
                      "paid_api_requests": 0}, sort_keys=True))


if __name__ == "__main__":
    with recovery_policy():
        qualify()
