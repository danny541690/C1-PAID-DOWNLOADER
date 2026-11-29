"""Reconcile the index revision with the real sealed inputs and private source lock."""

from io import BytesIO
import json
import os
import unittest
from zipfile import ZipFile

from . import executable_manifest_v26 as manifest, rc_schedule, rd_contracts, rd_governance as gov, rd_series
from .drive_pilot import token
from .drive_retry import recovery_policy
from .final_readiness_v2 import original, private_path
from .full_release_evidence import Sealed, checkout_sha
from .integration_pilot import digest, encode
from .live_recovery_canary import write_json
from .release_rehearsal import require
from .test_archive import GitHub


def qualify():
    require("FINMIND_BACKER_TOKEN" not in os.environ, "RD_INDEX_QUALIFICATION_SOURCE_FORBIDDEN")
    modules = ("tests.test_r12_v26rd_series", "tests.test_r12_v26rc", "tests.test_r12_v26rd_streaming")
    tests = unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromNames(modules))
    require(tests.wasSuccessful() and tests.testsRun >= 6, "RD_INDEX_TEST_FAILURE")
    access = token()
    sealed = Sealed(access)
    root, _ = gov.spec_folder(sealed)
    source_id, source_raw = original(access, root, rd_series.SOURCE)
    evidence = json.loads(source_raw)
    source = {"file_id": source_id, "sha256": digest(source_raw)}
    option_id, option_raw = original(access, root, rd_contracts.OPTION_EVIDENCE)
    options = {"file_id": option_id, "sha256": digest(option_raw)}
    option_evidence = json.loads(option_raw)
    rd_contracts.option_witness(option_evidence, options)
    require(evidence["dataset"] == rd_series.DATASET and evidence["index_ids"] == list(rd_series.SERIES), "RD_INDEX_DOCUMENT_SCOPE")
    archive_id, archive = original(access, root, evidence["sources_archive"]["name"])
    require(archive_id == evidence["sources_archive"]["file_id"] and digest(archive) == evidence["sources_archive"]["sha256"],
            "RD_INDEX_DOCUMENT_ARCHIVE")
    with ZipFile(BytesIO(archive)) as files:
        for name, sha in evidence["documents"].items():
            require(digest(files.read(name)) == sha, "RD_INDEX_DOCUMENT_SHA")
    _, shards, inputs = manifest.read_inputs(sealed.index, sealed.read)
    pos, item = next((pos, row) for pos, row in enumerate(shards["rows"]) if row["dataset"] == rd_series.DATASET)
    witnesses = inputs["source_witnesses"][rd_series.DATASET]
    require(any(witness["parameters"]["data_id"] == "TAIEX" and witness["observations"][0] and witness["raw_sha256"]
                for witness in witnesses), "RD_INDEX_NO_EXISTING_CAPTURE_EVIDENCE")
    pairs = rd_series.replacement(item, inputs, source)
    counts = [row["normal_counts"]["requests"] for row in shards["rows"]]
    old = manifest.origin(sealed.index)
    row_cursor = counts[:]
    row_cursor[pos] = evidence["observed_prior_dispatches"]
    cursor = {"sealed": old["manifest_sha256"], "legacy_anchor": old, "lane_turn": 0, "offsets": row_cursor, "dataset_turn": {}}
    kwargs = {"series_revision": source, "captured_at": sealed.index["as_of_taipei"]}
    a, _, current, exhausted, _ = rc_schedule.render(sealed.index, sealed.read, old, cursor, limit=2, **kwargs)
    b, _, final, complete, _ = rc_schedule.render(sealed.index, sealed.read, old, current, limit=len(pairs), **kwargs)
    require(not exhausted and complete and {row["scope"] for row in a} == set(rd_series.SERIES) and
            len({row["request_id"] for row in a + b}) == len(pairs) and item["normal_counts"]["requests"] == 11874,
            "RD_INDEX_FROZEN_REPLAY")
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    destination = private_path(access, root, f"{run}_{attempt}", create=True)
    jobs = list(GitHub().pages(f"/actions/runs/{run}/attempts/{attempt}/jobs", "jobs"))
    report = {"state": "READY_FOR_RD_INDEX_RESUME", "run_id": run, "attempt": attempt, "commit": checkout_sha(),
              "task_id": gov.TASK_ID, "spec_sha256": gov.SPEC_SHA, "tests": tests.testsRun + 1, "paid_api_requests": 0,
              "index_ids": list(rd_series.SERIES), "source": source, "options": options, "sealed_manifest_sha256": gov.INDEX_SHA,
              "qualified_replacement": final["index_series_revision"], "windows": [row["parameters"] for row in a + b],
              "job_ids": [job["id"] for job in jobs]}
    write_json(destination, gov.SERIES_REPORT, report, access)
    print(json.dumps({"state": report["state"], "tests": report["tests"], "windows": len(pairs), "sha256": digest(encode(report))}))


if __name__ == "__main__":
    with recovery_policy():
        qualify()
