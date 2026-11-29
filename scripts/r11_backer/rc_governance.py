"""Bind the approved recovery to the existing private production campaign."""

import json
import os
import subprocess
from datetime import datetime

from . import rb_governance
from .cross_run_ledger import DriveJournal
from .drive_pilot import find
from .final_readiness_v2 import original, private_path
from .full_release_evidence import CAMPAIGN, INDEX_FILE, INDEX_SHA, TASK_ID, WORKFLOW, approval, checkout_sha, ref_root
from .integration_pilot import digest, encode
from .release_rehearsal import require
from .test_archive import GitHub

SPEC_SHA = "80bd57937985550b38319642aa51920f9bc2c6d8a1500fb5ae470b4066c75f2d"
SPEC_NAME = "R12_1_V26_RC_AUTHORIZED_SPEC.txt"
BASE_COMMIT = "2a80562750b0a0b69d2a76e2ee6cc54a4b5abdd2"
ANCHOR = "RC_BASELINE_BINDING.json"
ANCHOR_SHA = "097764ebfd6ec827c19f4638764f9c8869c3418919cfa631d9a936552fb7cbca"
TAG = "refs/tags/r12-v26rc-production"
REPORT = "RC_RECOVERY_REPORT.json"
AMENDMENT = f"R12_1_V26_RC_CONTINUATION_{SPEC_SHA[:16]}.json"
REPAIRS = "RC_INTERRUPTED_REPAIR_ROSTER.json"


def spec_folder(sealed):
    folder = private_path(sealed.access, sealed.task, SPEC_SHA)
    fid, raw = original(sealed.access, folder, SPEC_NAME)
    require(fid == baseline(sealed, folder)["spec_file_id"] and digest(raw) == SPEC_SHA, "RC_USER_AUTHORIZATION_SPEC_SHA")
    return folder


def baseline(sealed, folder):
    _, raw = original(sealed.access, folder, ANCHOR)
    require(digest(raw) == ANCHOR_SHA, "RC_PRIVATE_BASELINE_SHA")
    return json.loads(raw)


def anchored(journal, reference):
    require(journal.parent == reference["folder_id"], "RC_JOURNAL_FOLDER_BINDING")
    record = journal.load(reference["file_id"], reference["sequence"])
    require(record and digest(encode(record)) == reference["sha256"], "RC_JOURNAL_CHECKPOINT_BINDING")
    return record


def verify_master(master, record, control, amendment):
    anchor = amendment["master"]
    require(master.parent == anchor["folder_id"] and record["sequence"] >= anchor["sequence"], "RC_MASTER_GENERATION")
    if control.get("rc_amendment_sha256"):
        require(control["rc_amendment_sha256"] == amendment["sha256"], "RC_CONTROL_AUTHORIZATION_CHANGED")
    else:
        require(record["sequence"] == anchor["sequence"] and digest(encode(record)) == anchor["sha256"] and
                control["active"] and control["active"]["ordinal"] == 19, "RC_RESUME_ANCHOR_CHANGED")


def verify_deployment(sealed, file_id, active_id, phase):
    require(phase != "launch", "RC_RESUME_ONLY")
    root = spec_folder(sealed)
    anchor = baseline(sealed, root)
    require(file_id == anchor["base_release_file_id"], "RC_RESUME_ONLY")
    authorization = approval(sealed, file_id, active_id, expected_commit=BASE_COMMIT)
    require(authorization["sha256"] == anchor["base_release_sha256"], "RC_BASE_RELEASE_DRIFT")
    checkout = checkout_sha()
    folder = ref_root(sealed.access, "PRODUCTION_RELEASES")
    ref_id, raw = original(sealed.access, folder, AMENDMENT)
    value = json.loads(raw)
    require(value["decision"] == "USER_APPROVED_RC_CONTINUATION" and value["scope"] == "RESUME_EXISTING_CAMPAIGN" and
            value["task_id"] == TASK_ID and value["campaign"] == CAMPAIGN and value["spec_file_id"] == anchor["spec_file_id"] and
            value["spec_sha256"] == SPEC_SHA and value["base_release_file_id"] == file_id and
            value["base_release_sha256"] == authorization["sha256"] and value["commit"] == checkout and
            value["manifest_file_id"] == INDEX_FILE and value["manifest_sha256"] == INDEX_SHA and
            value["master"] == anchor["master"] and value["checkpoint"] == anchor["checkpoint"], "RC_DEPLOYMENT_AMENDMENT_BINDING")
    timestamp = datetime.fromisoformat(value["approved_at"])
    require(timestamp.tzinfo and timestamp <= datetime.now(timestamp.tzinfo), "RC_APPROVED_TIMESTAMP")
    github = GitHub()
    run = github.json(f"/actions/runs/{int(value['qualification_run'])}")
    proof_dir = private_path(sealed.access, root, f"{run['id']}_{run['run_attempt']}")
    proof_id, proof_raw = original(sealed.access, proof_dir, REPORT)
    proof = json.loads(proof_raw)
    require(run["conclusion"] == "success" and run["head_sha"] == checkout and
            run["path"].split("@", 1)[0].endswith(f"/{WORKFLOW}") and
            proof_id == value["qualification_file_id"] and digest(proof_raw) == value["qualification_sha256"] and
            proof["spec_sha256"] == SPEC_SHA and proof["commit"] == checkout and proof["run_id"] == run["id"] and
            proof["state"] == "READY_FOR_RC_RESUME" and proof["paid_http_requests"] == 0 and
            proof["tested_count"] > 0 and proof["restored_staging_count"] == 10, "RC_QUALIFICATION_EVIDENCE")
    dep = github.json(f"/git/ref/{TAG.removeprefix('refs/')}")
    require(dep["object"] == {"sha": checkout, "type": "commit", "url": dep["object"]["url"]}, "RC_PRODUCTION_TAG_CHANGED")
    if phase == "admission":
        rb_governance.runtime_isolation(sealed, WORKFLOW)
        registered = github.json(f"/contents/.github/workflows/{WORKFLOW}")
        local = subprocess.check_output(["git", "rev-parse", f"HEAD:.github/workflows/{WORKFLOW}"], text=True, timeout=10).strip()
        require(registered["sha"] == local, "RC_DEFAULT_WORKFLOW_DEPLOYMENT_MISMATCH")
    return authorization | {"rc": value | {"file_id": ref_id, "sha256": digest(raw), "evidence_folder_id": root}}


def archived_repairs(sealed, auth):
    root = auth["evidence_folder_id"]
    if not find(root, REPAIRS, sealed.access):
        require(False, "RC_HISTORICAL_REPAIR_ROSTER_MISSING")
    fid, raw = original(sealed.access, root, REPAIRS)
    data = json.loads(raw)
    require(fid == auth["repair_file_id"] and digest(raw) == auth["repair_sha256"] and data["master"] == auth["master"] and
            len(data["repairs"]) == 7 and len({row["item"]["request_id"] for row in data["repairs"]}) == 7, "RC_REPAIR_ROSTER_BINDING")
    return data["repairs"]
