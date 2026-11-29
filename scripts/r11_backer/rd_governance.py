"""Bind RD to the existing release and the observed RC batch boundary."""

import json
from datetime import datetime

from .final_readiness_v2 import original, private_path
from .full_release_evidence import CAMPAIGN, INDEX_SHA, TASK_ID, WORKFLOW
from .integration_pilot import digest, encode
from .release_rehearsal import require

TAG = "refs/tags/r12-v26rd-production"
BRANCH = "codex/r12-v26rd"
PREVIOUS = "d611496b690dc8e75180d734c3ac2a4982e2de9c"
SPEC_SHA = "1b3f5e631dff2e831d55ff0db2eba0d95088f423eb5ff0d59352eff2b266743a"
SPEC = "RD_AUTHORIZATION_SPEC.md"
REPORT = "RD_TEST_REPORT.json"
AMENDMENT = f"R12_1_V26_RD_CONTINUATION_{SPEC_SHA[:16]}.json"
PROBES = "RD_CANARY_PLAN.json"
REPAIRS = "RD_B09_REPAIR_ROSTER.json"


def spec_folder(sealed):
    folder = private_path(sealed.access, sealed.task, SPEC_SHA)
    fid, raw = original(sealed.access, folder, SPEC)
    require(digest(raw) == SPEC_SHA, "RD_SPEC_BYTES")
    return folder, fid


def document(sealed, parent, name, ref):
    fid, raw = original(sealed.access, parent, name)
    require(ref == {"file_id": fid, "sha256": digest(raw)}, "RD_PRIVATE_INPUT_BINDING")
    return json.loads(raw)


def approval(sealed, github, folder, previous, commit):
    root, spec_id = spec_folder(sealed)
    file_id, raw = original(sealed.access, folder, AMENDMENT)
    value = json.loads(raw)
    require(value["decision"] == "USER_APPROVED_RD_CONTINUATION" and value["scope"] == "RESUME_EXISTING_CAMPAIGN" and
            value["task_id"] == TASK_ID and value["campaign"] == CAMPAIGN and value["spec_sha256"] == SPEC_SHA and
            value["spec_file_id"] == spec_id and value["manifest_sha256"] == INDEX_SHA and value["commit"] == commit and
            value["previous_commit"] == PREVIOUS == previous["commit"] and
            value["parent"] == {"file_id": previous["file_id"], "sha256": previous["sha256"]} and
            value["master"]["folder_id"] == previous["master"]["folder_id"] and
            value["master"]["sequence"] >= previous["master"]["sequence"], "RD_DEPLOYMENT_CHAIN")
    when = datetime.fromisoformat(value["approved_at"])
    require(when.tzinfo and when <= datetime.now(when.tzinfo), "RD_RELEASE_TIMESTAMP")
    run = github.json(f"/actions/runs/{int(value['qualification_run'])}")
    require(run["conclusion"] == "success" and run["head_sha"] == commit and
            run["path"].split("@", 1)[0].endswith(f"/{WORKFLOW}"), "RD_QUALIFICATION_RUN")
    test_root = private_path(sealed.access, root, f"{run['id']}_{run['run_attempt']}")
    proof = document(sealed, test_root, REPORT, value["qualification_report"])
    require(proof["state"] == "READY_FOR_RD_CUTOVER" and proof["commit"] == commit and
            proof["spec_sha256"] == SPEC_SHA and proof["run_id"] == run["id"] and
            proof["tests"] >= 8 and not proof["paid_api_requests"], "RD_QUALIFICATION_EVIDENCE")
    return value | {"file_id": file_id, "sha256": digest(raw), "evidence_folder_id": root}


def verify_control(record, control, rd):
    if value := control.get("rd_release_sha256"):
        require(value == rd["sha256"], "RD_ACTIVE_RELEASE_CHANGED")
    else:
        anchor = rd["master"]
        require(record["sequence"] == anchor["sequence"] and digest(encode(record)) == anchor["sha256"] and
                control["active"] is None, "RD_REQUIRES_COMMITTED_RC_BOUNDARY")
