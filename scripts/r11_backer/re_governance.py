"""Bind the RE release to the active P2 amendment and a committed idle Master."""

from datetime import datetime
import json
import os
from pathlib import Path

from .final_readiness_v2 import original, private_path
from .full_release_evidence import CAMPAIGN, INDEX_SHA, TASK_ID, WORKFLOW, ref_root
from .integration_pilot import digest, encode
from .release_rehearsal import require

TAG = "refs/tags/r12-v26re-production"
BRANCH = "codex/r12-v26re-recovery-candidate"
PARENT = "0fb236811f476f942998d807328cc64bee5c0b24"
SPEC_SHA = "f9d4cb1c5c4ab92d91ee6e97153855140f3db542b0cedd6652d0b0b46e596b1d"
SPEC = "RE_SCOPE.md"
REPORT = "RE_QUALIFICATION_REPORT.json"
GATES = {f"G{number:02d}" for number in range(1, 19)}
BASE_RELEASE = "R12_1_V26_RB_PRODUCTION_RELEASE.json"


def spec_folder(sealed):
    root = private_path(sealed.access, sealed.task, SPEC_SHA)
    file_id, content = original(sealed.access, root, SPEC)
    require(digest(content) == SPEC_SHA, "RE_SCOPE_SHA")
    return root, file_id


def name(commit):
    return f"R12_1_V26_RE_CONTINUATION_{commit[:16]}.json"


def approval(sealed, github, folder, p2, checkout):
    root, spec_id = spec_folder(sealed)
    file_id, raw = original(sealed.access, folder, name(checkout))
    value = json.loads(raw)
    require(value["decision"] == "USER_APPROVED_RE_DURABLE_CONTINUATION" and value["task_id"] == TASK_ID and
            value["scope"] == "RESUME_EXISTING_CAMPAIGN" and value["campaign"] == CAMPAIGN and
            value["spec_sha256"] == SPEC_SHA and value["spec_file_id"] == spec_id and value["manifest_sha256"] == INDEX_SHA and
            value["previous_commit"] == PARENT == p2["commit"] and value["commit"] == checkout and
            value["parent"] == {"file_id": p2["file_id"], "sha256": p2["sha256"]} and
            value["master"]["folder_id"] == p2["master"]["folder_id"] and
            value["master"]["sequence"] > p2["master"]["sequence"], "RE_RELEASE_CHAIN")
    at = datetime.fromisoformat(value["approved_at"])
    require(at.tzinfo and at <= datetime.now(at.tzinfo), "RE_RELEASE_TIMESTAMP")
    run = github.json(f"/actions/runs/{int(value['qualification_run'])}")
    require(run["conclusion"] == "success" and run["head_sha"] == checkout and run["head_branch"] == BRANCH and
            run["path"].split("@", 1)[0].endswith(f"/{WORKFLOW}"), "RE_QUALIFICATION_RUN")
    directory = private_path(sealed.access, root, f"{run['id']}_{run['run_attempt']}")
    report_id, report_raw = original(sealed.access, directory, REPORT)
    proof = json.loads(report_raw)
    require(value["qualification_report"] == {"file_id": report_id, "sha256": digest(report_raw)} and
            proof["state"] == "READY_FOR_RE_RESUME" and proof["commit"] == checkout and proof["spec_sha256"] == SPEC_SHA and
            proof["run_id"] == run["id"] and proof["attempt"] == run["run_attempt"] and
            proof["tests"] >= len(GATES) and set(proof["gates"]) == GATES and all(x == "PASS" for x in proof["gates"].values()) and
            proof["paid_api_requests"] == 0, "RE_QUALIFICATION_EVIDENCE")
    return value | {"file_id": file_id, "sha256": digest(raw), "evidence_folder_id": root}


def verify_control(record, control, authorization):
    if commit := control.get("re_release_sha256"):
        require(commit == authorization["sha256"], "RE_ACTIVE_RELEASE_CHANGED")
        return
    anchor = authorization["master"]
    require(not control["active"] and record["sequence"] == anchor["sequence"] and
            digest(encode(record)) == anchor["sha256"] and control["rd_series_sha256"] == authorization["parent"]["sha256"],
            "RE_REQUIRES_COMMITTED_P2_BOUNDARY")


def workflow_binding(access):
    """Resolve and mask the existing private ID without passing it as a GitHub dispatch input."""
    from .drive_pilot import find
    from .production_full_history import workflow_output

    folder = ref_root(access, "PRODUCTION_RELEASES")
    item = find(folder, BASE_RELEASE, access)
    require(item and item["parents"] == [folder] and not item["trashed"], "RE_EXISTING_RELEASE_FILE")
    file_id = item["id"]
    print(f"::add-mask::{file_id}")
    path = Path(os.environ["RUNNER_TEMP"]) / "r12-private-release"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="ascii") as output:
        output.write(file_id)
    workflow_output("resolved_release", file_id)


def main():
    from .drive_pilot import token
    from .drive_retry import recovery_policy

    with recovery_policy():
        workflow_binding(token())


if __name__ == "__main__":
    main()
