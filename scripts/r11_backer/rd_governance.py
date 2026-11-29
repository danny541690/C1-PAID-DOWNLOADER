"""Bind RD to the existing release and the observed RC batch boundary."""

import json
from datetime import datetime

from . import rd_contracts, rd_series
from .final_readiness_v2 import original, private_path
from .full_release_evidence import CAMPAIGN, INDEX_SHA, TASK_ID, WORKFLOW
from .integration_pilot import digest, encode
from .release_rehearsal import require

TAG = "refs/tags/r12-v26rd-production"
STREAM_TAG = "refs/tags/r12-v26rd-production-p1"
SERIES_TAG = "refs/tags/r12-v26rd-production-p2"
TAGS = {TAG, STREAM_TAG, SERIES_TAG}
BRANCH = "codex/r12-v26rd"
STREAM_BRANCH = "codex/r12-v26rd-streaming"
PRIMARY = "b7baeeb069d6176393baa24de4698036b06d0dd1"
STREAM_COMMIT = "ac13e753f8dc94b2c0924f29b6a00308456173d3"
PREVIOUS = "d611496b690dc8e75180d734c3ac2a4982e2de9c"
SPEC_SHA = "1b3f5e631dff2e831d55ff0db2eba0d95088f423eb5ff0d59352eff2b266743a"
SPEC = "RD_AUTHORIZATION_SPEC.md"
REPORT = "RD_TEST_REPORT.json"
AMENDMENT = f"R12_1_V26_RD_CONTINUATION_{SPEC_SHA[:16]}.json"
PROBES = "RD_CANARY_PLAN.json"
REPAIRS = "RD_B09_REPAIR_ROSTER.json"
STREAM_REPORT = "RD_STREAM_TEST_REPORT.json"
STREAM_REPAIRS = "RD_STREAM_ADDITIONAL_REPAIRS.json"
SERIES_REPORT = "RD_SERIES_TEST_REPORT.json"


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
    if supplement := rd.get("stream"):
        if value := control.get("rd_stream_sha256"):
            require(value == supplement["sha256"], "RD_STREAM_ACTIVE_RELEASE_CHANGED")
        else:
            anchor = supplement["master"]
            require(record["sequence"] == anchor["sequence"] and digest(encode(record)) == anchor["sha256"] and
                    control["active"] is None, "RD_STREAM_REQUIRES_COMMITTED_BOUNDARY")
    if series := rd.get("series"):
        if value := control.get("rd_series_sha256"):
            require(value == series["sha256"], "RD_INDEX_ACTIVE_RELEASE_CHANGED")
        else:
            anchor = series["master"]
            require(record["sequence"] == anchor["sequence"] and digest(encode(record)) == anchor["sha256"] and
                    control["active"] is None and control.get("rd_stream_sha256") == rd["stream"]["sha256"],
                    "RD_INDEX_REQUIRES_COMMITTED_BOUNDARY")


def stream_name(commit):
    return f"R12_1_V26_RD_STREAM_CONTINUATION_{commit[:16]}.json"


def stream_approval(sealed, github, folder, principal, commit):
    fid, raw = original(sealed.access, folder, stream_name(commit))
    value = json.loads(raw)
    require(value["decision"] == "USER_APPROVED_RD_LARGE_NATIVE_CONTINUATION" and value["task_id"] == TASK_ID and
            value["campaign"] == CAMPAIGN and value["scope"] == "RESUME_EXISTING_CAMPAIGN" and value["spec_sha256"] == SPEC_SHA and
            value["manifest_sha256"] == INDEX_SHA and value["previous_commit"] == PRIMARY == principal["commit"] and value["commit"] == commit and
            value["parent"] == {"file_id": principal["file_id"], "sha256": principal["sha256"]} and
            value["master"]["folder_id"] == principal["master"]["folder_id"] and
            value["master"]["sequence"] >= principal["master"]["sequence"], "RD_STREAM_RELEASE_CHAIN")
    when = datetime.fromisoformat(value["approved_at"])
    require(when.tzinfo and when <= datetime.now(when.tzinfo), "RD_STREAM_APPROVAL_TIMESTAMP")
    run = github.json(f"/actions/runs/{int(value['qualification_run'])}")
    require(run["conclusion"] == "success" and run["head_sha"] == commit and
            run["path"].split("@", 1)[0].endswith(f"/{WORKFLOW}"), "RD_STREAM_QUALIFICATION_RUN")
    directory = private_path(sealed.access, principal["evidence_folder_id"], f"{run['id']}_{run['run_attempt']}")
    proof = document(sealed, directory, STREAM_REPORT, value["qualification_report"])
    require(proof["state"] == "READY_FOR_RD_STREAM_RESUME" and proof["spec_sha256"] == SPEC_SHA and
            proof["run_id"] == run["id"] and proof["commit"] == commit and proof["tests"] >= 6 and
            not proof["paid_api_requests"] and proof["streamed_raw_bytes"] > 24 * 1024**2, "RD_STREAM_QUALIFICATION_EVIDENCE")
    return value | {"file_id": fid, "sha256": digest(raw)}


def series_name(commit):
    return f"R12_1_V26_RD_SERIES_CONTINUATION_{commit[:16]}.json"


def series_approval(sealed, github, folder, principal, commit):
    fid, raw = original(sealed.access, folder, series_name(commit))
    value, parent = json.loads(raw), principal["stream"]
    require(value["decision"] == "USER_APPROVED_RD_NATIVE_INDEX_CONTINUATION" and value["task_id"] == TASK_ID and
            value["campaign"] == CAMPAIGN and value["scope"] == "RESUME_EXISTING_CAMPAIGN" and value["spec_sha256"] == SPEC_SHA and
            value["manifest_sha256"] == INDEX_SHA and value["previous_commit"] == STREAM_COMMIT == parent["commit"] and
            value["commit"] == commit and value["parent"] == {"file_id": parent["file_id"], "sha256": parent["sha256"]} and
            value["master"]["folder_id"] == parent["master"]["folder_id"] and value["master"]["sequence"] >= parent["master"]["sequence"],
            "RD_INDEX_RELEASE_CHAIN")
    when = datetime.fromisoformat(value["approved_at"])
    require(when.tzinfo and when <= datetime.now(when.tzinfo), "RD_INDEX_APPROVAL_TIMESTAMP")
    run = github.json(f"/actions/runs/{int(value['qualification_run'])}")
    require(run["conclusion"] == "success" and run["head_sha"] == commit and
            run["path"].split("@", 1)[0].endswith(f"/{WORKFLOW}"), "RD_INDEX_QUALIFICATION_RUN")
    root = principal["evidence_folder_id"]
    directory = private_path(sealed.access, root, f"{run['id']}_{run['run_attempt']}")
    proof = document(sealed, directory, SERIES_REPORT, value["qualification_report"])
    source = document(sealed, root, rd_series.SOURCE, value["source"])
    options = document(sealed, root, rd_contracts.OPTION_EVIDENCE, value["options"])
    option_witness = rd_contracts.option_witness(options, value["options"])
    require(proof["state"] == "READY_FOR_RD_INDEX_RESUME" and proof["spec_sha256"] == SPEC_SHA and
            proof["run_id"] == run["id"] and proof["commit"] == commit and proof["tests"] >= 5 and
            not proof["paid_api_requests"] and proof["source"] == value["source"] and proof["options"] == value["options"] and
            proof["index_ids"] == list(rd_series.SERIES) and
            source["dataset"] == rd_series.DATASET and source["index_ids"] == list(rd_series.SERIES), "RD_INDEX_QUALIFICATION_EVIDENCE")
    return value | {"file_id": fid, "sha256": digest(raw), "option_witness": option_witness}
