"""Publish verified R12.2 evidence only to the existing private Drive workspace."""

import argparse
import json
import os
from pathlib import Path

from .cross_run_ledger import DriveJournal
from .drive_pilot import FOLDER, ensure, find, token
from .drive_retry import recovery_policy
from .integration_pilot import digest, verify_private_folder
from .live_recovery_canary import write_json
from .r122_intake import CHUNK, Drive, LOCK_SHA, PLAN_SHA, TASK, require, roots, taipei_time
from .rd_upload import THRESHOLD, resumable


def identity():
    return {"run_id": int(os.environ["GITHUB_RUN_ID"]), "attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "commit": os.environ["GITHUB_SHA"], "recorded_taipei": taipei_time(), "task_id": TASK,
            "lock_sha256": LOCK_SHA, "plan_sha256": PLAN_SHA}


def private_dir(drive, parent, name):
    verify_private_folder(parent, drive.access)
    folder = ensure(parent, name, FOLDER, drive.access, create=True)
    verify_private_folder(folder, drive.access)
    return folder


def store(drive, folder, path):
    raw = path.read_bytes()
    sha = digest(raw)
    mime = "application/gzip" if path.name.endswith(".gz") else "application/json"
    if existing := find(folder, path.name, drive.access):
        file_id = existing["id"]
    elif len(raw) > THRESHOLD:
        identifier = DriveJournal(folder, drive.access).new_id()
        file_id = resumable(folder, folder, path.name, mime, drive.access, raw, file_id=identifier,
                            item={"task_id": TASK, "request_id": path.name}, raw_sha=sha)
    else:
        file_id = ensure(folder, path.name, mime, drive.access, raw, create=True)
    meta = drive.meta(file_id)
    require(meta["id"] == file_id and meta["name"] == path.name and meta["parents"] == [folder] and
            meta["shared"] is False and int(meta["size"]) == len(raw), "R12_2_ARCHIVE_METADATA")
    require(digest(drive.raw(file_id, len(raw) + CHUNK)) == sha, "R12_2_ARCHIVE_READBACK")
    return {"file_id": file_id, "sha256": sha, "size": len(raw)}


def publish(source, *, phase):
    run = identity()
    drive = Drive(token())
    work, _ = roots(drive)
    with recovery_policy():
        folder = private_dir(drive, work, f"EXECUTION_M517_{run['run_id']}_{run['attempt']}")
        index = {path.name: store(drive, folder, path) for path in sorted(source.iterdir()) if path.is_file()}
        require(index, "R12_2_ARCHIVE_EMPTY")
        value = run | {"phase": phase, "state": "EVIDENCE_ARCHIVED", "files": index, "folder_id": folder}
        name = phase.upper() + "_EVIDENCE_INDEX.json"
        file_id = write_json(folder, name, value, drive.access)
        require(json.loads(drive.raw(file_id)) == value, "R12_2_ARCHIVE_INDEX_READBACK")


def handover():
    run = identity()
    drive = Drive(token())
    work, shared = roots(drive)
    value = run | {"stage": "EXECUTION_STARTED", "parent": work, "baseline_sequence": 517,
                   "backer_api_calls": 0, "production_dispatches": 0,
                   "state": "R12_2_HISTORY_REPLAY_RUNNING"}
    name = f"HANDOVER_R12_2_EXECUTION_{run['run_id']}_{run['attempt']}.json"
    verify_private_folder(shared, drive.access)
    file_id = write_json(shared, name, value, drive.access)
    require(json.loads(drive.raw(file_id)) == value, "R12_2_HANDOVER_READBACK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path)
    parser.add_argument("--phase", default="historical")
    args = parser.parse_args()
    if args.source:
        publish(args.source, phase=args.phase)
    else:
        handover()
