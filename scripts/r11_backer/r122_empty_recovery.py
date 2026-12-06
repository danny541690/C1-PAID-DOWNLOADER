"""Retry only the empty-original Drive reads that failed in the R12.2 audit."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
from time import sleep
from urllib.error import HTTPError

from .drive_pilot import token
from .integration_pilot import encode
from .r122_intake import Drive, LOCK_SHA, TASK, frozen_inputs, put, require, roots, taipei_time
from .r122_verify import by_window, classify_empty, jsonl, read_capture, txo_witness


def read_exceptions(drive, row):
    for attempt in range(5):
        try:
            require(not read_capture(drive, row), "R12_2_EMPTY_SOURCE_RETURNED_ROWS")
            return "DUAL_SHA_EMPTY_VERIFIED"
        except HTTPError as error:
            try:
                body = json.loads(error.read(8192)).get("error", {})
                reasons = sorted({x.get("reason", "") for x in body.get("errors", [])})
            except (ValueError, TypeError, AttributeError):
                reasons = []
            label = "+".join(x for x in reasons if x.isalnum()) or "NO_REASON"
            if error.code in {429, 500, 502, 503, 504} or error.code == 403 and set(reasons) & {"rateLimitExceeded", "userRateLimitExceeded"}:
                if attempt < 4:
                    retry_after = error.headers.get("Retry-After", "")
                    sleep(max(2 ** attempt, int(retry_after) if retry_after.isdecimal() else 0))
                    continue
            return f"DRIVE_HTTP_{error.code}_{label}"
        except (OSError, ValueError, TypeError, EOFError, KeyError) as error:
            return "EMPTY_SOURCE_" + type(error).__name__
    raise AssertionError("unreachable")


def materialize(drive, index, name, path):
    from .integration_pilot import digest

    ref = index["files"][name]
    raw = drive.raw(ref["file_id"], ref["size"])
    require(len(raw) == ref["size"] and digest(raw) == ref["sha256"], "R12_2_EMPTY_SOURCE_EVIDENCE_SHA")
    path.write_bytes(raw)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--audit-run", required=True, type=int)
    p.add_argument("--official-sha", required=True)
    p.add_argument("--output", required=True, type=Path)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    drive = Drive(token())
    work, _ = roots(drive)
    _, sources = frozen_inputs(drive, work)
    audit = drive.child(work, f"EXECUTION_M517_{args.audit_run}_1", folder=True)["id"]
    indexes = {}
    for phase in ("HISTORICAL", "VERIFICATION"):
        ref = drive.child(audit, f"{phase}_EVIDENCE_INDEX.json")
        record = json.loads(drive.raw(ref["id"]))
        require(record["run_id"] == args.audit_run and record["lock_sha256"] == LOCK_SHA, "R12_2_EMPTY_AUDIT_BINDING")
        indexes[phase] = record
    source = args.output.parent
    request_path = source / "r122-prior-requests.jsonl.gz"
    empty_path = source / "r122-prior-empties.jsonl.gz"
    materialize(drive, indexes["HISTORICAL"], "requests.jsonl.gz", request_path)
    materialize(drive, indexes["VERIFICATION"], "EMPTY_CLASSIFICATION.jsonl.gz", empty_path)
    original = list(jsonl(empty_path))
    pending = {row["request_id"] for row in original if row["state"] == "READBACK_REQUIRES_CHECK"}
    requests = {row["id"]: row for row in jsonl(request_path) if row["id"] in pending}
    require(len(requests) == len(pending), "R12_2_EMPTY_EXCEPTION_REQUEST_LINK")
    reference = drive.child(work, "TAIFEX_TXO_DAILY_EVIDENCE_M517.json")
    txo, _ = txo_witness(drive.checked(reference["id"], args.official_sha))
    axes = sources["r122-generator-inputs"]
    bounds = {row["dataset"]: row for row in sources["r122-boundary"]["rows"]}
    listing = by_window(axes)
    calendar = set(axes["trading_dates"])
    results = {}
    with ThreadPoolExecutor(max_workers=5) as worker:
        for key, outcome in zip(sorted(requests), worker.map(lambda ident: read_exceptions(drive, requests[ident]), sorted(requests)), strict=True):
            results[key] = outcome

    counts = Counter()
    result_histogram = Counter()
    with gzip.open(args.output / "EMPTY_CLASSIFICATION_RECONCILED.jsonl.gz", "wt", encoding="utf-8") as handle:
        for row in original:
            ident = row["request_id"]
            if ident in results:
                outcome = results[ident]
                state, evidence = classify_empty(requests[ident], bounds, listing, calendar, txo, {}, outcome)
                row |= {"state": state, "evidence": evidence, "previous_readback": row["readback"], "readback": outcome}
                result_histogram[outcome] += 1
            counts[row["state"]] += 1
            put(handle, row)
    value = {"task_id": TASK, "date_taipei": taipei_time(), "run_id": os.getenv("GITHUB_RUN_ID"),
             "replayed_audit_run": args.audit_run, "checked_empty_responses": len(original), "readback_exceptions_retried": len(requests),
             "retry_outcomes": result_histogram, "classified_totals": counts, "backer_api_calls": 0,
             "originals_modified": 0, "quality_scope_unknowns_remain_independently_TRACKED": True}
    (args.output / "EMPTY_READBACK_EXCEPTION_REPORT.json").write_bytes(encode(value))
    print(json.dumps({"retried": len(requests), "outcomes": result_histogram}), flush=True)


if __name__ == "__main__":
    main()
