"""Read-only R12.2 replay. Originals are referenced, never copied to GitHub."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
import gzip
from http.client import IncompleteRead
import json
import os
from pathlib import Path
import re
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener
from zoneinfo import ZoneInfo

from . import executable_manifest_v26 as manifest
from .drive_pilot import BASE, FOLDER, ROOT, token
from .integration_pilot import digest, encode, verify_private_folder
from .live_preflight import NoRedirect


TASK = "R12-2-BRONZE-VERIFY-01"
LOCK_NAME = "R12_2_BASELINE_LOCK_M517.json"
LOCK_SHA = "e42da7c2eb7cf1d504f40ab509d110724159c025526064f64a994ce9311cb338"
PLAN_NAME = "R12_2_Bronze_驗收規劃_M517.md"
PLAN_SHA = "d6f618ff9adbe99ffbcc59a051fa20fcb22cbac7ab66a41ef673d919f10e4209"
STATE = "full_history_v26"
VERIFIED = "BRONZE_CAPTURE_VERIFIED"
ID = re.compile(r"[A-Za-z0-9_-]+\Z")
MASTER = re.compile(r"master-(\d+)\.json\Z")
BATCH_REPORT = "B10_MASTER_RECEIPTS.json"
FILES = ("DOWNLOAD_LEDGER.json", "DATA_QUALITY_LEDGER.json", "B09_ERROR_LEDGER.json",
         "B09_RESULTS.json", "COVERAGE_LEDGER.json")
WORKERS = 8
CHUNK = 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def taipei_time():
    return datetime.now(ZoneInfo("Asia/Taipei")).isoformat(timespec="seconds")


class Drive:
    def __init__(self, access):
        self.access = access

    def get(self, url, limit):
        require(url.startswith(BASE + "/"), "DRIVE_HOST")
        request = Request(url, headers={"Authorization": f"Bearer {self.access}", "Accept-Encoding": "identity"})
        for attempt in range(5):
            try:
                with build_opener(NoRedirect()).open(request, timeout=40) as response:
                    data = response.read(limit + 1)
                require(len(data) <= limit, "DRIVE_READ_EXCEEDS_BOUND")
                return data
            except HTTPError as exc:
                if exc.code not in {429, 500, 502, 503, 504} or attempt == 4:
                    raise
                delay = exc.headers.get("Retry-After", "")
                sleep(max(2 ** attempt, int(delay) if delay.isdigit() else 0))
            except (URLError, TimeoutError, ConnectionResetError, IncompleteRead):
                if attempt == 4:
                    raise
                sleep(2 ** attempt)

    def raw(self, file_id, limit=32 * CHUNK):
        require(ID.fullmatch(file_id), "DRIVE_ID")
        return self.get(f"{BASE}/files/{file_id}?alt=media", limit)

    def meta(self, file_id):
        require(ID.fullmatch(file_id), "DRIVE_ID")
        return json.loads(self.get(f"{BASE}/files/{file_id}?fields=id,name,parents,shared,trashed,mimeType,size,sha256Checksum", CHUNK))

    def children(self, parent, more=None):
        require(ID.fullmatch(parent), "DRIVE_PARENT")
        params = {"q": f"'{parent}' in parents and trashed=false", "pageSize": 1000,
                  "fields": "nextPageToken,incompleteSearch,files(id,name,parents,shared,trashed,mimeType,size,sha256Checksum)"}
        if more:
            params["q"] += " and " + more
        while True:
            page = json.loads(self.get(f"{BASE}/files?{urlencode(params)}", 4 * CHUNK))
            require(not page.get("incompleteSearch"), "DRIVE_INCOMPLETE_LIST")
            yield from page["files"]
            if not page.get("nextPageToken"):
                break
            params["pageToken"] = page["nextPageToken"]

    def child(self, parent, name, *, folder=False):
        require("'" not in name and "\\" not in name, "DRIVE_CHILD_NAME")
        matches = list(self.children(parent, f"name = '{name}'"))
        require(len(matches) == 1, "DRIVE_CHILD_MISSING_OR_AMBIGUOUS")
        row = matches[0]
        require(row.get("shared") is False and row["parents"] == [parent] and
                (not folder or row["mimeType"] == FOLDER), "DRIVE_CHILD_IDENTITY")
        return row

    def checked(self, file_id, expected, limit=32 * CHUNK):
        raw = self.raw(file_id, limit)
        require(digest(raw) == expected, "DRIVE_BYTES_SHA256_MISMATCH")
        return json.loads(raw)


def roots(drive):
    command = drive.child(ROOT, "00_COMMAND", folder=True)["id"]
    r12 = drive.child(command, "R12_BACKER", folder=True)["id"]
    work = drive.child(r12, "Backer_Download_Verify", folder=True)["id"]
    return work, drive.child(r12, "00_SHARED_CONTEXT", folder=True)["id"]


def frozen_inputs(drive, work):
    lock_file = drive.child(work, LOCK_NAME)["id"]
    lock = drive.checked(lock_file, LOCK_SHA)
    plan = drive.child(work, PLAN_NAME)["id"]
    require(digest(drive.raw(plan)) == PLAN_SHA and lock["task_id"] == TASK, "R12_2_PLAN_BINDING")
    sources = {}
    for key in ("r122-baseline-master", "r122-index", "r122-generator-inputs", "r122-generator-shards", "r122-boundary",
                "r122-b09-baseline", "r122-rd-roster", "r122-options-proof", "r122-final-report"):
        ref = lock["files"][key]
        sources[key] = drive.checked(ref["id"], ref["sha256"])
    return lock, sources


def master_chain(drive, lock):
    expected = lock["master"]
    meta = drive.meta(expected["id"])
    require(meta.get("shared") is False and not meta.get("trashed") and len(meta.get("parents", [])) == 1,
            "R12_2_MASTER_FILE_IDENTITY")
    parent = meta["parents"][0]
    listing = sorted((int(m[1]), f) for f in drive.children(parent, "name contains 'master-'")
                     if (m := MASTER.fullmatch(f["name"])))
    require([n for n, _ in listing] == list(range(expected["sequence"] + 1)) and
            listing[-1][1]["id"] == expected["id"], "R12_2_LATEST_MASTER_CHANGED")
    require(all(f.get("shared") is False and f["parents"] == [parent] for _, f in listing), "MASTER_FILE_PRIVACY")

    def version(entry):
        number, ref = entry
        raw = drive.raw(ref["id"], CHUNK)
        row = json.loads(raw)
        require(row["sequence"] == number, "R12_2_SEQUENCE_MISMATCH")
        return row, digest(raw)

    with ThreadPoolExecutor(max_workers=WORKERS) as threads:
        history = list(threads.map(version, listing))
    require(history[-1][1] == expected["sha256"] and history[-2][1] == expected["previous_sha256"],
            "R12_2_MASTER_SHA")
    require(history[0][0]["previous"] is None, "R12_2_MASTER_GENESIS")
    for i in range(1, len(history)):
        prev, prev_sha = history[i - 1]
        current, _ = history[i]
        require(current["previous"] == prev_sha and prev["next_id"] == listing[i][1]["id"],
                "R12_2_MASTER_CHAIN_LINK_MISMATCH")
    current = history[-1][0]
    control = current["state"][STATE]
    require(not control["active"] and control["campaign"] == lock["campaign"], "R12_2_MASTER_NOT_IDLE")

    try:
        drive.meta(current["next_id"])
    except HTTPError as exc:
        if exc.code != 404:
            raise
    else:
        raise ValueError("R12_2_SUCCESSOR_PRESENT_BEFORE_LIST")
    batches = {}
    for (number, file), (record, sha) in zip(listing, history, strict=True):
        last = record["state"].get(STATE, {}).get("last_batch")
        if last:
            ordinal = last["ordinal"]
            if ordinal in batches:
                require(batches[ordinal]["anchor"] == last, "R12_2_BATCH_ANCHOR_CHANGED")
            else:
                batches[ordinal] = {"anchor": last, "master_sequence": number, "master_file_id": file["id"],
                                    "master_sha256": sha}
    require(sorted(batches) == list(range(control["batches_committed"])), "R12_2_BATCH_SEQUENCE")
    return current, batches


def select_reports(drive, ordinal, ref):
    anchor = ref["anchor"]
    folder = anchor["folder_id"]
    verify_private_folder(folder, drive.access)
    b10_file = drive.child(folder, BATCH_REPORT)
    b10 = drive.checked(b10_file["id"], anchor["summary_sha256"])
    require(b10["batch_number"] == ordinal and b10["manifest_sha256"] == anchor["sha256"] and
            b10["commit_master_sequence"] == ref["master_sequence"], "R12_2_BATCH_SUMMARY_LINK")
    items = drive.checked(anchor["file_id"], anchor["sha256"])
    require(items["batch_number"] == ordinal, "R12_2_PLAN_ORDINAL")
    artifacts = b10.get("artifacts", {})
    proofs = {BATCH_REPORT: {"file_id": b10_file["id"], "sha256": anchor["summary_sha256"]},
              "NATIVE_BATCH.json": {"file_id": anchor["file_id"], "sha256": anchor["sha256"]}}
    documents = {}
    for name in FILES:
        if name not in artifacts:
            require(name not in FILES[:2], "R12_2_REQUIRED_BATCH_ARTIFACT_MISSING")
            continue
        entries = artifacts[name]
        value = drive.checked(entries["file_id"], entries["sha256"])
        checkpoint = value.get("batch_journal_sha256", value.get("batch_checkpoint_sha256", b10["batch_journal_sha256"]))
        require(value.get("batch", ordinal) == ordinal and
                value.get("manifest_sha256", items["index_sha256"]) == items["index_sha256"] and
                checkpoint == b10["batch_journal_sha256"],
                "R12_2_BATCH_ARTIFACT_LINK")
        proofs[name] = entries
        documents[name] = value
    return {"ordinal": ordinal, "anchor": ref, "summary": b10, "plan": items, "documents": documents, "files": proofs}


def plain(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


def put(stream, value):
    stream.write(plain(value) + "\n")


def manifest_rows(index, inputs, shards):
    sources = {manifest.INPUTS: inputs, manifest.SHARD: shards}
    proof = manifest.audit(index, sources.__getitem__)
    records = []
    for shard in shards["rows"]:
        for queue in ("normal", "exploration"):
            for plan in shard[queue]:
                for query in manifest.parameters(plan, inputs):
                    key = manifest.physical_id(plan, query, index["as_of_taipei"])
                    records.append((key, query, queue, plan["mode"]))
    for row in inputs["certified_windows"]:
        records.append((row["request_id"], row["parameters"], "certified", row["mode"]))
    require(len(records) == index["planned_request_count"] + index["exploration_request_count"], "SEALED_ENUMERATION_COUNT")
    return proof, records


def compact_request(ordinal, item, row, receipt):
    query = row.get("query") or item["parameters"]
    require(query == item["parameters"], "LEDGER_QUERY_MISMATCH")
    if receipt:
        require(row.get("receipt") == receipt and receipt["request_id"] == item["request_id"], "R12_2_B10_RECEIPT_LINK")
    d = {
        "batch": ordinal, "id": item["request_id"], "legacy_id": item.get("legacy_task_id"), "dataset": item["dataset"],
        "mode": item["mode"], "query": query, "status": row["disposition"], "error_id": row.get("error_id"),
        "contract_version": item["contract_version"], "recorded_coverage": item.get("coverage"),
        "parent": item.get("rd_repair_parent"), "rd_contract": item.get("rd_contract"),
        "empty_classification": receipt["proof"]["empty_classification"] if receipt else None,
        "receipt": receipt,
    }
    if d["dataset"] == "TaiwanOptionDaily":
        d["native_contract"] = item["native_contract"]
        d["raw_limit"] = item.get("raw_limit")
        d["schema_version"] = item["schema_version"]
    return d


def run_intake(drive, lock, sources, out):
    current, batches = master_chain(drive, lock)
    baseline = current["state"][STATE]
    index = sources["r122-index"]
    proof, sealed_rows = manifest_rows(index, sources["r122-generator-inputs"], sources["r122-generator-shards"])
    out.mkdir(parents=True, exist_ok=True)
    metrics = Counter()
    evidence = []
    quality_codes = Counter()
    batch_errors = []
    with ExitStack() as stack:
        streams = {name: stack.enter_context(gzip.open(out / (name + ".jsonl.gz"), "wt", encoding="utf-8", compresslevel=3))
                   for name in ("requests", "quality", "errors", "sealed")}
        for request_id, params, queue, mode in sealed_rows:
            put(streams["sealed"], {"id": request_id, "query": params, "queue": queue, "mode": mode})
        threads = stack.enter_context(ThreadPoolExecutor(max_workers=WORKERS))
        def gather(entry):
            try:
                return select_reports(drive, *entry)
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                return (entry[0], type(exc).__name__, (str(exc) if isinstance(exc, ValueError) else None))
        unconfirmed = []
        dataset_counts = defaultdict(Counter)
        for result in threads.map(gather, sorted(batches.items())):
            if isinstance(result, tuple):
                ordinal, kind, reason = result
                batch_errors.append({"batch": ordinal, "type": kind, "code": reason})
                continue
            ordinal, b10, docs = result["ordinal"], result["summary"], result["documents"]
            download, quality = docs[FILES[0]], docs[FILES[1]]
            lookup = {row["task_id"]: row for row in result["plan"]["items"]}
            require(set(lookup) == set(download["requests"]), "R12_2_DOWNLOAD_REQUEST_SET")
            require(len(b10["receipts"]) == b10["states"].get(VERIFIED, 0), "R12_2_RECEIPT_COUNT")
            require(len(quality["findings"]) == b10["quality_findings"], "R12_2_QUALITY_COUNT")
            metrics["batches"] += 1
            metrics["receipts"] += len(b10["receipts"])
            metrics["source_ledger_events"] += b10["source_requests"]
            metrics["b09_source"] += b10["b09_requests"]
            metrics["empty_unclassified"] += b10["empty_unclassified"]
            metrics["quality_events"] += len(quality["findings"])
            for ident, task in download["requests"].items():
                row = compact_request(ordinal, lookup[ident], task, b10["receipts"].get(ident))
                put(streams["requests"], row)
                dataset_counts[row["dataset"]][row["status"]] += 1
            for err_id, err in quality["findings"].items():
                require(err["error_id"] == err_id, "R12_2_QUALITY_ID")
                code = err["code"]
                quality_codes[code] += 1
                put(streams["quality"], err | {"batch": ordinal})
            report_name = FILES[2] if FILES[2] in docs else FILES[3]
            for err_id, err in docs.get(report_name, {}).get("errors", docs.get(report_name, {}).get("records", {})).items():
                put(streams["errors"], {"batch": ordinal, "key": err_id, "ledger": report_name, "evidence": err})
            for attempt in download["b00_attempts"]:
                if attempt.get("unconfirmed"):
                    request = download["requests"].get(attempt["task_id"])
                    unconfirmed.append({"batch": ordinal, "attempt": attempt, "request": request})
            evidence.append({"ordinal": ordinal, "master": {k: v for k, v in result["anchor"].items() if k != "anchor"},
                             "source": result["files"], "states": b10["states"],
                             "queue": b10["queue"], "row_requests": len(download["requests"])})
            if metrics["batches"] % 32 == 0:
                print(f"Replayed {metrics['batches']} finalized batches", flush=True)
    expected = {
        "batches": baseline["batches_committed"], "receipts": baseline["totals"][VERIFIED],
        "source_ledger_events": baseline["source_requests"], "b09_source": baseline["b09_requests"],
        "quality_events": baseline["quality_findings"], "empty_unclassified": baseline["empty_unclassified"],
        "unconfirmed_attempts": baseline["unknown_requests"],
    }
    metrics["unconfirmed_attempts"] = len(unconfirmed)
    result = {
        "task_id": TASK, "recorded_taipei": taipei_time(), "run_id": os.getenv("GITHUB_RUN_ID"),
        "attempt": os.getenv("GITHUB_RUN_ATTEMPT"), "commit": os.getenv("GITHUB_SHA"),
        "lock_sha256": LOCK_SHA, "plan_sha256": PLAN_SHA, "master": lock["master"], "master_chain_revisions": current["sequence"] + 1,
        "baseline_counts": expected, "actual_readback": dict(metrics), "failed_batches": batch_errors,
        "sealed_replay": proof | {"certified": index["certified_native_windows"]},
        "dataset_states": dataset_counts, "quality_codes": quality_codes,
        "state": "HISTORICAL_LEDGERS_RECONCILED" if not batch_errors and metrics == expected else "HOLD_WITH_EVIDENCE",
        "production_dispatches": 0, "backer_api_calls": 0,
    }
    for name, payload in (("HISTORICAL_INTAKE_REPORT.json", result), ("BATCH_EVIDENCE_INDEX.json", evidence),
                          ("B00_UNCONFIRMED_ATTEMPTS.json", unconfirmed)):
        (out / name).write_bytes(encode(payload))
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True, type=Path)
    options = parser.parse_args()
    drive = Drive(token())
    work, _ = roots(drive)
    lock, sources = frozen_inputs(drive, work)
    return run_intake(drive, lock, sources, options.out)


if __name__ == "__main__":
    main()
