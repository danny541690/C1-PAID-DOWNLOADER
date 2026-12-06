"""Reconcile request coverage, Drive objects and historical quality without FinMind calls."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import gzip
from io import BytesIO
import json
import os
from pathlib import Path
import re

from . import bulk_manifest
from .bronze_capture import POLICY
from .drive_pilot import ROOT, token
from .executable_manifest_v26 import exact_query_key
from .integration_pilot import digest, encode
from .r122_intake import Drive, LOCK_SHA, PLAN_SHA, STATE, TASK, VERIFIED, frozen_inputs, put, require, roots, taipei_time


EMPTY = "EMPTY_UNCLASSIFIED"
MONTH = re.compile(r"\d{4}-\d{2}\Z")
TXO = "TaiwanOptionDaily"
ARCHIVED = "HISTORICAL_LEDGERS_RECONCILED"
OFFICIAL_NAME = "TAIFEX_TXO_DAILY_EVIDENCE_M517.json"


def jsonl(path):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            yield json.loads(line)


def checkpoint(drive, work, run_id, out, *, attempt=1):
    name = f"EXECUTION_M517_{run_id}_{attempt}"
    folder = drive.child(work, name, folder=True)["id"]
    index_file = drive.child(folder, "HISTORICAL_EVIDENCE_INDEX.json")
    frozen = json.loads(drive.raw(index_file["id"]))
    require(frozen["task_id"] == TASK and frozen["lock_sha256"] == LOCK_SHA and frozen["plan_sha256"] == PLAN_SHA and
            frozen["run_id"] == run_id and frozen["attempt"] == attempt and frozen["folder_id"] == folder and
            frozen["state"] == "EVIDENCE_ARCHIVED",
            "R12_2_HISTORICAL_ARCHIVE_BINDING")
    out.mkdir(parents=True, exist_ok=True)
    names = {"requests.jsonl.gz", "sealed.jsonl.gz", "quality.jsonl.gz", "errors.jsonl.gz",
             "HISTORICAL_INTAKE_REPORT.json", "BATCH_EVIDENCE_INDEX.json", "B00_UNCONFIRMED_ATTEMPTS.json"}
    require(names <= frozen["files"].keys(), "R12_2_HISTORICAL_ARCHIVE_INCOMPLETE")
    def materialize(name):
        ref = frozen["files"][name]
        data = drive.raw(ref["file_id"], ref["size"])
        require(len(data) == ref["size"] and digest(data) == ref["sha256"], "R12_2_HISTORICAL_ARCHIVE_SHA_MISMATCH")
        (out / name).write_bytes(data)
    with ThreadPoolExecutor(max_workers=4) as threads:
        list(threads.map(materialize, sorted(names)))
    return {"folder_id": folder, "archive_id": index_file["id"], "run_id": run_id}


def verify_receipt(row):
    r = row["receipt"]
    if not r:
        return False
    pages = r["files"]
    p = r["proof"]
    require(r["request_id"] == row["id"] and r["dataset"] == row["dataset"] and
            r["contract_version"] == row["contract_version"] and p["policy"] == POLICY and p["status"] == VERIFIED and
            p["contract_version"] == r["contract_version"] and p["request_id"] == row["id"] and
            set(p["checks"]) == {f"V{i:02d}" for i in range(1, 8)}, "R12_2_B10_V01_V07_BINDING")
    require(pages and len(pages) == len(p["pages"]) and pages[0]["params"] == row["query"] and
            r["file_id"] == pages[0]["file_id"] and p["bytes"] == sum(x["bytes"] for x in pages), "R12_2_B10_PAGE_CHAIN")
    for position, (page, proof) in enumerate(zip(pages, p["pages"], strict=True)):
        require(page["position"] == position and page["raw_sha"] == proof["raw_sha"] and
                page["packed_sha"] == proof["packed_sha"], "R12_2_B10_PAGE_HASH_BINDING")
    require(p["raw_sha"] == pages[0]["raw_sha"] and p["packed_sha"] == pages[0]["packed_sha"] and
            p["rows"] == sum(x["rows"] for x in p["pages"]), "R12_2_B10_PROOF_SUMS")
    require(r["receipt_id"] == bulk_manifest.receipt_id(row["id"], [p["file_id"] for p in pages],
                        [p["raw_sha"] for p in pages], [p["packed_sha"] for p in pages]), "R12_2_RECEIPT_ID")
    return True


def bronze_inventory(drive, folder_months):
    bronze = drive.child(ROOT, "20_BRONZE", folder=True)["id"]
    years = {x["name"]: x["id"] for x in drive.children(bronze) if len(x["name"]) == 4 and x["name"].isdigit()}
    requested = defaultdict(set)
    for month in folder_months.values():
        require(MONTH.fullmatch(month), "R12_2_ARCHIVE_MONTH")
        requested[month[:4]].add(month)

    def outline(year):
        if year not in years:
            return {}
        family = drive.child(years[year], "FinMind_Backer", folder=True)["id"]
        result = {}
        for row in drive.children(family):
            name, file_id = row["name"], row["id"]
            if name not in requested[year]:
                continue
            require(name not in result and row["parents"] == [family] and row.get("shared") is False, "R12_2_BRONZE_MONTH_IDENTITY")
            result[name] = file_id
        return result

    with ThreadPoolExecutor(max_workers=8) as pool:
        layout = {month: item for part in pool.map(outline, sorted(requested)) for month, item in part.items()}
        def list_month(folder):
            if layout.get(folder_months[folder]) != folder:
                return folder, None
            return folder, {row["id"]: row for row in drive.children(folder)}
        month_files = dict(pool.map(list_month, sorted(folder_months)))
    return month_files


def object_status(page, folder, inventory):
    if inventory.get(folder) is None:
        return "FOLDER_ID_MISMATCH_OR_MISSING"
    meta = inventory[folder].get(page["file_id"])
    if not meta:
        return "FILE_ID_MISSING_IN_BRONZE_FOLDER"
    if meta.get("shared") is not False or meta.get("parents") != [folder]:
        return "FILE_PRIVACY_OR_PARENT_MISMATCH"
    if int(meta.get("size", -1)) != page["bytes"]:
        return "FILE_SIZE_MISMATCH"
    checksum = meta.get("sha256Checksum")
    if not checksum:
        return "CURRENT_SHA_UNAVAILABLE_PRIOR_V06"
    if checksum != page["packed_sha"]:
        return "CURRENT_DRIVE_SHA_MISMATCH"
    return "CURRENT_PACKED_SHA_VERIFIED"


def read_capture(drive, row):
    result = []
    for page in row["receipt"]["files"]:
        packed = drive.raw(page["file_id"], page["bytes"])
        require(digest(packed) == page["packed_sha"], "R12_2_SOURCE_GZIP_SHA")
        with gzip.GzipFile(fileobj=BytesIO(packed)) as original:
            raw = original.read(page["raw_bytes"] + 1)
        require(len(raw) == page["raw_bytes"] and digest(raw) == page["raw_sha"], "R12_2_SOURCE_RAW_SHA")
        reply = json.loads(raw)
        require(type(reply.get("status")) is int and reply["status"] == 200 and isinstance(reply.get("data"), list),
                "R12_2_SOURCE_API_ENVELOPE")
        result.extend(reply["data"])
    require(len(result) == row["receipt"]["proof"]["rows"], "R12_2_SOURCE_ROW_COUNT")
    return result


def by_window(axes):
    listing = defaultdict(list)
    for item in axes["issuer_intervals"]:
        listing[item["id"]].append((item["start"], item["end_exclusive"], item["proof"]))
    return listing


def classify_empty(row, boundaries, listing, trading_days, txo_dates, alternatives, readback):
    q = row["query"]
    lo, hi = q.get("start_date"), q.get("end_date", q.get("start_date"))
    boundary = boundaries.get(row["dataset"], {})
    documented = sorted(boundary.get("finmind_documented_start") or ())
    same = alternatives.get(exact_query_key(q))
    if readback != "DUAL_SHA_EMPTY_VERIFIED":
        return "READBACK_REQUIRES_CHECK", [readback]
    if same:
        return "EMPTY_WITH_NONEMPTY_EQUIVALENT_CAPTURE", [{"receipt_id": same}]
    if lo and hi and row["dataset"] == TXO and q.get("data_id") == "TXO" and hi < "2001-12-24":
        return "PRODUCT_NOT_YET_LISTED", ["FINMIND_QUALITY_TXO_2001_12_24"]
    if hi and documented and hi < documented[0] and not boundary.get("archive_observation_earlier_than_documentation"):
        return "OUTSIDE_FINMIND_DOCUMENTED_RANGE", [{"documented_start": documented[0]}]
    if row["dataset"] == TXO and q.get("data_id") == "TXO" and lo and hi:
        dates = [day for day in txo_dates if lo <= day <= hi]
        if dates:
            return "TAIFEX_HAS_TXO_ON_DATES_EMPTY_AT_FINMIND", [{"official_trading_days": len(dates), "first": min(dates), "last": max(dates)}]
    if lo and hi and q.get("data_id") in listing and row["dataset"] in {"TaiwanStockPrice", "TaiwanStockMarketValue", "TaiwanStockDailyChange"}:
        relevant = listing[q["data_id"]]
        if not any(first <= hi and last > lo for first, last, _ in relevant):
            return "OUTSIDE_KNOWN_LISTED_OR_OTC_INTERVAL", [{"start": first, "end_exclusive": last, "proof": proof} for first,last,proof in relevant]
    if row["mode"] == "EVENT_RANGE":
        return "EMPTY_EVENT_NO_INDEPENDENT_CONFIRMATION", ["FINMIND_SUCCESS_EMPTY_EVENT_WINDOW"]
    if lo and hi and (lo in trading_days or hi in trading_days):
        return "EMPTY_DURING_FROZEN_TRADING_CALENDAR", [{"frozen_start_is_trading_day": lo in trading_days,
                                                         "frozen_end_is_trading_day": hi in trading_days}]
    return "EMPTY_UNCLASSIFIED_EVIDENCE_PENDING", ["NO_SUFFICIENT_SOURCE_BOUNDARY_OR_EVENT_WITNESS"]


def quality_entry(row, physical_defects, empty):
    code = row["code"]
    layer = row["responsible_layer"]
    actual = physical_defects.get(row["request_id"])
    if actual:
        owner, status = "Bronze", "BRONZE_CAPTURE_RECHECK"
    elif code == EMPTY:
        owner, status = "RAW", "SOURCE_AVAILABILITY_REVIEW"
    elif layer == "Silver":
        owner, status = "Silver", "SILVER_HANDOVER"
    elif layer == "RAW":
        owner, status = "RAW", "RAW_HANDOVER"
    else:
        owner, status = "Bronze", "REVIEW_EVIDENCE_BEFORE_DISPATCH"
    return row | {"r122_owner": owner, "r122_classification": status,
                  "r122_empty_classification": empty.get(row["request_id"]), "r122_physical_findings": actual}


def txo_witness(body):
    scope = body["dataset"] == TXO and body["data_id"] == "TXO"
    require(scope and body["source"] == "https://www.taifex.com.tw/cht/3/optDailyMarketView", "R12_2_OFFICIAL_SOURCE_SCOPE")
    dates = {}
    windows = []
    for month in body["windows"]:
        if "days" not in month:
            continue
        for day, count in month["days"].items():
            require(month["start"] <= day <= month["end"] and day not in dates and count > 0, "R12_2_OFFICIAL_TXO_DAY")
            dates[day] = {"rows": count, "source_sha256": month["content_sha256"]}
        windows.append((month["start"], month["end"]))
    require(len(dates) == body["official_dates"] and len(windows) == body["valid_months"], "R12_2_TXO_OFFICIAL_TOTAL")
    return dates, windows


def txo_coverage(drive, options, dates, windows, parents):
    observed = defaultdict(list)
    errors = []
    checked = []
    first = min(lo for lo, _ in parents.values())
    last = max(hi for _, hi in parents.values())
    targets = [row for row in options if row["receipt"] and row["query"].get("start_date", "") <= last and
               row["query"].get("end_date", row["query"].get("start_date", "")) >= first and
               row["query"].get("data_id", "TXO") == "TXO"]
    for row in targets:
        try:
            results = read_capture(drive, row)
            seen = defaultdict(Counter)
            entries = row["native_contract"]
            for value in results:
                if not isinstance(value, dict) or value.get("option_id") != "TXO":
                    continue
                day = value.get(entries["date_field"])
                if not isinstance(day, str) or day not in dates:
                    continue
                key = tuple(str(value.get(name, "")) for name in entries["key_fields"])
                if all(key):
                    seen[day][key] += 1
            for day, keys in seen.items():
                observed[day].append({"request_id": row["id"], "receipt_id": row["receipt"]["receipt_id"],
                                      "file_id": row["receipt"]["file_id"], "native_keys": len(keys),
                                      "native_multiset_sha": digest(encode(sorted(keys.items())))})
            checked.append({"request_id": row["id"], "observed_official_days": len(seen),
                            "pages": len(row["receipt"]["files"]), "rows": len(results)})
        except (OSError, ValueError, EOFError, TypeError, KeyError) as exc:
            errors.append({"request_id": row["id"], "error_class": type(exc).__name__})
    days, intervals = [], []
    for parent, (lo, hi) in sorted(parents.items(), key=lambda x: x[1]):
        for day, ref in sorted(dates.items()):
            if not lo <= day <= hi:
                continue
            if observed[day]:
                state = "EXISTING_NATIVE_OBSERVATIONS"
            elif errors:
                state = "EXISTING_ORIGINAL_READBACK_PENDING"
            else:
                state = "CONFIRMED_NO_EXISTING_TXO_CAPTURE_FOR_OFFICIAL_DATE"
            days.append({"date": day, "parent_request_id": parent, "state": state, "official": ref,
                         "existing": observed[day]})
        intervals.append({"parent_request_id": parent, "start": lo, "end": hi,
                          "official_months_touching_parent": sum(a <= hi and a2 >= lo for a, a2 in windows),
                          "official_dates": sum(lo <= day <= hi for day in dates)})
    return {"days": days, "affected_parents": intervals, "readback": checked, "readback_errors": errors}


def group_txo_missing(days, max_interval=7):
    result = []
    seen_dates = set()
    for row in sorted(days, key=lambda x: (x["parent_request_id"], x["date"])):
        if row["state"] != "CONFIRMED_NO_EXISTING_TXO_CAPTURE_FOR_OFFICIAL_DATE":
            continue
        day = date.fromisoformat(row["date"])
        require(day not in seen_dates, "R12_2_TXO_MISSING_DAY_DUPLICATE")
        seen_dates.add(day)
        if not result or result[-1]["parent_request_id"] != row["parent_request_id"] or \
                day != date.fromisoformat(result[-1]["end"]) + timedelta(days=1) or \
                (day - date.fromisoformat(result[-1]["start"])).days >= max_interval:
            result.append({"parent_request_id": row["parent_request_id"], "start": str(day), "end": str(day), "days": [str(day)]})
        else:
            result[-1]["end"] = str(day)
            result[-1]["days"].append(str(day))
    return result


def reconcile(drive, source, work, sources, official, intake):
    report = json.loads((source / "HISTORICAL_INTAKE_REPORT.json").read_bytes())
    require(report["state"] == ARCHIVED and report["lock_sha256"] == LOCK_SHA, "R12_2_SOURCE_TOTALS_NOT_RECONCILED")
    axes = sources["r122-generator-inputs"]
    boundaries = {row["dataset"]: row for row in sources["r122-boundary"]["rows"]}
    baseline = sources["r122-baseline-master"]["state"][STATE]
    acted, fixed = set(baseline["rd_repairs_acted"]), set(baseline["rd_repairs_fixed"])
    open_parents = acted - fixed
    require(len(open_parents) == 2, "R12_2_OPEN_PARENT_COUNT")
    folder_months, files, receipts, exact_seen = {}, {}, {}, defaultdict(set)
    options, empties, defects, alternatives, parent_windows = [], [], {}, {}, {}
    scopes = defaultdict(Counter)
    revision_links = defaultdict(list)
    request_status = Counter()
    work.mkdir(parents=True, exist_ok=True)
    for row in jsonl(source / "requests.jsonl.gz"):
        request_status[row["status"]] += 1
        query = row["query"]
        exact_key = exact_query_key(query) if row["mode"] != "SNAPSHOT" else row["id"]
        scopes[row["dataset"]]["archived_task_records"] += 1
        scopes[row["dataset"]][row["status"]] += 1
        links = [row["parent"], row["rd_contract"]]
        for link in links:
            if link and (parent_id := link.get("parent_request_id", link.get("request_id"))):
                revision_links[parent_id].append(row["id"])
        if row["dataset"] == TXO:
            options.append(row)
            if row["id"] in open_parents:
                parent_windows[row["id"]] = (query["start_date"], query["end_date"])
        if not row["receipt"]:
            continue
        r = row["receipt"]
        try:
            verify_receipt(row)
        except (ValueError, KeyError, TypeError) as exc:
            defects.setdefault(row["id"], []).append({"check": "RECEIPT_BINDING", "reason": str(exc)})
        prior = receipts.setdefault(r["receipt_id"], row["id"])
        require(prior == row["id"], "R12_2_RECEIPT_BOUND_TO_MULTIPLE_REQUESTS")
        folder = r["folder_id"]
        bound = folder_months.setdefault(folder, r["anchor_month"])
        require(bound == r["anchor_month"], "R12_2_ONE_MONTH_PER_FOLDER")
        for page in r["files"]:
            scope = (row["id"], folder, page)
            prior_page = files.setdefault(page["file_id"], scope)
            require(prior_page == scope, "R12_2_DRIVE_PAGE_MULTIPLE_IDENTITIES")
        exact_seen[row["dataset"]].add(exact_key)
        if r["proof"]["rows"]:
            alternatives[exact_key] = r["receipt_id"]
        if row["empty_classification"] == EMPTY:
            empties.append(row)
    require(set(parent_windows) == open_parents, "R12_2_TXO_PARENT_WINDOW_LINK")
    print(f"Checked {len(receipts)} historical receipt identities", flush=True)
    require(len(empties) == report["baseline_counts"]["empty_unclassified"], "R12_2_EMPTY_ROWS_TOTAL")
    dims = Counter()
    accepted = set()
    for dataset, keys in exact_seen.items():
        scopes[dataset]["unique_accepted_query_keys"] = len(keys)
        accepted.update(keys)
    require(len(receipts) == report["baseline_counts"]["receipts"], "R12_2_UNIQUE_RECEIPT_TOTAL")
    with ThreadPoolExecutor(max_workers=2) as pool:
        objects = pool.submit(bronze_inventory, drive, folder_months)
        dates, windows = txo_witness(official)
        txo = pool.submit(txo_coverage, drive, options, dates, windows, parent_windows)
        by_folder = objects.result()
        for request, folder, page in files.values():
            status = object_status(page, folder, by_folder)
            dims[status] += 1
            if status not in {"CURRENT_PACKED_SHA_VERIFIED", "CURRENT_SHA_UNAVAILABLE_PRIOR_V06"}:
                defects.setdefault(request, []).append({"check": status, "file_id": page["file_id"]})
        txo_report = txo.result()
    print(f"Listed {len(folder_months)} Bronze months and checked {len(files)} object claims", flush=True)
    def empty_readback(row):
        try:
            require(not read_capture(drive, row), "R12_2_EMPTY_SOURCE_RETURNED_ROWS")
            return "DUAL_SHA_EMPTY_VERIFIED"
        except (OSError, ValueError, TypeError, EOFError, KeyError) as exc:
            return f"EMPTY_SOURCE_{type(exc).__name__}"
    empty_counts = Counter()
    empty_bindings = {}
    listing, trading_days = by_window(axes), set(axes["trading_dates"])
    with gzip.open(work / "EMPTY_CLASSIFICATION.jsonl.gz", "wt", encoding="utf-8", compresslevel=3) as target, ThreadPoolExecutor(max_workers=8) as threads:
        for row, outcome in zip(empties, threads.map(empty_readback, empties), strict=True):
            state, evidence = classify_empty(row, boundaries, listing, trading_days, dates, alternatives, outcome)
            empty_counts[state] += 1
            empty_bindings[row["id"]] = state
            put(target, {"request_id": row["id"], "receipt_id": row["receipt"]["receipt_id"],
                         "file_id": row["receipt"]["file_id"], "batch": row["batch"], "dataset": row["dataset"],
                         "query": row["query"], "state": state, "evidence": evidence, "readback": outcome})

    quality_counts, code_counts, errors = Counter(), Counter(), set()
    with gzip.open(work / "QUALITY_CLASSIFICATION.jsonl.gz", "wt", encoding="utf-8", compresslevel=3) as target:
        for row in jsonl(source / "quality.jsonl.gz"):
            classified = quality_entry(row, defects, empty_bindings)
            quality_counts[classified["r122_classification"]] += 1
            code_counts[row["code"]] += 1
            errors.add(row["error_id"])
            put(target, classified)
    require(quality_counts.total() == report["baseline_counts"]["quality_events"], "R12_2_QUALITY_CLASSIFICATION_TOTAL")
    carry = {}
    for row in jsonl(source / "sealed.jsonl.gz"):
        dataset = row["query"]["dataset"]
        exact_key = exact_query_key(row["query"]) if row["mode"] != "SNAPSHOT" else row["id"]
        scope = scopes[dataset]
        scope["sealed_" + row["queue"]] += 1
        if exact_key in accepted:
            scope["sealed_exact_accepted"] += 1
        elif row["id"] in revision_links:
            scope["sealed_with_versioned_links"] += 1
        else:
            scope["sealed_require_coverage_adjudication"] += 1
            carry.setdefault(dataset, Counter())[row["mode"]] += 1
    originals = json.loads((source / "B00_UNCONFIRMED_ATTEMPTS.json").read_bytes())
    unknown = []
    for row in originals:
        a, request = row["attempt"], row["request"]
        r = request["receipt"]
        history = [e for e in request["history"] if e.get("grant_id") == a["request_id"]]
        later = [e for e in request["history"] if e.get("grant_id") != a["request_id"] and e.get("raw_sha") == r["proof"]["raw_sha"]]
        require(later, "R12_2_UNKNOWN_NO_SUCCESSFUL_CAPTURE_WITNESS")
        disposition = "SOURCE_SEND_UNCONFIRMED_CHARGED_CONSERVATIVELY"
        unknown.append({"batch": row["batch"], "attempt": a, "same_attempt_checkpoint_events": history,
                        "later_capture_attempts": later, "disposition": disposition, "query": request["query"],
                        "receipt_id": r["receipt_id"], "file_id": r["file_id"], "physical_findings": defects.get(a["task_id"]),
                        "request_id": a["task_id"]})
    txo_states = Counter(row["state"] for row in txo_report["days"])
    groups = group_txo_missing(txo_report["days"])
    requal = {"dataset_count": len(boundaries), "sealed_history_denominator": None, "dataset_dispositions": dict(scopes),
              "sealed_nonexact_dispositions_followup": carry, "unique_accepted_request_ids": len(set(receipts.values())),
              "unique_receipt_ids": len(receipts), "unique_accepted_query_keys": sum(map(len, exact_seen.values())),
              "archived_task_states": request_status, "legacy_coverage_kept_separate": True}
    queue = {"task_id": TASK, "release_state": "GAP_EXECUTION_REQUIRES_PINNED_REPAIR_MANIFEST",
             "txo_new_physical_queries": groups, "receipt_defects_to_recover_before_source_calls": defects,
             "historical_followups": sources["r122-b09-baseline"],
             "approved_datasets": len(boundaries), "historical_coverage_denominator": None}
    values = {
        "R12_2_RECONCILIATION_REPORT.json": {"task_id": TASK, "state": "RECONCILED_WITH_GAPS",
            "master": report["master"], "intake": intake, "date_taipei": taipei_time(),
            "run_id": os.getenv("GITHUB_RUN_ID"), "attempt": os.getenv("GITHUB_RUN_ATTEMPT"), "commit": os.getenv("GITHUB_SHA"),
            "historical_counts": report["actual_readback"], "physical_objects": dims, "receipt_defects": len(defects),
            "empty_states": empty_counts, "quality_states": quality_counts, "quality_codes": code_counts, "unique_error_ids": len(errors),
            "txo_states": txo_states, "txo_proposed_request_count": len(groups), "txo_readback_errors": len(txo_report["readback_errors"]),
            "unconfirmed_attempts_disposed": len(unknown), "backer_api_calls": 0, "production_dispatches": 0},
        "DATASET_UNIVERSE_RECONCILIATION.json": requal,
        "TXO_COVERAGE.json": txo_report,
        "B00_ATTEMPT_RECONCILIATION.json": unknown,
        "GAP_QUEUE.json": queue,
    }
    for file, obj in values.items():
        (work / file).write_bytes(encode(obj))
    return values["R12_2_RECONCILIATION_REPORT.json"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--historical-run", required=True, type=int)
    p.add_argument("--historical-attempt", type=int, default=1)
    p.add_argument("--source", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--official-sha256", required=True)
    parsed = p.parse_args()
    drive = Drive(token())
    work, _ = roots(drive)
    _, sources = frozen_inputs(drive, work)
    intake = checkpoint(drive, work, parsed.historical_run, parsed.source, attempt=parsed.historical_attempt)
    official_file = drive.child(work, OFFICIAL_NAME)
    official = drive.checked(official_file["id"], parsed.official_sha256)
    intake["taifex"] = {"file_id": official_file["id"], "sha256": parsed.official_sha256}
    return reconcile(drive, parsed.source, parsed.output, sources, official, intake)


if __name__ == "__main__":
    main()
