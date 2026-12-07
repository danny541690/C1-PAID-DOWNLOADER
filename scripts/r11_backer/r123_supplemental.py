"""Adjudicate additional publisher evidence and resume one bounded native query."""

import argparse
from collections import Counter
from datetime import date
from io import BytesIO
import json
import os
from pathlib import Path
import re
from zipfile import ZipFile

from . import autonomous_quota, r123_requests, r123_runtime as core, r123_scope
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time

FEE = r123_requests.BORROWING_FEE
WIDE = "TaiwanStockInstitutionalInvestorsBuySellWide"
SWAP = "TaiwanAssetSwapFixedIncomeDaily"


def observation_date(value):
    parts = re.fullmatch(r"(\d{2,4})/(\d{2})/(\d{2})", value)
    require(parts is not None, "R123_BFIF8U_OBSERVATION_DATE")
    year, month, day = map(int, parts.groups())
    return str(date(year + 1911 if year < 1911 else year, month, day))


def monthly_fee_table(raw, month):
    body = json.loads(raw)
    require(body["stat"] == "OK" and body["fields"][0:2] == ["券差日期", "證券代號"] and
            body.get("total", len(body["data"])) == len(body["data"]) and
            not set(body) & {"nextPageToken", "nextPage", "hasMore", "totalPages", "truncated"}, "R123_BFIF8U_COMPLETE_TABLE")
    by_day = {}
    for row in body["data"]:
        stamp = observation_date(row[0])
        require(stamp.startswith(month) and len(row) == 5, "R123_BFIF8U_COMPLETE_MONTH")
        by_day.setdefault(stamp, []).append([str(x).strip() for x in row[1:]])
    return by_day


def daily_institutional_members(t86, quotes):
    stat, quotes = json.loads(t86), json.loads(quotes)
    require(stat["stat"] == quotes["stat"] == "OK" and stat["date"] == quotes["date"] == "20261124" and
            stat["selectType"] == "ALLBUT0999" and stat["total"] == len(stat["data"]), "R123_T86_EXACT_DATE_SCOPE")
    stock, = [x for x in quotes["tables"] if x.get("fields", [None])[0] == "證券代號"]
    require("全部" in stock["title"] and "不含權證" in stock["title"], "R123_MI_INDEX_QUOTE_SCOPE")
    return {x[0] for x in stat["data"]}, {x[0] for x in stock["data"] if x[2].replace(",", "").isdigit() and
                                             int(x[2].replace(",", "")) > 0}


def supplement(cases, public, originals):
    monthly = {month: monthly_fee_table(originals[name], month) for month, name in public["fee_tables"].items()}
    published, traded = daily_institutional_members(originals["TWSE_T86_20261124.json"], originals["TWSE_MI_INDEX_20261124.json"])
    require(b"CBDAS002" in originals["TPEX_ASSET_SWAP_ORDER.html"], "R123_TPEX_EDIS_PRODUCT_REF")
    rows, request = [], None
    for original in cases:
        row = dict(original)
        dataset = row.get("dataset")
        query = row.get("query", {})
        day = query.get("start_date")
        if row["case_closed"] or row["kind"] != "empty":
            rows.append(row)
            continue
        if dataset == FEE and day[:7] in monthly:
            observed = monthly[day[:7]].get(day)
            if observed is not None:
                name = public["fee_tables"][day[:7]]
                proof = {"source_key": name, "date": day, "publisher_rows": observed}
                if observed == [["-", "-", "-", "-"]]:
                    row.update(r123_state="OFFICIAL_BORROWING_FEE_NO_PUBLISHED_TRANSACTION", case_closed=True, supplemental=proof)
                elif day == "2015-07-27" and observed == [["0061", "元大寶滬深", "7,000", "-"]]:
                    require(request is None, "R123_SUPPLEMENTAL_SINGLE_QUERY")
                    row.update(r123_state="OFFICIAL_BORROWING_VOLUME_RATE_UNPUBLISHED", supplemental=proof)
                    request = {"case_ids": [row["case_id"]], "dataset": dataset, "symbol": None, "start": day, "end": day,
                               "mode": "MARKET_DAY", "year": 2015, "phase": "probe", "source_key": name,
                               "expected_keys": [(day, "0061")]}
        elif dataset == WIDE and day == query.get("end_date") == "2026-11-24":
            symbol = query.get("data_id")
            if symbol in traded and symbol not in published:
                row.update(r123_state="OFFICIAL_INSTITUTIONAL_NO_PUBLISHED_ROW", case_closed=True,
                           supplemental={"issuer": symbol, "date": day, "market": "TWSE",
                                         "source_keys": ["TWSE_T86_20261124.json", "TWSE_MI_INDEX_20261124.json"]})
        elif dataset == SWAP:
            row.update(r123_state="TPEX_FIXED_INCOME_ORIGINAL_REQUIRES_ARCHIVE_SOURCE",
                       supplemental={"published_product": "CBDAS002", "source_key": "TPEX_ASSET_SWAP_ORDER.html",
                                     "prior_query_has_explicit_end": day == query.get("end_date"), "day": day})
        rows.append(row)
    return rows, request


def settlement_cases(rows, settled, authority):
    coverage = {ds: sorted(tuple(x) for x in authority["settlement"][ds]["keys"]) for ds in settled}
    missing = {ds: {tuple(x) for x in row["unresolved_official_keys"]} for ds, row in settled.items()}
    for row in rows:
        if row["r123_state"] != "SETTLEMENT_QUERY_SCOPE_CORRECTION_REQUIRED":
            continue
        ds, query = row["dataset"], row["query"]
        keys = {pair for pair in coverage[ds] if query["start_date"] <= pair[0] <= query["end_date"]}
        observed = len(keys - missing[ds])
        row["principal_settlement"] = {"scope_product": settled[ds]["scope_product"],
                                       "official_keys": len(keys), "accepted_keys": observed}
        if keys and observed == len(keys):
            row["r123_state"] = "SETTLEMENT_PRIMARY_VERIFIED_BROADER_PRODUCT_PENDING"
        elif observed:
            row["r123_state"] = "SETTLEMENT_PRIMARY_PARTIALLY_RECOVERED"


def read_publisher_evidence(drive, approval):
    refs = approval["inputs"]
    evidence = core.checked(drive, refs["publisher_index"])
    archive = refs["publisher_archive"]
    body = drive.raw(archive["id"], archive["size"])
    require(evidence["archive_sha256"] == archive["sha256"] == digest(body), "R123_SUPPLEMENT_SOURCE_SHA")
    with ZipFile(BytesIO(body)) as bundle:
        require(set(bundle.namelist()) == set(evidence["sources"]), "R123_SUPPLEMENT_SOURCE_ROSTER")
        originals = {}
        for name, ref in evidence["sources"].items():
            require(bundle.getinfo(name).file_size == ref["size"] <= 8_000_000, "R123_SUPPLEMENT_SOURCE_SIZE")
            originals[name] = bundle.read(name)
            require(digest(originals[name]) == ref["sha256"], "R123_SUPPLEMENT_SOURCE_MEMBER_SHA")
    return evidence, originals


def execute(drive, work, output):
    revision = os.environ["GITHUB_SHA"]
    ref = drive.child(work, f"R12_3_SUPPLEMENTAL_APPROVAL_{revision}.json")
    raw = drive.raw(ref["id"])
    approval = json.loads(raw)
    require(approval["task_id"] == core.TASK and approval["deploy_commit"] == revision and
            approval["spec_sha256"] == r123_scope.SPEC_SHA and approval["maximum_new_queries"] == 1 and
            approval["authorized_by"] == "USER_EXPLICIT_R12_3_APPROVAL", "R123_SUPPLEMENT_AUTHORITY")
    original, sha, original_id, baseline = core.read_authorization(drive, work, approval["original_deploy_commit"])
    require(sha == approval["original_release_sha256"], "R123_SUPPLEMENT_RELEASE_LINEAGE")
    inputs = approval["inputs"]
    prior = core.checked(drive, inputs["prior_report"])
    cases = core.checked(drive, inputs["prior_cases"])
    observations = core.checked(drive, inputs["prior_observations"])
    require(prior["commit"] == approval["original_deploy_commit"] and prior["release_sha256"] == sha and
            prior["state"] in {r123_scope.OPEN, r123_scope.BRONZE_COMPLETE} and len(cases) == prior["classified_cases"] and
            all(not batch.get("wait") for batch in prior["dispatch_batches"]), "R123_SUPPLEMENT_PRIOR_SETTLEMENT")
    public, originals = read_publisher_evidence(drive, approval)
    rows, candidate = supplement(cases, public, originals)
    first_evidence = core.checked(drive, original["inputs"]["public"])
    settlement_cases(rows, prior["settlements"], first_evidence)
    isolation = core.check_provider_isolation(int(os.environ["GITHUB_RUN_ID"]))
    runtime = core.Runtime(drive, work, original, sha, original_id, baseline)
    prior_master = prior["master"]
    require(digest(encode(runtime.master.version(prior_master["sequence"]))) == prior_master["sha256"],
            "R123_SUPPLEMENT_BASE_MASTER_CHAIN")
    require(set(runtime.master.head()["state"]["batches"]) <= {"QUALIFICATION_0", "GAP_RECOVERY_1", "PUBLISHER_SUPPLEMENT_2"},
            "R123_SUPPLEMENT_BATCH_SCOPE")
    stage = None
    if candidate:
        shards = core.checked(drive, original["inputs"]["shards"])
        shard, = [row for row in shards["rows"] if row["dataset"] == FEE]
        witness = {"file_id": inputs["publisher_index"]["id"], "sha256": inputs["publisher_index"]["sha256"]}
        stage = runtime.on_batch("PUBLISHER_SUPPLEMENT_2", [r123_requests.compile_item(candidate, shard, witness)])
        for proof in stage.get("observations", ()):
            for row in rows:
                if row["case_id"] in proof["case_ids"]:
                    row["r123_recovered_witness_days"] = proof.get("new_actual_days", [])
                    row["supplemental"]["backer_outcome"] = proof["outcome"]
                    if proof["outcome"] == "PROBE_CONFIRMED":
                        row.update(r123_state="BORROWING_FEE_OFFICIAL_KEY_RECOVERED_B10", case_closed=True)
        observations += stage.get("observations", [])
    record, book, _ = autonomous_quota.open_book(runtime.account, parallel=True)
    cases_closed = sum(x["case_closed"] for x in rows)
    remaining = len(rows) - cases_closed
    run, attempt = int(os.environ["GITHUB_RUN_ID"]), int(os.environ["GITHUB_RUN_ATTEMPT"])
    dest = private_dir(drive, private_dir(drive, work, "RUN_EVIDENCE"), f"{run}_{attempt}")
    counts = {key: prior[key] + (stage or {}).get(stage_key, 0) for key, stage_key in {
        "actual_http_requests": "actual_http", "uncertain_requests": "uncertain_attempts", "new_bronze_receipts": "bronze_receipts",
        "reused_receipts": "reused_receipts"}.items()}
    report = prior | counts | {"state": (stage or {}).get("wait") or (r123_scope.OPEN if remaining else r123_scope.BRONZE_COMPLETE),
        "case_state_counts": dict(Counter(x["r123_state"] for x in rows)), "classified_cases": len(rows),
        "unresolved_cases": remaining, "evidence_closed_cases": cases_closed, "candidate_queries": prior["candidate_queries"] + bool(candidate),
        "dispatch_batches": prior["dispatch_batches"] + ([stage] if stage else []), "previous_run": prior["run_id"],
        "previous_report_ref": inputs["prior_report"], "run_id": run, "attempt": attempt, "commit": revision,
        "date_taipei": taipei_time(), "private_run_folder_id": dest, "supplemental_release_sha256": digest(raw),
        "supplemental_sources": inputs["publisher_index"], "isolation": isolation,
        "b00": {"folder_id": runtime.account.parent, "sequence": record["sequence"], "sha256": digest(encode(record)),
                "hourly_limit": book["limit"], "lease_released": book["lease"] is None}}
    current = runtime.master.head()
    if not (stage or {}).get("wait") and "supplemental_closeout" not in current["state"]:
        closeout = {k: report[k] for k in ("state", "run_id", "commit", "classified_cases", "unresolved_cases",
                                          "new_bronze_receipts", "actual_http_requests", "supplemental_release_sha256")}
        current = advance(runtime.master, current, supplemental_closeout=closeout)
    report["master"] = {"file_id": drive.child(runtime.master.parent, runtime.master.name(current["sequence"]))["id"],
                        "sha256": digest(encode(current)), "sequence": current["sequence"]}
    for name, obj in {core.RESULT: report, "R123_CASE_DISPOSITIONS.json": rows,
                      "R123_OBSERVATIONS_AND_RECEIPTS.json": observations}.items():
        fid = write_json(dest, name, obj, drive.access)
        require(digest(drive.raw(fid)) == digest(encode(obj)), "R123_SUPPLEMENT_REPORT_READBACK")
    output.write_bytes(encode(report))
    print(json.dumps({k: report[k] for k in ("state", "classified_cases", "unresolved_cases", "actual_http_requests", "new_bronze_receipts")}))


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    with recovery_policy():
        drive = Drive(token())
        parent, _ = roots(drive)
        work = drive.child(parent, "R12_3", folder=True)["id"]
        execute(drive, work, args.output)


if __name__ == "__main__":
    main()
