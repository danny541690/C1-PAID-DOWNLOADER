"""Run one bounded native contract canary through the released B00 controller."""

from time import time
import json

from . import autonomous_quota as quota, bronze_ledgers, bulk_batch, rd_contracts, rd_governance as gov
from .archive import compress_original
from .cross_run_ledger import DriveJournal
from .drive_pilot import ensure, find
from .final_readiness_v2 import original, private_path
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .release_rehearsal import require

NAME = "DATASET_CONTRACT_REPAIR_REPORT.json"
MAX_REQUESTS = 8


def variants(report, file_id, sha):
    return {dataset: {"dataset": dataset, "revision": row["revision"], "sha256": sha, "file_id": file_id}
            for dataset, row in report["datasets"].items() if row["state"] == "ACTIVE"}


def retained_capture(runtime, directory, item, entry, name):
    meta = find(directory, name, runtime.access)
    if not meta:
        return None
    require(meta["id"] == entry["file_id"], "RD_CANARY_DRIVE_IDENTITY")
    raw, packed = bulk_batch.read_blob(meta["id"], item, runtime.access)
    require(entry.get("expected_sha256") is None or entry["expected_sha256"] == digest(raw),
            "RD_CANARY_RECOVERY_SHA")
    return report_capture(item, entry, raw, packed)


def report_capture(item, entry, raw, packed):
    detail = {"http_verified": True, "gzip_sha256": digest(packed), "raw_sha256": digest(raw),
              "gzip_bytes": len(packed), "raw_bytes": len(raw)}
    try:
        proof = rd_contracts.inspect_page(item, raw)
    except ValueError as error:
        return entry | detail | {"state": "SOURCE_SCOPE_UNVERIFIED", "reason": str(error)[:120]}
    return entry | detail | {"state": "CAPTURED", "proof": proof}


def profile(runtime):
    root = runtime.rd["evidence_folder_id"]
    if find(root, NAME, runtime.access):
        fid, raw = original(runtime.access, root, NAME)
        result = json.loads(raw)
        require(result["release_sha256"] == runtime.rd["sha256"], "RD_CANARY_RELEASE_BINDING")
        return result, variants(result, fid, digest(raw))
    plan = gov.document(runtime.sealed, root, gov.PROBES, runtime.rd["canary_plan"])
    require(plan["spec_sha256"] == gov.SPEC_SHA and 0 < len(plan["cases"]) <= MAX_REQUESTS and
            len({case["id"] for case in plan["cases"]}) == len(plan["cases"]), "RD_CANARY_PLAN")
    directory = private_path(runtime.access, root, "CANARY", create=True)
    ledger = DriveJournal(private_path(runtime.access, directory, "EXECUTION", create=True), runtime.access)
    if not ledger.head():
        ledger.initialize({"release_sha256": runtime.rd["sha256"], "entries": {}})
    rec = ledger.head()
    require(rec["state"]["release_sha256"] == runtime.rd["sha256"], "RD_CANARY_JOURNAL_BINDING")
    entries = dict(rec["state"]["entries"])

    def save(identity, entry):
        nonlocal rec
        entries[identity] = entry
        rec = advance(ledger, rec, entries=entries)

    todo = [case for case in plan["cases"] if case["id"] not in entries or entries[case["id"]]["state"] in {"CLAIMED", "COPY_PENDING", "READY"}]
    source_needed = []
    for case in todo:
        identity, item = case["id"], case["item"]
        name = f"RD_NATIVE_{identity}.json.gz"
        if (entry := entries.get(identity)) and entry["state"] in {"CLAIMED", "COPY_PENDING"}:
            recovered = retained_capture(runtime, directory, item, entry, name)
            save(identity, recovered or entry | {"state": "UNCERTAIN_NO_CAPTURE"})
        elif case["revision"] == "LEGACY" and (previous := bronze_ledgers.known_capture(runtime.request_index(), item, runtime.access)):
            old = previous["files"][0]
            raw, packed = bulk_batch.read_blob(old["file_id"], item, runtime.access)
            require(old["raw_sha"] == digest(raw) and old["packed_sha"] == digest(packed), "RD_CANARY_INHERITED_ORIGINAL_SHA")
            save(identity, report_capture(item, {"id": identity, "dataset": item["dataset"], "selection": case["selection"],
                "revision": "LEGACY", "parameters": item["parameters"], "file_id": old["file_id"], "origin": "REUSED_VERIFIED"}, raw, packed))
        else:
            source_needed.append(case)

    if source_needed:
        with runtime.transport({"items": []}, case_probe=True) as transport:
            for case in source_needed:
                identity, item = case["id"], case["item"]
                name = f"RD_NATIVE_{identity}.json.gz"
                permit_id = digest(encode([gov.SPEC_SHA, identity, item["request_id"]]))
                entry = {"id": identity, "dataset": item["dataset"], "parameters": item["parameters"], "revision": case["revision"],
                         "selection": case["selection"], "file_id": ledger.new_id(), "reservation_id": permit_id,
                         "state": "CLAIMED", "at": int(time()), "run": runtime.run, "origin": "B00_SHARED_CANARY"}
                save(identity, entry)
                try:
                    outcome, response = transport.fetch(item["parameters"], item["raw_limit"], identifier=permit_id, lane="B09")
                except quota.Deferred as error:
                    if str(error) == "B00_NEXT_PACED_SLOT":
                        save(identity, entry | {"state": "READY", "retry_at_ms": error.due})
                        return None, {}
                    save(identity, entry | {"state": "UNCERTAIN_NO_CAPTURE", "reason": str(error)})
                    continue
                if response is None:
                    save(identity, entry | {"state": "SOURCE_REJECTED", "http_verified": False, "outcome": outcome})
                else:
                    raw, _ = response
                    packed, sha, _ = compress_original(raw)
                    require(outcome["raw_sha256"] == sha, "RD_CANARY_TRANSPORT_SHA")
                    entry |= {"state": "COPY_PENDING", "expected_sha256": sha}
                    save(identity, entry)
                    fid = ensure(directory, name, bulk_batch.GZIP, runtime.access, packed, create=True, file_id=entry["file_id"])
                    require(fid == entry["file_id"], "RD_CANARY_WRITE_ID")
                    recovered = retained_capture(runtime, directory, item, entry, name)
                    require(recovered, "RD_CANARY_WRITE_READBACK")
                    save(identity, recovered)
                if transport.broker.book["auth_hold"] or transport.broker.book["paused"] > transport.broker.clock():
                    return None, {}
    datasets = {}
    comparisons = {}
    for dataset, refs in plan["official_sources"].items():
        cases = [row for row in entries.values() if row["dataset"] == dataset]
        active = rd_contracts.can_activate(dataset, cases)
        good = [row["id"] for row in cases if row.get("proof")]
        datasets[dataset] = {"state": "ACTIVE" if active else "HOLD_EVIDENCE", "supporting_cases": good,
            "official_sources": refs, "revision": "ENTITY_RANGE_180_DAYS" if dataset == rd_contracts.OPTIONS else "MARKET_DAY_EXPLICIT"}
        for selection in {row["selection"] for row in cases}:
            pair = [row for row in cases if row["selection"] == selection]
            if len(pair) != 2:
                continue
            lhs, rhs = (x.get("proof") for x in pair)
            comparisons[f"{dataset}/{selection}"] = {"cases": [x["id"] for x in pair],
                "exact_day_multiset_equal": lhs["requested_day_multiset_sha256"] == rhs["requested_day_multiset_sha256"]
                if lhs and rhs else None, "states": [x["state"] for x in pair]}
    report = {"task_id": gov.TASK_ID, "campaign": gov.CAMPAIGN, "spec_sha256": gov.SPEC_SHA, "run_id": runtime.run,
              "release_sha256": runtime.rd["sha256"], "cases": entries, "datasets": datasets, "compared_variants": comparisons, "limit": MAX_REQUESTS,
              "observed_http_attempts": sum(row["origin"] == "B00_SHARED_CANARY" and row["state"] not in
                  {"READY", "CLAIMED", "UNCERTAIN_NO_CAPTURE"} for row in entries.values()),
              "unknown_issued": [key for key, row in entries.items() if row["state"] == "UNCERTAIN_NO_CAPTURE"],
              "canary_journal_sequence": rec["sequence"], "sealed_manifest_unchanged": True}
    fid = write_json(root, NAME, report, runtime.access)
    return report, variants(report, fid, digest(encode(report)))
