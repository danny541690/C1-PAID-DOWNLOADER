"""Independent readback of the P4 raw source, task, coverage and report manifests."""
from collections import Counter, defaultdict
from io import BytesIO
from zipfile import ZipFile
import json

from . import r125_controller as io, r125_p4_evidence as evidence
from . import r125_p4_reconcile as recon, r125_p4_rules as rule, r125_p3_contracts as bronze
from .cross_run_ledger import DriveJournal
from .integration_pilot import digest, encode
from .r122_intake import require


def verify_coverage(rows, prior, accepted):
    require(len(rows)==len({r["dataset"] for r in rows})==70,"P4_AUDIT_70_DATASETS")
    before={row["dataset"]:row for row in prior}
    for row in rows:
        dataset=row["dataset"]
        eras=row["core_and_extended"]
        for name,record in eras.items():
            a,b,c,d=(bronze.keyset(record[k]) for k in "ABCD")
            require(bronze.keyset(record["A_missing_from_research"])==a-(c|d) and
                    bronze.keyset(record["B_missing_from_C"])==b-c and
                    bronze.keyset(before[dataset]["core_and_extended"][name]["C"])<=c,
                    "P4_AUDIT_ROLLUP_KEYS_AND_EARLY_RETAINED")
            if record["B_denominator"]==rule.UNKNOWN:
                require(record["acceptance"]["provider_key_coverage"]["state"]==rule.UNKNOWN,"P4_AUDIT_UNKNOWN_NOT_PASS")
        for locale in row["partitions"]:
            slots=locale["sets"]
            if slots["A_denominator"]==0:
                require(slots["acceptance"]["publisher_key_coverage"]["state"]=="N/A","P4_AUDIT_ZERO_SCOPE_NA")
        if dataset==bronze.FX:
            direct={tuple(k) for row in accepted for k in [v["logical_key"] for v in row["keys"] if v["current_native"] is not None]}
            old={tuple(k) for k in before[dataset]["core_and_extended"][bronze.CORE]["C"]}
            found={tuple(k) for k in eras[bronze.CORE]["C"]}
            require(found-old==direct-old,"P4_AUDIT_ONLY_TARGET_KEYS_CREDITED")


def verify_final(control):
    from .r125_p4 import AUDIT, load_final, raw_document, report_text
    if control.saved(AUDIT):
        return
    final,identity,result=load_final(control)
    require(result["execution"]["job"]!=control.info["job"]=="verify_final","P4_AUDIT_SEPARATE_RUNNER")
    package={}
    for name,ref in result["outputs"].items():
        document=raw_document(control.drive,ref["ref"],compressed=ref["gzip"])
        require(document["identity"]==identity,"P4_AUDIT_SINGLE_REVISION")
        package[name]=document["payload"]
    prior=control.prior_read("CASE_DECISIONS")
    prior_by_id={x["case_id"]:x for x in prior}
    scope=package["CASE_SCOPE"]
    cases=package["CASE_DECISIONS"]
    packages=package["EVIDENCE_BUNDLES"]
    by_scope={x["case_id"]:x for x in scope}
    require(len(by_scope)==len(cases)==len({r["case_id"] for r in cases})==602 and set(by_scope)==
            set(prior_by_id)==set(packages["cases"]),"P4_AUDIT_CASE_STABLE_IDS")
    counts=Counter()
    for i,r in enumerate(scope):
        if i<29:
            require(r["unknown_boundary_fields"] and not r["baseline_closed"],"P4_AUDIT_RECONCILE_UNDATED_FIRST")
        for k,p in (("target_start","start"),("target_end","end")):
            if r[k] and not prior_by_id[r["case_id"]]["scope"][p]:
                require(r["range_result"]=="EXACT_ARCHIVED_REQUEST","P4_AUDIT_IMPUTED_MISSING_DATE")
    for row in cases:
        prev=prior_by_id[row["case_id"]]
        require(row["before"]=={k:prev[k] for k in ("state","closed","reason")} and row["scope"]==by_scope[row["case_id"]] and
                row["closed"]==(row["state"] in rule.CLOSED),"P4_AUDIT_CASE_LINEAGE")
        if row["reason"]=="PROVEN_FX_CHILD_KEYS_FILLED_PARENT_WINDOW_STILL_OPEN":
            require(not row["closed"],"P4_AUDIT_CHILD_CANNOT_CLOSE_PARENT")
        if row["scope"]["dataset"]==bronze.CBDAS:
            require(row["state"]=="EXTERNAL_EVIDENCE_REQUIRED","P4_AUDIT_CBDAS_LICENSE_SCOPE")
        counts[row["state"]]+=1
    registry={row["evidence_id"]:row for row in packages["verified_originals"]}
    zips={}
    for row in registry.values():
        ref=row["archive"]; ident=ref["id"]
        if ident not in zips:
            zips[ident]=ZipFile(BytesIO(io.exact_bytes(control.drive,ref)))
        require(digest(zips[ident].read(row["member"]))==row["member_sha256"] and ref["sha256"]==row["archive_sha256"],
                "P4_AUDIT_INDEPENDENT_OFFICIAL_MEMBER_SHA")
    require(all(x["evidence_id"] in registry for data in packages["cases"].values() for x in data["evidence"]),
            "P4_AUDIT_UNRESOLVED_EVIDENCE_LINK")
    checks={}
    for month in ("1994-05","1994-06","1994-07"):
        name="tpex_5301_"+month.replace("-","")
        proof=next(x for x in registry.values() if x["source_key"]==name)
        parsed=evidence.exact_tpex_month(zips[proof["archive"]["id"]].read(proof["member"]),"5301",month)
        assert parsed is not None
        checks[month]=(parsed["rows"],parsed["positive_rows"])
    require(list(checks.values())==[(26,1),(24,1),(24,0)],"P4_AUDIT_TPEX_TARGET_AND_NEARBY_NATIVE_MONTHS")
    parts=result["identity_inputs"]["executed"]
    stage=control.input_read(parts["provider"])
    receipts=io.read(control.drive,parts["b10"])["receipts"] if parts["b10"] else {}
    recomputed=recon.replay_b10(control.drive,package["TASK_MANIFEST"]["finite_tasks"],stage,receipts)
    require(encode(recomputed)==encode(package["REVISION_EVENTS"]),"P4_AUDIT_B10_AND_EDITION_NATIVE_REPLAY")
    verify_coverage(package["COVERAGE"],control.prior_read("DATASET_ACCEPTANCE"),recomputed)
    report=package["REPORT"]; terminal=package["TERMINAL"]; totals=report["counts"]
    remaining=sum(not r["closed"] for r in cases)
    require(dict(counts)==totals["states"] and remaining==totals["remaining"]==terminal["remaining"] and
            totals==terminal["counts"] and len(package["DEPENDENCY_GRAPH"]["pending"])==remaining and
            io.exact_bytes(control.drive,result["human_report"])==report_text(identity,report).encode(),"P4_FINAL_CASE_TERMINAL_REPORT_MISMATCH")
    require(totals["backer_http_charged"]==stage.get("actual_http",0)+stage.get("uncertain_attempts",0) and
            totals["backer_http_charged"]<=package["TASK_MANIFEST"]["max_planned_backer_attempts"] and
            totals["official_repair_requests"]==len(packages["official_fetch_attempts"])<=300,
            "P4_FINAL_PERSISTENT_HTTP_BUDGET")
    if stage.get("checkpoint_sha256"):
        parent=control.drive.child(stage["directory"],"EXECUTION",folder=True)["id"]
        journal=DriveJournal(parent,control.drive.access)
        phase=journal.head()
        require(phase["sequence"]==stage["checkpoint_sequence"] and digest(encode(phase))==stage["checkpoint_sha256"],
                "P4_AUDIT_DURABLE_BACKER_CHECKPOINT")
        charged=[x for x in phase["state"]["events"] if x.get("source_disposition")=="HTTP_ATTEMPT" or x.get("unconfirmed")]
        require(len(charged)==totals["backer_http_charged"],"P4_AUDIT_HTTP_ATTEMPT_ACCOUNTING")
        observed_workers=phase["state"]["rc_run_metrics"]
        require(stage.get("source_workers")==1 and observed_workers and
                all(m["worker_limits"]["normal"]==1 for m in observed_workers.values()),
                "P4_AUDIT_SINGLE_SOURCE_WORKER")
    control.save(AUDIT,{"pass":True,"manifest":final,"execution":control.info,"checked_cases":len(cases),
        "read_original_official_members":len(registry),"independently_replayed_backer_receipts":len(receipts),
        "recomputed_remaining":remaining,"cbdas_external_cases":len(package["EXTERNAL_REQUIREMENTS"]["cbdas"]),
        "official_tpex_5301_months":checks,"checked_layers":["original","coverage","values","pit"]},identity=identity)
    print(json.dumps({"case_count":len(cases),"independent_official_objects":len(registry),"native_b10_readbacks":len(receipts),
                      "remaining":remaining,"audit":"PASS"}),flush=True)
