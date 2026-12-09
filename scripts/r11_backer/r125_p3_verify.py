"""Second-runner verifier of sealed P3 decision, receipt and coverage outputs."""

from collections import Counter
import json

from . import r125_controller as io
from . import r125_p3_contracts as rule, r125_p3_evidence as evidence
from .integration_pilot import digest, encode
from .r122_intake import require


def check_sets(partition):
    content=partition["sets"]
    a,b,c,d=(rule.keyset(content[k]) for k in "ABCD")
    require(rule.keyset(content["A_missing_from_research"])==a-(c|d) and
            rule.keyset(content["B_missing_from_C"])==b-c and
            rule.keyset(content["A_not_proven_at_provider"])==a-b and
            content["B_covered_by_C"]==len(b&c) and content["A_covered_by_research"]==len(a&(c|d)),
            "P3_AUDIT_KEY_SET_ARITHMETIC")
    for label,keys,test in (("A",a,"publisher_key_coverage"),("B",b,"provider_key_coverage")):
        denominator=content[f"{label}_denominator"]
        state=content["acceptance"][test]["state"]
        if denominator==rule.UNKNOWN:
            require(state==rule.UNKNOWN,"P3_AUDIT_UNKNOWN_SCOPE_NOT_PASS")
        else:
            require(denominator==len(keys) and state in {"PASS","FAIL"},"P3_AUDIT_ROSTER_DENOMINATOR")
    require({"original_integrity","publisher_key_coverage","provider_key_coverage","values","PIT"}==set(content["acceptance"]),
            "P3_AUDIT_ACCEPTANCE_LAYERS")
    return c


def compare_decisions(rows, previously, dependency, report, terminal):
    by_id={x["case_id"]:x for x in previously}
    require(len(rows)==len({x["case_id"] for x in rows})==len(by_id)==602 and set(by_id)=={x["case_id"] for x in rows},
            "P3_AUDIT_602_UNIQUE_CURRENT_CASES")
    for row in rows:
        old=by_id[row["case_id"]]
        require(row["before"]=={k:old[k] for k in row["before"]} and row["scope"]==old["scope"] and
                row["execution"]["ran"] and row["execution"]["rule"]==rule.RULES,"P3_AUDIT_CASE_REPLAY_AND_ORIGIN")
        require(row["closed"]==(row["state"] in {"VERIFIED_CLOSED","LIMITATION_DOCUMENTED"}) and
                (row["next_task"] is None)==row["closed"],"P3_AUDIT_CASE_CLOSURE_SEMANTICS")
        require(row["execution"]["trigger"]!="CASE_LINKED_CAPTURE" or row["evidence"]["linked_captures"],
                "P3_AUDIT_REJUDGEMENT_TRIGGER")
    counts=report["counts"]; summary=dict(Counter(x["state"] for x in rows))
    pending=sorted(x["case_id"] for x in rows if not x["closed"])
    require(counts["states"]==summary and counts["remaining"]==terminal["remaining"]==len(pending) and
            counts==terminal["counts"] and dependency["current_open"]==pending and counts["previous_pending_executed"]==591,
            "P3_AUDIT_TERMINAL_REPORT_LEDGER_DRIFT")
    owned=[x for ids in dependency["dataset_cases"].values() for x in ids]
    owners=dependency["shared_dependencies"][rule.CALENDAR]
    require(len(owners["cases"])==1 and all(ds in dependency["dataset_cases"] for ds in owners["consumers"]) and
            sorted(owned+owners["cases"])==sorted(by_id),"P3_AUDIT_DANGLING_CASE_DEPENDENCY")
    return pending


def audit(control):
    from .r125_p3 import execution, format_report

    prior=control.saved("P3_INDEPENDENT_AUDIT.json")
    if prior:
        control.load(prior)
        return
    manifest_ref=control.saved("P3_IMMUTABLE_MANIFEST.json")
    manifest=control.load(manifest_ref)
    require(manifest["inputs"]==control.identity_inputs and execution()["job"]=="verify" and
            execution()["job"]!=manifest["execution"]["job"],"P3_AUDIT_INPUT_MANIFEST_AND_SEPARATE_JOB")
    package={key:control.load(item["ref"],pack=item["gzip"]) for key,item in manifest["artifacts"].items()}
    historical=io.read(control.drive,control.index["artifacts"]["cases"])
    report=package["REPORT"]
    pending=compare_decisions(package["CASE_DECISIONS"],historical,package["DEPENDENCY_GRAPH"],report,package["TERMINAL"])
    require(io.exact_bytes(control.drive,manifest["human_report"])==format_report(control.identity,report).encode(),
            "P3_AUDIT_HUMAN_REPORT_BYTES")
    certified=package["DATASET_ACCEPTANCE"]
    require(len(certified)==len({x["dataset"] for x in certified})==70 and
            set(package["SOURCE_MATRIX"]["publishers"])==set(rule.PUBLISHER_RULES),"P3_AUDIT_SCOPE")
    contracts={x["dataset"]:x["contract"] for x in certified}
    scans=control.scan_material()
    captures,_=control.receipts(scans,contracts)
    require(encode(captures)==encode(package["ORIGINAL_REPLAY"]),"P3_AUDIT_DUAL_SHA_NATIVE_REPLAY")
    expected=package["BASELINE_REPRODUCTION"]
    require(expected["in_delta"] and not expected["in_core"] and expected["old_terminal_remaining"]==394 and
            expected["case_ledger_remaining"]==591,"P3_AUDIT_REPRODUCTION")
    actual_by_ds={}
    for dataset in certified:
        ds=dataset["dataset"]
        verified_eras={k:check_sets({"sets":p}) for k,p in dataset["core_and_extended"].items()}
        actual_by_ds[ds]=verified_eras
        require(all(rule.era_of(key)==label for label,keys in verified_eras.items() for key in keys),
                "P3_AUDIT_ERA_MISROUTED")
        combined=set.union(*verified_eras.values())
        for entry in dataset["partitions"]:
            actual=check_sets(entry)
            require(actual<=combined,"P3_AUDIT_PARTITION_NOT_IN_GLOBAL_ROLLUP")
            slots=entry["sets"]
            if slots["B_denominator"]!=rule.UNKNOWN:
                require(rule.compatible_basis(entry["provider_basis"],role="PROVIDER_NATIVE_ROSTER",dataset=ds,
                            frequency=entry["frequency"],keys=slots["B"]),"P3_AUDIT_PROVIDER_B_NOT_INDEPENDENT")
        if ds==rule.MONTHLY_BI:
            ndc=next(x for x in dataset["partitions"] if x["scope"]=="CURRENT_NDC_REVISED_MONTHLY_FILE")
            require(ndc["frequency"]=="monthly" and ndc["sets"]["A_denominator"]>=538 and
                    ndc["sets"]["acceptance"]["PIT"]["state"]==rule.UNKNOWN,"P3_AUDIT_MONTHLY_PIT_SCOPE")
    for capture in captures:
        for key in rule.keyset(capture["keys"]):
            require(key in actual_by_ds[capture["dataset"]][rule.era_of(key)],"P3_AUDIT_RAW_CAPTURE_MISSING_FROM_ROLLUP")
    require(tuple(expected["key"]) in actual_by_ds[rule.FX][rule.CORE] and
            package["CASE_LINKS"]["FX_p2_case_ids"]==[] and package["DEPENDENCY_GRAPH"]["linked_rejudgement"]==[],
            "P3_AUDIT_FX_REPAIR_FALSE_CASE_CREDIT")
    delta=package["FINITE_DELTA_MANIFEST"]
    require(delta==report["delta_manifest"] and delta["tasks_sha256"]==digest(encode(delta["tasks"])) and
            delta["budget"]["new_paid_http_granted_to_this_zero_request_run"]==0 and
            delta["budget"]["prior_phase_budget_reused"] is False and all(x==0 for x in delta["actual"].values()),
            "P3_AUDIT_PAID_COUNTER_OR_REUSED_BUDGET")
    fresh=list(evidence.load_delta(control.drive,control.inputs["official_recovery"]))
    publish=package["SOURCE_MATRIX"]["fresh_public_attempts"]
    eligible=sum(bool(raw and row.get("target_date") and
                 evidence.native_institutional(raw,row["publisher"],row["target_date"])) for row,raw in fresh)
    require(eligible==sum(row["eligible_for_negative_inference"] for row in publish)==report["source_fetch_qualified_native"],
            "P3_AUDIT_PUBLISHER_NEGATIVE_INFERENCE")
    audited={"pass":True,"manifest":manifest_ref,"execution":execution(),"checked_case_count":len(historical),
             "checked_coverage_datasets":len(certified),"remaining":len(pending),"independent_raw_reads":len(captures),
             "historical_dual_sha_scan_refs_verified":len(scans),"official_dated_rosters_reparsed":eligible,
             "new_paid_http":0,"scope":"SEALED_ZERO_PAID_B11_AND_MASTER_ARITHMETIC"}
    control.artifact("P3_INDEPENDENT_AUDIT.json",audited)
    print(json.dumps({"independent_audit":audited|{"manifest":manifest_ref["sha256"]}}),flush=True)
