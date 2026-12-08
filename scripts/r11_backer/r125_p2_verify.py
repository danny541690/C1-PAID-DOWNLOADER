"""Independent Bronze reviewer. This entry point has no FinMind credential."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os

from . import r125_controller as prior, r125_p2 as control, r125_p2_replay as replay, r125_p2_rules as rules
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .r122_intake import Drive, require
from .r122_verify import read_capture
from .r125_sources import BI


def set_arithmetic(record):
    a,b,c,d=(set(map(tuple,record[key])) for key in ("A","B","C","D"))
    require(set(map(tuple,record["A_missing_from_research"]))==a-(c|d) and
            set(map(tuple,record["A_not_proven_at_provider"]))==a-b and set(map(tuple,record["B_missing_from_C"]))==b-c,
            "P2_AUDIT_SET_ARITHMETIC")
    require(record["A_denominator"] in {len(a),"UNKNOWN"} and record["B_denominator"]=="UNKNOWN" and
            record["PIT"]==record["value_equality"]=="UNVERIFIED","P2_AUDIT_INDEPENDENT_DENOMINATOR")


def review_cases(official, selected, graph):
    directly=[i for refs in graph["dataset_cases"].values() for i in refs]
    shared=[i for node in graph["shared_dependencies"].values() for i in node["cases"]]
    identifiers=[r["case_id"] for r in official]
    require(identifiers==[r["case_id"] for r in selected] and len(selected)==len(set(directly+shared))==602 and
            set(directly+shared)==set(identifiers) and all(set(x["consumers"])<=set(graph["dataset_cases"]) for x in graph["shared_dependencies"].values()),
            "P2_AUDIT_CASE_AND_DEPENDENCY_ROSTER")
    for before, after in zip(official, selected, strict=True):
        for field in ("request_id","receipt_id","file_id"):
            require(before.get(field)==after[f"original_{field}"],"P2_AUDIT_ORIGINAL_ID_PRESERVATION")
        require(after["prior_closed"]==before["case_closed"] and after["rule"]==rules.RULE and
                after["closed"]==(after["state"] in rules.CLOSED),"P2_AUDIT_DECISION_STATE")
        if not after["closed"]:
            require(bool(after["next_task"] and after["next_task"]["task_id"]),"P2_AUDIT_NO_ORPHAN_CASE_TASK")
        if after["reason"]=="COMPLETE_CALENDAR_AND_SAME_MARKET_NEGATIVE_ROSTER":
            scope=rules.Scope(**after["scope"])
            verified=after["witness"]
            require(set(verified["calendar"])==set(replay.files.days(scope.start,scope.end)) and
                    not set(verified["calendar"].values())&{"UNKNOWN","CONFLICT"} and not verified["unmatched_trading_days"],"P2_AUDIT_WIDE_DAILY_COMPLETENESS")
        if after["state"]=="LIMITATION_DOCUMENTED":
            require(after["witness"]["proof_state"] in {"SNAPSHOT_CONTRACT_WITHOUT_AS_OF","VERIFIED_PRELISTING_LIMITATION"},"P2_AUDIT_LIMITATION_PREDICATE")


def replay_review(session, ref):
    material=session.contents(ref)
    require(material["state"]=="ZERO_PAID_REPLAY_READY" and material["baseline"]==session.refs["master24"] and
            material["approval"]==session.auth_ref and material["execution"]["job"]=="replay" and
            control.run_info()["job"]!=material["execution"]["job"],"P2_AUDIT_REPLAY_AUTHOR_SEPARATION")
    artifacts={key:session.contents(value) for key,value in material["artifacts"].items()}
    actual=session.contents(material["scan_roster"])
    scanned=[]
    for part in material["scan_parts"]:
        rows=session.contents(part)
        require(rows["from"]==len(scanned) and rows["through_exclusive"]==len(scanned)+len(rows["entries"]),"P2_AUDIT_CURSOR_GAP")
        scanned.extend(rows["entries"])
    require([x["receipt_id"] for x in actual]==[x["receipt"]["receipt_id"] for x in scanned] and
            artifacts["scan_state"]["remaining"]==0 and len(actual)==artifacts["scan_state"]["eligible"],"P2_AUDIT_FULL_ELIGIBLE_SCAN")
    original_cases,b10=session.core()
    review_cases(original_cases,artifacts["cases"],artifacts["dependency_graph"])
    books,matrix,axes,recipes,_=replay.official_originals(session.drive,session.refs,session.baseline)
    independently=replay.raw_scope_sources(books,matrix,original_cases,scanned,recipes)
    wide=session.contents(session.baseline["evidence"]["wide_complete_intervals"])["cases"]
    proof={"wide":wide,"case_sources":independently}|replay.scope_calendar(books,axes,wide)
    rerun=control.make_decisions(original_cases,proof)
    require(digest(encode(rerun))==digest(encode(artifacts["cases"])),"P2_AUDIT_CASE_RECOMPUTE")
    by_receipt={x["receipt"]["receipt_id"]:x for x in scanned}
    selected={x["receipt_id"] for x in actual if x["dataset"] in rules.RISKS}
    selected.update(x["original_receipt_id"] for x in rerun if x["closed"] and x["original_receipt_id"] in by_receipt)
    for x in rerun:
        if x["closed"] and x["scope"]["meaning"]=="HISTORICAL_STOCK_TRADE":
            scope=x["scope"]
            selected.update(item["receipt_id"] for item in actual if item["dataset"]==scope["dataset"] and item["entity"]==scope["entity"])
    checked=0
    with ThreadPoolExecutor(max_workers=7) as pool:
        def reread(receipt_id):
            keep=by_receipt[receipt_id]
            return keep,replay.inspect(session.drive,keep["receipt"],recipes[keep["receipt"]["dataset"]])
        for expected,current in pool.map(reread,sorted(selected)):
            require(expected["status"]==current["status"] and digest(encode(expected))==digest(encode(current)),"P2_AUDIT_RAW_READBACK_AND_NATIVE_KEYS")
            checked+=1
    coverage=artifacts["coverage"]
    require(len(coverage)==70 and {r["dataset"] for r in coverage}==set(recipes),"P2_AUDIT_70_DATASETS")
    require(digest(encode(coverage))==digest(encode(replay.rerun_b11(recipes,scanned,matrix,books,artifacts["dependency_graph"],rerun))),
            "P2_AUDIT_NATIVE_KEY_RECOMPUTE")
    for row in coverage:
        for partition in row["partitions"]:
            set_arithmetic(partition["sets"])
        for subset in row["core_and_extended"].values():
            set_arithmetic(subset)
    bi=next(r for r in coverage if r["dataset"]==BI)["partitions"][0]
    require(bi["from"]=="1982-01-01" and bi["through"]=="2026-10-01" and bi["sets"]["A_denominator"]==538 and
            not bi["sets"]["A_missing_from_research"],"P2_AUDIT_BI_538_REVISED_MONTHS")
    plan=artifacts["delta_plan"]
    bids=[x for x in plan["tasks"] if x["admission"]=="DISPATCHABLE"]
    require(plan["new_paid_http_before_replay"]==0 and len(bids)<=plan["budget"]["max_distinct"] and
            sum(x["attempt_limit"] for x in bids)<=plan["budget"]["max_http_total"] and
            all(x["start"]==x["end"] and x["source_ref"]["sha256"] and x["missing_keys"] for x in bids),"P2_AUDIT_ZERO_AND_LIMITED_DELTA")
    return {"cases":len(rerun),"datasets":len(coverage),"independent_original_reads":checked,"cursor_items":len(scanned),
            "bi_revised_official_months":538,"budgeted_distinct_requests":len(bids),"claimed_new_paid_http":0}


def final_review(session, ref):
    final=session.contents(ref)
    base=final["zero_request_replay"]
    audit=session.contents(final["zero_request_audit"])
    require(audit["pass"] and audit["input_manifest"]==base and audit["execution"]["job"]=="verify_replay" and
            final["execution"]["job"]=="incremental" and session.head["sequence"]==24,"P2_AUDIT_FINAL_PRECOMMIT_ORDER")
    result=session.contents(final["delta_and_b10"])
    plan=session.contents(session.contents(base)["artifacts"]["delta_plan"])
    require(result["actual_http"]+result["uncertain_attempts"]<=plan["budget"]["max_http_total"],"P2_AUDIT_API_LIMIT")
    positive=0
    empty=0
    confirmed=[]
    ids=set()
    if file_id:=result.get("b10"):
        proof=prior.ref(session.drive,file_id)
        content=session.contents(proof)
        require(content["checkpoint_sha256"]==result["checkpoint_sha256"],"P2_AUDIT_B10_CHECKPOINT")
        roster=session.contents(session.contents(base)["scan_roster"])
        before_receipts={x["receipt_id"] for x in roster}
        before_queries={digest(encode(x["query"])) for x in roster}
        requests={x["request_identity"]:x for x in plan["tasks"] if x["admission"]=="DISPATCHABLE"}
        for rid, receipt in content["receipts"].items():
            require(receipt["receipt_id"] not in before_receipts and receipt["receipt_id"] not in ids and receipt["request_id"]==rid,
                    "P2_AUDIT_NEW_RECEIPT_IDENTITY")
            ids.add(receipt["receipt_id"])
            capture=read_capture(session.drive,{"receipt":receipt})
            q=receipt["files"][0]["params"]
            query_id=digest(encode(q))
            require(query_id not in before_queries and query_id in requests and len(capture)==receipt["proof"]["rows"],"P2_AUDIT_NEW_QUERY_IDENTITY")
            admitted=requests[query_id]
            offered={tuple(k) for k in admitted["missing_keys"]}
            actual=control.PhaseRuntime.native_keys(capture,receipt["dataset"],admitted["symbol"])
            confirmed.extend([receipt["dataset"],*k] for k in sorted(offered&actual))
            positive+=bool(capture)
            empty+=not capture
    require(len(ids)==result["bronze_receipts"] and positive==result["positive_receipts"] and empty==result["empty_receipts"] and
            sorted(confirmed)==sorted(result["repaired_keys"]),"P2_AUDIT_REAL_DELTA_NO_DUPLICATE")
    coverage=session.contents(final["coverage_after_delta"])
    require(len({x["dataset"] for x in coverage})==70,"P2_AUDIT_DELTA_B11")
    for row in coverage:
        for part in row["partitions"]:
            set_arithmetic(part["sets"])
    return {"replay_at_validation":final["zero_request_audit"],"positive_receipts":positive,"empty_receipts":empty,
            "new_api_http":result["actual_http"],"newly_verified_native_keys":len(confirmed),"independent_original_reads":len(ids)}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("stage",choices=("replay","final"))
    args=parser.parse_args()
    require(not os.environ.get("FINMIND_BACKER_TOKEN"),"P2_VERIFIER_MUST_HAVE_NO_PROVIDER_TOKEN")
    with recovery_policy():
        session=control.Control(Drive(token()))
        stage="verify_"+args.stage
        session.event(stage,"STARTED")
        name="P2_ZERO_REQUEST_INDEPENDENT_AUDIT.json" if args.stage=="replay" else "P2_FINAL_INDEPENDENT_AUDIT.json"
        ref=session.saved(control.REPLAY if args.stage=="replay" else control.FINAL)
        try:
            if session.saved(name):
                require(session.contents(session.saved(name))["input_manifest"]==ref,"P2_AUDIT_REPLAY_REF_CHANGED")
            else:
                result=(replay_review if args.stage=="replay" else final_review)(session,ref)
                record={"task_id":control.TASK,"pass":True,"execution":control.run_info(),"input_manifest":ref,"checks":result}
                session.save(name,record)
                print(json.dumps(result,ensure_ascii=False),flush=True)
        except Exception as err:
            session.event(stage,"FAILED",error=str(err) if str(err).startswith("P2_") else type(err).__name__)
            raise
        session.event(stage,"FINISHED")


if __name__=="__main__":
    main()
