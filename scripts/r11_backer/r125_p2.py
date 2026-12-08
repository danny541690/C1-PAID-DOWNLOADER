"""Immutable P2 replay, a sealed small B09 batch, and the single Master writer."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, time
import json
import os

from . import r125_controller as old, r125_index, r125_p2_replay as replay, r125_p2_rules as rules, r125_reconcile
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time
from .r122_repair import OLD_WORKFLOW
from .test_archive import GitHub
from .v24_account import inventory

TASK = "R12-5-P2-EVIDENCE-CLOSURE-01"
WORKFLOW = "r12-5-p2-evidence-closure.yml"
PHASE = "P2_EVIDENCE_CLOSURE"
PRIOR_SHA = "8197d12b489da3fd2954cb0ac355c0215e8c97254f7032b70d646c475c81dac8"
PRIOR_RUN = 47960264093
AUTH = "P2_PHASE_RELEASE.json"
REPLAY = "P2_ZERO_REQUEST_MANIFEST.json"
FINAL = "P2_FINAL_OUTPUT_MANIFEST.json"


class PhaseRuntime(old.Runner):
    task_id = TASK
    campaign = "R12_5_P2_NATIVE_EVIDENCE"


def run_info():
    return {"run":int(os.environ["GITHUB_RUN_ID"]),"attempt":int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "job":os.environ["GITHUB_JOB"],"code_sha":os.environ["R125P2_CODE"],"workflow_sha":os.environ["GITHUB_SHA"]}


class Control:
    def __init__(self, drive):
        self.drive = drive
        board, self.shared = roots(drive)
        self.parent = drive.child(board,"R12_5",folder=True)["id"]
        self.phase = drive.child(self.parent,PHASE,folder=True)["id"]
        self.event_dir = private_dir(drive,self.phase,"EXECUTION_EVENTS")
        self.outputs = private_dir(drive,self.phase,"IMMUTABLE_OUTPUTS")
        self.scans = private_dir(drive,self.phase,"B09_READBACK_CHECKPOINTS")
        self.auth_ref = old.ref(drive,drive.child(self.phase,AUTH)["id"])
        self.release = old.read(drive,self.auth_ref)
        self.refs = self.release["inputs"]
        effective_code=run_info()["code_sha"]
        if self.release["code_sha"]!=effective_code:
            name=f"P2_CONTINUATION_{effective_code}.json"
            change=old.read(drive,old.ref(drive,drive.child(self.phase,name)["id"]))
            require(change["task_id"]==TASK and change["base_release"]==self.auth_ref and change["previous_master"]==self.refs["master24"] and
                    change["code_sha"]==effective_code and change["budget"]==self.release["budget"] and
                    change["mode"]=="RESUME_WITH_IMMUTABLE_CHECKPOINTS_AND_UNCHANGED_AUTHORIZATION","P2_CONTINUATION_BINDING")
        self.baseline = old.read(drive,self.refs["r125_certificate"])
        anchor=old.read(drive,self.refs["master24"])
        self.m24=anchor
        parent=drive.meta(self.refs["master24"]["id"])["parents"][0]
        require(drive.child(drive.child(self.parent,"CONTROL",folder=True)["id"],"B00_MASTER",folder=True)["id"]==parent,
                "P2_MASTER_PARENT_CHANGED")
        self.master=DriveJournal(parent,drive.access)
        self.head=self.master.head()
        b=self.release["budget"]
        require(self.release["task_id"]==TASK and self.release["phase_folder"]==self.phase
                and self.release["authorized_scope"]=="USER_P2_BRONZE_DAILY_OR_LOWER_EXISTING_SCOPE" and
                0<=b["max_http_total"]<=3 and b["max_attempts_per_request"]==3 and b["max_distinct"]<=1,"P2_RELEASE_AUTHORIZATION")
        require(anchor["sequence"]==24 and self.refs["master24"]["sha256"]==PRIOR_SHA and
                self.baseline["run_id"]==PRIOR_RUN and self.baseline["master"]["sha256"]==PRIOR_SHA and
                anchor["state"]["terminal_fact"]["run"]==PRIOR_RUN,"P2_PRIOR_LIVE_CHAIN")
        index=old.read(drive,self.refs["r125_index"])
        require(index["master"]==self.baseline["master"] and index["build_commit"]==self.baseline["commit"] and
                old.read(drive,self.refs["r125_release"])["deploy_commit"]==self.baseline["commit"],"P2_INDEX_RELEASE_BINDING")
        if self.head!=anchor:
            stamp=self.head["state"].get("r125_p2",{})
            require(self.head["sequence"]==25 and self.head["previous"]==PRIOR_SHA and stamp.get("task_id")==TASK and
                    stamp.get("approved_sha256")==self.auth_ref["sha256"],"P2_OTHER_SUCCESSOR_IS_CURRENT")

    def saved(self, name, folder=None):
        return old.child_if_present(self.drive,folder or self.outputs,name)

    def save(self, name, obj, folder=None):
        return old.immutable(self.drive,folder or self.outputs,name,encode(obj),"application/json")

    def contents(self, ref):
        return old.read(self.drive,ref)

    def event(self, stage, disposition, **fields):
        env=run_info()
        name=f"{env['run']}_{env['attempt']}_{stage}_{disposition}.json"
        if self.saved(name,self.event_dir):
            return
        self.save(name,{"task_id":TASK,"stage":stage,"state":disposition,"identity":env,"at_taipei":taipei_time(),
                        "baseline":self.refs["master24"],"release":self.auth_ref}|fields,self.event_dir)

    def core(self):
        e=self.baseline["evidence"]
        cases=self.contents(e["cases"])
        begin=self.contents(e["b10"])
        require(len(cases)==len({x["case_id"] for x in cases})==602,"P2_INTAKE_ID_ROSTER")
        require(sum(x["case_closed"] for x in cases)==208,"P2_INTAKE_CASE_CLOSURES")
        return cases,begin


def publish_outputs(**flags):
    if path:=os.environ.get("GITHUB_OUTPUT"):
        with open(path,"a",encoding="utf-8") as fp:
            for name,value in flags.items():
                fp.write(f"{name}={value}\n")


def part_name(start,end):
    return f"P2_ORIGINAL_SCAN_{start:06d}_{end:06d}.json"


def scan(controller, tasks, recipes, *, limit_seconds=650):
    begun=monotonic()
    observations,statuses=[],[]
    offset=0
    while offset < len(tasks):
        end=min(offset+replay.CHUNK,len(tasks))
        name=part_name(offset,end)
        part=controller.saved(name,controller.scans)
        if not part:
            if monotonic()-begun>=limit_seconds:
                break
            entries=replay.scan_batch(controller.drive,tasks[offset:end],recipes)
            part=controller.save(name,{"from":offset,"through_exclusive":end,"entries":entries},controller.scans)
        result=controller.contents(part)
        require([t["receipt_id"] for t in tasks[offset:end]]==[r["receipt"]["receipt_id"] for r in result["entries"]]
                and (offset,end)==(result["from"],result["through_exclusive"]),"P2_SCAN_CURSOR_REPLAY_MISMATCH")
        observations.extend(result["entries"])
        statuses.append(part)
        offset=end
    return observations,statuses,offset


def counts(cases, scans):
    return {"case_count":len(cases),"prior_closed":sum(x["prior_closed"] for x in cases),"closed":sum(x["closed"] for x in cases),
            "transitions":dict(Counter(x["transition"] for x in cases)),"states":dict(Counter(x["state"] for x in cases)),
            "lanes":{lane:dict(Counter(x["state"] for x in cases if x["lane"]==lane)) for lane in (f"E{i:02d}" for i in range(1,9))},
            "scan_status":dict(Counter(x["status"] for x in scans))}


def source_matrix(books, judgements):
    uses=defaultdict(set)
    for item in judgements:
        for evidence in item["witness"].get("sources",()):
            uses[evidence["source_key"]].add(item["case_id"])
    by_source={key:[] for key in rules.SEVEN}
    supporting=[]
    for name,item in sorted(books.items()):
        source=item["source"]
        if source=="FinMind":
            source="FinMind Backer"
        ref=replay.evidence_ref(books,name)
        record={**ref,"linked_case_ids":sorted(uses[name]),"coverage_authority":"SCOPED_ONLY" if uses[name] else "CATALOGUED_REFERENCE"}
        if source in by_source:
            by_source[source].append(record)
        else:
            supporting.append(record)
    return {"sources":by_source,"supporting_sources":supporting,"upstream_rule":"MIRRORS_SHARE_ONE_UPSTREAM",
            "publication_revisions_required_for_value_and_PIT":True}


def make_decisions(cases, evidence):
    by_lane=defaultdict(list)
    for case in cases:
        by_lane[rules.typed_case(case)[0]].append(case)

    def run_lane(group):
        return [rules.adjudicate(x,evidence) for x in group]

    with ThreadPoolExecutor(max_workers=8) as pool:
        rows=[row for chunk in pool.map(run_lane,by_lane.values()) for row in chunk]
    by_id={row["case_id"]:row for row in rows}
    require(len(by_id)==len(rows)==len(cases)==602,"P2_ONE_CURRENT_DECISION_PER_CASE")
    return [by_id[x["case_id"]] for x in cases]


def preview(control):
    if control.head["sequence"]==25 or control.saved(REPLAY):
        publish_outputs(ready="true",followup="false",done=str(control.head["sequence"]==25).lower())
        return
    cases,b10=control.core()
    base=control.baseline["evidence"]
    books,matrix,axes,recipes,_=replay.official_originals(control.drive,control.refs,control.baseline)
    past=control.contents(control.refs["r124_downloads"])
    catalog=replay.read_catalog(control.drive,control.baseline,b10)
    roster=replay.candidate_reads(catalog,cases,past,matrix)
    require(len(roster)==len({r["receipt_id"] for r in roster}),"P2_SCAN_ROSTER_IDENTITY")
    roster_id=control.saved("P2_ORIGINAL_SCAN_ROSTER.json",control.scans) or control.save("P2_ORIGINAL_SCAN_ROSTER.json",roster,control.scans)
    require(control.contents(roster_id)==roster,"P2_IMMUTABLE_SCAN_ROSTER")
    observations,chunks,cursor=scan(control,roster,recipes)
    scan_stats={"eligible":len(roster),"scanned":cursor,"unreadable":sum(x["status"]=="UNREADABLE" for x in observations),"remaining":len(roster)-cursor}
    control.event("READBACK","CHECKPOINT",scan=scan_stats,chunks=chunks,scan_roster=roster_id)
    if cursor<len(roster):
        publish_outputs(ready="false",followup="true",done="false")
        return
    wide=control.contents(base["wide_complete_intervals"])["cases"]
    evidence={"wide":wide,"case_sources":replay.raw_scope_sources(books,matrix,cases,observations,recipes)} | replay.scope_calendar(books,axes,wide)
    decisions=make_decisions(cases,evidence)
    graph=rules.dependency_graph(decisions,recipes.values())
    require((graph["originally_open_direct"],graph["originally_open_shared"])==(393,1),"P2_PENDING_BASELINE_DEPENDENCIES")
    scope_needs=[]
    for case in decisions:
        s=rules.Scope(**case["scope"])
        if not case["closed"]:
            venue=case["witness"].get("market") or s.venue
            scope_needs.extend(rules.obligations(s,case["case_id"],[venue] if venue else []))
    policy=control.release["budget"]
    plan=replay.contract_windows(replay.canary_specs(books,observations,recipes),observations,{},policy["max_http_total"])
    allowed=[r for r in plan if r["admission"]=="DISPATCHABLE"]
    require(len(allowed)<=policy["max_distinct"] and sum(t["attempt_limit"] for t in allowed)<=policy["max_http_total"],"P2_API_FINITE_BUDGET")
    index=Counter(x["dataset"] for x in roster)
    audit_counts={**scan_stats,"per_risk":{ds:{"eligible":index[ds],"scanned":index[ds],"remaining":0,
                  "unreadable":sum(x["status"]=="UNREADABLE" and x["receipt"]["dataset"]==ds for x in observations)} for ds in sorted(rules.RISKS)}}
    package={"cases":decisions,"coverage":replay.rerun_b11(recipes,observations,matrix,books,graph,decisions),
             "sources":source_matrix(books,decisions),"dependency_graph":graph,"evidence_requirements":scope_needs,
             "scan_state":audit_counts,"delta_plan":{"budget":policy,"tasks":plan,"plan_sha256":replay.manifest_hash(plan),"new_paid_http_before_replay":0},
             "legacy_comparison":control.contents(control.refs["legacy_audit"]),"matched_witnesses":evidence,
             "baseline_ledger":{"total_receipts":sum(map(len,catalog.values())),"by_dataset":{n:len(rows) for n,rows in sorted(catalog.items())},
                                "all_original_bytes_unchanged_by_replay":True}}
    artifacts={name:control.save(f"P2_REPLAY_{name.upper()}.json",obj) for name,obj in package.items()}
    manifest={"task_id":TASK,"state":"ZERO_PAID_REPLAY_READY","rule":rules.RULE,"execution":run_info(),"baseline":control.refs["master24"],
              "approval":control.auth_ref,"artifacts":artifacts,"scan_parts":chunks,"scan_roster":roster_id,"counts":counts(decisions,observations)}
    control.save(REPLAY,manifest)
    publish_outputs(ready="true",followup="false",done="false")
    print(json.dumps({"replay":manifest["counts"],"scan":scan_stats,"plan_requests":len(allowed)},ensure_ascii=False),flush=True)


def canary(control):
    if control.saved(FINAL):
        publish_outputs(ready="true",retry="false")
        return
    replay_ref=control.saved(REPLAY)
    replay_audit=control.saved("P2_ZERO_REQUEST_INDEPENDENT_AUDIT.json")
    audit=control.contents(replay_audit)
    require(audit["pass"] and audit["input_manifest"]==replay_ref and audit["execution"]["job"]!="incremental","P2_PREFLIGHT_AUDIT_REQUIRED")
    manifest=control.contents(replay_ref)
    plan_ref=manifest["artifacts"]["delta_plan"]
    plan=control.contents(plan_ref)
    allowed=[t for t in plan["tasks"] if t["admission"]=="DISPATCHABLE"]
    cap=control.release["budget"]
    require(cap==plan["budget"] and plan["plan_sha256"]==replay.manifest_hash(plan["tasks"]) and len(allowed)<=cap["max_distinct"],"P2_CANARY_MANIFEST_PIN")
    stage={"actual_http":0,"uncertain_attempts":0,"bronze_receipts":0,"reused_receipts":0,"observations":[],"state":"NOT_REQUIRED"}
    if allowed and time()<=cap["deadline_epoch"]:
        github=GitHub()
        freeze=(OLD_WORKFLOW,old.WORKFLOW)
        require(all(github.json(f"/actions/workflows/{name}")["state"]=="disabled_manually" for name in freeze),"P2_LEGACY_WORKFLOW_ISOLATION")
        peers=inventory(argparse.Namespace(run=run_info()["run"]),broker_workflow=WORKFLOW,entry_module="r125_p2")
        require(not [x for x in peers["active_peer_runs"] if x["status"]=="in_progress"],"P2_COMPETING_AUTHORIZED_PROVIDER_CONTROLLER")
        r125=control.contents(control.refs["r125_release"])
        prior=control.contents(r125["inputs"]["r124_original_approval"])
        anchor={key:control.contents(prior["inputs"][key]) for key in ("base","delta","r122_checkpoint","r123_master","checkpoint")}
        board,_=roots(control.drive)
        indexes=[]
        for folder in ("R12_3","R12_4","R12_5"):
            location=control.drive.child(board,folder,folder=True)["id"]
            indexes.append(control.drive.child(control.drive.child(location,"CONTROL",folder=True)["id"],"VERIFIED_REQUEST_INDEX",folder=True)["id"])
        rec=PhaseRuntime(control.drive,control.phase,prior,control.auth_ref["sha256"],control.auth_ref["id"],anchor,
                         extra_indexes=indexes,checkpoint_folder="B09_BATCH_COMMIT_CHECKPOINTS")
        recipes={x["dataset"]:x for x in control.contents(prior["inputs"]["shards"])["rows"]}
        windows=[]
        for row in allowed:
            request=r125_reconcile.candidate(row["dataset"],row["symbol"],row["start"],row["end"],row["missing_keys"],
                                             row["source_ref"]["source_key"],"E01","repair")
            require(row["parameters"]=={"dataset":row["dataset"],"start_date":row["start"],"end_date":row["end"]} and
                    row["attempt_limit"]==cap["max_attempts_per_request"],"P2_EXACT_CANARY_COMPILATION")
            windows.append(r125_reconcile.special_compile(request,recipes,plan_ref))
        progress=rec.on_batch("P2_FINITE_DELTA_1",windows,bounded_policy={"seconds":min(100,max(1,int(cap["deadline_epoch"]-time()))),
                                                                        "attempts":cap["max_attempts_per_request"]})
        require(progress.get("actual_http",0)+progress.get("uncertain_attempts",0)<=cap["max_http_total"],"P2_HTTP_BUDGET_EXCEEDED")
        stage |= progress
        if stage.get("wait") and stage["wait"] in {"WAIT_PROVIDER","RUNNING_REPAIR","WAIT_CAPACITY"}:
            control.event("CANARY","WAITING",batch=stage)
            publish_outputs(ready="false",retry="true")
            return
        stage["state"]="TECHNICAL_BLOCKED" if stage.get("wait") else "B10_BATCH_COMPLETE"
    elif allowed:
        stage["state"]="STOPPED_BY_BUDGET"
        stage["reason"]="SEALED_P2_DEADLINE"
    stage["positive_receipts"]=sum(row.get("row_count",0)>0 and not row.get("reused_prior_receipt") for row in stage["observations"])
    stage["empty_receipts"]=sum(row.get("row_count")==0 and not row.get("reused_prior_receipt") for row in stage["observations"])
    stage["repaired_keys"]=[[o["dataset"],*k] for o in stage["observations"] for k in o["truth_keys"] if o.get("receipt_id")]
    b09=control.save("P2_INCREMENTAL_DELTA_AND_B10.json", stage)
    coverage=control.contents(manifest["artifacts"]["coverage"])
    by_dataset={row["dataset"]:row for row in coverage}
    for row in allowed:
        ds=row["dataset"]
        a={tuple(k) for k in row["expected_keys"]}
        c={tuple(k[1:]) for k in stage["repaired_keys"] if k[0]==ds}
        by_dataset[ds]["partitions"].append({"scope":"P2_INCREMENTAL_WITNESS", "from":row["start"],"through":row["end"],
            "certificate":"MATCHED_SCOPED_NATIVE_KEYS" if a and a<=c else "NO_CONFIRMED_BACKER_COVERAGE",
            "sets":rules.coverage_set(a,c,c,set(),a_complete=True),"source":row["source_ref"]})
    b11=control.save("P2_FINAL_B11_CERTIFICATION.json",coverage)
    control.save(FINAL,{"task_id":TASK,"state":"READY_FOR_INDEPENDENT_AUDIT","execution":run_info(),
                        "baseline":control.refs["master24"],"approval":control.auth_ref,"zero_request_replay":replay_ref,
                        "zero_request_audit":replay_audit,"delta_and_b10":b09,"coverage_after_delta":b11})
    publish_outputs(ready="true",retry="false")


def commit(control):
    ref=control.saved(FINAL)
    auditor=control.saved("P2_FINAL_INDEPENDENT_AUDIT.json")
    verdict=control.contents(auditor)
    require(verdict["pass"] and verdict["input_manifest"]==ref and verdict["execution"]["job"]=="verify_final",
            "P2_FINAL_INDEPENDENT_AUDIT_REQUIRED")
    result=control.contents(ref)
    document=control.contents(result["zero_request_replay"])
    stage=control.contents(result["delta_and_b10"])
    qualified=document["counts"]
    state={"task_id":TASK,"status":"COMPLETE_WITH_EVIDENCE_GAPS" if qualified["closed"]<qualified["case_count"] else "EVIDENCE_CLOSURE_COMPLETE",
           "approved_sha256":control.auth_ref["sha256"],"immutable_manifest":ref,"independent_audit":auditor,
           "previous_master":control.refs["master24"],"committed_by":run_info(),"counts":qualified,"delta_summary":stage}
    if control.head["sequence"]==24:
        current=control.master.append_and_load(control.head,control.head["state"]|{"r125_p2":state})
        require(current["state"]["r125_p2"]==state,"P2_MASTER_OTHER_WRITER")
    else:
        current=control.head
        state=current["state"]["r125_p2"]
        require(state["immutable_manifest"]==ref and state["independent_audit"]==auditor,"P2_COMMITTED_SUCCESSOR_DIFFERENT")
    fd=control.drive.child(control.master.parent,control.master.name(25))["id"]
    new_master=old.ref(control.drive,fd)
    require(fd==control.m24["next_id"] and current["previous"]==PRIOR_SHA,"P2_SUCCESSOR_RESERVED_ID_AND_HASH")
    outer={"task_id":TASK,"master":new_master|{"sequence":25},"previous":control.refs["master24"],
           "manifest":ref,"audit":auditor,"workspace":control.phase,"workflow":WORKFLOW,"state":state["status"],
           "execution":state["committed_by"],"artifacts":document["artifacts"]|{"final_coverage":result["coverage_after_delta"]},
           "delta_and_b10":result["delta_and_b10"],"counts":qualified}
    control.save("P2_RESULTS_INDEX.json",outer,control.phase)
    publish_outputs(terminal="true")
    print(json.dumps({"master_sequence":25,"status":state["status"],"counts":qualified,
                      "http":stage["actual_http"],"positive":stage["positive_receipts"],"empty":stage["empty_receipts"]}),flush=True)


def handover(control):
    index=control.saved("P2_RESULTS_INDEX.json",control.phase)
    if index:
        digest_master=control.contents(index)["master"]
        control.save("HANDOVER_R12_5_P2_EVIDENCE_CLOSURE_M25.json",{"task_id":TASK,"record_type":"EVIDENCE","results":index,
                    "master":digest_master,"execution":run_info(),"scope":"BRONZE_ONLY","governance":"D-006","backer_http_in_h_job":0},control.shared)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("stage",choices=("replay","incremental","commit","handover"))
    args=parser.parse_args()
    with recovery_policy():
        control=Control(Drive(token()))
        control.event(args.stage,"STARTED")
        try:
            {"replay":preview,"incremental":canary,"commit":commit,"handover":handover}[args.stage](control)
        except Exception as error:
            code=str(error) if isinstance(error,ValueError) and str(error).replace("_","").isalnum() else type(error).__name__
            control.event(args.stage,"FAILED",error=code)
            raise
        else:
            control.event(args.stage,"FINISHED")


if __name__ == "__main__":
    main()
