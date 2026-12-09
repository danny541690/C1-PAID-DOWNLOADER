"""R12.3 audit, durable qualification, gap recovery and private reconciliation."""

import argparse
from collections import Counter, defaultdict
from io import BytesIO
import gzip
import json
import os
from pathlib import Path
from time import time, sleep
from zipfile import ZipFile

from . import autonomous_quota, bronze_ledgers, bulk_batch, rc_pipeline, rd_quota, r123_requests, r123_scope
from .bronze_capture import POLICY
from .cross_run_ledger import DriveJournal
from .drive_pilot import ROOT, find, token
from .drive_retry import recovery_policy
from .executable_manifest_v26 import exact_query_key
from .full_release_evidence import Sealed
from .integration_pilot import digest, encode
from .live_bronze_admission import advance, fetch_native_payload
from .live_recovery_canary import month_folder, read_json_file, write_json
from .r122_drive_archive import private_dir
from .r122_intake import Drive, STATE, VERIFIED, require, roots, taipei_time
from .r122_repair import OLD_WORKFLOW
from .r122_verify import read_capture
from .release_probes import Task
from .test_archive import GitHub
from .v24_account import inventory
from .v25_account import FinMindTransport
from .v26_capacity import CapacityGuard, observed_drive

APPROVAL_NAME = "R12_3_APPROVAL_"
SPEC = "R12_3_BRONZE_EXCEPTION_CLOSURE_PLAN_V1_0.md"
TASK = r123_scope.TASK
CAMPAIGN = "R12_3_BRONZE_EXCEPTION_CLOSURE"
RESULT = "R12_3_EXECUTION_REPORT.json"
WORKFLOW = "r12-3-bronze-exception.yml"


def stable_json(value):
    return json.loads(encode(value))


def checked(drive, ref):
    require(drive.meta(ref["id"])["shared"] is False, "R123_PRIVATE_ROLE")
    return drive.checked(ref["id"],ref["sha256"],ref["size"])


def check_provider_isolation(run, *, broker_workflow=WORKFLOW, entry_module="r123_runtime"):
    github = GitHub()
    workflow = github.json(f"/actions/workflows/{OLD_WORKFLOW}")
    require(workflow["state"] == "disabled_manually", "R123_OLD_WORKFLOW_MUST_REMAIN_FROZEN")
    old_runs = github.json(f"/actions/workflows/{OLD_WORKFLOW}/runs?per_page=10")["workflow_runs"]
    require(all(x["status"] == "completed" for x in old_runs), "R123_OLD_WORKFLOW_ACTIVE")
    reviewed = inventory(argparse.Namespace(run=run), broker_workflow=broker_workflow, entry_module=entry_module)
    require(not reviewed["active_peer_runs"], "R123_COMPETING_BACKER_RUN_ACTIVE")
    return {"id": workflow["id"], "state": workflow["state"], "latest_run": old_runs[0]["id"],
            "known_consumer_workflows": reviewed["same_repository_secret_workflows"],
            "branches_checked": reviewed["branches_checked"], "inventory_sha256": reviewed["snapshot_sha256"]}


def read_authorization(drive, workspace, revision):
    parent, shared = roots(drive)
    require(drive.child(parent,"R12_3",folder=True)["id"]==workspace, "R123_WORKSPACE_ID")
    ref=drive.child(workspace,f"{APPROVAL_NAME}{revision}.json")
    raw=drive.raw(ref["id"])
    a=json.loads(raw)
    spec=drive.child(parent,SPEC)
    require(a["task_id"]==TASK and a["deploy_commit"]==revision and a["authorized_by"]=="USER_EXPLICIT_R12_3_APPROVAL", "R123_APPROVAL_VERSION")
    require(a["spec_sha256"]==r123_scope.SPEC_SHA==digest(drive.raw(spec["id"])) and a["spec_file_id"]==spec["id"],
            "R123_APPROVAL_SPEC")
    require(a["mode"]=="BRONZE_EXCEPTION_ONLY" and a["maximum_candidate_requests"]==r123_requests.MAX_REQUESTS,
            "R123_AUTHORIZATION_SCOPE")
    source=a["inputs"]
    bound={}
    for role in ("base","delta","checkpoint"):
        current=checked(drive,source[role])
        ref_meta=drive.meta(source[role]["id"])
        prior=DriveJournal(ref_meta["parents"][0],drive.access).head()
        require(current==prior, "R123_ACTIVE_MASTER_ADVANCED")
        bound[role]=current
    original=bound["base"]
    require(original["sequence"]==517 and not original["state"][STATE]["active"] and bound["delta"]["sequence"]==1 and
            bound["delta"]["state"]["final_checkpoint"]["sequence"]==bound["checkpoint"]["sequence"]==180 and
            bound["delta"]["state"]["final_checkpoint"]["sha256"]==source["checkpoint"]["sha256"],
            "R123_BASELINE_ACTIVITY")
    handover=checked(drive,source["handover"])
    require(handover["stage"]=="FINAL_RECONCILIATION" and handover["evidence"]["incremental_master"]["file_id"]==source["delta"]["id"] and
            handover["evidence"]["actual_backer_http_requests"]==73 and handover["evidence"]["legacy_repairs_verified"]==51,
            "R123_R12_2_CLOSEOUT")
    return a,digest(raw),ref["id"],bound


def read_public(drive, approval):
    inputs=approval["inputs"]
    pub=checked(drive,inputs["public"])
    snap=inputs["public_archive"]
    raw=drive.raw(snap["id"],snap["size"])
    require(pub["scope"]==TASK and digest(raw)==snap["sha256"]==pub["source_archive_sha256"],"R123_SOURCE_ARCHIVE")
    with ZipFile(BytesIO(raw)) as package:
        require(set(package.namelist())==set(pub["public_sources"]),"R123_PUBLIC_SOURCE_FILE_SET")
        for name, source in pub["public_sources"].items():
            info=package.getinfo(name)
            require(info.file_size==source["size"]<=16*1024*1024 and digest(package.read(info))==source["sha256"],
                    "R123_PUBLIC_SOURCE_MEMBER_SHA")
    return pub


def source_cases(drive, approval, raw_history):
    sources=approval["inputs"]
    raw_empty=drive.raw(sources["empties"]["id"],sources["empties"]["size"])
    require(digest(raw_empty)==sources["empties"]["sha256"],"R123_EMPTY_CLASSIFICATION_SHA")
    empty=[json.loads(line) for line in gzip.decompress(raw_empty).splitlines()]
    require(len(empty)==2713,"R123_ARCHIVED_EMPTY_DENOMINATOR")
    return r123_scope.cases(empty,raw_history)


def source_receipts(drive, approval):
    ref=approval["inputs"]["request_ledger"]
    raw=drive.raw(ref["id"],ref["size"])
    require(digest(raw)==ref["sha256"],"R123_FROZEN_RECEIPT_SOURCE")
    with gzip.GzipFile(fileobj=BytesIO(raw)) as stream:
        yield from map(json.loads,stream)


def batch_progress(name, directory, record):
    tasks = record["state"]["tasks"]
    events = record["state"]["events"]
    return {"name": name, "directory": directory, "checkpoint_sequence": record["sequence"],
            "checkpoint_sha256": digest(encode(record)), "states": dict(Counter(x["status"] for x in tasks.values())),
            "actual_http": sum(x.get("source_disposition")=="HTTP_ATTEMPT" and not x["unconfirmed"] for x in events),
            "uncertain_attempts": sum(bool(x["unconfirmed"]) for x in events), "journal_events": len(events)}


class Runtime:
    campaign = CAMPAIGN
    task_id = TASK
    native_keys = staticmethod(r123_requests.keyset)
    bound_rows = staticmethod(r123_requests.exact_bound_rows)

    def __init__(self, drive, workspace, release, release_sha, release_id, baseline, *, extra_indexes=(),
                 checkpoint_folder="B00_MASTER"):
        self.drive,self.release,self.release_sha,self.release_id=drive,release,release_sha,release_id
        self.access=drive.access
        self.run=int(os.environ["GITHUB_RUN_ID"])
        self.attempt=int(os.environ["GITHUB_RUN_ATTEMPT"])
        self.store=private_dir(drive,workspace,"CONTROL")
        self.batch_dir=private_dir(drive,self.store,"BATCHES")
        self.index=private_dir(drive,self.store,"VERIFIED_REQUEST_INDEX")
        self.master=DriveJournal(private_dir(drive,self.store,checkpoint_folder),self.access)
        self.baseline=baseline
        self.bronze=drive.child(ROOT,"20_BRONZE",folder=True)["id"]
        shared=Sealed(self.access).account_folder()
        require(shared==release["shared_b00_folder_id"],"R123_SHARED_ACCOUNT")
        self.account=DriveJournal(shared,self.access)
        old=baseline["base"]["state"][STATE]["last_batch"]["folder_id"]
        old_release=drive.meta(old)["parents"][0]
        self.old_index=drive.child(old_release,"VERIFIED_REQUEST_INDEX",folder=True)["id"]
        delta_master_parent=drive.meta(release["inputs"]["delta"]["id"])["parents"][0]
        delta_root=drive.meta(delta_master_parent)["parents"][0]
        self.delta_index=drive.child(delta_root,"VERIFIED_REQUEST_INDEX",folder=True)["id"]
        self.reuse_indexes=(self.old_index,self.delta_index,*extra_indexes,self.index)
        self.master.initialize({"task_id":self.task_id,"release_sha256":release_sha,
                               "prior_master":release["inputs"].get("r123_master",release["inputs"]["delta"]),
                               "prior_checkpoint":release["inputs"]["checkpoint"],"batches":{}})
        require(self.master.head()["state"]["release_sha256"]==release_sha,"R123_RELEASE_ALREADY_BOUND")

    def destination(self,item,access,*,create):
        return month_folder(self.bronze,Task(item["dataset"],item["start"],item["end"]),access,create=create)

    def on_batch(self,name,windows,*, bounded_policy=None):
        directory=private_dir(self.drive,self.batch_dir,name)
        stage=private_dir(self.drive,directory,"STAGING")
        journal=DriveJournal(private_dir(self.drive,directory,"EXECUTION"),self.access)
        binding={"campaign":self.campaign,"release_sha256":self.release_sha,"batch_label":name,
                 "request_ids":[x["request_id"] for x in windows]}
        capacity=CapacityGuard(lambda:observed_drive(self.access))
        if find(directory,"BATCH_PLAN.json",self.access):
            batch=read_json_file(directory,"BATCH_PLAN.json",self.access)
        else:
            if not capacity.check(0,8*1024*1024,new_batch=True)["can_admit"]:
                return {"name": name, "wait": "WAIT_CAPACITY", "directory": directory}
            require(len(windows)==len({exact_query_key(x["parameters"]) for x in windows}),"R123_DUPLICATE_NEW_QUERY")
            existing = {}
            for item in windows:
                for index in self.reuse_indexes:
                    if receipt := bronze_ledgers.known_capture(index,item,self.access):
                        existing[item["request_id"]] = {"item": item, "receipt": receipt, "index": index}
                        break
            fresh = [item for item in windows if item["request_id"] not in existing]
            batch=bulk_batch.prepare_windows(binding,fresh,journal,self.access,stage,self.destination,
                                             capture=True,durable_uploads=True) | binding | {
                "queue":name,"batch_number":int(name.split("_")[-1]),"created_at":int(time()),
                "capture_policy":POLICY,"rd_policy":{"initial_circuit":{},"engine":self.campaign},"existing":existing}
            batch=stable_json(batch)
            write_json(directory,"BATCH_PLAN.json",batch,self.access)
        require(all(batch[k]==v for k,v in binding.items()),"R123_BATCH_PINNED_REQUESTS")
        if journal.head() is None:
            first=bulk_batch.initial(batch)|{"rd_circuit":{}}
            for task in first["tasks"].values():
                task["ready_at"]=batch["created_at"]
            journal.initialize(first)
        record=journal.head()
        for tick in range(1 if bounded_policy else 3):
            if all(t["status"] in bronze_ledgers.TERMINAL for t in record["state"]["tasks"].values()):
                break
            prior=autonomous_quota.open_book(self.account,parallel=True)
            book=prior[1]
            if book["auth_hold"]:
                return batch_progress(name,directory,record) | {"wait":"STOP_AUTH"}
            if book["paused"]>int(time()*1000):
                due=book["paused"]/1000-time()
                if bounded_policy or not(0<due<=3605) or tick==2:
                    return batch_progress(name,directory,record) | {"wait":"WAIT_PROVIDER","next_retry_epoch":book["paused"]/1000}
                while (left:=book["paused"]/1000-time())>0:
                    sleep(min(60,left))
                prior=autonomous_quota.open_book(self.account,parallel=True)
            broker=rd_quota.AccountBroker(self.account,f"{self.run}:{self.attempt}:{self.campaign}",current_view=prior,coalesce=True)
            broker.acquire()
            try:
                transport=FinMindTransport(broker,os.environ["FINMIND_BACKER_TOKEN"],preflight=False,payload=fetch_native_payload)
                limits={"seconds":35*60}
                if bounded_policy:
                    limits={"seconds":bounded_policy["seconds"],"attempt_limit":bounded_policy["attempts"],"yield_on_retry":True}
                    if "source_workers" in bounded_policy:
                        workers=bounded_policy["source_workers"]
                        require(type(workers) is int and 1<=workers<=6,"BOUNDED_SOURCE_WORKER_LIMIT")
                        limits["max_workers"]=workers
                record=rc_pipeline.dispatch(batch,record,journal,self.access,self.run,transport,capacity,self.destination,
                                            prior_book=prior[1],repair_only=True,**limits)
            finally:
                broker.close()
            if (record["state"].get("capacity_guard") or {}).get("can_admit") is False:
                return batch_progress(name,directory,record) | {"wait":"WAIT_CAPACITY"}
        progress = batch_progress(name,directory,record)
        if not all(k in bronze_ledgers.TERMINAL for k in progress["states"]):
            pending_due=min((rc_pipeline.due(task) for task in record["state"]["tasks"].values()
                             if task["status"] not in bronze_ledgers.TERMINAL),default=0)
            return progress | {"wait":"RUNNING_REPAIR","next_retry_epoch":pending_due} if bounded_policy else progress|{"wait":"RUNNING_REPAIR"}
        cp_sha=digest(encode(record))
        number=self.master.head()["sequence"]
        if find(directory,"B10_RECEIPTS.json",self.access):
            summary=read_json_file(directory,"B10_RECEIPTS.json",self.access)
            require(summary["checkpoint_sha256"]==cp_sha,"R123_ACCEPT_RESUME_WITNESS")
        else:
            summary=bronze_ledgers.summarize(batch,record,directory,self.index,self.access,master_sequence=number+1)
            summary=stable_json(summary|{"checkpoint_sha256":cp_sha,"task_id":self.task_id})
            write_json(directory,"B10_RECEIPTS.json",summary,self.access)
        completed=progress | {"b10":self.drive.child(directory,"B10_RECEIPTS.json")["id"],
                              "bronze_receipts":len(summary["receipts"]),"reused_receipts":len(batch["existing"])}
        observations=[]
        for item in batch["items"] + [value["item"] for value in batch["existing"].values()]:
            row=item["r123_candidate"]
            key=item["task_id"]
            reused = batch["existing"].get(key)
            receipt=reused["receipt"] if reused else summary["receipts"].get(key)
            wanted={tuple(pair) for pair in row["expected_keys"]}
            if not receipt:
                task=record["state"]["tasks"][key]
                observations.append(row|{"request_id":key,"outcome":"DOWNLOAD_ERROR","reason":task.get("reason"),
                                        "truth_keys":[]})
                continue
            native=read_capture(self.drive,{"receipt":receipt})
            actual_keys=self.native_keys(native,row["dataset"],row["symbol"])
            bound=self.bound_rows(native,item)
            covered=sorted(wanted&actual_keys)
            success=bound and (not wanted or wanted <= actual_keys)
            proof="PROBE_CONFIRMED" if row["phase"]=="probe" else "BRONZE_COVERAGE_CONFIRMED"
            if not success:proof="CAPTURED_WITH_PROVIDER_COVERAGE_GAP"
            observations.append(row|{"request_id":key,"receipt_id":receipt["receipt_id"],"file_id":receipt["file_id"],
                "outcome":proof,"row_count":len(native),"bounds_verified_for_coverage":bound,
                "truth_keys":covered if bound else [],"new_actual_days":sorted({x[0] for x in actual_keys}) if bound else [],
                "raw_sha256":receipt["proof"]["raw_sha"],"packed_sha256":receipt["proof"]["packed_sha"],
                "coverage_ids":item["coverage"]["coverage_ids"],"reused_prior_receipt":bool(reused),
                "existing_request_id":receipt["request_id"] if reused else None})
        current=self.master.head()
        if name not in current["state"]["batches"]:
            advance(self.master,current,batches=current["state"]["batches"]|{name:stable_json(completed)})
        return stable_json(completed|{"observations":observations})


def execute(drive,work,approved,approved_sha,approval_id,baseline,local_output):
    hist=checked(drive,approved["inputs"]["history"])
    public=read_public(drive,approved)
    boundary=checked(drive,approved["inputs"]["boundary"])
    shards=checked(drive,approved["inputs"]["shards"])
    queue=source_cases(drive,approved,hist)
    decisions, synopsis=r123_scope.assess(queue,public,boundary,shards,source_receipts(drive,approved))
    choices=r123_requests.candidates(public,decisions)
    compiled={row["dataset"]:row for row in shards["rows"]}
    source_ref=approved["inputs"]["public"]|{"file_id":approved["inputs"]["public"]["id"]}
    batches_directory=private_dir(drive,work,"RUN_EVIDENCE")
    name=f"{os.environ['GITHUB_RUN_ID']}_{os.environ['GITHUB_RUN_ATTEMPT']}"
    dest=private_dir(drive,batches_directory,name)
    write_json(dest,"R123_INPUT_AND_CASES.json",stable_json({"task_id":TASK,"spec_sha256":r123_scope.SPEC_SHA,
              "approval_id":approval_id,"approver":"USER_EXPLICIT_R12_3_APPROVAL","approval_sha256":approved_sha,
              "public_ref":approved["inputs"]["public"],"documents_location_erratum":approved["documents_location_erratum"],
              "summary":synopsis,"cases":decisions,"planned_physical_requests":choices}),drive.access)
    isolation=check_provider_isolation(int(os.environ["GITHUB_RUN_ID"]))
    if choices:
        runtime=Runtime(drive,work,approved,approved_sha,approval_id,baseline)
        probes=[row for row in choices if row["phase"]=="probe"]
        batches=[]
        if probes:
            qual=runtime.on_batch("QUALIFICATION_0",[r123_requests.compile_item(row,compiled[row["dataset"]],source_ref) for row in probes])
            batches.append(qual)
        else:
            qual={"observations":[]}
        observations=qual.get("observations",[])
        eligible=r123_requests.repair_ready(choices,observations)
        for number,i in enumerate(range(0,len(eligible),72),1):
            if qual.get("wait") in {"WAIT_CAPACITY","WAIT_PROVIDER","STOP_AUTH"}:
                break
            windows=[r123_requests.compile_item(row,compiled[row["dataset"]],source_ref) for row in eligible[i:i+72]]
            stage=runtime.on_batch(f"GAP_RECOVERY_{number}",windows)
            batches.append(stage)
            if stage.get("wait"):
                break
        quota,view,_=autonomous_quota.open_book(runtime.account,parallel=True)
        claims={"folder_id":runtime.account.parent,"sequence":quota["sequence"],"sha256":digest(encode(quota)),
                "hourly_limit":view["limit"],"lease_released":view["lease"] is None}
    else:
        runtime=None
        batches,eligible=[],[]
        claims={}
    return publish_final(drive,dest,local_output,approved_sha,decisions,synopsis,batches,choices,eligible,claims,isolation,runtime)


def reconcile_cases(decisions, observations):
    fixed = defaultdict(set)
    weight_probe_days = defaultdict(set)
    for item in observations:
        for key in item["case_ids"]:
            fixed[key].update(tuple(pair) for pair in item["truth_keys"])
            if item["dataset"]==r123_scope.WEIGHTS and item["outcome"]=="PROBE_CONFIRMED":
                weight_probe_days[key].update(item["new_actual_days"])
    result=[]
    for row in decisions:
        ref=fixed[row["case_id"]]
        low,high=(row.get("query",{}).get("start_date"),row.get("query",{}).get("end_date"))
        if low and high:
            ref={key for key in ref if low<=key[0]<=high}
        observed=sorted({k[0] for k in ref})
        source=row["evidence"]
        if row["r123_state"]=="OFFICIAL_LENDING_OBSERVATION_REQUIRES_PROVIDER_CHECK":
            if row["query"]["start_date"] in observed:
                row|={"case_closed":True,"r123_state":"LENDING_ORIGINAL_RECOVERED_B10"}
        elif row["r123_state"]=="OFFICIAL_RATE_CHANGE_PROVIDER_COVERAGE_PENDING":
            if set(source["rate_change_days"])<=set(observed):
                row|={"case_closed":True,"r123_state":"BIS_RATE_EVENT_DATES_RECOVERED_B10"}
        elif (row["r123_state"]=="WEIGHT_RANGE_QUERY_REQUIRES_PROVIDER_CHECK" and weight_probe_days[row["case_id"]]
              and weight_probe_days[row["case_id"]] <= set(observed)):
            row|={"case_closed":True,"r123_state":"WEIGHT_PUBLISHED_SNAPSHOT_RECOVERED_B10"}
        result.append(row|{"r123_recovered_witness_days":observed})
    return result


def publish_final(drive,dest,local,release_sha,decisions,synopsis,batches,choices,eligible,claims,isolation,runtime):
    obs=[x for batch in batches for x in batch.get("observations",())]
    reconciled=reconcile_cases(decisions,obs)
    gaps=defaultdict(set)
    prior=defaultdict(set)
    covered=defaultdict(set)
    for item in choices:
        dataset=item["dataset"]
        if dataset in r123_scope.SETTLEMENT:
            gaps[dataset].update(tuple(x) for x in item["expected_keys"])
            prior[dataset].update(tuple(x) for x in item["already_credited"])
    for x in obs:
        covered[x["dataset"]].update(tuple(a) for a in x["truth_keys"])
    settlements={}
    for dataset,wanted in gaps.items():
        recovered=wanted&covered[dataset]
        settlements[dataset]={"confirmed_missing_before":len(wanted),"existing_keys_readback":len(prior[dataset]),
                              "new_official_keys_witnessed":len(recovered),"unresolved_official_keys":sorted(wanted-recovered),
                              "scope_product":r123_scope.SETTLEMENT[dataset]}
    waits=[x["wait"] for x in batches if x.get("wait")]
    unresolved=sum(not row["case_closed"] for row in reconciled)
    result={"task_id":TASK,"spec_sha256":r123_scope.SPEC_SHA,"release_sha256":release_sha,
          "run_id":int(os.environ["GITHUB_RUN_ID"]),"attempt":int(os.environ["GITHUB_RUN_ATTEMPT"]),
          "commit":os.environ["GITHUB_SHA"],"date_taipei":taipei_time(),"private_run_folder_id":dest,
          "baseline_bronze_receipts":123862,"baseline":synopsis,"settlements":settlements,
          "case_state_counts":dict(Counter(x["r123_state"] for x in reconciled)),"unresolved_cases":unresolved,
          "classified_cases":len(reconciled),"evidence_closed_cases":len(reconciled)-unresolved,
          "candidate_queries":len(choices),"eligible_after_qualification":len(eligible),"dispatch_batches":batches,
          "actual_http_requests":sum(x.get("actual_http",0) for x in batches),
          "uncertain_requests":sum(x.get("uncertain_attempts",0) for x in batches),
          "new_bronze_receipts":sum(x.get("bronze_receipts",0) for x in batches),
          "reused_receipts":sum(x.get("reused_receipts",0) for x in batches),"b00":claims,"isolation":isolation,
          "historical_native_denominator":None,"state":waits[0] if waits else r123_scope.OPEN if unresolved else r123_scope.BRONZE_COMPLETE}
    if runtime:
        master=runtime.master.head()
        if not waits and not master["state"].get("closeout"):
            closeout={k:result[k] for k in ("state","run_id","commit","classified_cases","unresolved_cases","new_bronze_receipts","actual_http_requests")}
            master=advance(runtime.master,master,closeout=closeout)
        result["master"]={"file_id":drive.child(runtime.master.parent,runtime.master.name(master["sequence"]))["id"],
                           "sequence":master["sequence"],"sha256":digest(encode(master))}
    results={"R123_CASE_DISPOSITIONS.json":reconciled,"R123_OBSERVATIONS_AND_RECEIPTS.json":obs,RESULT:result}
    for name,obj in results.items():
        fid=write_json(dest,name,stable_json(obj),drive.access)
        require(digest(drive.raw(fid))==digest(encode(obj)), "R123_REPORT_READBACK")
    local.write_bytes(encode(result))
    return result


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("--output",type=Path)
    cli.add_argument("--handover",action="store_true")
    args=cli.parse_args()
    if args.handover == bool(args.output):
        cli.error("choose either --handover or --output")
    drive=Drive(token())
    with recovery_policy():
        parent,shared=roots(drive)
        work=drive.child(parent,"R12_3",folder=True)["id"]
        if args.handover:
            spec=drive.child(parent,SPEC)
            require(digest(drive.raw(spec["id"]))==r123_scope.SPEC_SHA,"R123_HANDOVER_SPEC")
            run,attempt=os.environ["GITHUB_RUN_ID"],os.environ["GITHUB_RUN_ATTEMPT"]
            event={"task_id":TASK,"stage":"EXECUTION_STARTED","time_taipei":taipei_time(),"workspace_id":work,
                   "spec_sha256":r123_scope.SPEC_SHA,"commit":os.environ["GITHUB_SHA"],"run_id":int(run),"attempt":int(attempt),
                   "backer_http_requests":0,"scope":"BRONZE_EXCEPTION_ONLY"}
            fid=write_json(shared,f"HANDOVER_R12_3_START_{run}_{attempt}.json",event,drive.access)
            require(digest(drive.raw(fid))==digest(encode(event)),"R123_HANDOVER_READBACK")
            print("R12.3 H handover verified")
            return
        a,sha,fid,baseline=read_authorization(drive,work,os.environ["GITHUB_SHA"])
        report=execute(drive,work,a,sha,fid,baseline,args.output)
    print(json.dumps({k:report[k] for k in ("state","classified_cases","unresolved_cases","actual_http_requests","new_bronze_receipts")}),flush=True)


if __name__=="__main__":
    main()
