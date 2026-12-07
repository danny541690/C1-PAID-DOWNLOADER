"""Eight-lane Bronze evidence fusion and the single shared B00 recovery entry."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date
import gzip
from io import BytesIO
import json
import os
from pathlib import Path
import re
from zipfile import ZipFile

from . import autonomous_quota, bronze_ledgers, bulk_manifest, r123_requests, r123_runtime, r124_adjudicate as audit, r124_coverage as b11
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import recovery_policy, submit
from .executable_manifest_v26 import exact_query_key
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .live_recovery_canary import write_json
from .r122_drive_archive import private_dir
from .r122_intake import Drive, STATE, require, roots, taipei_time
from .r123_scope import INTEREST, WEIGHTS
from .v2_registry import NativeContract

TASK = "R12-4-P1-BRONZE-CLOSURE-01"
WORKFLOW = "r12-4-p1-bronze-closure.yml"
SPEC = "R12_4_P1_APPROVED_SCOPE.md"
REPORT = "R124_FINAL_CERTIFICATION.json"


class Recovery(r123_runtime.Runtime):
    campaign = "R12_4_P1_BRONZE_CLOSURE"
    task_id = TASK

    @staticmethod
    def native_keys(rows,dataset,symbol):
        if dataset in {audit.STOCK,audit.WIDE}:
            return {(r["date"],symbol) for r in rows if isinstance(r,dict) and r.get("date") and r.get("stock_id")==symbol}
        return r123_requests.keyset(rows,dataset,symbol)


def seal(drive, workspace, commit=None):
    commit = commit or os.environ["GITHUB_SHA"]
    approval_file = drive.child(workspace,f"R12_4_P1_APPROVAL_{commit}.json")["id"]
    raw = drive.raw(approval_file)
    approved = json.loads(raw)
    spec = drive.child(workspace,SPEC)["id"]
    require(approved["task_id"]==TASK and approved["deploy_commit"]==commit and approved["authorized_by"]=="USER_EXPLICIT_R12_4_P1" and
            approved["spec_file_id"]==spec and approved["spec_sha256"]==digest(drive.raw(spec)), "R124_RELEASE_SPEC_BINDING")
    require(approved["mode"]=="BRONZE_EVIDENCE_AND_CONFIRMED_DELTA_ONLY" and approved["maximum_requests"]>0,
            "R124_RELEASE_SCOPE")
    inputs = approved["inputs"]
    base = {}
    for role in ("base","delta","r122_checkpoint","r123_master","checkpoint"):
        ref = inputs[role]
        payload = r123_runtime.checked(drive,ref)
        location = drive.meta(ref["id"])["parents"][0]
        require(DriveJournal(location,drive.access).head()==payload,"R124_PRIOR_MASTER_OR_CHECKPOINT_ADVANCED")
        base[role]=payload
    require(not base["base"]["state"][STATE]["active"] and base["base"]["sequence"]==517 and base["delta"]["sequence"]==1 and
            base["r122_checkpoint"]["sequence"]==180 and base["r123_master"]["sequence"]==5 and
            base["r123_master"]["state"]["batches"]["PUBLISHER_SUPPLEMENT_2"]["checkpoint_sha256"]==inputs["checkpoint"]["sha256"],
            "R124_PRIOR_GENEALOGY")
    prior = r123_runtime.checked(drive,inputs["r123_report"])
    handover = r123_runtime.checked(drive,inputs["r123_handover"])
    require(prior["master"]["sha256"] == inputs["r123_master"]["sha256"] and prior["run_id"]==47720904149 and
            handover["evidence"]["cases"]["sha256"]==inputs["cases"]["sha256"] and
            base["r123_master"]["state"]["supplemental_closeout"]["commit"]==prior["commit"] and prior["unresolved_cases"]==421,
            "R124_R123_REPORT_LINEAGE")
    return approved,digest(raw),approval_file,base,prior


def source_package(drive, approval):
    inputs = approval["inputs"]
    index = r123_runtime.checked(drive,inputs["sources"])
    archive = inputs["source_archive"]
    raw = drive.raw(archive["id"],archive["size"])
    require(len(raw)==archive["size"] and digest(raw)==archive["sha256"]==index["archive_sha256"],"R124_SOURCE_ARCHIVE")
    with ZipFile(BytesIO(raw)) as source:
        require(set(source.namelist())=={r["member"] for r in index["sources"].values() if r.get("member")},"R124_SOURCE_ROSTER")
        for claim in index["sources"].values():
            if name:=claim.get("member"):
                require(source.getinfo(name).file_size==claim["size"]<=10_000_000 and
                        digest(source.read(name))==claim["sha256"],"R124_SOURCE_MEMBER")
    for facts in index["case_facts"].values():
        for fact in facts:
            require(fact["sources"] and all(index["sources"][name].get("sha256") for name in fact["sources"]),"R124_CASE_FACT_LINEAGE")
    return index


def archive_counts(drive, approval, prior):
    refs=approval["inputs"]
    older=refs["receipt_archive"]
    body=drive.raw(older["id"],older["size"])
    require(digest(body)==older["sha256"],"R124_OLDER_RECEIPT_ARCHIVE_SHA")
    by_dataset,request_ids,receipt_ids=b11.empty_counts(),set(),set()
    with gzip.GzipFile(fileobj=BytesIO(body)) as rows:
        for raw in rows:
            one=json.loads(raw)
            if one.get("receipt"):
                b11.add_receipt(by_dataset,request_ids,receipt_ids,one|{"request_id":one["id"]})
    require(len(receipt_ids)==123789,"R124_R121_VALID_RECEIPT_COUNT")
    r122=r123_runtime.checked(drive,refs["r122_b10"])
    for request,receipt in r122["receipts"].items():
        b11.add_receipt(by_dataset,request_ids,receipt_ids,{"dataset":"TaiwanOptionDaily","request_id":request,"receipt":receipt})
    require(len(receipt_ids)==123862,"R124_R122_VALID_RECEIPT_COUNT")
    obs=r123_runtime.checked(drive,refs["r123_observations"])
    recorded={x["request_id"]:x for x in obs if x.get("receipt_id") and not x.get("reused_prior_receipt")}
    for key in ("r123_b10_qualification","r123_b10_repair"):
        accepted=r123_runtime.checked(drive,refs[key])
        for request,receipt in accepted["receipts"].items():
            source=recorded[request]
            require(receipt["receipt_id"]==source["receipt_id"] and source["file_id"]==receipt["file_id"],"R124_R123_B10_LINEAGE")
            b11.add_receipt(by_dataset,request_ids,receipt_ids,{"dataset":source["dataset"],"request_id":request,"receipt":receipt})
    require(len(receipt_ids)==123917==prior["baseline_bronze_receipts"]+prior["new_bronze_receipts"],"R124_ALL_INHERITED_RECEIPTS")
    return by_dataset, request_ids, receipt_ids, obs


def compiled_window(candidate, shards, evidence_ref):
    ds,symbol,mode=candidate["dataset"],candidate["symbol"],candidate["mode"]
    valid = {WEIGHTS,INTEREST,audit.STOCK,audit.WIDE,*audit.SETTLEMENTS,audit.FEE}
    require(ds in valid and ds in shards,"R124_MANIFEST_DATASET_APPROVAL")
    allowed=[x for x in shards[ds]["normal"] if x["interval"][0]<=candidate["start"]<=candidate["end"]<=x["interval"][1]]
    base=next((x for x in allowed if x["mode"]==mode),allowed[0] if allowed else None)
    if base is None and ds==audit.STOCK:
        require(symbol in {"5301","5302"} and mode=="ENTITY_RANGE" and candidate.get("source_keys") and
                "1994-01-01"<=candidate["start"]<=candidate["end"]<"1994-10-01", "R124_STOCK_HISTORICAL_EDGE_SCOPE")
        base=next((x for x in shards[ds]["normal"] if x["mode"]=="ENTITY_RANGE"),None)
    require(base is not None and candidate["start"]<=candidate["end"],"R124_FROZEN_QUERY_INTERVAL")
    if ds in audit.SETTLEMENTS:
        require(mode=="EVENT_RANGE" and symbol==candidate["qualified_product"] and re.fullmatch(r"[A-Z][A-Z0-9]{1,6}",symbol) and
                (date.fromisoformat(candidate["end"])-date.fromisoformat(candidate["start"])).days<=731,
                "R124_SETTLEMENT_NATIVE_QUERY")
    if ds==WEIGHTS:
        require(mode=="MARKET_DAY" and not symbol and candidate["start"]==candidate["end"],"R124_WEIGHT_NATIVE_DAY")
    params={"dataset":ds,"start_date":candidate["start"],"end_date":candidate["end"]}
    contract=NativeContract(**base["contract"])
    if symbol:
        params["data_id"]=symbol
        contract=replace(contract,allowed_parameters=tuple(sorted(set(contract.allowed_parameters)|{"data_id"})),
                         required_parameters=tuple(sorted(set(contract.required_parameters)|{"data_id"})))
    if ds in audit.SETTLEMENTS:
        native=r123_requests.PRIMARY[ds]
        contract=replace(contract,identity_field=native,key_fields=("date",native,"contract_month"),key_policy="native_unique")
    source={"file_id":evidence_ref["id"],"sha256":evidence_ref["sha256"],"source_key":candidate["source_key"],
            "source_keys":candidate.get("source_keys",[candidate["source_key"]])}
    planned=[{"subject":symbol or ds,"native_key":list(x)} for x in candidate["expected_keys"]]
    compiled=bulk_manifest.compile_window(rule=contract,mode=mode,params=params,lane=base["lane"],venue=base.get("market"),
        version="FinMind_v4_native_history_v26",coverage=planned,raw_limit=base["raw_limit"],max_pages=1,
        completeness={"method":"deferred_source_reconciliation","verifier":"OFFICIAL_EXPECTED_KEYS","native_universe":"FULL_RESPONSE_SCOPE"},
        evidence={"r124_publisher_truth":source,"exception_case_ids":candidate["case_ids"]})
    return compiled | {"legacy_repair":True,"r123_candidate":candidate}


def partition_proofs(prior, evidence, results):
    positives = defaultdict(set)
    for row in results:
        if row["dataset"] in audit.SETTLEMENTS:
            positives[(row["dataset"],row["symbol"])].update(tuple(x) for x in row["truth_keys"])
    partitions = defaultdict(list)
    authority = evidence["primary_settlement"]
    for ds,row in prior["settlements"].items():
        keys=authority[ds]["keys"]
        require(len(keys)==row["existing_keys_readback"]+row["confirmed_missing_before"] and
                not row["unresolved_official_keys"],"R124_PRIOR_SETTLEMENT_SCOPE")
        for era in ("before_2000","since_2000"):
            roster=[tuple(k) for k in keys if (k[0]<"2000-01-01")== (era=="before_2000")]
            if roster:
                stats=b11.native_sets(roster,roster,roster,complete_a=True,complete_b=True)
                partitions[ds].append({"product":row["scope_product"],"era":era,"certification":"SCOPED_NATIVE_KEYS_CERTIFIED",
                                       "basis":"R12_3_NATIVE_KEYS_AND_ORIGINAL_READBACK","stats":stats})
    for group in evidence["settlement_groups"]:
        code,ds=group["product"],group["dataset"]
        for era in ("before_2000","since_2000"):
            wanted={tuple(k) for k in group["keys"] if (k[0]<"2000-01-01")== (era=="before_2000")}
            if not wanted:
                continue
            captured=wanted&positives[(ds,code)]
            stats=b11.native_sets(wanted,captured,captured,complete_a=group["official_complete"],
                                  complete_b=bool(wanted==captured and group["official_complete"]))
            partitions[ds].append({"product":code,"era":era,"certification":"SCOPED_NATIVE_KEYS_CERTIFIED" if wanted==captured and
                                   group["official_complete"] else "PROVIDER_COVERAGE_PENDING","basis":group["source_key"],"stats":stats})
    for group in evidence.get("stock_groups", []):
        code=group["issuer"]
        wanted={tuple(k) for k in group["keys"]}
        obtained={tuple(k) for k in evidence["stock_prior_keys"].get(code,[])}
        for row in results:
            if row.get("stock_scope_id")==group["stock_scope_id"]:
                obtained.update(tuple(key) for key in row["truth_keys"])
        captured=wanted&obtained
        complete=all(evidence["stock_case_truth"][key]["complete"] for key in group["case_ids"])
        certified=bool(wanted and wanted==captured and complete)
        stats=b11.native_sets(wanted,captured,captured,complete_a=complete,complete_b=certified)
        partitions[audit.STOCK].append({"product":group["stock_scope_id"],"era":"before_2000","basis":"TPEx_PUBLISHED_DAILY_QUOTES",
                                       "certification":"SCOPED_NATIVE_KEYS_CERTIFIED" if certified else "PROVIDER_COVERAGE_PENDING",
                                       "stats":stats})
    return partitions


def update_cases(rows, observations, evidence):
    by_case=defaultdict(list)
    for entry in observations:
        for key in entry["case_ids"]:
            by_case[key].append({k:entry.get(k) for k in ("dataset","symbol","start","end","file_id","receipt_id",
                               "outcome","truth_keys","raw_sha256","packed_sha256","row_count","reused_prior_receipt")})
    for row in rows:
        found=by_case.get(row["case_id"],[])
        if found:
            row["r124_b10_observations"]=found
        if row.get("processing_lane")=="E05" and found:
            row["r124_state"]="OTHER_PRODUCT_PARTITION_RESULTS_BROADER_SCOPE_PENDING"
        if row.get("dataset")==WEIGHTS and not row["case_closed"] and found:
            row["r124_state"]="WEIGHT_DAY_MODE_VERIFIED_PUBLICATION_DENOMINATOR_PENDING" if any(
                x["outcome"]=="PROBE_CONFIRMED" for x in found) else "WEIGHT_NATIVE_DAY_OR_PUBLICATION_PENDING"
        if row.get("dataset")==audit.STOCK and row.get("processing_lane")=="E03":
            lo,hi,issuer=audit.stock_case_window(row)
            authority=evidence["stock_case_truth"].get(row["case_id"],{})
            wanted={tuple(x) for x in authority.get("keys",[])}
            covered={tuple(x) for x in evidence["stock_prior_keys"].get(issuer,[])}
            covered.update(tuple(key) for x in found for key in x["truth_keys"])
            row["r124_official_stock_scope"]={"official_keys":len(wanted),"verified_keys":len(wanted&covered),
                                              "source_keys":authority.get("sources",[]),"required_window":[lo,hi]}
            if wanted and wanted<=covered and authority.get("complete"):
                row.update(case_closed=True,r124_state="OFFICIAL_DAILY_KEYS_B10_OR_EXACT_REUSE")
    return rows


def write_verified(drive, folder, name, payload):
    wire = encode(payload)
    fid = write_json(folder,name,json.loads(wire),drive.access)
    checksum = digest(wire)
    require(digest(drive.raw(fid))==checksum,"R124_ARTIFACT_SHA_READBACK")
    return {"id":fid,"sha256":checksum}


def archive_authorization(drive, workspace, commit):
    ref = drive.child(workspace,f"R12_4_P1_ARCHIVE_RECOVERY_{commit}.json")
    raw = drive.raw(ref["id"])
    approval = json.loads(raw)
    require(approval["task_id"] == TASK and approval["deploy_commit"] == commit and
            approval["authorized_by"] == "USER_EXPLICIT_R12_4_P1" and approval["mode"] == "RESUME_B10_ARCHIVE_ONLY" and
            approval["max_new_requests"] == 0,"R124_ARCHIVE_RECOVERY_AUTHORITY")
    anchor = approval["master"]
    snapshot = r123_runtime.checked(drive,anchor)
    require(snapshot["state"]["task_id"] == TASK and snapshot["sequence"] == anchor["sequence"] and
            snapshot["state"]["release_sha256"] == approval["original_release_sha256"] and
            set(snapshot["state"]["batches"]) == set(approval["batches"]),"R124_ARCHIVE_RECOVERY_MASTER")
    return approval, {"file_id":ref["id"],"sha256":digest(raw),"interrupted_execution":approval["interrupted_execution"],
                      "master":anchor,"new_http_authorized":0}


def require_archived_batch(master, name, checkpoint):
    state = checkpoint["state"]
    require(name in master["state"]["batches"] and
            master["state"]["batches"][name]["checkpoint_sha256"] == digest(encode(checkpoint)) and
            all(task["status"] in bronze_ledgers.TERMINAL for task in state["tasks"].values()),
            "R124_ARCHIVE_RECOVERY_CANNOT_DISPATCH")


def run(drive, workspace, args):
    replay, replay_proof = archive_authorization(drive,workspace,os.environ["GITHUB_SHA"]) if args.archive_recovery else (None,None)
    approval,sha,approval_id,baseline,prior=seal(drive,workspace,replay["original_commit"] if replay else None)
    if replay:
        require(sha == replay["original_release_sha256"] and approval["spec_sha256"] == replay["spec_sha256"],
                "R124_ARCHIVE_RECOVERY_RELEASE")
    refs=approval["inputs"]
    evidence=source_package(drive,approval)
    cases=r123_runtime.checked(drive,refs["cases"])
    shards=r123_runtime.checked(drive,refs["shards"])
    bounds=r123_runtime.checked(drive,refs["boundaries"])
    roster={x["dataset"]:x for x in shards["rows"]}
    require(len(roster)==70,"R124_APPROVED_DATASETS")
    grouped=audit.partition(cases)
    account_run=int(os.environ["GITHUB_RUN_ID"])
    attempt=int(os.environ["GITHUB_RUN_ATTEMPT"])
    evdir=private_dir(drive,private_dir(drive,workspace,"RUN_EVIDENCE"),f"{account_run}_{attempt}")
    prior_workspace=drive.child(roots(drive)[0],"R12_3",folder=True)["id"]
    predecessor=drive.child(drive.child(prior_workspace,"CONTROL",folder=True)["id"],"VERIFIED_REQUEST_INDEX",folder=True)["id"]
    isolation=r123_runtime.check_provider_isolation(account_run,broker_workflow=WORKFLOW,entry_module="r124_workflow")
    runtime=Recovery(drive,workspace,approval,sha,approval_id,baseline,extra_indexes=(predecessor,))
    if replay:
        head=runtime.master.head()
        require(head["sequence"] in (replay["master"]["sequence"],replay["master"]["sequence"]+1) and
                digest(encode(runtime.master.version(replay["master"]["sequence"]))) == replay["master"]["sha256"] and
                (head["sequence"] == replay["master"]["sequence"] or "closeout" in head["state"]),
                "R124_ARCHIVE_RECOVERY_LATEST_MASTER")
    lane_root=private_dir(drive,evdir,"EVIDENCE_LANES")
    def close_one_lane(lane):
        selected=audit.do_lane(lane,grouped[lane],evidence)
        anchor={"run_id":account_run,"release_sha256":sha,"lane":lane,"before_api":True,"rows":selected}
        item=write_verified(drive,lane_root,f"{lane}_CHECKPOINT_A.json",anchor)
        return lane,selected,item
    with ThreadPoolExecutor(max_workers=8) as pool:
        jobs={lane:submit(pool,close_one_lane,lane) for lane in audit.LANES}
        results={lane:jobs[lane].result()[1:] for lane in audit.LANES}
        archive,prior_requests,prior_receipts,_=archive_counts(drive,approval,prior)
    decisions=[row|{"r124_state":"INHERITED_CLOSED"} for row in cases if row["case_closed"]]
    decisions.extend(row for lane in audit.LANES for row in results[lane][0])
    ready,groups=audit.samples_and_roster(evidence,grouped["E05"])
    stage_list=[]
    observation=[]
    claimed=set()
    for phase,new in (("QUALIFICATION",ready), ("CONFIRMED_GAPS",None)):
        if new is None:
            new=audit.eligible_after_samples(ready,observation,groups,grouped["E05"],evidence)
        if not new:
            continue
        for offset in range(0,len(new),48):
            windows=[compiled_window(x,roster,refs["sources"]) for x in new[offset:offset+48]]
            unique={exact_query_key(w["parameters"]) for w in windows}
            require(len(windows)==len(unique) and not claimed & unique and len(claimed|unique)<=approval["maximum_requests"],"R124_PHYSICAL_DISPATCH_BOUND")
            claimed.update(unique)
            name=f"{phase}_{len(stage_list)+1}"
            if replay:
                require(name in replay["batches"],"R124_ARCHIVE_RECOVERY_BATCH_LIST")
                batch_directory=drive.child(runtime.batch_dir,name,folder=True)["id"]
                execution=drive.child(batch_directory,"EXECUTION",folder=True)["id"]
                require_archived_batch(runtime.master.head(),name,DriveJournal(execution,drive.access).head())
            stage=runtime.on_batch(name,windows)
            stage_list.append(stage)
            observation.extend(stage.get("observations",[]))
            if stage.get("wait"):
                break
        if stage_list[-1].get("wait"):
            break
    if replay:
        require({stage["name"] for stage in stage_list} == set(replay["batches"]),"R124_ARCHIVE_RECOVERY_ALL_BATCHES")
    report=finish(drive,evdir,runtime,approval,sha,prior,results,evidence,shards,bounds,archive,prior_requests,
                  prior_receipts,decisions,observation,stage_list,isolation,replay_proof)
    args.output.write_bytes(encode(report))
    print(json.dumps({k:report[k] for k in ("state","new_closed","remaining","actual_http","new_b10","scoped_b11")}),flush=True)


def finish(drive,evdir,runtime,approval,sha,prior,interim,evidence,shards,bounds,archive,prior_requests,
           prior_receipts,cases,observations,stages,isolation,replay_proof=None):
    rows=update_cases(cases,observations,evidence)
    by_lane=audit.lane_stats(rows)
    newer=[o for o in observations if o.get("receipt_id") and not o.get("reused_prior_receipt")]
    require(len(newer)==len({x["receipt_id"] for x in newer})==len({x["request_id"] for x in newer}) and
            all(x["request_id"] not in prior_requests and x["receipt_id"] not in prior_receipts for x in newer),"R124_NEW_NATIVE_IDENTITY")
    partitions=partition_proofs(prior,evidence,observations)
    inventory=b11.summarize(shards,bounds,archive,rows,Counter(x["dataset"] for x in newer),partitions,evidence["source_map"])
    b11_ok=sum(part["certification"]=="SCOPED_NATIVE_KEYS_CERTIFIED" for entries in partitions.values() for part in entries)
    for lane,stats in by_lane.items():
        selected=[o for o in observations if o["lane"]==lane]
        stats["new_b10"]=sum(bool(x.get("receipt_id")) and not x.get("reused_prior_receipt") for x in selected)
        stats["reused"]=sum(bool(x.get("reused_prior_receipt")) for x in selected)
        by_scope={"E05":audit.SETTLEMENTS,"E03":(audit.STOCK,)}
        stats["b11_scoped"]=sum(p["certification"]=="SCOPED_NATIVE_KEYS_CERTIFIED" for ds in by_scope.get(lane,()) for p in partitions[ds])
    total=sum(x["case_closed"] for x in rows)
    state="COMPLETE_WITH_DOWNLOAD_GAPS"
    blocked=next((x["wait"] for x in stages if x.get("wait")),None)
    spend=sum(s.get("actual_http",0) for s in stages)
    journal,quota,_=autonomous_quota.open_book(runtime.account,parallel=True)
    pending=[x for x in rows if not x["case_closed"]]
    outputs={
        "R124_602_CASE_DISPOSITIONS.json":rows,
        "R124_B11_DATASET_CERTIFICATION.json":inventory,
        "R124_INCREMENTAL_DOWNLOAD_AND_REUSE.json":observations,
        "R124_LANE_CHECKPOINTS.json":{lane:{"baseline":interim[lane][1],"final":by_lane[lane]} for lane in audit.LANES},
        "R124_CROSS_VERSION_EVIDENCE_INDEX.json":{"archive_readback":evidence["original_reuse_audit"],"run_history":evidence["cross_version_index"]},
        "R124_SOURCE_GAP_INDEX.json":{"known_partitions":dict(partitions),"unresolved_case_ids":[row["case_id"] for row in pending],
                                     "grouped_settlement_needs_key_map":evidence["settlement_aliased_groups"],
                                     "independently_resolved_source_limitations":[row["case_id"] for row in rows
                                                                                 if row["r124_state"]=="SOURCE_LIMITATION_CONFIRMED"]},
    }
    links={name:write_verified(drive,evdir,name,obj) for name,obj in outputs.items()}
    closeout={"task_id":TASK,"run_id":runtime.run,"attempt":runtime.attempt,"commit":os.environ["GITHUB_SHA"],"state":state,
              "operational_wait":blocked,"spec_sha256":approval["spec_sha256"],"release_sha256":sha,"evidence_folder":evdir,
              "recorded_taipei":taipei_time(),"input_receipts":123917,"all_cases":len(rows),"initial_pending":421,
              "initial_groups":365,"new_closed":total-181,"all_closed":total,"remaining":len(pending),"actual_http":spend,
              "uncertain_http":sum(s.get("uncertain_attempts",0) for s in stages),"new_b10":len(newer),
              "reused":sum(bool(o.get("reused_prior_receipt")) for o in observations),"lane_stats":by_lane,
              "scoped_b11":b11_ok,"full_history_b11":sum(x["full_hist_certification"]=="CERTIFIED" for x in inventory),
              "inherited_contracts":sum(x["contract_state"]=="CONTRACT_READY_INHERITED" for x in inventory),
              "baseline_receipt_verification":"IMMUTABLE_LEDGER_AND_RECEIPT_RECONCILED",
              "global_provider_denominator":None,"global_research_denominator":None,"source_matrix":approval["inputs"]["sources"],
              "prior_integrity":{k:approval["inputs"][k] for k in ("base","delta","r122_checkpoint","r123_master","checkpoint")},
              "stages":[{k:v for k,v in s.items() if k!="observations"} for s in stages],"certification_files":links,
              "quota":{"sequence":journal["sequence"],"lease_released":quota["lease"] is None,"limit":quota["limit"]},
              "isolation":isolation,"raw_readiness":"BRONZE_EVIDENCE_ONLY_SOURCE_GAPS_RETAINED"}
    if replay_proof:
        closeout["archive_recovery"]=replay_proof
    latest=runtime.master.head()
    if not blocked and not latest["state"].get("closeout"):
        latest=advance(runtime.master,latest,closeout={k:closeout[k] for k in ("state","run_id","attempt","actual_http","remaining","new_b10","scoped_b11")})
    current=drive.child(runtime.master.parent,runtime.master.name(latest["sequence"]))["id"]
    closeout["master"]={"file_id":current,"sequence":latest["sequence"],"sha256":digest(encode(latest))}
    write_verified(drive,evdir,REPORT,closeout)
    return closeout


def handover(drive,workspace,shared):
    commit=os.environ["GITHUB_SHA"]
    suffix="CONTINUATION" if os.environ.get("R124_EVIDENCE_CONTINUATION")=="true" else "APPROVAL"
    if os.environ.get("R124_ARCHIVE_RECOVERY")=="true":
        suffix="ARCHIVE_RECOVERY"
    ref=drive.child(workspace,f"R12_4_P1_{suffix}_{commit}.json")["id"]
    cfg=json.loads(drive.raw(ref))
    require(cfg["task_id"]==TASK and cfg["deploy_commit"]==commit,"R124_H_SPEC")
    run,attempt=os.environ["GITHUB_RUN_ID"],os.environ["GITHUB_RUN_ATTEMPT"]
    event={"task_id":TASK,"run_id":int(run),"attempt":int(attempt),"commit":commit,"spec_sha256":cfg["spec_sha256"],
           "stage":"BRONZE_EVIDENCE_FUSION_EXECUTION_START","workspace":workspace,"backer_http":0,"observed_taipei":taipei_time()}
    write_verified(drive,shared,f"HANDOVER_R12_4_P1_START_{run}_{attempt}.json",event)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",type=Path)
    parser.add_argument("--handover",action="store_true")
    parser.add_argument("--archive-recovery",action="store_true")
    args=parser.parse_args()
    with recovery_policy():
        drive=Drive(token())
        work,shared=roots(drive)
        target=drive.child(work,"R12_4",folder=True)["id"]
        if args.handover:
            handover(drive,target,shared)
        else:
            run(drive,target,args)


if __name__=="__main__":
    main()
