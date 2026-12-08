"""Autonomous Bronze controller with one durable Master and eight evidence lanes."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from time import monotonic
from zipfile import ZIP_DEFLATED, ZipFile
import gzip
import json
import os

from . import autonomous_quota, r123_runtime, r125_history, r125_index as originals, r125_reconcile as resolve, r125_sources as sources
from .cross_run_ledger import DriveJournal
from .drive_pilot import ensure, find, token
from .drive_retry import recovery_policy
from .executable_manifest_v26 import exact_query_key
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .r122_drive_archive import private_dir
from .r122_intake import Drive, STATE, require, roots, taipei_time
from .r122_repair import OLD_WORKFLOW
from .r124_workflow import Recovery, write_verified
from .test_archive import GitHub
from .v24_account import inventory

TASK = "R12-5-AUTONOMOUS-BRONZE-CLOSURE-01"
WORKFLOW = "r12-5-autonomous-bronze.yml"
SPEC = "R12_5_USER_AUTHORIZED_SCOPE.md"
FOLDERS = ("CONTROL","CROSS_VERSION_INDEX","GITHUB_HISTORY","SOURCE_EVIDENCE","EVIDENCE_TASKS","CASE_LEDGER",
           "B09_REPAIR","B10_RECEIPTS","B11_CERTIFICATION","FINAL_REPORT")
FINISH = {"COMPLETE_WITH_DOWNLOAD_GAPS","COMPLETE_BRONZE_FULL_COVERAGE","COMPLETE_BRONZE_WITH_SOURCE_LIMITATIONS"}


class Runner(Recovery):
    campaign = "R12_5_AUTONOMOUS_BRONZE_CLOSURE"
    task_id = TASK

    @staticmethod
    def native_keys(rows,dataset,symbol):
        if dataset in {sources.BI,sources.DV}:
            return {(r["date"],"") for r in rows if isinstance(r,dict) and r.get("date")}
        if dataset==sources.FX:
            return {(r["date"],r["currency"]) for r in rows if r.get("date") and r.get("currency")}
        return Recovery.native_keys(rows,dataset,symbol)


def ref(drive, file_id):
    meta=drive.meta(file_id)
    require(meta["shared"] is False and not meta["trashed"],"R125_PRIVATE_FILE_REQUIRED")
    size=int(meta["size"])
    return {"id":file_id,"size":size,"sha256":digest(drive.raw(file_id,size))}


def exact_bytes(drive, link):
    m=drive.meta(link["id"])
    require(m["shared"] is False and int(m["size"])==link["size"],"R125_EXACT_REFERENCE")
    body=drive.raw(link["id"],link["size"])
    require(digest(body)==link["sha256"],"R125_EXACT_REFERENCE_SHA")
    return body


def read(drive, link):
    return json.loads(exact_bytes(drive,link))


def immutable(drive, folder, name, raw, mime):
    checksum=digest(raw)
    obj=ensure(folder,name,mime,drive.access,raw,create=True)
    require(digest(drive.raw(obj,len(raw)))==checksum and drive.meta(obj)["shared"] is False,"R125_ARCHIVE_READBACK")
    return {"id":obj,"size":len(raw),"sha256":checksum}


def object_file(drive, target, name, data):
    item=write_verified(drive,target,name,data)
    return item|{"size":int(drive.meta(item["id"])["size"])}


def child_if_present(drive, parent, name):
    item=find(parent,name,drive.access)
    return ref(drive,item["id"]) if item else None


def governance(drive, workspace):
    commit=os.environ["R125_DEPLOY_COMMIT"]
    lock=drive.child(workspace,f"R12_5_RELEASE_{commit}.json")["id"]
    document=drive.raw(lock)
    release=json.loads(document)
    require(release["task_id"]==TASK and release["deploy_commit"]==commit and
            release["authorization"]=="USER_EXPLICIT_R12_5_BRONZE_ONLY" and
            release["workflow"]==WORKFLOW and release["scope"]["api_limit_per_hour"]<=1600,"R125_RELEASE_AUTHORITY")
    require(drive.child(workspace,SPEC)["id"]==release["spec"]["id"] and
            release["spec"]["sha256"]==digest(exact_bytes(drive,release["spec"])),"R125_USER_SPEC")
    prior = read(drive,release["inputs"]["prior_report"])
    old = read(drive,release["inputs"]["prior_master"])
    mdir=drive.meta(release["inputs"]["prior_master"]["id"])["parents"][0]
    require(old==DriveJournal(mdir,drive.access).head() and old["sequence"]==prior["master"]["sequence"] and
            release["inputs"]["prior_master"]["sha256"]==prior["master"]["sha256"] and prior["quota"]["lease_released"] and
            prior["operational_wait"] is None and old["state"]["publisher_closeout"]["run_id"]==prior["run_id"],
            "R125_PRIOR_R124_MASTER_CHAIN")
    parent = read(drive,release["inputs"]["r124_original_approval"])
    base={role:read(drive,parent["inputs"][role]) for role in ("base","delta","r122_checkpoint","r123_master","checkpoint")}
    require(base["base"]["sequence"]==517 and not base["base"]["state"][STATE]["active"] and
            base["delta"]["sequence"]==1 and base["r123_master"]["sequence"]==5,"R125_PRIOR_B10_LINEAGE")
    for key,item in prior["certification_files"].items():
        provided = next((v for v in release["inputs"].values() if v["id"]==item["id"]),None)
        if provided:
            require(provided["sha256"]==item["sha256"],"R125_OFFICIAL_R124_PROOF_BINDING")
    return release,digest(document),lock,prior,parent,base


def recovery_binding(drive, workspace, release, release_sha, release_id):
    """A new deployment may read the existing journal under its unchanged genesis release."""
    resume = release.get("continuation")
    if resume is None:
        return release_sha, release_id
    prior_ref = resume["genesis_release"]
    genesis = read(drive, prior_ref)
    require(not genesis.get("continuation") and all(genesis[key]==release[key] for key in
            ("task_id","authorization","workflow","scope","spec","inputs")), "R125_RESUME_SAME_AUTHORIZATION")
    require(drive.child(workspace, f"R12_5_RELEASE_{genesis['deploy_commit']}.json")["id"]==prior_ref["id"],
            "R125_RESUME_GENESIS_RELEASE_PATH")
    anchor = read(drive, resume["checkpoint"])
    folder = drive.child(drive.child(workspace,"CONTROL",folder=True)["id"],"B00_MASTER",folder=True)["id"]
    anchored = DriveJournal(folder,drive.access)
    current = anchored.head()
    require(drive.child(folder,anchored.name(anchor["sequence"]))["id"]==resume["checkpoint"]["id"] and
            anchor["state"]["release_sha256"]==current["state"]["release_sha256"]==prior_ref["sha256"] and
            all(current["state"]["batches"].get(name)==batch for name,batch in anchor["state"]["batches"].items()),
            "R125_RESUME_DURABLE_CHECKPOINT")
    return prior_ref["sha256"], prior_ref["id"]


def archived_native_anomaly(drive, proof):
    with ZipFile(BytesIO(exact_bytes(drive,proof))) as archive:
        fact = json.loads(archive.read("R125_E07_NATIVE_DATE_FINDING.json"))
        provider = archive.read("FinMind_pilot_native.json")
        publisher = archive.read("TWSE_listed_company_registry_original.json")
    require(digest(provider)==fact["finmind"]["raw_sha256"] and digest(publisher)==fact["twse"]["sha256"],
            "R125_CONFIRMED_ANOMALY_RAW_SHAS")
    require(fact["provider_original_date"] < fact["incorporation_date"] < fact["listed_date"] and
            fact["replacement_date"] is None and not fact["credit_to_historical_coverage"],
            "R125_INVALID_DATE_IS_NOT_COVERAGE")
    return {fact["case_id"]: fact|{"proof_archive":proof}}


def fx_extra_evidence(drive, proof, suspects):
    retrieved = list(originals_from_snapshots(drive,[proof]))
    require(len(retrieved)==1,"R125_EXACT_ARCHIVED_FX_WITNESS")
    meta, body = retrieved[0]
    day = "2026-11-27"
    require(meta["keys"]==["bot_20261127_quote_archived"] and meta["source"]=="Bank of Taiwan" and
            meta["intervals"]==[[day,day]] and body and any(len(row)>=6 and row[0].startswith("2026/11/27") and
            "USD" in row[1] for row in sources.TableHTML(body).rows),"R125_EXACT_ARCHIVED_FX_DATE")
    known = {d for row in suspects.get(sources.FX,{}).get("observations",[]) for d in row.get("native_dates",[])}
    requests = [] if day in known else [resolve.candidate(sources.FX,None,day,day,[(day,"USD")],
                                                        meta["keys"][0],"E01","probe")]
    return retrieved, requests


def recover_history(drive, folder, inputs):
    history=json.loads(gzip.decompress(exact_bytes(drive,inputs["github_inventory"])))
    logs=read(drive,inputs["github_logs"])
    log_map={x["repo"]+":"+str(x["id"]):x for x in logs}
    for repository, value in history.items():
        for item in value["runs"]:
            for j in item["jobs"]:
                if raw:=log_map.get(f"{repository}:{j['id']}"):
                    j.update(log=raw,log_state=raw["state"])
    rows=r125_history.failures_with_recoveries(history)
    root = {"time_scope":{repo:{"from":x["from"],"through":x["through"]} for repo,x in history.items()},
        "repositories":{repo:{"conclusions":x["conclusions"],"workflows":len(x["workflows"]),"runs":len(x["runs"]),
                             "run_pages":x["run_pages"],"jobs":sum(len(item["jobs"]) for item in x["runs"]),
                             "job_pages_complete":x["all_job_pages_read"]} for repo,x in history.items()},
        "failure_recovery_pairs":rows,"failed_job_logs":{"read":sum(x["state"]=="CLASSIFIED" for x in logs),"expected":len(logs)},
        "repair_links":{"CANONICAL_JSON":["r124_workflow.write_verified","test_drive_certificate_preserves_canonical_bytes_for_native_tuples"],
                        "DRIVE_TRANSIENT":["drive_retry.retry_read","cross_run_ledger.DriveJournal"],
                        "NATIVE":["r122_repair","v26_index_series","rc_pipeline.dispatch"],
                        "RELEASE_SCOPE":["full_release_evidence.Sealed","r125_controller.governance"]}}
    return object_file(drive,folder,"R125_RECOVERY_AND_GITHUB_HISTORY.json",root)


def build_receipts(drive, inputs, previous):
    supplements=[]
    for key in ("r122_b10","r123_b10_qualification","r123_b10_repair"):
        supplements.append(("0.98 "+key,read(drive,inputs[key])))
    for stage in previous["stages"]:
        summary=read(drive,ref(drive,stage["b10"]))
        require(summary["checkpoint_sha256"]==stage["checkpoint_sha256"] and
                len(summary["receipts"])==stage["bronze_receipts"],"R125_R124_B10_CHECKPOINT")
        supplements.append(("0.98 R12.4 "+stage["name"],summary))
    archive=inputs["receipt_archive"]
    return originals.receipt_archive(exact_bytes(drive,archive),archive["sha256"],supplements)


def source_snapshots(drive, folder, tasks):
    collector=sources.PublicSources()
    snapshots=[]
    for offset in range(0,len(tasks),18):
        name=f"R125_PUBLIC_SOURCES_{offset//18:03d}.zip"
        item=child_if_present(drive,folder,name)
        if item is None:
            values=collector.collect(tasks[offset:offset+18])
            raw=BytesIO()
            with ZipFile(raw,"w",ZIP_DEFLATED,compresslevel=5) as archive:
                for meta,body in values:
                    if body is not None:
                        archive.writestr(meta["id"]+".raw",body)
                archive.writestr("INDEX.json",encode([meta for meta,_ in values]))
            item=immutable(drive,folder,name,raw.getvalue(),"application/zip")
        snapshots.append(item)
    return snapshots


def originals_from_snapshots(drive, refs):
    for item in refs:
        with ZipFile(BytesIO(exact_bytes(drive,item))) as z:
            metas=json.loads(z.read("INDEX.json"))
            for meta in metas:
                if meta.get("sha256"):
                    body=z.read(meta["id"]+".raw")
                    require(digest(body)==meta["sha256"],"R125_PUBLIC_ORIGINAL_SHA")
                else:
                    body=None
                yield meta,body


def active_isolation(run):
    api=GitHub()
    old=api.json(f"/actions/workflows/{OLD_WORKFLOW}")
    require(old["state"]=="disabled_manually","R125_LEGACY_BACKER_MUST_REMAIN_FROZEN")
    scope=inventory(argparse.Namespace(run=run),broker_workflow=WORKFLOW,entry_module="r125_controller")
    active=[row for row in scope["active_peer_runs"]
            if not (Path(row["path"]).name==WORKFLOW and row["status"]!="in_progress")]
    require(not active,"R125_ANOTHER_BACKER_CONTROLLER_ACTIVE")
    return {"legacy_workflow":old["id"],"legacy_state":old["state"],"snapshot_sha256":scope["snapshot_sha256"],
            "other_active_paid_workflow":active,"branches_checked":scope["branches_checked"]}


def record_public_receipts(drive, folders, stages):
    refs={}
    for stage in stages:
        if "b10" not in stage:
            continue
        b10=ref(drive,stage["b10"])
        require(read(drive,b10)["checkpoint_sha256"]==stage["checkpoint_sha256"],"R125_B10_SHA_AND_CHECKPOINT")
        refs[stage["name"]]=b10
    return object_file(drive,folders["B10_RECEIPTS"],"R125_NEW_B10_RECEIPTS.json",refs)


def adjudicate_lines(drive, folder, previous, evidence, wide, stocks, observed, swaps, anomalies):
    active={lane:[row for row in previous if not row["case_closed"] and row.get("processing_lane")==lane]
            for lane in resolve.LANES}

    def process(lane):
        with recovery_policy():
            scope=active[lane]
            decisions=resolve.case_ledger(scope,evidence,wide,stocks,observed,swaps,anomalies)
            checkpoint=object_file(drive,folder,f"R125_{lane}_FINAL_CHECKPOINT.json",
                           {"lane":lane,"total":len(decisions),"case_states":{x["case_id"]:x["r125_state"] for x in decisions}})
            return lane,decisions,checkpoint

    with ThreadPoolExecutor(max_workers=8) as workers:
        finished=list(workers.map(process,resolve.LANES))
    by_id = {row["case_id"]:row for _,group,_ in finished for row in group}
    result = [row|{"r125_state":"INHERITED_CASE_CLOSED"} if row["case_closed"] else by_id[row["case_id"]]
              for row in previous]
    return result,{lane:ref for lane,_,ref in finished}


def new_state(runtime, state, **values):
    return advance(runtime.master,state,**values)


def publish_state(drive, folder, report, args):
    suffix=f"{report['run_id']}_{report['attempt']}"
    ref_report=object_file(drive,folder,f"R125_EXECUTION_{suffix}.json",report)
    result=report|{"report_ref":ref_report}
    args.output.write_bytes(encode(result))
    if output:=os.environ.get("GITHUB_OUTPUT"):
        with open(output,"a",encoding="utf-8") as f:
            f.write(f"continue={str(report['state']=='ACTIVE').lower()}\n")
            f.write(f"terminal={str(report['state'] in FINISH).lower()}\n")
    print(json.dumps({k:result[k] for k in ("state","master","run_id","wide_days_checked","actual_http","new_receipts","closed_now","b11_full")}),flush=True)


def report_base(drive, runtime, state, previous, work, refs, *, disposition="ACTIVE", **extras):
    mark={"task_id":TASK,"state":disposition,"run_id":runtime.run,"attempt":runtime.attempt,
          "commit":os.environ["R125_DEPLOY_COMMIT"],"recorded_taipei":taipei_time(),"workspace":work,
          "inherited_receipts":previous["input_receipts"]+previous["new_b10"],"inherited_closed":previous["all_closed"],
          "initial_pending":previous["remaining"],"initial_groups":len(state["state"].get("base_groups",[])),
          "master":{"file_id":drive.child(runtime.master.parent,runtime.master.name(state["sequence"]))["id"],
                    "sha256":digest(encode(state)),"sequence":state["sequence"]},
          "wide_days_checked":state["state"].get("wide_offset",0),"actual_http":0,"new_receipts":0,"closed_now":0,"b11_full":0,
          "reused":0,"source_evidence_count":0,"b11_scoped":previous["scoped_b11"],"evidence":refs}
    return mark|extras


def execute(drive,work,args):
    release,release_sha,release_id,prior,parent,base=governance(drive,work)
    ins=release["inputs"]
    mapping={name:private_dir(drive,work,name) for name in FOLDERS}
    parent_board,_=roots(drive)
    inherited=[]
    for name in ("R12_3","R12_4"):
        src=drive.child(parent_board,name,folder=True)["id"]
        inherited.append(drive.child(drive.child(src,"CONTROL",folder=True)["id"],"VERIFIED_REQUEST_INDEX",folder=True)["id"])
    transport_auth=parent|{"inputs":parent["inputs"]|{"r123_master":ins["prior_master"],"checkpoint":ins["prior_checkpoint"]}}
    genesis_sha, genesis_id = recovery_binding(drive,work,release,release_sha,release_id)
    runtime=Runner(drive,work,transport_auth,genesis_sha,genesis_id,base,extra_indexes=inherited)
    state=runtime.master.head()
    if state["state"].get("terminal_fact"):
        if report_ref:=child_if_present(drive,mapping["FINAL_REPORT"],"R125_FINAL_BRONZE_CERTIFICATION.json"):
            terminal=read(drive,report_ref)
            require(terminal["master"]["sha256"]==digest(encode(state)),"R125_FINAL_MASTER_READBACK")
            publish_state(drive,mapping["FINAL_REPORT"],terminal,args)
            return
    cases=read(drive,ins["cases"])
    registry=read(drive,ins["b11"])
    gaps=read(drive,ins["gaps"])
    matrix=read(drive,ins["matrix"])
    axes=read(drive,ins["axes"])
    old_downloads=read(drive,ins["prior_downloads"])
    shards=read(drive,parent["inputs"]["shards"])
    by_name={x["dataset"]:x for x in shards["rows"]}
    pending=[x for x in cases if not x["case_closed"]]
    require(len(cases)==len({x["case_id"] for x in cases})==602 and len(pending)==prior["remaining"] and
            len(registry)==len(by_name)==70,"R125_CASE_AND_DATASET_ROSTER")
    if "index" not in state["state"]:
        index=build_receipts(drive,parent["inputs"],prior)
        require(sum(map(len,index.values()))==prior["input_receipts"]+prior["new_b10"],"R125_INHERITED_B10_ROSTER")
        buckets=[immutable(drive,mapping["CROSS_VERSION_INDEX"],name,body,"application/zip") for name,body in originals.shards(index)]
        legacy=originals.legacy_evidence(matrix,read(drive,ins["cross_history"]))
        legacy_ref=object_file(drive,mapping["CROSS_VERSION_INDEX"],"R125_LEGACY_REFERENCES.json",legacy|{"ledger":ins["legacy_units"]})
        history_ref=recover_history(drive,mapping["GITHUB_HISTORY"],ins)
        roster, days=originals.wide_plan(cases,axes,index)
        plan_ref=object_file(drive,mapping["EVIDENCE_TASKS"],"R125_WIDE_COMPLETE_INTERVAL_TASKS.json",
                             {"cases":roster,"days":days,"reader":"BACKER_LONG_AND_OFFICIAL_INSTITUTIONAL_ARCHIVES"})
        suspected=originals.suspicious(drive,index)
        suspect_ref=object_file(drive,mapping["CROSS_VERSION_INDEX"],"R125_RISK_DATASET_ORIGINAL_READBACK.json",suspected)
        state=new_state(runtime,state,index={"receipt_shards":buckets,"legacy":legacy_ref,"history":history_ref,
                                             "plan":plan_ref,"suspect":suspect_ref},
                        base_groups=sorted({x["group_id"] for x in pending}),wide_offset=0,wide_parts=[],executions=[])
    index=state["state"]["index"]
    roster=read(drive,index["plan"])
    suspects=read(drive,index["suspect"])
    if "sources" not in state["state"]:
        public=sources.plan(cases,registry,axes)
        snapshots=source_snapshots(drive,mapping["SOURCE_EVIDENCE"],public)
        state=new_state(runtime,state,sources=snapshots)
    snapshot=state["state"]["sources"]
    fetched=list(originals_from_snapshots(drive,snapshot))
    fetched=[(m|{"status":"PUBLISHER_ACCESS_INTERSTITIAL"},b) if b and len(b)<12000 and
            b"<title>Challenge Validation</title>" in b else (m,b) for m,b in fetched]
    evidence_table=[meta for meta,_ in fetched]
    refs=index|{"public_snapshots":snapshot}
    seen_execution=state["state"]["executions"]
    begun=monotonic()
    days=roster["days"]
    # A first checkpoint guarantees that the real workflow exercises recovery on a fresh run.
    initial_slice=not seen_execution
    this_run={"run":runtime.run,"attempt":runtime.attempt}
    offset=state["state"]["wide_offset"]
    existing=state["state"]["wide_parts"]
    while offset<len(days):
        end=min(offset+192,len(days))
        label=f"R125_INSTITUTIONAL_DAY_{offset:05d}_{end:05d}.json"
        part=child_if_present(drive,mapping["EVIDENCE_TASKS"],label)
        if part is None:
            validated=originals.read_wide_work(drive,days[offset:end])
            part=object_file(drive,mapping["EVIDENCE_TASKS"],label,validated)
        require([r["day"] for r in read(drive,part)]==[r["day"] for r in days[offset:end]],"R125_WIDE_PART_COMPLETE")
        existing=existing+[part]
        offset=end
        state=new_state(runtime,state,wide_offset=end,wide_parts=existing)
        if initial_slice or monotonic()-begun>660:
            break
    if offset<len(days):
        state=new_state(runtime,state,executions=seen_execution+[this_run])
        report=report_base(drive,runtime,state,prior,work,refs,source_evidence_count=sum(x["status"]=="RECEIVED" for x in evidence_table),
              wide_days_total=len(days),remaining=prior["remaining"],last_step="COMPLETE_INTERVAL_READBACK",
              lanes={lane:{"starting":sum(x["processing_lane"]==lane for x in pending),"closed":0,
                           "remaining":sum(x["processing_lane"]==lane for x in pending)} for lane in resolve.LANES})
        publish_state(drive,mapping["FINAL_REPORT"],report,args)
        return
    by_day=[r for part in existing for r in read(drive,part)]
    require(len({r["day"] for r in by_day})==len(days),"R125_COMPLETE_WIDE_DAY_LEDGER")
    official,legacy_stats,swaps=resolve.legacy_units(exact_bytes(drive,ins["legacy_units"]),{q["day"] for q in days})
    official_keys, official_index=resolve.public_key_records(fetched,official)
    wide=originals.wide_summary(roster["cases"],by_day,official_keys)
    wide_ref=child_if_present(drive,mapping["EVIDENCE_TASKS"],"R125_44_WIDE_COMPLETE_PERIODS.json")
    if wide_ref is None:
        wide_ref=object_file(drive,mapping["EVIDENCE_TASKS"],"R125_44_WIDE_COMPLETE_PERIODS.json",
                             {"cases":wide,"legacy_sources":legacy_stats,"official_matched_date_keys":len(official_keys),"daily_original_chunks":existing})
    refs["wide_complete_intervals"]=wide_ref
    ndc = next((resolve.ndc_months(raw) for m,raw in fetched if "ndc_monthly_native" in m["keys"]),[])
    qualification=resolve.initial_candidates(cases,gaps,matrix,fetched,suspects,old_downloads)
    stage_plan=child_if_present(drive,mapping["B09_REPAIR"],"R125_PROBE_PLAN.json")
    if stage_plan is None:
        stage_plan=object_file(drive,mapping["B09_REPAIR"],"R125_PROBE_PLAN.json",{"candidates":qualification,"source_refs":snapshot})
    require(read(drive,stage_plan)["candidates"]==json.loads(encode(qualification)),"R125_REPLAY_PINNED_PROBES")
    repair_basis=stage_plan
    anomalies, fx_requests = {}, []
    if resume:=release.get("continuation"):
        evidence_refs=resume["supplemental_evidence"]
        anomalies=archived_native_anomaly(drive,evidence_refs["native_date_anomaly"])
        additional,fx_requests=fx_extra_evidence(drive,evidence_refs["fx_publisher_day"],suspects)
        fetched.extend(additional)
        evidence_table.extend(meta for meta,_ in additional)
        refs["recovery"] = {"genesis_release":resume["genesis_release"],"checkpoint":resume["checkpoint"],
                            "supplemental_evidence":evidence_refs}
    collected, stages, claimed = [],[],set()
    isolate=None
    for name,requested in (("QUALIFICATION_1",qualification),("CONFIRMED_REPAIR_2",None),("ARCHIVED_PUBLISHER_PROBE_3",fx_requests)):
        if requested is None:
            requested=resolve.confirms_repair(qualification,collected,ndc,by_name)
        if not requested:
            continue
        basis=evidence_refs["fx_publisher_day"] if name=="ARCHIVED_PUBLISHER_PROBE_3" else repair_basis
        compiled=[resolve.special_compile(x,by_name,basis) for x in requested]
        keys={exact_query_key(x["parameters"]) for x in compiled}
        require(len(keys)==len(compiled) and not keys & claimed and
                len(claimed|keys)<=release["scope"]["maximum_distinct_queries"],"R125_AUTHORIZED_SCOPE_CANDIDATES")
        claimed.update(keys)
        isolate=isolate or active_isolation(runtime.run)
        stage=runtime.on_batch(name,compiled)
        stages.append(stage)
        collected.extend(stage.get("observations",[]))
        if stage.get("wait"):
            wait=stage["wait"]
            current=runtime.master.head()
            progress=report_base(drive,runtime,current,prior,work,refs,disposition="ACTIVE" if wait=="RUNNING_REPAIR" else wait,
                stages=stages,actual_http=sum(x.get("actual_http",0) for x in stages),last_step="B09_B10",
                wide_days_total=len(days),source_evidence_count=sum(x["status"]=="RECEIVED" for x in evidence_table))
            publish_state(drive,mapping["FINAL_REPORT"],progress,args)
            return
    cert,lane_checkpoints=adjudicate_lines(drive,mapping["EVIDENCE_TASKS"],cases,evidence_table,wide,
                                          matrix["stock_case_truth"],collected,swaps,anomalies)
    b11=resolve.endings(registry,matrix,cert,collected,suspects,ndc,official_index)
    closed=sum(row["case_closed"] for row in cert)
    new_closed=closed-prior["all_closed"]
    remaining=len(cert)-closed
    full=sum(x["full_hist_certification"]=="CERTIFIED" for x in b11)
    nscoped=sum(p["certification"]=="SCOPED_NATIVE_KEYS_CERTIFIED" for r in b11 for p in r["verified_partitions"])
    new_total=sum(x["bronze_receipts"] for x in stages)
    reused=sum(x["reused_receipts"] for x in stages)
    require(sum(bool(x.get("receipt_id")) and not x.get("reused_prior_receipt") for x in collected)==new_total,
            "R125_NEW_B10_REPORT_ROSTER")
    final_lanes={}
    for lane in resolve.LANES:
        ids={x["case_id"] for x in pending if x["processing_lane"]==lane}
        done=sum(x["case_id"] in ids and x["case_closed"] for x in cert)
        final_lanes[lane]={"starting":len(ids),"closed":done,"remaining":len(ids)-done,
                          "source_case_ids":sorted(ids),"checkpoint":lane_checkpoints[lane]}
    expected_gaps={(x["dataset"],x.get("symbol"),*k) for x in collected if x["phase"]=="repair" for k in x["expected_keys"]}
    resolved_gaps={(x["dataset"],x.get("symbol"),*k) for x in collected if x["phase"]=="repair" for k in x["truth_keys"]}
    refs.update({"cases":object_file(drive,mapping["CASE_LEDGER"],"R125_602_CASE_DISPOSITIONS.json",cert),
                 "b11":object_file(drive,mapping["B11_CERTIFICATION"],"R125_70_DATASET_CERTIFICATION.json",b11),
                 "b09":object_file(drive,mapping["B09_REPAIR"],"R125_INCREMENTAL_GAPS_AND_DOWNLOADS.json",collected),
                 "b10":record_public_receipts(drive,mapping,stages),
                 "sources":object_file(drive,mapping["SOURCE_EVIDENCE"],"R125_SEVEN_SOURCE_EVIDENCE_MATRIX.json",
                           {"sources":evidence_table,"official_legacy":legacy_stats,"safer_denom_rule":"NO_CAPTURE_COUNTS_AS_UNKNOWN_DENOMINATOR"}),
                 "lane_register":object_file(drive,mapping["EVIDENCE_TASKS"],"R125_EIGHT_LANE_CHECKPOINTS.json",final_lanes)})
    current=runtime.master.head()
    quota,b00,_=autonomous_quota.open_book(runtime.account,parallel=True)
    require(b00["lease"] is None,"R125_STILL_HAS_PROVIDER_LEASE")
    status="COMPLETE_BRONZE_FULL_COVERAGE" if full==70 and not remaining else "COMPLETE_WITH_DOWNLOAD_GAPS"
    phase={"run":runtime.run,"attempt":runtime.attempt,"state":status,"remaining":remaining}
    if "terminal_fact" not in current["state"]:
        current=new_state(runtime,current,terminal_fact=phase,executions=seen_execution+[this_run])
    decisive = report_base(drive,runtime,current,prior,work,refs,disposition=status,stages=stages,gaps_ledger=refs["b09"],
        closed_now=new_closed,all_closed=closed,remaining=remaining,case_count=602,b11_full=full,b11_scoped=nscoped,
        quota={"sequence":quota["sequence"],"limit":b00["limit"],"lease_released":True},lanes=final_lanes,
        actual_http=sum(x["actual_http"] for x in stages),uncertain_attempts=sum(x["uncertain_attempts"] for x in stages),
        new_receipts=new_total,reused=reused,source_evidence_count=sum(x["status"]=="RECEIVED" for x in evidence_table),
        wide_days_total=len(days),wide_period_cases=len(wide),data_release="BRONZE_ONLY_RAW_SCOPE_ADVICE",
        executions=current["state"]["executions"],spec_sha256=release["spec"]["sha256"],release_sha256=release_sha,
        provider_denominators_unknown=sum(x["provider_full_scope_denominator"] is None for x in b11),
        original_readbacks=sum(x["state"]=="LONG_EXACT_DAY_DUAL_SHA" for x in by_day),
        official_issuer_day_keys=len(official_keys),unmatched_legacy_swap_dates=len(swaps),
        incremental_gap_keys_planned=len(expected_gaps),incremental_gap_keys_verified=len(resolved_gaps),
        repairs_with_coverage=sum(x["phase"]=="repair" and x["outcome"]=="BRONZE_COVERAGE_CONFIRMED" for x in collected),
        provider_isolation=isolate,publication_scope="R125_A_B_C_NATIVE_KEY_COMPARISON",
        native_date_anomalies=list(anomalies.values()),genesis_release_sha256=genesis_sha)
    object_file(drive,mapping["FINAL_REPORT"],"R125_FINAL_BRONZE_CERTIFICATION.json",decisive)
    publish_state(drive,mapping["FINAL_REPORT"],decisive,args)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",type=Path)
    parser.add_argument("--handover",action="store_true")
    args=parser.parse_args()
    with recovery_policy():
        drive=Drive(token())
        work, shared=roots(drive)
        target=drive.child(work,"R12_5",folder=True)["id"]
        if args.handover:
            release,sha,ident,*_=governance(drive,target)
            run=int(os.environ["GITHUB_RUN_ID"]); attempt=int(os.environ["GITHUB_RUN_ATTEMPT"])
            object_file(drive,shared,f"HANDOVER_R12_5_RUN_{run}_{attempt}.json",
                        {"task_id":TASK,"workspace":target,"scope":"BRONZE_ONLY","run_id":run,"attempt":attempt,
                         "deploy_commit":release["deploy_commit"],"release_sha256":sha,"release_file_id":ident,
                         "spec_sha256":release["spec"]["sha256"],"backer_api":0,"recorded_taipei":taipei_time()})
            return
        require(args.output is not None,"R125_OUTPUT_REQUIRED")
        execute(drive,target,args)


if __name__=="__main__":
    main()
