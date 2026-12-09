"""R12.5 P4 durable preparations, bounded B00 execution, reconciliation and CURRENT."""
import argparse
from collections import Counter
import gzip
import json
import os
from time import sleep, time

from . import autonomous_quota, r123_runtime, r125_current, r125_controller as io
from . import r125_p2_replay, r125_reconcile, r125_p4_evidence as ev, r125_p4_reconcile as recon, r125_p4_rules as rule
from . import r125_p3_contracts as bronze, bulk_manifest
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time
from .v2_registry import NativeContract


PREPARED="P4_INPUT_MANIFEST.json"
AUDITED_INPUT="P4_INPUT_AUDIT.json"
PAID_FINAL="P4_B09_B10.json"
FINAL="P4_IMMUTABLE_MANIFEST.json"
AUDIT="P4_INDEPENDENT_AUDIT.json"


def execution():
    return {"run":int(os.environ["GITHUB_RUN_ID"]),"attempt":int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "job":os.environ["GITHUB_JOB"],"code_sha":os.environ["R125P4_CODE"],"workflow_sha":os.environ["GITHUB_SHA"]}


def github_output(**flags):
    if path:=os.environ.get("GITHUB_OUTPUT"):
        with open(path,"a",encoding="utf-8") as fp:
            for name,value in flags.items():
                fp.write(f"{name}={value}\n")


def raw_document(drive, ref, *, compressed=False):
    body=io.exact_bytes(drive,ref)
    return json.loads(gzip.decompress(body) if compressed else body)


class Control:
    def __init__(self,drive):
        self.drive=drive
        self.info=execution()
        board,self.shared=roots(drive)
        self.parent=drive.child(board,"R12_5",folder=True)["id"]
        self.phase=drive.child(self.parent,rule.PHASE,folder=True)["id"]
        code=self.info["code_sha"]
        self.release_ref=io.child_if_present(drive,self.phase,f"P4_RELEASE_{code}.json")
        self.continuation_ref=None
        if self.release_ref is None:
            self.continuation_ref=io.ref(drive,drive.child(self.phase,f"P4_CONTINUATION_{code}.json")["id"])
            update=io.read(drive,self.continuation_ref)
            require(update["task_id"]==rule.TASK and update["code_sha"]==code and update["phase_folder"]==self.phase and
                    update["limits"]==rule.LIMITS and update["mode"]=="CONTINUE_ORIGINAL_RELEASE_AND_BUDGET_WITH_ONE_SOURCE_WORKER",
                    "P4_CONTINUATION_SCOPE")
            self.release_ref=update["original_release"]
        self.release=io.read(drive,self.release_ref)
        self.inputs=self.release["inputs"]
        require(self.release["task_id"]==rule.TASK and self.release["phase_folder"]==self.phase and
                self.release["authorization"]=="D-006_USER_P4_DATED_BRONZE_EVIDENCE" and self.release["rules_version"]==rule.RULES and
                (self.release["code_sha"]==code or self.continuation_ref is not None and update["master"]==self.inputs["master"]) and
                self.release["limits"]==rule.LIMITS and
                self.release["approved_scope"]=="EXISTING_70_NATIVE_DATASETS_AND_EXISTING_QUERIES","P4_RELEASE_BINDING")
        self.master=r125_current.journal(drive)
        self.anchor=io.read(drive,self.inputs["master"])
        self.head,self.current=r125_current.resolve(drive,self.master)
        require(self.anchor["sequence"]==self.inputs["master"]["sequence"] and
                drive.meta(self.inputs["master"]["id"])["parents"]==[self.master.parent],"P4_MASTER_CHAIN")
        require(self.head==self.anchor or (self.current and self.current["previous"]==self.inputs["master"] and
                self.head["state"]["r125_p4"]["release"]==self.release_ref),"P4_NEWER_LEGAL_MASTER_REQUIRES_REANCHOR")
        baseline=io.read(drive,self.inputs["result_index"])
        self.prior_identity=baseline["identity"]
        self.prior=baseline["payload"]
        audit=io.read(drive,self.prior["audit"])
        require(self.prior["master"]==self.inputs["master"] and audit["identity"]==baseline["identity"] and
                audit["payload"]["pass"] is True and audit["payload"]["manifest"]==self.prior["manifest"] and
                self.anchor["state"]["r125_p3"]["independent_audit"]==self.prior["audit"],"P4_PRIOR_AUDITED_RESULTS_ANCHOR")
        self.frozen=io.read(drive,self.prior["manifest"])["payload"]
        p3_release=io.read(drive,self.frozen["inputs"]["release"])
        p2=io.read(drive,p3_release["inputs"]["p2_index"])
        p2_final=io.read(drive,p2["manifest"])
        self.zero=io.read(drive,p2_final["zero_request_replay"])
        self.history=io.read(drive,p2_final["approval"])["inputs"]
        self.baseline=io.read(drive,self.history["r125_certificate"])
        self.b10=io.read(drive,self.baseline["evidence"]["b10"])
        self.governance=io.read(drive,self.history["r125_release"])
        self.r124=io.read(drive,self.governance["inputs"]["r124_original_approval"])
        self.base_inputs={"release":self.release_ref,"predecessor":self.inputs["master"],"predecessor_report":self.inputs["result_index"],
                          "prior_index_and_masters":self.inputs["prior_history"],"prior_manifest":self.prior["manifest"],
                          "official_attempts":self.inputs["official_capture"],"prior_receipt_catalog":self.baseline["evidence"]["receipt_shards"],
                          "approved_generator_and_boundaries":{k:self.r124["inputs"][k] for k in ("shards","boundaries")}}
        self.stem=f"M{self.anchor['sequence']+1}-{digest(encode(self.base_inputs))[:16]}"
        self.out=private_dir(drive,self.phase,self.stem)
        self.events=private_dir(drive,self.phase,"EXECUTION_EVENTS")
        self.input_identity=bronze.stamp(self.base_inputs,self.stem+"-PREPARED")|{"rules_version":rule.RULES}

    def saved(self,name,folder=None):
        return io.child_if_present(self.drive,folder or self.out,name)

    def save(self,name,body,*,identity=None,pack=False,folder=None):
        raw=encode(bronze.identity_item(identity or self.input_identity,body))
        if pack:
            raw=gzip.compress(raw,mtime=0,compresslevel=6)
        return io.immutable(self.drive,folder or self.out,name,raw,"application/gzip" if pack else "application/json")

    def input_read(self,ref,*,pack=False):
        reply=raw_document(self.drive,ref,compressed=pack)
        require(reply["identity"]==self.input_identity,"P4_PREPARE_IDENTITY")
        return reply["payload"]

    def prior_read(self,key):
        entry=self.prior["artifacts"][key]
        data=raw_document(self.drive,entry["ref"],compressed=entry["gzip"])
        require(data["identity"]==self.prior_identity,"P4_P3_ARTIFACT_REVISION")
        return data["payload"]

    def event(self,stage,status,**details):
        name=f"{self.info['run']}_{self.info['attempt']}_{stage}_{status}.json"
        if not self.saved(name,self.events):
            self.save(name,{"task_id":rule.TASK,"state":status,"stage":stage,"execution":self.info,
                           "at_taipei":taipei_time(),"predecessor":self.inputs["master"]}|details,folder=self.events)

    def historical_material(self):
        bodies,matrix,axes,recipes,_=r125_p2_replay.official_originals(self.drive,self.history,self.baseline)
        return bodies,matrix,axes,recipes

    def registry(self,reverified_at,books):
        historical=self.history
        base=self.r124["inputs"]
        inventory=((historical["r123_public"],historical["r123_archive"],"public_sources"),
                   (historical["r123_supplement_index"],historical["r123_supplement_archive"],"sources"),
                   (base["sources"],base["source_archive"],"sources"))
        registry=ev.Registry(self.drive,reverified_at,inventory)
        wanted={"tpex_5301_199405","tpex_5301_199406","tpex_5301_199407","tdcc_archive","tdcc_equity",
                "tpex_fixed_income_catalog","TPEX_ASSET_SWAP_ORDER.html","bis_contract","treasury_1989","treasury_1990",
                "eia_crude","taifex_option_clearing","mops_registry","ndc_monthly_native", "taifex_dealer_daily_publication"}
        wanted|={"central_"+name for name in recon.r125_sources.POLICY_TOOLS}
        registry.add_books(books,wanted)
        public=registry.ingest_public(self.inputs["official_capture"])
        return registry,public

    def catalog(self):
        return r125_p2_replay.read_catalog(self.drive,self.baseline,self.b10)

    def original_cases(self):
        previous=self.prior_read("CASE_DECISIONS")
        raw=io.read(self.drive,self.baseline["evidence"]["cases"])
        roster={r["case_id"]:r for r in raw}
        require(len(previous)==len(roster)==602 and {r["case_id"] for r in previous}==set(roster),"P4_CASE_ROSTER_BASELINE")
        return previous,roster


def prepare(control):
    if control.saved(FINAL) or control.saved(PREPARED):
        github_output(done="true" if control.current else "false")
        return
    previous,intake=control.original_cases()
    catalog=rule.source_contracts({r["dataset"]:r["contract"] for r in control.prior_read("DATASET_ACCEPTANCE")})
    scopes=[rule.scope_for(r,intake[r["case_id"]],catalog) for r in previous]
    scopes.sort(key=lambda r:(not (r["unknown_boundary_fields"] and not r["baseline_closed"]),
                              r["dataset"],r["target_start"] or "",r["case_id"]))
    require(sum(bool(x["unknown_boundary_fields"]) and not x["baseline_closed"] for x in scopes)==29 and
            not any(x["dataset"]==bronze.MONTHLY_BI for x in scopes),"P4_UNDATED_SCOPE_OR_NDC_CASE_ROSTER")
    reverified=taipei_time()
    books,_,_,approved=control.historical_material()
    registry,public=control.registry(reverified,books)
    links=registry.originals(previous)
    tasks,news=recon.provider_plan(control.drive,scopes,registry,approved,control.catalog())
    budget=rule.plan_budget(tasks,len(public["attempts"]))
    require(sum(len(prior.get("official_sources",())) for row in previous if not row["closed"] for prior in (row["evidence"],))==275,
            "P4_P3_OPEN_REFERENCE_BASELINE")
    scope_ref=control.save("P4_PREPARED_SCOPE.json.gz",scopes,pack=True)
    plan_ref=control.save("P4_PREPARED_TASKS.json",budget)
    fx_ref=control.save("P4_FX_EDITION_AND_PRIOR_CAPTURE.json",news)
    summary={"reverified_at":reverified,"scope":scope_ref,"tasks":plan_ref,"fx_old_proof":fx_ref,
             "case_roster":len(scopes),"official_link_occurrences_reverified":sum(map(len,links.values())),
             "identity_files":control.base_inputs,"execution":control.info}
    control.save(PREPARED,summary)
    github_output(done="false")
    print(json.dumps({"prepared_cases":len(scopes),"dated_scope_gaps":29,"tasks":len(tasks),
                      "official_attempts":len(public["attempts"]),"historical_objects_read":len(registry.entries)}),flush=True)


def verify_input(control):
    if control.saved(AUDITED_INPUT):
        return
    prep_ref=control.saved(PREPARED)
    prep=control.input_read(prep_ref)
    plan=control.input_read(prep["tasks"])
    require(plan==rule.plan_budget(plan["finite_tasks"],plan["official_attempts_charged"]),"P4_FINITE_BUDGET_PREFLIGHT")
    registry=ev.Registry(control.drive,taipei_time(),())
    archive=registry.ingest_public(control.inputs["official_capture"])
    notice,raw=recon.known(registry,ev.FX_NOTICE)
    official=ev.fx_notice(raw) if raw else None
    _,approved=control_catalog(control)
    scopes={x["case_id"]:x for x in control.input_read(prep["scope"],pack=True)}
    for task in plan["finite_tasks"]:
        parameters=task["parameters"]
        day=parameters["start_date"]
        require(official and task["source"]["evidence_id"]==notice["evidence_id"] and
                task["source"]["member_sha256"]==digest(raw) and day in official["explicit_days"] and
                parameters=={"dataset":bronze.FX,"start_date":day,"end_date":day} and
                all(recon.overlaps(scopes[x],day) and scopes[x]["dataset"]==bronze.FX for x in task["case_ids"]),
                "P4_PREFLIGHT_UNATTRIBUTED_PAID_QUERY")
        compile_task(task,approved,prep["tasks"])
    require(len(archive["attempts"])==plan["official_attempts_charged"],"P4_PUBLIC_LEDGER_PREFLIGHT")
    control.save(AUDITED_INPUT,{"pass":True,"stage":"BEFORE_ANY_BACKER_HTTP","manifest":prep_ref,"task_manifest":prep["tasks"],
                              "authorized_distinct":len(plan["finite_tasks"]),"execution":control.info})


def control_catalog(control):
    base=control.r124["inputs"]
    recipes=io.read(control.drive,base["shards"])["rows"]
    return base,{x["dataset"]:x for x in recipes}


def compile_task(task,registry,plan):
    dataset=task["parameters"]["dataset"]
    item=registry[dataset]["normal"][0]
    window=r125_reconcile.candidate(dataset,None,task["parameters"]["start_date"],task["parameters"]["end_date"],
                                    task["logical_keys"],task["source"]["source_key"] if task["source"].get("source_key") else ev.FX_NOTICE,
                                    "E01","repair",task["case_ids"])
    window["p4_task_id"]=task["task_id"]
    if task["kind"]!="REFRESH_PUBLISHED_REVISION":
        return r125_reconcile.special_compile(window,registry,plan)
    contract=NativeContract(**item["contract"])
    source={"p4_published_revision":task["edition"],"p4_notice":task["source"],"p4_authorized_manifest":plan}
    compiled=bulk_manifest.compile_window(rule=contract,mode="MARKET_DAY",params=task["parameters"],lane=item["lane"],
        venue=item.get("market"),version="FinMind_v4_native_history_v26",
        coverage=[{"subject":dataset,"native_key":key} for key in task["logical_keys"]],evidence=source,raw_limit=item["raw_limit"],
        completeness={"method":"deferred_source_reconciliation","verifier":"OFFICIAL_EXPECTED_KEYS","native_universe":"FULL_RESPONSE_SCOPE"},
        publication_revision=task["edition"])
    return compiled|{"legacy_repair":True,"r123_candidate":window}


class Provider(io.Runner):
    campaign="R12_5_P4_DATED_BRONZE"
    task_id=rule.TASK


def provider(control):
    if control.saved(PAID_FINAL):
        github_output(ready="true")
        return
    prep=control.input_read(control.saved(PREPARED))
    audit=control.input_read(control.saved(AUDITED_INPUT))
    require(audit["pass"] and audit["task_manifest"]==prep["tasks"] and audit["manifest"]==control.saved(PREPARED) and
            audit["execution"]["job"]=="verify_input","P4_DATA_ADMISSION_WITHOUT_INDEPENDENT_AUDIT")
    plan=control.input_read(prep["tasks"])
    candidates=plan["finite_tasks"]
    if not candidates:
        control.save(PAID_FINAL,{"state":"NO_ADMITTED_TASKS","actual_http":0,"uncertain_attempts":0,"observations":[]})
        github_output(ready="true")
        return
    require(not control.current and control.head==control.anchor,"P4_NO_BACKER_AFTER_CURRENT")
    iso=r123_runtime.check_provider_isolation(control.info["run"],broker_workflow=rule.WORKFLOW,entry_module="r125_p4")
    base,recipes=control_catalog(control)
    baseline={name:io.read(control.drive,base[name]) for name in ("base","delta","r122_checkpoint","r123_master","checkpoint")}
    work,_=roots(control.drive)
    refs=[]
    for version in ("R12_3","R12_4","R12_5"):
        p=control.drive.child(work,version,folder=True)["id"]
        d=control.drive.child(p,"CONTROL",folder=True)["id"]
        refs.append(control.drive.child(d,"VERIFIED_REQUEST_INDEX",folder=True)["id"])
    runtime=Provider(control.drive,control.phase,control.r124,control.release_ref["sha256"],control.release_ref["id"],baseline,
                     extra_indexes=refs,checkpoint_folder="P4_B09_BATCH_CHECKPOINTS")
    windows=[compile_task(task,recipes,prep["tasks"]) for task in candidates]
    for turn in range(3):
        stage=runtime.on_batch("P4_APPROVED_DATED_BATCH_1",windows,bounded_policy={
            "seconds":270,"attempts":rule.LIMITS["attempts_per_task"],"source_workers":1})
        attempts=stage.get("actual_http",0)+stage.get("uncertain_attempts",0)
        require(attempts<=plan["max_planned_backer_attempts"]<=rule.LIMITS["backer_http"],"P4_PAID_ATTEMPT_FENCE")
        if stage.get("wait") not in {"RUNNING_REPAIR","WAIT_PROVIDER","WAIT_CAPACITY"}:
            break
        due=stage.get("next_retry_epoch")
        if not due or due-time()>60 or stage["wait"]!="RUNNING_REPAIR" or turn>=2:
            break
        sleep(max(0,min(60,due-time()+1)))
    if stage.get("wait") in {"RUNNING_REPAIR","WAIT_PROVIDER","WAIT_CAPACITY"}:
        control.event("provider","CHECKPOINTED",provider=stage)
        github_output(ready="false")
        return
    quota,view,_=autonomous_quota.open_book(runtime.account,parallel=True)
    control.save(PAID_FINAL,stage|{"account_quota_checkpoint":{"sequence":quota["sequence"],"sha256":digest(encode(quota)),
                          "limit":view["limit"],"folder":runtime.account.parent},"consumer_isolation":iso,
                          "paid_budget_admission":prep["tasks"],"source_workers":1,"execution":control.info})
    github_output(ready="true")
    print(json.dumps({"provider_http":stage.get("actual_http",0),"b10_receipts":stage.get("bronze_receipts",0)}),flush=True)


def outcome_counts(decisions, scope, events, bundles, stage, public, links, registry, externals, baseline_receipts, before):
    newly=Counter(d["state"] for d in decisions if d["closed"] and not d["before"]["closed"])
    enriched=Counter(d["state"] for d in decisions)
    positive,revised=recon.key_events(events)
    pending=[d for d in decisions if not d["closed"]]
    refs=[x for x in before if not x["closed"]]
    p3_refs=[x for row in refs for x in row["evidence"]["official_sources"]]
    recovered=[registry.entries[evidence_id][0] for row in refs for evidence_id in links[row["case_id"]]]
    b10=sum(e["status"]=="ACCEPTED_B10_NATIVE_BYTES" for e in events)
    billed=stage.get("actual_http",0)+stage.get("uncertain_attempts",0)
    return {"cases":len(decisions),"states":dict(enriched),"remaining":len(pending),"newly_closed":dict(newly),
            "reopened":sum(d["before"]["closed"] and not d["closed"] for d in decisions),
            "official_repair_requests":len(public["attempts"]),"backer_attempts_confirmed":stage.get("actual_http",0),
            "backer_attempts_uncertain":stage.get("uncertain_attempts",0),"backer_http_charged":billed,
            "distinct_backer_queries_executed":sum(e["status"]=="ACCEPTED_B10_NATIVE_BYTES" for e in events),
            "receipt_count":baseline_receipts+stage.get("bronze_receipts",0),"new_b10_receipts":stage.get("bronze_receipts",0),
            "accepted_task_readbacks":b10,"new_valid_keys":len(positive),"same_key_value_revisions":len(revised),
            "paid_attempt_retries_confirmed_or_uncertain":max(0,billed-len({e["task_id"] for e in events}) ) if b10==len(events) else None,
            "p3_reused_official_objects":len({r["evidence_id"] for r in recovered}),"p3_open_references":len(p3_refs),
            "p3_open_case_links_reverified":len(recovered),
            "p3_original_times_unknown_before":sum(not v.get("retrieved_at") for v in p3_refs),
            "p3_original_times_unknown_after":sum(not v["original_retrieved_at"] for v in recovered),
            "p3_unreadable_original_references":len(p3_refs)-len(recovered),"official_archive_objects":len(registry.entries),
            "open_boundary_scopes":sum(bool(x["unknown_boundary_fields"]) and not x["baseline_closed"] for x in scope),
            "licensed_external_rows":len(externals),
            "case_reason_counts":dict(Counter(d["reason"] for d in pending)),
            "budgets_remaining":{"official_http":rule.LIMITS["official_http"]-len(public["attempts"]),
                                 "backer_http":rule.LIMITS["backer_http"]-billed}}


def report_text(identity,report):
    c=report["counts"]; states=c["states"]
    return ("# R12.5 P4 指定日期官方證據與修復驗收\n\n"
            f"修訂 {identity['revision']}，輸入雜湊 `{identity['input_manifest_hash']}`。\n\n"
            f"- 逐案重判 {c['cases']} 件。驗證結案 {states.get('VERIFIED_CLOSED',0)} 件，"
            f"合理無資料 {states.get('REASONABLE_NO_DATA',0)} 件，來源限制 {states.get('LIMITATION_DOCUMENTED',0)} 件，"
            f"待處理 {c['remaining']} 件。外部缺件 {states.get('EXTERNAL_EVIDENCE_REQUIRED',0)} 件，仍有證據衝突 "
            f"{states.get('EVIDENCE_CONFLICT',0)} 件。\n"
            f"- 官方 HTTP {c['official_repair_requests']} 次。Backer HTTP 已確認 {c['backer_attempts_confirmed']} 次，"
            f"結果待確認 {c['backer_attempts_uncertain']} 次。新增收據 {c['new_b10_receipts']} 張，"
            f"新增有效鍵 {c['new_valid_keys']} 個，同鍵數值修訂 {c['same_key_value_revisions']} 個。\n"
            f"- 回讀 {c['p3_reused_official_objects']} 個既有官方物件，涵蓋 {c['p3_open_case_links_reverified']} 條待結案件引用。"
            f" 原取得時間仍未知 {c['p3_original_times_unknown_after']} 條。\n"
            f"- 剩餘官方 HTTP {c['budgets_remaining']['official_http']} 次，Backer HTTP {c['budgets_remaining']['backer_http']} 次。\n\n"
            "覆蓋僅按已證實原生鍵及適用版本計算。台北公告隔日可用，歷史發布未證實的版本保留 UNKNOWN。\n")


def reconcile(control):
    if control.saved(FINAL):
        return
    prepared_ref=control.saved(PREPARED)
    prepared=control.input_read(prepared_ref)
    plan=control.input_read(prepared["tasks"])
    provider_ref=control.saved(PAID_FINAL)
    stage=control.input_read(provider_ref)
    prior,case_intake=control.original_cases()
    scopes=control.input_read(prepared["scope"],pack=True)
    books,_,_,approved=control.historical_material()
    registry,public=control.registry(prepared["reverified_at"],books)
    links=registry.originals(prior)
    b10=io.ref(control.drive,stage["b10"]) if stage.get("b10") else None
    receipts=io.read(control.drive,b10)["receipts"] if b10 else {}
    paid=recon.replay_b10(control.drive,plan["finite_tasks"],stage,receipts)
    catalog=control.catalog()
    original_receipts={x["original_receipt_id"] for x in prior}
    simple={r["receipt_id"]:{"receipt_id":r["receipt_id"],"request_id":r["request_id"],"files":[
        {"file_id":p["file_id"],"raw_sha256":p["raw_sha"],"packed_sha256":p["packed_sha"]} for p in r["files"]]}
        for items in catalog.values() for r in items if r["receipt_id"] in original_receipts}
    inventory=io.read(control.drive,control.inputs["cbdas_inventory"])
    require(inventory["candidate_licensed_daily_originals"]==[],"P4_EXTERNAL_INVENTORY_NEW_DATED_DELIVERY_REVIEW")
    decisions,bundles,external,stock,months=recon.adjudicate(prior,case_intake,scopes,links,registry,(),approved,paid,simple,{})
    coverage=recon.coverage(control.prior_read("DATASET_ACCEPTANCE"),decisions,paid,stock)
    counts=outcome_counts(decisions,scopes,paid,bundles,stage,public,links,registry,external,
                          control.prior_read("REPORT")["archived_receipts"],prior)
    counts["budgets_remaining"]["distinct_backer_queries"]=rule.LIMITS["distinct_queries"]-plan["distinct_backer_queries"]
    counts["official_months_checked"]={kind:sum(k==kind and v[1] is not None for (k,m),v in months.items()) for kind in ("lending","fee")}
    original_refs=sorted((r for r,_ in registry.entries.values()),key=lambda x:x["evidence_id"])
    terminal={"state":"P4_BOUNDED_EXECUTION_COMPLETE_WITH_OPEN_EVIDENCE" if counts["remaining"] else "P4_CASES_RECONCILED",
              "remaining":counts["remaining"],"counts":counts,"provider_historical_denominator":rule.UNKNOWN}
    revision_facts={"preparation":prepared_ref,"audited_preparation":control.saved(AUDITED_INPUT),"provider":provider_ref,
                    "b10":b10,"official_attempts":control.inputs["official_capture"],"official_registry_sha256":digest(encode(original_refs)),
                    "approved_queries":prepared["tasks"],"continuation":control.continuation_ref}
    root={"base":control.base_inputs,"executed":revision_facts}
    identity=bronze.stamp(root,f"M{control.anchor['sequence']+1}-{digest(encode(root))[:16]}")|{"rules_version":rule.RULES}
    source_table=rule.source_contracts({r["dataset"]:r["contract"] for r in coverage})
    dependencies={"by_dataset":{r["dataset"]:r["case_ids"] for r in coverage},
                  "shared_calendar":[a["case_id"] for a in scopes if a["dataset"]==bronze.CALENDAR],
                  "pending":sorted(x["case_id"] for x in decisions if not x["closed"])}
    report={"task_id":rule.TASK,"counts":counts,"stock_5301_months":{m:{k:v for k,v in body.items() if k!="native"} for m,(_,body) in stock.items()},
            "fx_publication":control.input_read(prepared["fx_old_proof"])["notice"],
            "archive_or_receipt_count_method":"verified baseline plus unique new accepted B10 receipts",
            "state":terminal["state"],"execution":control.info}
    data={"CASE_SCOPE":scopes,"EVIDENCE_BUNDLES":{"cases":bundles,"verified_originals":original_refs,"official_fetch_attempts":public["attempts"],
              "original_discrepancies":registry.mismatches},"SOURCE_CONTRACTS":source_table,"TASK_MANIFEST":plan,
          "REVISION_EVENTS":paid,"CASE_DECISIONS":decisions,"EXTERNAL_REQUIREMENTS":{"cbdas":external,"legal_archive_search":inventory,
              "other_pending":[{"case_id":x["case_id"],"requirement":x["next_requirement"],"state":x["state"]} for x in decisions if not x["closed"]]},
          "COVERAGE":coverage,"DEPENDENCY_GRAPH":dependencies,"REPORT":report,"TERMINAL":terminal}
    refs={}
    for role,value in data.items():
        pack=role in {"COVERAGE","CASE_DECISIONS","EVIDENCE_BUNDLES","CASE_SCOPE","SOURCE_CONTRACTS"}
        refs[role]={"ref":control.save(role+".json"+(".gz" if pack else ""),value,identity=identity,pack=pack),"gzip":pack}
    human=io.immutable(control.drive,control.out,"REPORT.md",report_text(identity,report).encode(),"text/markdown")
    control.save(FINAL,{"task_id":rule.TASK,"identity_inputs":root,"outputs":refs,"human_report":human,
                         "execution":control.info,"previous":control.inputs["master"]},identity=identity)
    print(json.dumps({"remaining":counts["remaining"],"new_keys":counts["new_valid_keys"],"paid":counts["backer_http_charged"],
                      "official":counts["official_repair_requests"]}),flush=True)


def load_final(control):
    ref=control.saved(FINAL)
    raw=io.read(control.drive,ref)
    identity=raw["identity"]
    require(identity["input_manifest_hash"]==digest(encode(raw["payload"]["identity_inputs"])) and
            identity["rules_version"]==rule.RULES,"P4_FINAL_REVISION_BOUNDARY")
    return ref,identity,raw["payload"]


def commit(control):
    ref,identity,manifest=load_final(control)
    audit_ref=control.saved(AUDIT)
    audit=io.read(control.drive,audit_ref)
    require(audit["identity"]==identity and audit["payload"]["pass"] is True and audit["payload"]["manifest"]==ref and
            audit["payload"]["execution"]["job"]=="verify_final","P4_FINAL_INDEPENDENT_AUDIT_REQUIRED")
    terminal=io.read(control.drive,manifest["outputs"]["TERMINAL"]["ref"])
    require(terminal["identity"]==identity,"P4_TERMINAL_IDENTITY")
    p=r125_current.pointer(control.anchor,predecessor=control.inputs["master"],identity=identity,manifest=ref,
                           audit=audit_ref,terminal=terminal["payload"])
    stamp={"task_id":rule.TASK,"release":control.release_ref,"manifest":ref,"independent_audit":audit_ref,
           "identity":identity,"counts":terminal["payload"]["counts"],"execution":control.info}
    if control.current:
        stamp=control.head["state"]["r125_p4"]
    state=control.anchor["state"]|{r125_current.CURRENT:p,"r125_p4":stamp,
            "terminal_fact":terminal["payload"]|{"identity":identity,"run":stamp["execution"]["run"],
                                               "historical_terminal":control.inputs["master"]}}
    final=r125_current.publish(control.drive,control.master,control.anchor,state,p)
    current,readback=r125_current.resolve(control.drive,control.master)
    require(current==final and readback==p,"P4_CURRENT_COMMITTED_READBACK")
    latest=io.ref(control.drive,p["master_file_id"])|{"sequence":current["sequence"]}
    index=control.save("P4_RESULTS_INDEX.json",{"master":latest,"CURRENT":p,"previous":control.inputs["master"],
                       "execution":stamp["execution"],"manifest":ref,"audit":audit_ref,"artifacts":manifest["outputs"],
                       "report":manifest["human_report"],"workspace":control.out,"historical_indexes":control.inputs["prior_history"],
                       "task_id":rule.TASK},identity=identity)
    control.save("CURRENT.json",{"authoritative_reader":"python3 -m scripts.r11_backer.r125_current --require-current",
                     "journal_root_id":control.master.parent,"CURRENT":p,"master":latest,"results_index":index,
                     "snapshot_only_canonical_pointer_is_master_head":True},identity=identity)
    print(json.dumps({"master":latest["sequence"],"current_revision":identity["revision"],"remaining":p["remaining"]}),flush=True)


def handover(control):
    ref,identity,_=load_final(control)
    index=control.saved("P4_RESULTS_INDEX.json")
    body=io.read(control.drive,index)["payload"]
    control.save(f"HANDOVER_R12_5_P4_{identity['revision']}.json",
                 {"task_id":rule.TASK,"record_type":"EVIDENCE","master":body["master"],"results":index,"manifest":ref,
                  "execution":control.info,"governance":"D-006","backer_http_in_h_job":0},identity=identity,folder=control.shared)


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("stage",choices=("prepare","verify_input","provider","reconcile","verify_final","commit","handover","current"))
    stage=cli.parse_args().stage
    from .r125_p4_verify import verify_final
    with recovery_policy():
        if stage=="current":
            drive=Drive(token()); head,current=r125_current.resolve(drive,r125_current.journal(drive))
            print(json.dumps({"sequence":head["sequence"],"CURRENT":current}))
            return
        control=Control(Drive(token()))
        control.event(stage,"STARTED")
        try:
            {"prepare":prepare,"verify_input":verify_input,"provider":provider,"reconcile":reconcile,
             "verify_final":verify_final,"commit":commit,"handover":handover}[stage](control)
        except Exception as error:
            classified=str(error) if isinstance(error,ValueError) and str(error).replace("_","").isalnum() else type(error).__name__
            control.event(stage,"FAILED",reason=classified)
            raise
        control.event(stage,"COMPLETED")


if __name__=="__main__":
    main()
