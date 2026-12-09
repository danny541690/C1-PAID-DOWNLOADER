"""Run a zero-Backer-HTTP P3 revision and commit only after independent readback."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os

from . import r125_controller as io, r125_p2_replay, r125_p2_rules
from . import r125_p3_contracts as rule, r125_p3_evidence as evidence, r125_p3_replay as replay
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import map_context, recovery_policy
from .integration_pilot import digest, encode
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time


PHASE = "P3_OFFICIAL_ACCEPTANCE"
WORKFLOW = "r12-5-p3-official-acceptance.yml"
STATUS_WITH_GAPS = "COMPLETE_ZERO_REQUEST_REPLAY_WITH_EVIDENCE_GAPS"


def execution():
    return {"code_sha":os.environ["R125P3_CODE"],"workflow_sha":os.environ["GITHUB_SHA"],
            "run":int(os.environ["GITHUB_RUN_ID"]),"attempt":int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "job":os.environ["GITHUB_JOB"]}


class Phase:
    def __init__(self, drive):
        self.drive = drive
        board, self.shared = roots(drive)
        parent = drive.child(board, "R12_5", folder=True)["id"]
        self.folder = drive.child(parent, PHASE, folder=True)["id"]
        code = execution()["code_sha"]
        self.release_ref = io.ref(drive,drive.child(self.folder,f"P3_RELEASE_{code}.json")["id"])
        self.release = io.read(drive,self.release_ref)
        self.inputs = self.release["inputs"]
        require(self.release["task_id"]==rule.TASK and self.release["phase_folder"]==self.folder and
                self.release["code_sha"]==code and self.release["rules_version"]==rule.RULES and
                self.release["authorization"]=="D-006_USER_P3_BRONZE_ZERO_NEW_PAID_HTTP" and
                self.release["paid_http_total"]==0,"P3_RELEASE_BINDING")
        binding = self.inputs["master"]
        self.anchor = io.read(drive,binding)
        self.master = DriveJournal(drive.child(drive.child(parent,"CONTROL",folder=True)["id"],"B00_MASTER",folder=True)["id"],
                                   drive.access)
        self.head = self.master.head()
        require(self.anchor["sequence"]==binding["sequence"] and
                drive.meta(binding["id"])["parents"]==[self.master.parent],"P3_BASE_MASTER_JOURNAL")
        self.index = io.read(drive,self.inputs["p2_index"])
        self.p2_final = io.read(drive,self.index["manifest"])
        old_audit = io.read(drive,self.index["audit"])
        require(self.index["master"]==binding and old_audit["pass"] is True and old_audit["input_manifest"]==self.index["manifest"] and
                self.anchor["state"]["r125_p2"]["independent_audit"]==self.index["audit"] and
                self.anchor["state"]["r125_p2"]["immutable_manifest"]==self.index["manifest"] and
                self.index["delta_and_b10"]==self.p2_final["delta_and_b10"],"P3_PRIOR_EVIDENCE_CHAIN")
        current = self.head["state"].get("r125_p3",{})
        require(self.head==self.anchor or (self.head["sequence"]==self.anchor["sequence"]+1 and
                self.head["previous"]==binding["sha256"] and current.get("release")==self.release_ref),
                "P3_NEWER_MASTER_REQUIRES_VERIFIED_SUCCESSOR_BINDING")
        self.events = private_dir(drive,self.folder,"EXECUTION_EVENTS")
        self.zero_ref = self.p2_final["zero_request_replay"]
        self.zero = io.read(drive,self.zero_ref)
        self.identity_inputs = {"release":self.release_ref,"bound_inputs":self.inputs,
                                "historical_final":self.index["manifest"],"historical_independent_audit":self.index["audit"],
                                "zero_replay":self.zero_ref,"scan_roster":self.zero["scan_roster"],"scan_parts":self.zero["scan_parts"],
                                "historical_artifacts":self.index["artifacts"],"historical_delta":self.index["delta_and_b10"]}
        revision = f"M{binding['sequence']+1}-{digest(encode(self.identity_inputs))[:16]}"
        self.identity = rule.stamp(self.identity_inputs, revision)
        self.out = private_dir(drive,self.folder,revision)

    def saved(self, name, folder=None):
        return io.child_if_present(self.drive,folder or self.out,name)

    def artifact(self, name, data, *, pack=False, folder=None):
        raw = encode(rule.identity_item(self.identity,data))
        if pack:
            raw = gzip.compress(raw, compresslevel=6, mtime=0)
        return io.immutable(self.drive,folder or self.out,name,raw,"application/gzip" if pack else "application/json")

    def load(self, link, *, pack=False):
        data = io.exact_bytes(self.drive,link)
        item = json.loads(gzip.decompress(data) if pack else data)
        require(item["identity"]==self.identity,"P3_MIXED_OUTPUT_REVISION")
        return item["payload"]

    def event(self, stage, event, **fields):
        env=execution()
        name=f"{env['run']}_{env['attempt']}_{stage}_{event}.json"
        if not self.saved(name,self.events):
            self.artifact(name,{"task_id":rule.TASK,"stage":stage,"state":event,"execution":env,
                               "at_taipei":taipei_time(),"release":self.release_ref}|fields,folder=self.events)

    def scan_material(self):
        roster = io.read(self.drive,self.zero["scan_roster"])
        with ThreadPoolExecutor(max_workers=6) as pool:
            parts=list(map_context(pool,lambda ref:io.read(self.drive,ref),self.zero["scan_parts"]))
        scans = []
        for part in parts:
            require(part["from"]==len(scans) and part["through_exclusive"]==len(scans)+len(part["entries"]),
                    "P3_SCAN_CURSOR_CHAIN")
            require(all(x["receipt"]==row for x,row in zip(part["entries"],roster[part["from"]:part["through_exclusive"]],strict=True)),
                    "P3_SCAN_AND_ROSTER_IDENTITY")
            scans.extend(part["entries"])
        require(len(scans)==len(roster)==sum(self.zero["counts"]["scan_status"].values()) and
                len({r["receipt_id"] for r in roster})==len(roster),"P3_PREVIOUS_SCAN_ROSTER")
        return scans

    def material(self):
        history_approval = io.read(self.drive,self.p2_final["approval"])
        historical = history_approval["inputs"]
        baseline=io.read(self.drive,historical["r125_certificate"])
        books,matrix,axes,recipes,old_release=r125_p2_replay.official_originals(self.drive,historical,baseline)
        approved = io.read(self.drive,old_release["inputs"]["r124_original_approval"])
        boundaries=io.read(self.drive,approved["inputs"]["boundaries"])
        boundaries={x["dataset"]:x for x in boundaries["rows"]}
        require(set(recipes)==set(boundaries), "P3_BOUNDARY_ROSTER")
        contracts={ds:rule.approved_contract(recipe,boundaries.get(ds,{})) for ds,recipe in recipes.items()}
        require(len(contracts)==70,"P3_APPROVED_DATASET_SCOPE")
        return books,matrix,axes,contracts

    def receipts(self, scans, contracts):
        delta=io.read(self.drive,self.index["delta_and_b10"])
        require(delta["b10"]==self.inputs["b10"]["id"],"P3_BASE_B10_BINDING")
        captures=replay.accepted_captures(self.drive,io.read(self.drive,self.inputs["b10"]),delta,scans,contracts)
        return captures, delta


def format_report(identity, result):
    c=result["counts"]; s=c["states"]; d=result["delta_manifest"]; k=result["replayed_key_counts"]
    return (
        "# R12.5 P3 Bronze 官方驗收\n\n"
        f"主帳預定接續版本 {result['successor_sequence']}，修訂 `{identity['revision']}`。\n\n"
        f"- 輸入指紋 `{identity['input_manifest_hash']}`，規則 `{identity['rules_version']}`。\n"
        f"- {c['cases']} 案逐筆重判，{c['previous_pending_executed']} 件前版待處理已由八線執行。"
        f" 已驗證結案 {s.get('VERIFIED_CLOSED',0)}，來源限制 {s.get('LIMITATION_DOCUMENTED',0)}，待處理 {c['remaining']}。"
        f" 本輪新增核銷 {c['newly_closed']}，重開 {c['reopened']}。\n"
        f"- 重用 {c['archived_scan_verified']} 筆前版已雙 SHA 核對的掃描證據，另直接回讀 {c['originals_reread']} 份既有原件。"
        f" FX 合併 {k['new_fx_core_native_keys']} 個核心原生鍵，其中 {k['fx_cross_confirmed']} 個有前版同日交叉證據。"
        f" 自營商原件合併 {k['new_dealer_core_native_keys']} 個觀測鍵。\n"
        f"- {c['datasets']} 項資料集完成本輪分層評估。FinMind 新增請求 {d['actual']['new_backer_http']}，"
        f"重試 {d['actual']['retries']}，新增收據 {d['actual']['new_receipts']}，已證實供應缺鍵 {d['distinct_confirmed_missing_keys']}。\n"
        f"- 七來源原文、持續缺口、逐筆裁決及分母見同版結果索引。品質、數值和 PIT 依契約分開核證。"
        "\n\n## 剩餘處置\n\n" + "\n".join(f"- {name} `{count}`" for name,count in result["remaining_reasons"].items())+"\n"
    )


def shape_graph(cases, contracts):
    shaped=[{"case_id":x["case_id"],"scope":x["scope"],"prior_closed":x["before"]["closed"]} for x in cases]
    graph=r125_p2_rules.dependency_graph(shaped,contracts.values())
    graph["current_open"]=sorted(x["case_id"] for x in cases if not x["closed"])
    graph["linked_rejudgement"]=sorted(x["case_id"] for x in cases if x["execution"]["trigger"]=="CASE_LINKED_CAPTURE")
    graph["calendar_consumers_open_cases"]=sorted(x["case_id"] for x in cases if not x["closed"] and
        (x["scope"]["dataset"]==rule.CALENDAR or x["scope"]["dataset"] in graph["shared_dependencies"][rule.CALENDAR]["consumers"]))
    return graph


def replay_inputs(control):
    if control.saved("P3_IMMUTABLE_MANIFEST.json"):
        return
    source_books, publisher_index, axes, contracts=control.material()
    history=control.index["artifacts"]
    previous=io.read(control.drive,history["cases"])
    p2_coverage=io.read(control.drive,history["final_coverage"])
    reproduction=replay.reproduce(control.anchor,previous,p2_coverage)
    scans=control.scan_material()
    captures, delta=control.receipts(scans,contracts)
    official=evidence.Evidence(source_books,list(evidence.load_delta(control.drive,control.inputs["official_recovery"])),
                control.inputs["official_recovery"],io.exact_bytes(control.drive,control.inputs["p2_calendar"]),
                control.inputs["p2_calendar"],io.read(control.drive,history["matched_witnesses"]),
                issuer_intervals=axes["issuer_intervals"],publisher_index=publisher_index,
                provider_rosters=[io.read(control.drive,ref)|{"roster_archive":ref} for ref in control.inputs.get("provider_rosters",())])
    observed, physical, shapes=replay.observed_inputs(scans,captures)
    decisions,rejected=replay.assess_cases(previous,observed,captures,official,contracts,scans)
    graph=shape_graph(decisions,contracts)
    coverage=replay.build_coverage(contracts,p2_coverage,observed,physical,captures,official,graph,decisions)
    changes={ds:len({k for k in observed[ds] if rule.era_of(k)==rule.CORE}-
                    rule.keyset(next(x for x in p2_coverage if x["dataset"]==ds)["core_and_extended"][rule.CORE]["C"]))
             for ds in (rule.FX,rule.DEALER)}
    delta_plan=replay.finite_delta(coverage)
    counts=replay.decision_counts(decisions,captures,scans)
    result={"counts":counts,"remaining_reasons":dict(sorted(Counter(x["reason"] for x in decisions if not x["closed"]).items())),
            "delta_manifest":delta_plan,"archived_receipts":io.read(control.drive,history["baseline_ledger"])["total_receipts"]+delta["bronze_receipts"],
            "replayed_key_counts":{"new_fx_core_native_keys":changes[rule.FX],"new_dealer_core_native_keys":changes[rule.DEALER],
                                   "fx_cross_confirmed":sum(len(x["cross_confirmed_keys"]) for x in captures if x["dataset"]==rule.FX)},
            "native_originals_mutated":0,"source_fetch_count":len(official.routes),
            "source_fetch_qualified_native":sum(x["body_type"]=="DATED_NATIVE_ROSTER" for x in official.routes),
            "successor_sequence":control.anchor["sequence"]+1,
            "state":STATUS_WITH_GAPS if counts["remaining"] or delta_plan["tasks"] else "CASES_RECONCILED_HISTORY_SEPARATELY_CERTIFIED"}
    linked={"rejected":rejected,"FX_p2_case_ids":next(x for x in captures if x["dataset"]==rule.FX)["case_ids"]}
    groups={"BASELINE_REPRODUCTION":reproduction,"REPORT":result,"CASE_DECISIONS":decisions,"DATASET_ACCEPTANCE":coverage,
            "SOURCE_MATRIX":official.matrix(),"DEPENDENCY_GRAPH":graph,"FINITE_DELTA_MANIFEST":delta_plan,"ORIGINAL_REPLAY":captures,
            "CASE_LINKS":linked,"QUERY_SHAPE_RECONCILIATION":{k:dict(v) for k,v in shapes.items()},
            "TERMINAL":{"state":result["state"],"remaining":counts["remaining"],"counts":counts,"execution_scope":"BRONZE_ONLY",
                        "new_backer_http":0,"backer_history_certification":rule.UNKNOWN}}
    outputs={}
    for key,value in groups.items():
        pack=key in {"DATASET_ACCEPTANCE","CASE_DECISIONS","SOURCE_MATRIX","ORIGINAL_REPLAY"}
        name=f"P3_{key}.json"+(".gz" if pack else "")
        outputs[key]={"ref":control.artifact(name,value,pack=pack),"gzip":pack}
    report=io.immutable(control.drive,control.out,"P3_REPORT.md",format_report(control.identity,result).encode(),"text/markdown")
    control.artifact("P3_IMMUTABLE_MANIFEST.json",{"execution":execution(),"inputs":control.identity_inputs,
                                             "artifacts":outputs,"human_report":report,"task_id":rule.TASK})
    print(json.dumps({"revision":control.identity["revision"],"counts":counts,
                      "official_dated_rosters":result["source_fetch_qualified_native"],"paid_http":0}),flush=True)


def commit(control):
    manifest_ref=control.saved("P3_IMMUTABLE_MANIFEST.json")
    audit_ref=control.saved("P3_INDEPENDENT_AUDIT.json")
    audit=control.load(audit_ref)
    require(audit["pass"] is True and audit["manifest"]==manifest_ref and audit["execution"]["job"]=="verify" and
            audit["execution"]["code_sha"]==execution()["code_sha"],"P3_INDEPENDENT_VERIFIER_REQUIRED")
    manifest=control.load(manifest_ref)
    terminal=control.load(manifest["artifacts"]["TERMINAL"]["ref"])
    report=control.load(manifest["artifacts"]["REPORT"]["ref"])
    require(terminal["counts"]==report["counts"] and terminal["remaining"]==report["counts"]["remaining"],"P3_TERMINAL_FROM_REPORT")
    current=control.head["state"].get("r125_p3")
    if not current:
        current={"task_id":rule.TASK,"identity":control.identity,"release":control.release_ref,
                 "input_manifest":manifest_ref,"independent_audit":audit_ref,"previous_master":control.inputs["master"],
                 "counts":report["counts"],"execution":execution(),"state":terminal["state"]}
        final=control.master.append_and_load(control.anchor,control.anchor["state"]|{
            "terminal_fact":terminal|{"identity":control.identity,"run":current["execution"]["run"],"historical_terminal":control.inputs["master"]},
            "r125_p3":current})
        require(final["state"]["r125_p3"]==current,"P3_ONE_MASTER_WRITER")
    else:
        final=control.head
        require(current["input_manifest"]==manifest_ref and current["independent_audit"]==audit_ref,"P3_RESUME_OTHER_INPUT")
    master=io.ref(control.drive,control.anchor["next_id"])|{"sequence":final["sequence"]}
    require(io.read(control.drive,master)==final and final["previous"]==control.inputs["master"]["sha256"],"P3_MASTER_ID_AND_HASH")
    index=control.artifact("P3_RESULTS_INDEX.json",{"master":master,"previous":control.inputs["master"],"manifest":manifest_ref,
                    "audit":audit_ref,"artifacts":manifest["artifacts"],"report":manifest["human_report"],
                    "counts":report["counts"],"state":terminal["state"],"task_id":rule.TASK,"execution":current["execution"],
                    "workflow":WORKFLOW,"workspace":control.out},folder=control.out)
    print(json.dumps({"master_sequence":master["sequence"],"state":terminal["state"],"remaining":terminal["remaining"],
                      "result_index_sha256":index["sha256"]}),flush=True)


def handover(control):
    index=control.saved("P3_RESULTS_INDEX.json")
    body=control.load(index)
    control.artifact(f"HANDOVER_R12_5_P3_{control.identity['revision']}.json",
                     {"task_id":rule.TASK,"record_type":"EVIDENCE","result_index":index,"master":body["master"],
                      "governance":"D-006","execution":execution(),"backer_http_in_h_job":0},folder=control.shared)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("stage",choices=("replay","verify","commit","handover"))
    stage=parser.parse_args().stage
    from .r125_p3_verify import audit
    with recovery_policy():
        control=Phase(Drive(token()))
        control.event(stage,"STARTED")
        try:
            {"replay":replay_inputs,"verify":audit,"commit":commit,"handover":handover}[stage](control)
        except Exception as error:
            safe=str(error) if isinstance(error,ValueError) and str(error).replace("_","").isalnum() else type(error).__name__
            control.event(stage,"FAILED",error=safe)
            raise
        control.event(stage,"COMPLETED")


if __name__=="__main__":
    main()
