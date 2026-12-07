"""Close additional proven non-download exceptions at the safe R12.4 boundary."""

import argparse
from collections import Counter
from datetime import date
from io import BytesIO
import json
import os
from pathlib import Path
import re
from zipfile import ZipFile

from . import autonomous_quota, r123_runtime, r124_adjudicate as audit, r124_workflow as core
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time
from .r123_scope import WEIGHTS


def validated_day(text):
    year,month,day=map(int,text.split("/"))
    return str(date(year+1911 if year<1911 else year,month,day))


def stock_empty_witness(row, scoped, archive, sources):
    if not scoped.get("complete") or scoped.get("keys") or not scoped.get("sources"):
        return None
    lo,hi,symbol=audit.stock_case_window(row)
    proof=[]
    for key in scoped["sources"]:
        ref=sources[key]
        raw=archive.read(ref["member"])
        require(digest(raw)==ref["sha256"],"R124_TPEX_DAILY_PROOF_SHA")
        envelope=json.loads(raw)
        table,=envelope["tables"]
        require(envelope["stat"]=="ok" and table["subtitle"].startswith(symbol) and table.get("totalCount")==len(table["data"]),
                "R124_TPEX_DAILY_PROOF_SCOPE")
        selected=[x for x in table["data"] if lo<=validated_day(x[0])<=hi]
        if selected:
            if any(int(x[1].replace(",",""))!=0 or any(v.strip() not in {"-","--"} for v in x[3:7]) for x in selected):
                return None
            proof.append({"source_key":key,"date_window":[lo,hi],"explicit_no_price_dates":[validated_day(x[0]) for x in selected]})
        elif "1999-01-01"<=lo<=hi<"1999-01-05" and table["data"] and validated_day(table["data"][0][0])=="1999-01-05":
            cutover=sources["v098_tpex_id_history"]
            saved=archive.read(cutover["member"])
            require(digest(saved)==cutover["sha256"],"R124_TPEX_CUTOVER_PROOF_SHA")
            accepted=json.loads(ZipFile(BytesIO(saved)).read("reconciliation.json"))
            if accepted["first_trading_session_at_cutover"]!="1999-01-05":
                return None
            proof.append({"source_key":key,"date_window":[lo,hi],"first_published_session":"1999-01-05",
                          "cutover_source_key":"v098_tpex_id_history"})
        else:
            return None
    return proof


def recent_policy_witness(query, source):
    """Use complete official calendars and the actual policy instrument for this window."""
    if (query.get("start_date"), query.get("end_date")) != ("2026-10-08", "2026-11-28"):
        return None
    bank = query.get("data_id")
    if bank == "RBNZ":
        dates = re.findall(rb"<td>(\d{1,2} [A-Za-z]+ 2026)(?:&nbsp;)?</td>\s*<td[^>]*>([0-9.]+)(?:&nbsp;)?</td>",
                           source("rbnz_policy_history"))
        october = source("rbnz_oct2026")
        if dates[:2] == [(b"28 October 2026", b"2.75"), (b"2 September 2026", b"2.75")] and (
            b"to hold the OCR at 2.75 percent" in october and b"On Wednesday 28 October" in october
        ):
            return {"sources":["rbnz_policy_history","rbnz_oct2026"],"instrument":"OFFICIAL_CASH_RATE",
                    "notes":"紐西蘭央行決議序列與會議原文確認 10/28 維持 OCR 2.75%，該窗無利率變動。"}
    if bank == "RBI":
        archive = source("rbi_decisions")
        resolutions = re.findall(rb"Resolution of the Monetary Policy Committee \(MPC\) ([^<\r\n]{4,95})", archive)
        if resolutions[:2] == [b"December 2 to 4, 2026", b"October 5 to 7, 2026"] and all(text in archive for text in (
            b"October 5, 6 and 7, 2026", b"December 2, 3 and 4, 2026",
            b"Minutes of the Monetary Policy Committee Meeting, October 5 to 7, 2026"
        )):
            return {"sources":["rbi_decisions"],"instrument":"POLICY_REPO_RATE",
                    "notes":"印度央行發布索引與原定日程均顯示，10/21 為前次會議摘要，下次決策在 12/2 至 12/4。"}
    return None


def reconcile(cases,evidence,archive,wide,oil):
    sources=evidence["sources"]
    def audited_source(key):
        ref=sources[key]; raw=archive.read(ref["member"])
        require(digest(raw)==ref["sha256"],"R124_SUPPLEMENTAL_PUBLISHER_SHA")
        return raw

    share={x["case_id"]:x for x in wide["cases"]}
    require(len(share)==44 and len({x["file_id"] for x in share.values()})==12 and
            all(x["assembly"]=="NO_ROW_ON_THIS_SAMPLE_DAY" and x["full_period_coverage_verified"] is False
                for x in share.values()),"R124_WIDE_LONG_SAME_SCOPE_REGISTER")
    mcp=sources["finmind_mcp"]
    contract=archive.read(mcp["member"])
    require(digest(contract)==mcp["sha256"] and b"### CrudeOilPrices" in contract,"R124_OIL_ROSTER_DOCUMENTATION")
    section=contract.split(b"### CrudeOilPrices",1)[1].split(b"###",1)[0]
    if oil:
        require(b"(\x60WTI\x60" in section and b"\x60Brent\x60)" in section and
                b"Europe Brent Spot Price" in oil and b"Cushing, OK WTI Spot Price" in archive.read(sources["eia_oil"]["member"]),
                "R124_OIL_TWO_SERIES_SCOPE")
    for row in cases:
        if row["case_id"] in share:
            row["r124_native_long_sample"]=share[row["case_id"]]
        if row["case_closed"]:
            continue
        if row.get("processing_lane")=="E03" and row.get("dataset")==audit.STOCK:
            scope=evidence["stock_case_truth"].get(row["case_id"],{})
            if proof:=stock_empty_witness(row,scope,archive,sources):
                row.update(case_closed=True,r124_state="TPEx_DAILY_NO_TRADE_PRICE_VERIFIED",r124_no_trade_evidence=proof)
        elif row.get("processing_lane")=="E06" and row.get("dataset")=="CrudeOilPrices" and oil:
            row.update(case_closed=True,r124_state="AUTHORIZED_OIL_NATIVE_IDS_VERIFIED",
                       r124_roster_evidence={"native_ids":["Brent","WTI"],"provider":"finmind_mcp","WTI":"eia_oil",
                                             "Brent":"SUPPLEMENTAL_EIA_BRENT_ORIGINAL","identity_only":True})
        elif row.get("processing_lane")=="E02" and row.get("dataset")==audit.INTEREST:
            query=row["query"]
            if proof:=recent_policy_witness(query,audited_source):
                row.update(case_closed=True,r124_state="LEGAL_EMPTY_SCOPE_VERIFIED")
                row["r124_evidence"].append(proof|{"disposition":"LEGAL_EMPTY_SCOPE_VERIFIED",
                                                  "entity":query["data_id"],"start":query["start_date"],"end":query["end_date"]})
    return cases


def execute(drive,workspace,output):
    revision=os.environ["GITHUB_SHA"]
    release_id=drive.child(workspace,f"R12_4_P1_CONTINUATION_{revision}.json")["id"]
    raw=drive.raw(release_id); extension=json.loads(raw)
    require(extension["task_id"]==core.TASK and extension["deploy_commit"]==revision and
            extension["mode"]=="PUBLISHER_CLOSEOUT_AND_ONE_EVIDENCED_WEIGHT_DAY" and extension["authorized_by"]=="USER_EXPLICIT_R12_4_P1" and
            extension["maximum_additional_distinct_queries"]==1,
            "R124_EXTENSION_RELEASE")
    approval,sha,original_release,baseline,_=core.seal(drive,workspace,extension["original_deploy_commit"])
    require(sha==extension["original_release_sha256"] and approval["spec_sha256"]==extension["spec_sha256"],"R124_EXTENSION_OLD_AUTHORITY")
    inputs=extension["inputs"]
    before=r123_runtime.checked(drive,inputs["prior_report"])
    require(before["run_id"]==extension["prior_closed_run"] and before["commit"]==extension["prior_closed_commit"] and
            before["release_sha256"]==sha and before["operational_wait"] is None and before["state"]=="COMPLETE_WITH_DOWNLOAD_GAPS" and
            before["quota"]["lease_released"],"R124_EXTENSION_MUST_USE_CLOSED_BATCH_BOUNDARY")
    cases=r123_runtime.checked(drive,inputs["prior_cases"])
    registry=r123_runtime.checked(drive,inputs["prior_b11"])
    previous_requests=r123_runtime.checked(drive,inputs["prior_downloads"])
    wide=r123_runtime.checked(drive,inputs["wide_witnesses"])
    old_archive=approval["inputs"]["source_archive"]
    body=drive.raw(old_archive["id"],old_archive["size"])
    require(digest(body)==old_archive["sha256"],"R124_EXTENSION_SOURCE_ARCHIVE_SHA")
    source_index=r123_runtime.checked(drive,approval["inputs"]["sources"])
    crude=inputs.get("eia_brent")
    oil=drive.raw(crude["id"],crude["size"]) if crude else None
    require(not crude or digest(oil)==crude["sha256"],"R124_EXTENSION_OIL_SHA")
    with ZipFile(BytesIO(body)) as archive:
        rows=reconcile(cases,source_index,archive,wide,oil)
        quality=source_index["sources"]["finmind_quality_weight"]
        witness=archive.read(quality["member"])
        require(digest(witness)==quality["sha256"] and b"2026-04-27" in witness and b"TaiwanStockMarketValueWeight" in witness,
                "R124_PUBLIC_WEIGHT_DATE")
    stats=audit.lane_stats(rows)
    for lane,counts in stats.items():
        counts.update({k:before["lane_stats"][lane][k] for k in ("new_b10","reused","b11_scoped")})
    by_dataset={}
    for row in rows:
        counter=by_dataset.setdefault(row.get("dataset"),Counter())
        counter["closed" if row["case_closed"] else "open"]+=1
    for row in registry:
        row["exceptions"]=dict(by_dataset.get(row["dataset"],{}))
    control=drive.child(workspace,"CONTROL",folder=True)["id"]
    master_dir=drive.child(control,"B00_MASTER",folder=True)["id"]
    journal=core.DriveJournal(master_dir,drive.access)
    current=journal.head()
    old=before["master"]
    require(current["state"]["release_sha256"]==sha and current["state"]["closeout"]["run_id"]==before["run_id"],"R124_EXTENSION_MASTER_LINEAGE")
    require(digest(encode(journal.version(old["sequence"])))==old["sha256"] and current["sequence"]<=old["sequence"]+2,
            "R124_EXTENSION_MASTER_HEAD")
    run,attempt=int(os.environ["GITHUB_RUN_ID"]),int(os.environ["GITHUB_RUN_ATTEMPT"])
    dest=private_dir(drive,private_dir(drive,workspace,"RUN_EVIDENCE"),f"{run}_{attempt}")
    stage=None
    new=[]
    if extension.get("authorized_weight_probe"):
        stamp=extension["authorized_weight_probe"]
        require(stamp=="2026-04-27" and any(x["dataset"]==WEIGHTS and x["start"]=="2025-10-31" and x["outcome"]=="PROBE_CONFIRMED"
                                      for x in previous_requests),"R124_WEIGHT_FOLLOWUP_DEPENDS_ON_POSITIVE_CONTROL")
        core.r123_runtime.check_provider_isolation(run,broker_workflow=core.WORKFLOW,entry_module="r124_followup")
        parent,_=roots(drive)
        r123=drive.child(parent,"R12_3",folder=True)["id"]
        r123_index=drive.child(drive.child(r123,"CONTROL",folder=True)["id"],"VERIFIED_REQUEST_INDEX",folder=True)["id"]
        runtime=core.Recovery(drive,workspace,approval,sha,original_release,baseline,extra_indexes=(r123_index,))
        shard=r123_runtime.checked(drive,approval["inputs"]["shards"])
        registry_by_name={row["dataset"]:row for row in shard["rows"]}
        candidates=[row for row in rows if row.get("dataset")==WEIGHTS and row.get("processing_lane")=="E08"]
        require(len(candidates)==1,"R124_WEIGHT_ORIGINAL_CASE")
        window={"dataset":WEIGHTS,"symbol":None,"start":stamp,"end":stamp,"mode":"MARKET_DAY","phase":"repair","lane":"E08",
                "source_key":"finmind_quality_weight","expected_keys":[[stamp,""]],"case_ids":[candidates[0]["case_id"]]}
        stage=runtime.on_batch("WEIGHT_CONFIRMED_DAY_99",[core.compiled_window(window,registry_by_name,approval["inputs"]["sources"])])
        new=stage.get("observations",[])
        current=journal.head()
    latest_requests=previous_requests+new
    weight={"documented_query_modes":["SERIES_RANGE_WITH_ENTITY","MARKET_DAY_WITH_EXACT_DATE"],
            "archive_original_observed_days":["2024-10-30","2025-10-31"],
            "quality_witness_day_within_sealed_scope":"2026-04-27","quality_days_outside_sealed_scope":["2026-11-30","2026-12-02"],
            "new_native_observed_days":sorted({day for x in latest_requests if x["dataset"]==WEIGHTS and x.get("bounds_verified_for_coverage")
                                               for day in x.get("new_actual_days",[]) if day not in {"2024-10-30","2025-10-31"}}),
            "november_case_status":"PUBLICATION_DENOMINATOR_REQUIRES_HISTORICAL_PUBLISHER_WITNESS",
            "historical_native_denominator":None,"qualification_receipt_overlap_does_not_add_native_coverage":True,
            "historical_known_absent_from_original_ranges":["2026-04-27"],"qualification_and_capture_evidence":[
                {k:v for k,v in obs.items() if k in ("start","end","outcome","file_id","receipt_id","row_count","truth_keys")}
                for obs in latest_requests if obs["dataset"]==WEIGHTS]}
    if new:
        weight_row=next(row for row in rows if row.get("dataset")==WEIGHTS and row.get("processing_lane")=="E08")
        weight_row["r124_weight_mode_reconstruction"]=weight
    spent=(stage or {}).get("actual_http",0)
    added=(stage or {}).get("bronze_receipts",0)
    reused=(stage or {}).get("reused_receipts",0)
    stats["E08"]["new_b10"]+=added
    stats["E08"]["reused"]+=reused
    for row in registry:
        if row["dataset"]==WEIGHTS:
            row["prior_archive"]["new_verified_receipts"]+=added
            row["historical_weight_contract_review"]=weight
    final_count=sum(row["case_closed"] for row in rows)
    result=before | {"run_id":run,"attempt":attempt,"commit":revision,"recorded_taipei":taipei_time(),"evidence_folder":dest,
                     "new_closed":final_count-181,"all_closed":final_count,"remaining":len(rows)-final_count,
                     "lane_stats":stats,"initial_execution":{k:before[k] for k in ("run_id","attempt","commit","master","evidence_folder")},
                     "operational_wait":(stage or {}).get("wait"),"actual_http":before["actual_http"]+spent,
                     "new_b10":before["new_b10"]+added,"reused":before["reused"]+reused,
                     "uncertain_http":before["uncertain_http"]+(stage or {}).get("uncertain_attempts",0),
                     "stages":before["stages"]+([{k:v for k,v in stage.items() if k!="observations"}] if stage else []),
                     "publisher_closeout":{"new_closed":final_count-before["all_closed"],"http_requests":spent,
                                           "new_closed_by_lane":{lane:stats[lane]["closed"]-before["lane_stats"][lane]["closed"]
                                                                 for lane in audit.LANES},
                                           "authorized_weight_day":extension.get("authorized_weight_probe"),
                                           "new_native_weight_days":weight["new_native_observed_days"],
                                           "wide_native_long_samples":inputs["wide_witnesses"],"oil_publisher_original":crude,
                                           "approval_sha256":digest(raw),"prior_final_report_ref":inputs["prior_report"]}}
    if stage:
        head,account,_=autonomous_quota.open_book(runtime.account,parallel=True)
        result["quota"]={"sequence":head["sequence"],"lease_released":account["lease"] is None,"limit":account["limit"]}
    files=dict(before["certification_files"])
    files["R124_602_CASE_DISPOSITIONS.json"]=core.write_verified(drive,dest,"R124_602_CASE_DISPOSITIONS.json",rows)
    files["R124_B11_DATASET_CERTIFICATION.json"]=core.write_verified(drive,dest,"R124_B11_DATASET_CERTIFICATION.json",registry)
    files["R124_INCREMENTAL_DOWNLOAD_AND_REUSE.json"]=core.write_verified(drive,dest,"R124_INCREMENTAL_DOWNLOAD_AND_REUSE.json",latest_requests)
    files["R124_WEIGHT_CONTRACT_AND_DATES.json"]=core.write_verified(drive,dest,"R124_WEIGHT_CONTRACT_AND_DATES.json",weight)
    files["R124_EVIDENCE_CONTINUATION_CHECKPOINT.json"]=core.write_verified(drive,dest,"R124_EVIDENCE_CONTINUATION_CHECKPOINT.json",
        {"task_id":core.TASK,"run_id":run,"attempt":attempt,"case_register":files["R124_602_CASE_DISPOSITIONS.json"],
         "lane_stats":stats,"quota_requests":spent,"prior_master":old,"release_sha256":digest(raw)})
    prior_lanes=files["R124_LANE_CHECKPOINTS.json"]
    lanes_record=drive.checked(prior_lanes["id"],prior_lanes["sha256"])
    for lane,body in lanes_record.items():
        body["final"]=stats[lane]
        body["continued_at"]=files["R124_EVIDENCE_CONTINUATION_CHECKPOINT.json"]
    files["R124_LANE_CHECKPOINTS.json"]=core.write_verified(drive,dest,"R124_LANE_CHECKPOINTS.json",lanes_record)
    previous_gap=r123_runtime.checked(drive,inputs["prior_gap_index"])
    previous_gap["unresolved_case_ids"]=[row["case_id"] for row in rows if not row["case_closed"]]
    files["R124_SOURCE_GAP_INDEX.json"]=core.write_verified(drive,dest,"R124_SOURCE_GAP_INDEX.json",previous_gap)
    result["certification_files"]=files
    if not result["operational_wait"] and not current["state"].get("publisher_closeout"):
        current=advance(journal,current,publisher_closeout={"approval_sha256":digest(raw),"run_id":run,"attempt":attempt,
            "remaining":result["remaining"],"new_closed":result["publisher_closeout"]["new_closed"],
            "checkpoint":files["R124_EVIDENCE_CONTINUATION_CHECKPOINT.json"]})
    result["master"]={"file_id":drive.child(master_dir,journal.name(current["sequence"]))["id"],
                      "sequence":current["sequence"],"sha256":digest(encode(current))}
    core.write_verified(drive,dest,core.REPORT,result)
    output.write_bytes(encode(result))
    print(json.dumps({key:result[key] for key in ("state","new_closed","remaining","actual_http","new_b10","scoped_b11")}))


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--output",type=Path,required=True)
    args=p.parse_args()
    with recovery_policy():
        drive=Drive(token())
        work,_=roots(drive)
        execute(drive,drive.child(work,"R12_4",folder=True)["id"],args.output)


if __name__=="__main__":
    main()
