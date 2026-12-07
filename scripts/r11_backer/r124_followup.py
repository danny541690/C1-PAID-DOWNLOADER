"""Close additional proven non-download exceptions at the safe R12.4 boundary."""

import argparse
from collections import Counter
from datetime import date
from io import BytesIO
import json
import os
from pathlib import Path
from zipfile import ZipFile

from . import r123_runtime, r124_adjudicate as audit, r124_workflow as core
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time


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


def reconcile(cases,evidence,archive,wide,oil):
    sources=evidence["sources"]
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
    return cases


def execute(drive,workspace,output):
    revision=os.environ["GITHUB_SHA"]
    release_id=drive.child(workspace,f"R12_4_P1_CONTINUATION_{revision}.json")["id"]
    raw=drive.raw(release_id); extension=json.loads(raw)
    require(extension["task_id"]==core.TASK and extension["deploy_commit"]==revision and
            extension["mode"]=="NO_HTTP_PUBLISHER_AND_ARCHIVE_CLOSEOUT" and extension["authorized_by"]=="USER_EXPLICIT_R12_4_P1",
            "R124_EXTENSION_RELEASE")
    approval,sha,original_release,baseline,_=core.seal(drive,workspace,extension["original_deploy_commit"])
    require(sha==extension["original_release_sha256"] and approval["spec_sha256"]==extension["spec_sha256"],"R124_EXTENSION_OLD_AUTHORITY")
    inputs=extension["inputs"]
    before=r123_runtime.checked(drive,inputs["prior_report"])
    require(before["release_sha256"]==sha and before["operational_wait"] is None and before["state"]=="COMPLETE_WITH_DOWNLOAD_GAPS" and
            before["quota"]["lease_released"],"R124_EXTENSION_MUST_USE_CLOSED_BATCH_BOUNDARY")
    cases=r123_runtime.checked(drive,inputs["prior_cases"])
    registry=r123_runtime.checked(drive,inputs["prior_b11"])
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
    require(current["sequence"]==old["sequence"] and digest(encode(current))==old["sha256"] or
            current["sequence"]==old["sequence"]+1 and current["previous"]==old["sha256"] and
            current["state"].get("publisher_closeout",{}).get("approval_sha256")==digest(raw),"R124_EXTENSION_MASTER_HEAD")
    run,attempt=int(os.environ["GITHUB_RUN_ID"]),int(os.environ["GITHUB_RUN_ATTEMPT"])
    dest=private_dir(drive,private_dir(drive,workspace,"RUN_EVIDENCE"),f"{run}_{attempt}")
    final_count=sum(row["case_closed"] for row in rows)
    result=before | {"run_id":run,"attempt":attempt,"commit":revision,"recorded_taipei":taipei_time(),"evidence_folder":dest,
                     "new_closed":final_count-181,"all_closed":final_count,"remaining":len(rows)-final_count,
                     "lane_stats":stats,"initial_execution":{k:before[k] for k in ("run_id","attempt","commit","master","evidence_folder")},
                     "publisher_closeout":{"new_closed":final_count-before["all_closed"],"http_requests":0,
                                           "wide_native_long_samples":inputs["wide_witnesses"],"oil_publisher_original":crude,
                                           "approval_sha256":digest(raw),"prior_final_report_ref":inputs["prior_report"]}}
    files=dict(before["certification_files"])
    files["R124_602_CASE_DISPOSITIONS.json"]=core.write_verified(drive,dest,"R124_602_CASE_DISPOSITIONS.json",rows)
    files["R124_B11_DATASET_CERTIFICATION.json"]=core.write_verified(drive,dest,"R124_B11_DATASET_CERTIFICATION.json",registry)
    files["R124_EVIDENCE_CONTINUATION_CHECKPOINT.json"]=core.write_verified(drive,dest,"R124_EVIDENCE_CONTINUATION_CHECKPOINT.json",
        {"task_id":core.TASK,"run_id":run,"attempt":attempt,"case_register":files["R124_602_CASE_DISPOSITIONS.json"],
         "lane_stats":stats,"quota_requests":0,"prior_master":old,"release_sha256":digest(raw)})
    previous_gap=r123_runtime.checked(drive,inputs["prior_gap_index"])
    previous_gap["unresolved_case_ids"]=[row["case_id"] for row in rows if not row["case_closed"]]
    files["R124_SOURCE_GAP_INDEX.json"]=core.write_verified(drive,dest,"R124_SOURCE_GAP_INDEX.json",previous_gap)
    result["certification_files"]=files
    if not current["state"].get("publisher_closeout"):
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
