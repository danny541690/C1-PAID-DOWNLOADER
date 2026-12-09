"""Read scoped official originals once and assemble a case-to-publication index."""

from collections import defaultdict
from datetime import date
from io import BytesIO
from zipfile import ZipFile
import json
import re

from . import r123_supplemental, r125_controller as io, r125_p2_replay as p2, r125_sources
from . import r125_p3_contracts as rule
from .integration_pilot import digest, encode
from .r122_intake import require


def ref_for(books, key):
    if fact:=p2.evidence_ref(books,key):
        return {"source_key":key,"origin":fact["source"],"url":fact["url"],"sha256":fact["sha256"],
                "original_archive":fact.get("archive"),"member":fact.get("member"),
                "retrieved_at":fact.get("observed_at"),"revision_reference":fact.get("release_version")}
    return None


def load_delta(drive, ref):
    with ZipFile(BytesIO(io.exact_bytes(drive,ref))) as z:
        documents=json.loads(z.read("INDEX.json"))
        for row in documents["meta"]:
            if row.get("sha256"):
                raw=z.read(row["member"])
                require(len(raw)==row["size"] and digest(raw)==row["sha256"],"P3_SOURCE_BODY_SHA")
                yield row,raw
            else:
                yield row,None


def native_institutional(raw, venue, day):
    """The dated payload and its own complete roster must both be demonstrable."""
    try:
        body=json.loads(raw)
    except (ValueError,TypeError):
        return None
    if not isinstance(body,dict) or set(body)&{"hasMore","nextPage","truncated"}:
        return None
    stamp=day.replace("-", "")
    if venue=="TWSE":
        if not (body.get("stat")=="OK" and body.get("date")==stamp and body.get("selectType")=="ALLBUT0999"):
            return None
        table=body
        counter,first="total","證券代號"
    elif venue=="TPEx":
        parts=body.get("tables")
        if body.get("stat")!="ok" or not isinstance(parts,list) or len(parts)!=1:
            return None
        table=parts[0]
        native_ymd=f"{int(day[:4])-1911}{day[5:7]}{day[8:10]}"
        if str(table.get("date","")).replace("/","") not in {stamp,native_ymd}:
            return None
        counter,first="totalCount","代號"
    else:
        return None
    fields,rows=table.get("fields",()),table.get("data")
    if not (fields and fields[0]==first and len(fields)>=3 and isinstance(rows,list) and rows and table.get(counter)==len(rows)):
        return None
    if any(not isinstance(v,list) or len(v)!=len(fields) or not str(v[0]).strip() for v in rows):
        return None
    issuers={str(row[0]).strip() for row in rows}
    return issuers if len(issuers)==len(rows) else None


def native_closed_days(raw, year):
    """Use explicit closure rows or exact exception wording in an actual dated archive."""
    try:
        body=json.loads(raw)
    except (ValueError,TypeError):
        return {}
    if not isinstance(body,dict) or body.get("stat")!="ok" or not str(body.get("date","")).startswith(str(year)):
        return {}
    output={}
    for row in body.get("data",()):
        if not isinstance(row,list) or len(row)<3 or not (actual:=rule.day(row[0])) or actual.year!=year:
            continue
        title,description=row[1:3]
        closed_title=any(x in str(title) for x in ("紀念日","端午節","中秋節","清明節","春節","春假","休市","調整放假","勞動節","國慶日"))
        explicit=any(x in str(description) for x in ("放假","休市","不交易亦不交割"))
        if explicit and closed_title and not any(x in str(title) for x in ("最後交易","開始交易")):
            output[row[0]]=row
        for month,day in re.findall(r"(\d{1,2})月(\d{1,2})日（星期[一二三四五六日]）補行上班，但不交易亦不交割",str(description)):
            output[str(date(year,int(month),int(day)))]=row
    return output


def explicit_cbdas_empty(evidence, target_day):
    """Only a recognized parser with a dated licensed publication may affirm zero rows."""
    return bool(evidence and evidence.get("parser") == "TPEx_CBDAS002_DAILY_NATIVE" and evidence.get("published_product")=="CBDAS002"
                and evidence.get("effective_day")==target_day and evidence.get("licensed_distribution_verified") is True
                and evidence.get("schema_validated") is True and evidence.get("explicit_zero_record_marker") is True
                and evidence.get("row_count")==0 and evidence.get("raw_sha256") and evidence.get("original_ref"))


class Evidence:
    def __init__(self, books, fresh, fresh_ref, calendar, calendar_ref, p2_witness,
                 *, issuer_intervals=(), publisher_index=None, provider_rosters=()):
        self.books=books
        self.old=p2_witness
        self.calendar=defaultdict(dict)
        self.institutional={}
        self.routes=[]
        self.provenance={}
        self.validity=defaultdict(list)
        for row in issuer_intervals:
            if row["market"] in {"TWSE","TPEx"}:
                self.validity[row["id"]].append((row["start"],row["end_exclusive"],row["market"]))
        indices=publisher_index or {}
        self.settlements={(x["dataset"],x["product"]):x for x in indices.get("settlement_groups",())}
        self.stock_groups={x["stock_scope_id"]:x for x in indices.get("stock_groups",())}
        self.provider_rosters=defaultdict(list)
        for roster in provider_rosters:
            self.provider_rosters[roster["dataset"]].append(roster)
        for key,document in books.items():
            if key.startswith(("institutional_TWSE_","institutional_TPEx_")):
                _,venue,day=key.split("_")
                if (roster:=native_institutional(document["data"],venue,day)) is not None:
                    self.institutional[venue,day]=(roster,ref_for(books,key))
        for row,raw in fresh:
            target=row.get("target_date")
            if raw and target and row.get("publisher") in {"TWSE","TPEx"}:
                roster=native_institutional(raw,row["publisher"],target)
                reference={k:row.get(k) for k in ("url","publisher","member","sha256","retrieved_utc")}|{"original_archive":fresh_ref}
                if roster is not None:
                    self.institutional[row["publisher"],target]=(roster,reference)
            else:
                roster=None
            self.routes.append({**row,"body_type":"DATED_NATIVE_ROSTER" if roster is not None else "UNQUALIFIED_REFERENCE_OR_FAILURE",
                                "eligible_for_negative_inference":roster is not None})
        with ZipFile(BytesIO(calendar)) as z:
            index=json.loads(z.read("INDEX.json"))
            for spec in index["actual_inputs"]:
                year=int(spec["doc_date"][:4]); raw=z.read(f"TWSE_calendar_{year}.json")
                require(digest(raw)==spec["sha256"],"P3_CALENDAR_ARCHIVE_SHA")
                for key,source in native_closed_days(raw,year).items():
                    self.calendar["TWSE"][key]={"source_row":source,"archive":calendar_ref,"sha256":spec["sha256"],"url":spec["url"]}
                self.provenance[f"TWSE_HOLIDAY_{year}"]=calendar_ref|{"url":spec["url"],"raw_member_sha256":spec["sha256"]}
        lending_keys={r.get("source_key") for v in p2_witness["case_sources"].values() for r in v.get("sources",())
                      if isinstance(r,dict)}
        self.borrowing={}
        for key in sorted(x for x in lending_keys if x and x.startswith("TWSE_BFIF8U_")):
            match=re.search(r"\d{4}-\d{2}",key)
            if match and key in books:
                try:
                    rows=r123_supplemental.monthly_fee_table(books[key]["data"],match[0])
                    self.borrowing[key]={"state":"VALID_MONTH","rows":rows}
                except (ValueError,KeyError,TypeError):
                    self.borrowing[key]={"state":"PUBLISHER_NATIVE_TABLE_UNPROVEN","rows":{}}
        self.fcm_landing=ref_for(books,"taifex_dealer_daily_publication") or ref_for(books,"taifex_dealer_exact")
        self.cbdas_catalog=next((r for r in self.routes if r["member"]=="TPEx_CBDAS002_CATALOG.raw"),None)

    def venue_on(self, issuer, day):
        return {market for start,end,market in self.validity[issuer] if start<=day<end}

    def policy_contract(self, authority):
        bank,tool,url=r125_sources.POLICY_TOOLS.get(authority,(None,None,None))
        inputs=[ref_for(self.books,k) for k,item in self.books.items()
                if url and item.get("url")==url]
        return {"central_bank":bank,"policy_tool":tool,"reference":url,"official_archives":inputs,
                "bis_series_implies_policy_event":False}

    def matched_refs(self, row):
        case_id=row["case_id"]
        old=self.old["case_sources"].get(case_id,{})
        return [current for ref in old.get("sources",()) if (current:=ref_for(self.books,ref.get("source_key"))) and
                current["sha256"]==ref.get("sha256")]

    def matrix(self):
        grouped={source:[] for source in rule.PUBLISHER_RULES}
        for key,item in sorted(self.books.items()):
            source=item["source"]
            if source=="FinMind":
                source="FinMind Backer"
            if source in grouped:
                grouped[source].append(ref_for(self.books,key))
        support=[ref_for(self.books,k) for k,item in sorted(self.books.items())
                 if item["source"] in {value[0] for value in r125_sources.POLICY_TOOLS.values()}|{"BIS","US_TREASURY","EIA","BOT"}]
        return {"publishers":{k:{"contract":v,"archives":grouped[k]} for k,v in rule.PUBLISHER_RULES.items()},
                "fresh_public_attempts":self.routes,"calendar_archives":self.provenance,
                "independent_supporting_authorities":support,
                "cache":{"dated_institutional_rosters":len(self.institutional),"official_closed_dates":sum(map(len,self.calendar.values())),
                         "borrowing_months_parsed_once":len(self.borrowing)},"publisher_scope_and_backer_scope_separate":True}


def normalized_provider_raw(receipt, rows, contract):
    dataset=receipt["dataset"]
    fields=tuple(contract["primary_key"])
    query=receipt["files"][0].get("params",{})
    result={key for row in rows if (key:=rule.native_tuple(row,fields))}
    # Absolute range comes from the actual request. A document's floor never removes a retained date.
    if fields and fields[0]=="date" and query.get("start_date") and query.get("end_date"):
        require(all(query["start_date"]<=key[0]<=query["end_date"] for key in result),"P3_NATIVE_CAPTURE_QUERY_RANGE")
    return {"dataset":dataset,"request_id":receipt["request_id"],"receipt_id":receipt["receipt_id"],
            "file_id":receipt["file_id"],"raw_sha256":receipt["files"][0]["raw_sha"],"packed_sha256":receipt["files"][0]["packed_sha"],
            "native_key_fields":fields,"keys":sorted(result),"rows":len(rows),"query":query,
            "keyset_sha256":digest(encode(sorted(result))),"scope":query.get("market") or query.get("venue"),"state":"DUAL_SHA_REPLAYED"}
