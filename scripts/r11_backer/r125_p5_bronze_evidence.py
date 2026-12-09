"""Source-specific Bronze evidence adapters and the fixed P5 case roster."""
from calendar import monthrange
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from io import BytesIO, StringIO
from zipfile import ZipFile
import csv
import gzip
import json
import re
import shutil
import subprocess

from . import r125_p3_contracts as bronze, r125_p4_evidence as p4, r125_p4_reconcile as prior
from . import r125_p4_rules as history, r125_p5_evidence as evidence, r125_p5_rules as rules
from .integration_pilot import digest
from .r122_intake import require

TASK = "R12-5-P5-BRONZE-CLOSURE-REPAIR-20261209"
RULE = "P5_BRONZE_CLOSURE_V2"
POLICY = "BRONZE_ONLY"
WORKFLOW = "r12-5-p5-bronze-closure.yml"
PARSERS = {"lending":"TWSE_T13SA710_V1", "fee":"TWSE_BFIF8U_NATIVE_MULTISET_V1",
           "stock":"TPEX_ISSUER_DATED_NATIVE_MONTH_V1", "tdcc":"TDCC_PUBLICATION_HISTORY_PDF_COLUMNS_V2",
           "interest":"FINMIND_DATED_POLICY_EVENT_CONTRACT_V1", "taifex":"TAIFEX_PUBLIC_PRODUCT_FLOOR_V1",
           "canada_policy":"BOC_VALET_V39079_NATIVE_SERIES_V1",
           "weight":"B10_NATIVE_DUAL_SHA_V1", "fee_notes":"FINMIND_FEE_DATED_NOTICES_V1"}
ROUTE_COUNTS = dict(zip((f"R{i:02}" for i in range(1,13)),(37,160,100,31,47,91,23,46,14,33,4,5),strict=True))
TDCC_URL = "https://data.gov.tw/api/front/file/download?uuid=50c4fb19-c6d0-4d88-8304-dfdf7338b732"
INTEREST_URL = "https://finmind.github.io/DataQuality/InterestRate/"
LENDING = history.LENDING
FEE = history.FEE


def roster(raw, frozen, *, revision):
    rows = list(csv.DictReader(StringIO(raw.decode("utf-8-sig"))))
    cases = {r["case_id"]:r for r in frozen}
    open_ids = {id for id,r in cases.items() if not r["closed"]}
    require(len(frozen)==len(cases)==602 and len(rows)==len(open_ids)==591 and
            len({r["case_id"] for r in rows})==len(rows) and {r["case_id"] for r in rows}==open_ids,
            "P5_BRONZE_FIXED_602_AND_591")
    checks = {"dataset":"dataset", "entity":"entity", "target_start":"target_start",
              "target_end":"target_end", "venue_platform_original":"venue_platform"}
    for row in rows:
        existing = cases[row["case_id"]]
        scope = existing["scope"]
        require(all(row[k]==str(scope.get(v) or "") for k,v in checks.items()) and
                row["reason"]==existing["reason"] and row["kind_original"]==existing["kind"] and
                row["state_original"]==existing["state"] and row["closed_original"]=="False" and
                row["cohort"]==scope["cohort"] and row["baseline_revision"]==revision and
                json.loads(row["unknown_boundary_fields"])==scope["unknown_boundary_fields"] and
                json.loads(row["frequency_original"])==scope["frequency"] and
                json.loads(row["native_key_original"])==scope["native_key"],
                "P5_BRONZE_CSV_SCOPE_OR_PROPOSITION")
    require(Counter(row["route_id"] for row in rows)==ROUTE_COUNTS,"P5_BRONZE_ROUTING_CENSUS")
    return {r["case_id"]:{key:r[key] for key in ("route_id","route_name","proposed_work_entry","missing_predicate")}
            for r in rows}


def spec_bundle(manifest_bytes, csv_bytes, spec_bytes, handoff):
    required = {"deliverables/JARVIS098_BRONZE_Reassessment_V2_20261209.md":spec_bytes,
                "deliverables/JARVIS098_BRONZE_591_Cases_V2_20261209.csv":csv_bytes}
    with ZipFile(BytesIO(manifest_bytes)) as z:
        require(all(z.read(name)==body for name,body in required.items()),"P5_BRONZE_V2_PACKET_MISMATCH")
        summary = json.loads(z.read("deliverables/JARVIS098_BRONZE_Routing_Summary_V2_20261209.json"))
        group_bytes = z.read("deliverables/JARVIS098_BRONZE_66_Groups_V2_20261209.csv")
        groups = list(csv.DictReader(StringIO(group_bytes.decode("utf-8-sig"))))
    require(len(groups)==66 and handoff["task_id"]==TASK and handoff["spec_version"]=="V2" and
            handoff["spec"]["sha256"]==digest(spec_bytes) and handoff["case_routing"]["sha256"]==digest(csv_bytes) and
            handoff["bundle"]["sha256"]==digest(manifest_bytes),"P5_BRONZE_PACKET_IDENTITY")
    return {"group_count":len(groups),"routes":ROUTE_COUNTS,"group_summary_sha":digest(group_bytes)}


def tdcc_pdf(raw):
    if not raw.startswith(b"%PDF-") or not shutil.which("pdftotext"):
        return None
    completed = subprocess.run(["pdftotext","-layout","-","-"],input=raw,capture_output=True,timeout=20,check=False)
    if completed.returncode:
        return None
    return tdcc_pdf_columns(completed.stdout.decode("utf-8","replace"))


def tdcc_pdf_columns(text):
    columns = (("2005-03","monthly","官網按月公布"),
               ("2015-02","monthly","平台按月公布"),
               ("2015-05","weekly","改為按週公布"))
    for page, content in enumerate(text.split("\f"),1):
        if "股權分散" not in content:
            continue
        lines = content.splitlines()
        for i,line in enumerate(lines):
            if not re.search(r"\b94/0?3\s+104/0?2\s+104/0?5\b",line):
                continue
            cells = [re.split(r"\s{2,}",row.strip()) for row in lines[i+1:i+4]]
            if len(cells)!=3 or any(len(row)!=3 for row in cells):
                continue
            facts = []
            for cell,(month,frequency,phrase) in zip(zip(*cells,strict=True),columns,strict=True):
                excerpt = "".join(cell)
                if phrase in excerpt:
                    facts.append({"calendar_month":month,"frequency":frequency,"page":page,
                                  "verbatim_excerpt":excerpt,"exact_effective_day":"UNKNOWN"})
            return facts
    return []


def interest_contract(raw):
    text = p4.text(raw)
    # An event-frequency statement is weaker than a historical complete register.
    phrase = re.search(r"(?:只有|僅在|僅於|每逢|只有在|只在|只於).{0,32}?(?:利率調整|利率變動|利率異動|調整利率).{0,24}(?:日|時|才|日期)"
                       r"|(?:利率調整日|利率變動日|利率異動日).{0,30}(?:有資料|有紀錄|才有|才會|更新|發布)"
                       r"|(?:事件型|事件觸發).{0,75}(?:利率調整|利率變動|利率異動|政策利率)",text)
    if "InterestRate" not in text or not phrase:
        return None
    return {"frequency":"effective_policy_event", "target_date_role_support":"ADJUSTMENT_OBSERVATION",
            "text":phrase[0],"daily_repetition_required":False,"supply_boundaries":"UNKNOWN"}


def bank_of_canada(raw):
    try:
        packet = json.loads(raw)
        series = packet["seriesDetail"]["V39079"]
        if (series["label"]!="Target for the overnight rate (business daily)" or
                series["metadata"]!={"unit":"Percent","frequency":"Business daily"}):
            return None
        previous = None
        values = {}
        changes = []
        for row in packet["observations"]:
            day, native = row["d"],row["V39079"]["v"]
            value = Decimal(native) if native is not None else None
            if not bronze.day(day) or (previous and previous[0]>=day) or (value is not None and not value.is_finite()):
                return None
            values[day] = native
            if previous and previous[1] is not None and value is not None and previous[1]!=value:
                changes.append({"observation_day":day,"previous_observation_day":previous[0],
                                "old_value":str(previous[1]),"value":native})
            previous = day,value
    except (KeyError, TypeError, ValueError, InvalidOperation):
        return None
    if not values:
        return None
    return {"publisher":"Bank of Canada","tool":"OVERNIGHT_RATE_TARGET","series":"V39079","unit":"Percent",
            "date_role":"OFFICIAL_BUSINESS_DAILY_OBSERVATION","observed_range":[min(values),max(values)],
            "observations":len(values),"null_observations":sum(v is None for v in values.values()),
            "changes_in_observations":changes,"is_provider_event_population":False}


def snapshot_sources(originals, family, key):
    result = []
    for source, raw in originals.named(key):
        out = parse(family,key,raw)
        if out is not None:
            result.append(proof(family,key,source,out))
    return result


def publisher_lending(raw, month):
    if positive := prior.twse_lending(raw, month):
        return positive
    try:
        doc = json.loads(raw)
        params = doc["params"]
        y, m = map(int,month.split("-"))
        stamp = f"{y:04d}{m:02d}"
        if (doc.get("stat")=="OK" and doc["fields"][:2]==["成交日期","證券代號名稱"] and doc["data"]==[] and
                params["controller"]=="lending" and params["action"]=="t13sa710" and
                params["startDate"]==stamp+"01" and params["endDate"]==stamp+f"{monthrange(y,m)[1]:02d}" and
                "成交總筆數：0筆" in doc["notes"] and doc.get("total",0)==0 and not set(doc)&p4.PAGINATION):
            return {"rows":0,"days":{},"month":month,"platform":"TWSE_T13SA710","explicit_publisher_zero":True,
                    "semantic_role":"SECURITIES_LENDING_TRANSACTION_PUBLICATION"}
    except (KeyError, TypeError, ValueError):
        pass
    return None


def parse(family, key, raw):
    if family=="lending":
        return publisher_lending(raw,key.removeprefix("TWSE-lending-")[:7])
    if family=="fee":
        return p4.fee_month(raw,key.removeprefix("TWSE_BFIF8U_")[:7])
    if family=="stock":
        _, code, month = key.split("_")
        return p4.exact_tpex_month(raw,code,month[:4]+"-"+month[4:])
    if family=="taifex":
        day = p4.large_series_start(raw)
        return {"official_publication_starts":day,"provider_supply_starts":"UNKNOWN"} if day else None
    if family=="tdcc":
        return tdcc_pdf(raw)
    if family=="interest":
        return interest_contract(raw)
    if family=="canada_policy":
        return bank_of_canada(raw)
    return None


def proof(family, key, source, result):
    original = source.get("archive") or source["body"]
    # Archive identity, member digest and parser edition define computation. Claim links live separately.
    content = source.get("member_sha256") or source.get("raw_sha256")
    return {"work_id":rules.canonical([family,key]),"revision_id":rules.canonical([content,PARSERS[family],key]),
            "kind":family,"name":key,"state":"VERIFIED_SOURCE_PREDICATE","value":result,"source":source,
            "original":original,"parser":PARSERS[family]}


def archived_empty_predicate(row, source_lock):
    witness = row["publisher_evidence"]
    keys = witness["source_keys"]
    require(keys and all(len(source_lock[k]["original_sha256"])==64 for k in keys),
            "P5_BRONZE_ARCHIVED_SOURCE_LOCK")
    detail = witness["detail"]
    q = row["query"]
    dataset, issuer = q["dataset"], q.get("data_id")
    first = q.get("start_date")
    last = q.get("end_date",first)
    if not bronze.day(first) or not bronze.day(last) or first>last:
        return False
    if row["state"]=="TWSE_NOT_IN_PRE2012_FINMIND_WIDE_SCOPE":
        return (dataset=="TaiwanStockInstitutionalInvestorsBuySellWide" and last<"2012-05-02" and
                any(w["id"]==issuer and w["market"]=="TWSE" and w["start"]<=first<=last<w["end_exclusive"]
                    for w in detail["twse_history"]))
    if row["state"]=="BEFORE_CENTRAL_SECURITIES_LENDING_PLATFORM":
        return dataset==LENDING and detail["scope"]=="TWSE_CENTRAL_LENDING_SYSTEM" and last<detail["launch"]
    if row["state"]=="OBSOLETE_ISSUER_INDEX_QUERY":
        return dataset=="TaiwanStockTotalReturnIndex" and issuer==detail["prior_data_id"] and issuer not in detail["new_series"]
    if row["state"]=="PUBLISHER_CONFIRMED_NO_LENDING_TRADE":
        return dataset==LENDING and first==last==detail["date"] and first in {"2007-03-03","2007-06-23"}
    return (row["state"]=="BEFORE_TPEX_TOTAL_RETURN_PUBLICATION" and dataset=="TaiwanStockTotalReturnIndex" and
            issuer=="TPEx" and last<detail["actual_publication_start"])


def record_empty_review(raw, publisher, cases, catalog):
    rows = [json.loads(line) for line in gzip.decompress(raw).splitlines() if line]
    require(len(rows)==len({r["receipt_id"] for r in rows})==2713 and publisher["total_verified_empty_gzip"]==2713,
            "P5_BRONZE_R122_EMPTY_ROSTER")
    old = publisher["offline_source_classification_changes"]
    counts = Counter(r["state"] for r in rows)
    require({k:counts[k] for k in old}==old and sum(old.values())==2209,"P5_BRONZE_ARCHIVED_2209_GROUPS")
    by_id = {r["receipt_id"]:r for v in catalog.values() for r in v}
    cases_by_receipt = {r["scope"]["original_claim"].get("receipt_id"):r["case_id"] for r in cases if r["kind"]=="empty"}
    decision_by_state = {
        "TWSE_NOT_IN_PRE2012_FINMIND_WIDE_SCOPE":"PRE2012_PUBLISHER_AND_PROVIDER_MARKET_REQUIRE_SEPARATE_SCOPE",
        "BEFORE_CENTRAL_SECURITIES_LENDING_PLATFORM":"HISTORICAL_PLATFORM_BOUNDARY_ONLY",
        "OBSOLETE_ISSUER_INDEX_QUERY":"ISSUER_QUERY_DIMENSION_SUPERSEDED",
        "PUBLISHER_CONFIRMED_NO_LENDING_TRADE":"TWO_ORIGINAL_PUBLISHER_TARGET_DECISIONS",
        "BEFORE_TPEX_TOTAL_RETURN_PUBLICATION":"TPEX_PRODUCT_PUBLICATION_WINDOW",
    }
    review = []
    existing = set()
    for row in rows:
        rid = row["receipt_id"]
        if rid in cases_by_receipt:
            existing.add(rid)
            require(row["state"] not in old and rid in by_id and by_id[rid]["request_id"]==row["request_id"] and
                    by_id[rid]["row_count"]==0,"P5_BRONZE_OPEN_EMPTY_RECEIPT_LINK")
        if row["state"] not in old:
            continue
        q = row["query"]
        receipt = by_id.get(rid)
        require(receipt and receipt["request_id"]==row["request_id"] and receipt["query"]==q and receipt["row_count"]==0,
                "P5_BRONZE_ARCHIVED_EMPTY_CAPTURE_LINK")
        agrees = archived_empty_predicate(row,publisher["source_lock"])
        review.append({"receipt_id":rid,"request_id":row["request_id"],"source_state":row["state"],
                       "native_scope":q,"historical_rule":decision_by_state[row["state"]],
                       "archived_evidence":row["evidence"],"original_file_id":row["file_id"],
                       "publisher_evidence":row["publisher_evidence"],
                       "status":"HISTORICAL_CLASSIFICATION_RETAINED_AT_ITS_ORIGINAL_SCOPE" if agrees
                                else "ARCHIVED_CLASSIFICATION_REQUIRES_FOCUSED_REVIEW",
                       "modern_provider_scope_and_full_historical_coverage":"UNKNOWN"})
    require(existing==set(cases_by_receipt) and len(existing)==504,"P5_BRONZE_EXACT_504_CASE_SET")
    return {"archive_counts":dict(counts),"existing_case_receipts":sorted(existing),
            "group_counts":dict(old),"reviewed_classifications":len(review),"automatic_reopens":0,
            "fresh_predicate_outcomes":dict(Counter(r["status"] for r in review)),"rows":review}


def map_history(additional, cases, catalog=None):
    direct = rules.canonical
    exact = evidence.historical_request_links([r["scope"] for r in cases])
    windows = defaultdict(list)
    cohorts = defaultdict(list)
    receipts = {r["request_id"]:r for group in (catalog or {}).values() for r in group}
    for r in cases:
        s = r["scope"]
        q = s["original_claim"].get("query")
        if q:
            windows[(s["dataset"],direct(q))].append(s["case_id"])
        if s["entity"] and s["target_start"] and s["target_end"]:
            cohorts[(s["dataset"],s["entity"])].append(s)
    out = []
    require(len(additional)==len({r["id"] for r in additional}),"P5_BRONZE_HISTORY_IDENTITIES")
    for r in additional:
        key = (r["dataset"],r.get("request_id"))
        matches = set()
        basis = None
        rec = receipts.get(r.get("request_id"))
        if rec and rec["query"]["dataset"]!=r["dataset"]:
            rec = None
        q = r.get("query_or_range")
        if not isinstance(q,dict) and rec:
            q = rec["query"]
        review_links = []
        if key in exact:
            matches.add(exact[key])
            basis = "SAME_DATASET_AND_NATIVE_REQUEST_OR_TASK_ID"
        if isinstance(q,dict):
            q = {k:v for k,v in q.items() if k in {"dataset","data_id","start_date","end_date"}}
            candidates = windows[(r["dataset"],direct(q))]
            if candidates:
                matches.update(candidates)
                basis = basis or "EXACT_NATIVE_QUERY_PARAMETERS"
            first,last = q.get("start_date"),q.get("end_date")
            if bronze.day(first) and bronze.day(last):
                for s in cohorts[(r["dataset"],q.get("data_id"))]:
                    start,end = max(first,s["target_start"]),min(last,s["target_end"])
                    if end>=start:
                        review_links.append({"case_id":s["case_id"],"window":[start,end],
                                             "proof_needed":"VENUE_CONTRACT_AND_NATIVE_KEYS"})
        out.append(r|{"mapped_case_ids":sorted(matches),"matching_basis":basis,
                       "related_scope_candidates":review_links,
                       "indexed_capture":({k:rec[k] for k in ("receipt_id","query","row_count","files")} if rec else None),
                       "disposition":"LINK_TO_EXISTING_CASE" if len(matches)==1 else
                           "AMBIGUOUS_EXISTING_CASE_SCOPE" if matches else "RELATED_SCOPE_NOT_DUPLICATE" if review_links
                           else "ORIGINAL_INDEXED_REQUIRES_NATIVE_COMPARISON" if rec else "UNMAPPED_HISTORICAL_LEAD"})
    return {"legacy_items":len(out),"counts":dict(Counter(r["disposition"] for r in out)),"rows":out,
            "confirmed_additional_gap_count":0,"baseline_open_cases":591}


def native_stock_reconciliation(scope, publisher, provider, receipt):
    lo, hi = scope["target_start"],scope["target_end"]
    subject = scope["entity"]
    require(all((p["value"]["issuer"]==subject for p in publisher)),"P5_BRONZE_STOCK_PROOF_ISSUER")
    months = set(history.overlapping_months(lo,hi))
    actual = {r["date"] for r in provider if r.get("stock_id")==subject and lo<=str(r.get("date",""))<=hi and
              bronze.day(r.get("date")) and any(r.get(k) is not None for k in ("close","open"))}
    expected = {day for p in publisher for day in p["value"]["positive_dates"] if lo<=day<=hi}
    covered = {p["value"]["month"] for p in publisher}
    return {"receipt":receipt,"publisher_proofs":[p["revision_id"] for p in publisher],
            "expected_keys":[[d,subject] for d in sorted(expected)],"observed_keys":[[d,subject] for d in sorted(actual)],
            "missing_keys":[[d,subject] for d in sorted(expected-actual)],"publisher_months":sorted(covered),
            "complete_scope":bool(expected and months==covered and expected<=actual),
            "limits":"SCOPED_TPEX_POSITIVE_TRADE_KEYS_ONLY; PRICE_VALUES_AND_PIT_UNVERIFIED"}


def compile_case_actions(cases, routes, shared, case_inputs):
    """Stable shared work identities, specific input revisions and independent claim links."""
    works = {v["revision_id"]:v for v in shared}
    links = []
    for row in cases:
        case_id = row["case_id"]
        scope = row["scope"]
        packet = case_inputs[case_id]
        route = routes.get(case_id,{}).get("route_id","PRESERVE_BASELINE_DECISION")
        base = rules.canonical(["native_parent",rules.scope_identity(scope),route,row["kind"]])
        source_inputs = sorted(packet["references"])
        revision = rules.canonical([base,scope["original_claim"],source_inputs,packet.get("predicate"),RULE])
        status = packet["state"]
        work = {"work_id":base,"revision_id":revision,"kind":"LOCAL_CASE_ADJUDICATION","state":status,
                "executor":"typed_bronze_case_review","next_requirement":packet["next_requirement"],
                "dependencies":source_inputs,"claim_count":len(packet["findings"])}
        works.setdefault(revision,work)
        links.append({"case_id":case_id,"route_id":route,"work_id":base,"revision_id":revision,
                      "depends_on":source_inputs,"readiness":status,"resolved_dimensions":packet["typed_scope"]})
    return {"work":works,"claim_dependencies":links,"route_counts":ROUTE_COUNTS,
            "has_executable_outputs":any(v["state"].startswith("VERIFIED") for v in works.values())}
