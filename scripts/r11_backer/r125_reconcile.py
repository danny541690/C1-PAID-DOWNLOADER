"""Evidence-led case decisions, incremental requests, and independent B11 scopes."""

from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date
from io import BytesIO, StringIO
from zipfile import ZipFile
import csv
import gzip
import json
import re

from . import bulk_manifest, r124_coverage
from .integration_pilot import digest, encode
from .r122_intake import require
from .r123_scope import FUTURES, INTEREST, OPTIONS, WEIGHTS
from .r124_adjudicate import FEE, STOCK, WIDE
from .r124_workflow import compiled_window
from .r125_sources import BI, DV, FX, POLICY_TOOLS, SWAP, TableHTML, observed_dates
from .v2_registry import NativeContract

LANES = tuple(f"E{i:02d}" for i in range(1,9))
ASOF = "2026-11-28"

NEEDS = {
    "E01":"需要同證券有效期與同市場、同口徑的發布原件或完整日期鍵",
    "E02":"需要 FinMind 同政策工具歷史區界，或可校對的央行事件與生效日",
    "E03":"需要早期 Backer 正向回應或明示供應區界，以及尚缺的逐日交易日曆原件",
    "E04":"需要可合法取得的 CBDAS002 歷史日原件及當日成交或發布紀錄",
    "E05":"需要共同結算表的實際商品、契約月份與週別映射，及未證實的 Backer 原件",
    "E06":"需要已核准商品母體及原生 Backer 支援的完整索引",
    "E07":"需要原生最早日之前的同口徑原件，或資料提供者明示的供應起點",
    "E08":"需要 2026 年 11 月實際公布的市值權重日或券差量、費率的同口徑供應證據",
}

LEGACY_NAMES = ("TWSE","TPEx","TAIFEX","MOPS","NDC","TDCC","FinMind")


def ndc_months(body):
    if not body or not body.startswith(b"PK"):
        return []
    with ZipFile(BytesIO(body)) as z:
        name = "景氣指標與燈號.csv"
        if name not in z.namelist() or z.getinfo(name).file_size>3_000_000:
            return []
        table = list(csv.reader(StringIO(z.read(name).decode("utf-8-sig"))))
    header = table[0]
    fields = ("領先指標綜合指數","同時指標綜合指數","落後指標綜合指數")
    if header[0]!="Date" or not all(name in header for name in fields):
        return []
    columns = [header.index(key) for key in fields]
    parsed = []
    for row in table[1:]:
        if len(row)!=len(header) or not re.fullmatch(r"\d{6}", row[0]) or any(not row[i] or row[i]=="-" for i in columns):
            return []
        parsed.append(date(int(row[0][:4]),int(row[0][4:]),1).isoformat())
    ordered = sorted(set(parsed))
    require(len(ordered)==len(parsed),"R125_NDC_DUPLICATE_NATIVE_MONTH")
    for first,second in zip(ordered,ordered[1:]):
        year,month = map(int,first[:7].split("-"))
        require(date(year+int(month==12),month%12+1,1).isoformat()==second,"R125_NDC_ARCHIVE_MONTH_GAP")
    return ordered


def legacy_units(raw, day_roster):
    """Separate verified keys in ledger rows from path-only or acquisition leads."""
    result, stats, access = {}, {}, {}
    with ZipFile(BytesIO(raw)) as archive:
        for source in LEGACY_NAMES:
            payload = archive.read(f"{source}_units.csv.gz")
            counts = Counter()
            for row in csv.DictReader(StringIO(gzip.decompress(payload).decode("utf-8-sig"))):
                counts["registered"] += 1
                day, ds = row["期間"],row["資料集"]
                if row["已下載"]!="1" or not re.fullmatch(r"[a-f0-9]{64}",row["RAW_SHA256"]) or not row["原件參照"]:
                    continue
                counts["indexed_with_sha_and_original_ref"] += 1
                if source in {"TWSE","TPEx"} and ds=="institutional" and day in day_roster:
                    ids = json.loads(row["取得代碼"] or "[]")
                    if (ids and all(isinstance(x,str) and re.fullmatch(r"[A-Z0-9]{2,12}",x) for x in ids)
                            and row["基本格式存檔通過"]=="1"):
                        result[source,day] = {"ids":sorted(set(ids)),"raw_sha256":row["RAW_SHA256"],
                            "file_locator":row["原件參照"],"receipt_id":row["單元ID"],"ref":row["證據連結"],
                            "source_state":row["RAW狀態"],"verified_native_key_ledger":True,"dataset":"institutional"}
                if source=="TPEx" and ("cbdas002" in ds.lower() or "asset_swap" in ds.lower()):
                    access.setdefault(day,[]).append({"locator":row["原件參照"],"sha256":row["RAW_SHA256"],"dataset":ds})
            stats[source] = dict(counts)|{"archive_member_sha256":digest(payload)}
    return result,stats,access


def native_issuers(document, market, day):
    body = json.loads(document)
    if market=="TWSE":
        if body.get("stat")!="OK" or body.get("date")!=day.replace("-","") or body.get("selectType")!="ALLBUT0999":
            return None
        data = body.get("data")
        if not isinstance(data,list) or body.get("total")!=len(data) or body.get("fields",[])[:1]!=["證券代號"]:
            return None
    else:
        tables = body.get("tables")
        if body.get("stat")!="ok" or len(tables or [])!=1:
            return None
        table = tables[0]
        if table.get("date","").replace("/","") not in {day.replace("-",""),f"{int(day[:4])-1911}{day[5:7]}{day[8:10]}"}:
            return None
        data = table.get("data")
        if not isinstance(data,list) or table.get("totalCount")!=len(data) or table.get("fields",[])[:1]!=["代號"]:
            return None
    return {str(row[0]).strip() for row in data if isinstance(row,list) and row}


def public_key_records(fetched, legacy):
    official = {day:set(row["ids"]) for day,row in legacy.items()}
    ids = {}
    for meta,body in fetched:
        for key in meta["keys"]:
            ids[key] = meta
        if not body or meta["status"]!="RECEIVED":
            continue
        detail = meta["detail"]
        if detail.get("kind")=="INSTITUTIONAL_DAILY":
            pair = detail["market"],detail["day"]
            try:
                points = native_issuers(body,*pair)
            except (TypeError,ValueError,UnicodeError):
                continue
            if points is not None:
                official[pair] = points
    return official, ids


def candidate(ds, symbolic, lo, hi, expected, source, lane, phase, case_ids=()):
    chosen = {"dataset":ds,"symbol":symbolic,"start":lo,"end":hi,"expected_keys":sorted(set(map(tuple,expected))),
              "source_key":source,"lane":lane,"phase":phase,"case_ids":sorted(set(case_ids))}
    if ds in {FUTURES,OPTIONS}:
        return chosen|{"mode":"EVENT_RANGE","qualified_product":symbolic}
    if ds in {FX,DV,WEIGHTS}:
        return chosen|{"mode":"MARKET_DAY"}
    if ds==BI:
        return chosen|{"mode":"SERIES_RANGE"}
    return chosen|{"mode":"ENTITY_RANGE"}


def special_compile(choice, registry, evidence):
    ds = choice["dataset"]
    if ds not in {BI,DV,FX}:
        return compiled_window(choice,registry,evidence)
    plan = registry[ds]["normal"][0]
    start,end=choice["start"],choice["end"]
    require(plan["interval"][0]<=start<=end<=plan["interval"][1],"R125_SCOPE_OUTSIDE_SEALED_REPAIR_WINDOW")
    require(ds==BI or start==end,"R125_NATIVE_MARKET_DAY_CONTRACT")
    rule = NativeContract(**plan["contract"])
    if ds in {FX,DV}:
        rule = replace(rule,query_mode="market_day")
    params={"dataset":ds,"start_date":start,"end_date":end}
    keys=[{"subject":ds,"native_key":list(x)} for x in choice["expected_keys"]]
    prepared=bulk_manifest.compile_window(rule=rule,mode=choice["mode"],params=params,lane=plan["lane"],
        venue=plan.get("market"),version="FinMind_v4_native_history_v26",coverage=keys,raw_limit=plan["raw_limit"],max_pages=1,
        completeness={"method":"deferred_source_reconciliation","verifier":"OFFICIAL_EXPECTED_KEYS","native_universe":"FULL_RESPONSE_SCOPE"},
        evidence={"r125_research_basis":evidence,"r125_source_key":choice["source_key"],"exception_case_ids":choice["case_ids"]})
    return prepared | {"legacy_repair":True,"r123_candidate":choice}


def initial_candidates(cases, gaps, matrix, fetched, suspects, previous):
    eligible = []
    bodies={key:raw for info,raw in fetched for key in info["keys"] if raw and info["status"]=="RECEIVED"}
    for ds,prod in ((FUTURES,"MSF"),(OPTIONS,"MSO")):
        day,key = "2011-09-21","201109"
        for proof in gaps["known_partitions"].get(ds,[]):
            if proof["product"]!=prod or [day,key] not in proof["stats"]["official_not_yet_proven_at_provider"]:
                continue
            related=[r["case_id"] for r in cases if not r["case_closed"] and r.get("dataset")==ds and
                     r["query"]["start_date"]<=day<=r["query"]["end_date"]]
            eligible.append(candidate(ds,prod,day,day,[(day,key)],proof["basis"],"E05","probe",related))
    for group in matrix["stock_groups"]:
        remaining = [key for key in group["missing_keys"] if not any(
            item["dataset"]==STOCK and item.get("symbol")==group["issuer"] and item["start"]<=key[0]<=item["end"]
            for item in previous)]
        if remaining and group["stock_scope_id"].endswith("_sealed"):
            witness = remaining[-4:]
            eligible.append(candidate(STOCK,group["issuer"],witness[0][0],witness[-1][0],witness,
                group["source_for_day"][witness[0][0]],"E03","probe",group["case_ids"])|
                {"stock_scope_id":group["stock_scope_id"],
                 "source_keys":sorted({group["source_for_day"][day] for day,_ in witness})})
    monthly = ndc_months(bodies.get("ndc_monthly_native"))
    if monthly:
        captured={d for row in suspects[BI]["observations"] for d in row.get("native_dates",[])}
        for lo,hi,count in (("2025-01-01","2025-12-01",12),("1989-10-01","1989-12-01",3)):
            ready = [(month,"") for month in monthly if lo<=month<=hi]
            if len(ready)==count and not captured.intersection(month for month,_ in ready):
                eligible.append(candidate(BI,None,ready[0][0],ready[-1][0],ready,"ndc_monthly_native","E06","probe"))
    bot=bodies.get("bot_20261127_quote")
    if bot and any(len(row)>=6 and row[0].startswith("2026/11/27") and "USD" in row[1]
                   for row in TableHTML(bot).rows):
        date_key="2026-11-27"
        known={d for row in suspects.get(FX,{}).get("observations",[]) for d in row.get("native_dates",[])}
        if date_key not in known:
            eligible.append(candidate(FX,None,date_key,date_key,[(date_key,"USD")],"bot_20261127_quote","E01","probe"))
    return eligible


def confirms_repair(choices, observations, ndc, registry):
    positive=[o for o in observations if o["dataset"]==BI and o["outcome"]=="PROBE_CONFIRMED"]
    if not positive:
        return []
    bound=registry[BI]["normal"][0]
    confirmed={k[0] for q in choices if q["dataset"]==BI for k in q["expected_keys"]}
    start="1982-01-01" if any(q.get("start","2025-01-01")<"1990-01-01" for q in positive) else "1990-01-01"
    candidates=[d for d in ndc if start<=d<"2026-10-01" and d not in confirmed]
    runs = []
    for day in candidates:
        when=date.fromisoformat(day)
        if not runs or (when-date.fromisoformat(runs[-1][-1])).days>31 or (
                when-date.fromisoformat(runs[-1][0])).days>bound["maximum_days"]:
            runs.append([])
        runs[-1].append(day)
    result=[]
    for dates in runs:
        result.append(candidate(BI,None,dates[0],dates[-1],[(d,"") for d in dates],"ndc_monthly_native","E06","repair"))
    return result


def genuine_full_scope(official, provider, obtained, alternative, *, official_closed=False, provider_closed=False):
    """Independent denominators require independently closed publisher and provider scopes."""
    a,b,c,other = (set(map(tuple,group)) for group in (official,provider,obtained,alternative))
    retained = r124_coverage.native_sets(a,b,c,complete_a=official_closed,complete_b=provider_closed)
    return retained | {"research_alternative_observed":len(other),"official_research_observed":len(a & (other | c)),
        "seven_source_research_coverage_rate":len(a & (other | c))/len(a) if official_closed and a else None,
        "native_full_verified":bool(official_closed and provider_closed and b<=c and a<=b),
        "complete_with_source_limitations":bool(official_closed and provider_closed and b<=c and a-b)}


def endings(prior_registry, matrix, cases, observations, suspects, official_months, official_index):
    settled=defaultdict(set)
    for o in observations:
        if o.get("bounds_verified_for_coverage"):
            settled[o["dataset"],o.get("symbol")].update(map(tuple,o["truth_keys"]))
    rows=[]
    for old in prior_registry:
        ds=old["dataset"]
        open_cases=[x["case_id"] for x in cases if x.get("dataset")==ds and not x["case_closed"]]
        q={**old,"r125_basis":{"provider_reference":official_index.get("quality_"+ds),
                              "open_case_count":len(open_cases),"case_ids":open_cases},
           "r125_certification_reason":"NATIVE_DENOMINATOR_NEEDS_COMPLETE_PUBLISHER_AND_PROVIDER_SCOPES"}
        q["verified_partitions"] = list(old["verified_partitions"])
        for i,item in enumerate(q["verified_partitions"]):
            absent={tuple(x) for x in item["stats"]["official_not_yet_proven_at_provider"]}
            if ds in {FUTURES,OPTIONS} and absent and absent<=settled[ds,item["product"]] and item["stats"]["a_denominator"] is not None:
                group=next((x for x in matrix["settlement_groups"] if (x["dataset"],x["product"])==(ds,item["product"])),None)
                if group and len(group["keys"])==item["stats"]["a_denominator"]:
                    keys={tuple(k) for k in group["keys"]}
                    q["verified_partitions"][i]=item|{"stats":genuine_full_scope(keys,keys,keys,[],official_closed=True,provider_closed=True),
                                                     "certification":"SCOPED_NATIVE_KEYS_CERTIFIED","r125_new_keys":sorted(absent)}
            if ds==STOCK and item.get("basis")=="TPEx_PUBLISHED_DAILY_QUOTES":
                archived=next((g for g in matrix["stock_groups"] if g["stock_scope_id"]==item["product"]),None)
                if archived:
                    a={tuple(k) for k in archived["keys"]}
                    c=a & ({tuple(k) for k in matrix["stock_prior_keys"].get(archived["issuer"],[])}|settled[STOCK,archived["issuer"]])
                    q["verified_partitions"][i]=item|{"stats":genuine_full_scope(a,c,c,a,
                            official_closed=item["stats"]["a_denominator"] is not None,provider_closed=False),
                        "research_certification":"SCOPED_PUBLISHER_ORIGINAL_KEYS",
                        "r125_alternative_identity":"TPEx_OFFICIAL_ORIGINALS_DUAL_SCOPE"}
        if ds in suspects:
            q["r125_range_review"] = {k:v for k,v in suspects[ds].items() if k!="observations"}
        if ds==BI and official_months:
            date_before={d for item in suspects[BI]["observations"] for d in item.get("native_dates",[])}
            for era in ("before_2000","since_2000"):
                a={(d,"") for d in official_months if d<=old["core_history"]["through"] and
                   (d<"2000-01-01")== (era=="before_2000")}
                c=a & (settled[BI,None] | {(d,"") for d in date_before})
                stats=genuine_full_scope(a,c,c,a,official_closed=True,provider_closed=(c==a))
                slot={"product":"NDC_NATIVE_MONTH","era":era,"basis":"NDC_NATIVE_REVISED_ARCHIVE_AND_B10",
                      "certification":"SCOPED_NATIVE_KEYS_CERTIFIED" if stats["native_full_verified"] else "PROVIDER_COVERAGE_PENDING",
                      "research_certification":"NDC_OFFICIAL_REVISED_OBSERVATIONS","stats":stats}
                q["verified_partitions"].append(slot)
                if stats["native_full_verified"]:
                    q["extended_history" if era=="before_2000" else "core_history"] = {"certification":"CERTIFIED","a_denominator":len(a)}
            present=q["verified_partitions"][-2:]
            if all(e["stats"]["native_full_verified"] for e in present):
                q["full_hist_certification"]="CERTIFIED"
                q["provider_full_scope_denominator"]=sum(e["stats"]["b_denominator"] for e in present)
                q["r125_certification_reason"]="OFFICIAL_AND_PROVIDER_MONTHLY_KEYS_RECONCILED"
            q["research_full_scope_denominator"]=sum(e["stats"]["a_denominator"] for e in present)
        rows.append(q)
    require(len(rows)==70 and len({r["dataset"] for r in rows})==70,"R125_70_DATASETS")
    return rows


def case_ledger(prior, metadata, wide, stock_evidence, observations, official_access, native_anomalies=None):
    result = []
    native_anomalies = native_anomalies or {}
    observed = defaultdict(list)
    for o in observations:
        for case in o["case_ids"]:
            observed[case].append({k:o.get(k) for k in ("outcome","file_id","receipt_id","truth_keys","start","end")})
    for row in prior:
        if row["case_closed"]:
            result.append(row|{"r125_state":"INHERITED_CASE_CLOSED"})
            continue
        ds= row.get("dataset")
        lane= row["processing_lane"]
        key = row["case_id"]
        source = [x for x in metadata if key in x["cases"] or ds and ds in x["datasets"]]
        fresh = [{"source":x["source"],"url":x["url"],"status":x["status"],"retrieved_utc":x["retrieved_utc"],
                  "sha256":x.get("sha256"),"intervals":x["intervals"]} for x in source]
        updated = row|{"r125_state":"EXTERNAL_HOLD","r125_remaining_condition":NEEDS[lane],"r125_evidence":fresh,
                        "r125_b10":observed[key],"r125_evidence_progress":["LEGACY_FAILURES","CROSS_VERSION_INDEX","OFFICIAL_PUBLISHERS",
                            "ARCHIVE_READBACK","APPLICABILITY_CHECK","BACKER_IF_CONFIRMED"]}
        if ds==WIDE:
            proof = wide[key]
            updated["r125_wide_period"] = proof
            markets = proof["known_markets"]
            count = proof["session_day_count"]
            states = proof["state_counts"]
            if len(markets)==1 and count and states.get("LONG_EXACT_DAY_DUAL_SHA")==count and not states.get("LIVE_LONG_INSTITUTIONAL_ACTIVITY") and (
                    states.get(markets[0]+"_OFFICIAL_NO_MATCH_PUBLISHED")==count):
                updated.update(case_closed=True,r125_state="CASE_CLOSED_DUAL_ISSUER_NO_INSTITUTIONAL_PUBLICATION",
                               r125_remaining_condition=None)
        if ds==INTEREST:
            symbol = (row.get("query") or {}).get("data_id")
            axis = {"provider_period_position":row.get("policy_observation_position"),
                    "bis_variable_changes_are_events":False}
            if symbol in POLICY_TOOLS:
                bank, tool, url = POLICY_TOOLS[symbol]
                axis.update(bank=bank, tool=tool, official_url=url, state="BANK_TOOL_IDENTIFIED")
            else:
                axis.update(state="DATASET_HISTORY_BOUNDARY" if row.get("kind")=="boundary" else "POLICY_TOOL_UNRESOLVED",
                            code=symbol, known_provider_codes=sorted(POLICY_TOOLS))
            updated["r125_policy_axis"] = axis
        if ds==SWAP:
            updated["r125_cb_publication"]={"product":"CBDAS002","exact_day":row["query"]["start_date"],
                                           "archived_candidates":official_access.get(row["query"]["start_date"],[])}
        if ds==STOCK and lane=="E03":
            matched = stock_evidence.get(key)
            if matched:
                wanted={tuple(x) for x in matched["keys"]}
                actual={tuple(k) for x in observed[key] for k in x["truth_keys"]}
                updated["r125_official_keys"]={"publisher":len(wanted),"new_native":len(wanted & actual),
                                               "research_source":"TPEx","provider_scope_pending":True}
        if ds==FEE:
            updated["r125_provider_publication"]={"date":"2015-07-27","published_volume":7000,
                "rate":None,"native_borrowing_fee_evidence":row.get("supplemental"),
                "remaining":"供應者對只公布券差數量的列是否保留仍待證"}
        if key in native_anomalies:
            observation = native_anomalies[key]
            require(observation["dataset"]==ds, "R125_NATIVE_ANOMALY_CASE_DATASET")
            updated["r125_native_date_anomaly"] = observation
            updated["r125_remaining_condition"] = "異常原生日期已排除於覆蓋，正確事件日與 FinMind 歷史起點仍待確認"
        result.append(updated)
    require(len(result)==len(prior)==len({r["case_id"] for r in result}),"R125_SOURCE_CASE_MEMBERSHIP")
    return result
