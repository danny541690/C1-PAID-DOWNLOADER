"""P4 source and provider adjudication with stable case, query and edition identities."""
from collections import Counter, defaultdict
from datetime import date
from urllib.parse import parse_qs, urlsplit

from . import r125_index, r125_p4_evidence as ev, r125_p4_rules as rule, r125_sources
from . import r125_p3_contracts as bronze
from .integration_pilot import digest, encode
from .r122_intake import require
from .r122_verify import read_capture, verify_receipt


def overlaps(scope, observed):
    lo,hi=scope["target_start"],scope["target_end"]
    return lo is not None and hi is not None and lo<=observed<=hi


def compact(record,kind,*,observed_date=None,published_at=None,effective_at=None,grade=None,limit=()):
    return {"evidence_id":record["evidence_id"],"role":kind,"observed_date":observed_date or record["observed_date"],
            "published_at":published_at or record["published_at"],"effective_at":effective_at or record["effective_at"],
            "original_retrieved_at":record["original_retrieved_at"],"reverified_at":record["reverified_at"],
            "vintage":record["vintage"],"source_url":record["source_url"],"archive":record["archive"],
            "archive_sha256":record["archive_sha256"],"member":record["member"],"member_sha256":record["member_sha256"],
            "parser_version":record["parser_version"],"evidence_grade":grade or record["evidence_grade"],
            "limitations":[*record["limitations"],*limit]}


def known(registry,name):
    return next(iter(registry.of(name)),(None,None))


def normalized_fx(rows, days):
    records={}
    for row in rows:
        if not isinstance(row,dict) or row.get("date") not in days or row.get("currency")!="ZAR":
            continue
        key=(row["date"],row["currency"])
        require(key not in records,"P4_DUPLICATE_FX_KEY")
        require(all(field in row for field in rule.FX_FIELDS),"P4_FX_NATIVE_FIELDS")
        records[key]=row
    return records


def fx_prior(drive, catalog, days):
    evidence=defaultdict(list)
    for item in catalog[bronze.FX]:
        touched={day for day in days if item["query_start"] and item["query_end"] and
                 item["query_start"]<=day<=item["query_end"]}
        if not touched:
            continue
        native=r125_index.read_native(drive,item)
        by_key=normalized_fx(native,touched)
        for day in sorted(touched):
            page=item["files"][0]
            evidence[day].append({"receipt_id":item["receipt_id"],"request_id":item["request_id"],
                "file_id":page["file_id"],"raw_sha256":page["raw_sha"],"packed_sha256":page["packed_sha"],
                "query":item["query"],"observed":by_key.get((day,"ZAR")),"row_count":len(native),
                "actual_start":item["actual_start"],"actual_end":item["actual_end"],
                "historic_phase":"R12.5_P2_INPUT_FROZEN_BEFORE_P4","source_upper_bound_is_not_publication":True})
    return dict(evidence)


def provider_plan(drive, scopes, registry, approved, catalog):
    source,raw=known(registry,ev.FX_NOTICE)
    notice=ev.fx_notice(raw) if raw else None
    if not notice:
        return [],{"state":"PUBLISHED_EDITION_UNPROVEN","old_by_day":{}}
    target_days=[*rule.ZAR_PRIORITY,*sorted(set(notice["explicit_days"])-set(rule.ZAR_PRIORITY))]
    old=fx_prior(drive,catalog,target_days)
    evidence=compact(source,"PROVIDER_PUBLISHED_REVISION",published_at=notice["published_at"],
                     grade="EXACT_PROVIDER_NAMED_DATES",
                     limit=("Unenumerated dates in the larger correction window are not query candidates.",))
    evidence["provider_explicit_keys"]=True
    notice["evidence"]=evidence
    recipe=approved[bronze.FX]["normal"][0]
    tasks=[]
    for day in target_days:
        cases=[scope["case_id"] for scope in scopes if scope["dataset"]==bronze.FX and
               scope["intake_role"]=="CURRENCY_AND_QUOTE_KIND" and overlaps(scope,day)]
        if not cases or not old.get(day):
            continue
        params={"dataset":bronze.FX,"start_date":day,"end_date":day}
        present=[r for r in old[day] if r["observed"] is not None]
        kind="REFRESH_PUBLISHED_REVISION" if present else "REPAIR_CONFIRMED_KEY"
        edition=rule.identity([notice["published_at"],evidence["member_sha256"],"ZAR",day])
        tasks.append(rule.task(kind,params,[(day,"ZAR")],source_ref=evidence,case_ids=cases,edition=edition,
                     question="Reconcile the explicitly corrected ZAR daily key and edition against verified local payloads.",
                     prior=present or old[day],approved_window=recipe["interval"]))
    return tasks,{"state":"EXACT_PUBLISHED_REVISION","notice":notice,"old_by_day":old}


def replay_b10(drive, plan, stage, receipts):
    events=[]
    for task in plan:
        settlement=next((x for x in stage.get("observations",()) if x.get("p4_task_id")==task["task_id"]),None)
        if not settlement or not settlement.get("receipt_id"):
            events.append({"task_id":task["task_id"],"query_hash":task["query_hash"],"case_ids":task["case_ids"],
                           "kind":task["kind"],"edition":task["edition"],"status":"NO_ACCEPTED_HTTP_ORIGINAL",
                           "download_issue":(settlement or {}).get("reason",stage.get("wait")),"keys":[]})
            continue
        receipt=receipts[settlement["request_id"]]
        verify_receipt({"receipt":receipt,"id":receipt["request_id"],"dataset":bronze.FX,
                        "contract_version":receipt["contract_version"],"query":task["parameters"]})
        require(receipt["receipt_id"]==settlement["receipt_id"],"P4_B10_OBSERVATION_RECEIPT")
        rows=read_capture(drive,{"receipt":receipt})
        dates={key[0] for key in task["logical_keys"]}
        actual=normalized_fx(rows,dates)
        expected=bronze.keyset(task["logical_keys"])
        event_keys=[]
        for key in sorted(expected):
            prior=next((x for x in task.get("old_capture",()) if x["observed"]),None)
            current=actual.get(key)
            observed=rule.compare_row(prior["observed"] if prior else None,current)
            version={"logical_key":key,"result":observed,"prior_native":prior,"current_native":current,
                     "current_bound_to_publication":task["source"]["published_at"],"supersedes":None}
            if observed=="OBSERVED_VALUE_REVISION":
                version["supersedes"]={"receipt_id":prior["receipt_id"],"raw_sha256":prior["raw_sha256"]}
            event_keys.append(version)
        pages=[{"file_id":x["file_id"],"raw_sha256":x["raw_sha"],"packed_sha256":x["packed_sha"],"bytes":x["bytes"]} for x in receipt["files"]]
        events.append({"task_id":task["task_id"],"query_hash":task["query_hash"],"case_ids":task["case_ids"],"kind":task["kind"],
                       "edition":task["edition"],"request_id":receipt["request_id"],"receipt_id":receipt["receipt_id"],
                       "pages":pages,"source":task["source"],"status":"ACCEPTED_B10_NATIVE_BYTES","total_native_rows":len(rows),
                       "additional_payload_rows":len(rows)-len(actual),"keys":event_keys,
                       "pit_basis":rule.pit_evidence(task["source"]["published_at"],task["edition"]),
                       "coverage_scope":"ONLY_NAMED_CORRECTION_KEYS","raw_payload_retained_without_clipping":True})
    return events


def key_events(events):
    positive, changed=set(),set()
    for event in events:
        for case in event["keys"]:
            key=tuple(case["logical_key"])
            if case["result"]=="NEW_NATIVE_KEY":
                positive.add(key)
            elif case["result"]=="OBSERVED_VALUE_REVISION":
                changed.add(key)
    return positive,changed


def refs_for_types(registry, names, tag, *, limit=()):
    return [compact(row,tag,limit=limit) for k in names for row,_ in registry.of(k)]


def held(state,reason,requirement):
    return {"state":state,"reason":reason,"next_requirement":requirement,"closed":False}


def historical_series(scope,row,registry):
    dataset=scope["dataset"]
    product=scope["entity"]
    declaration,raw=known(registry,"finmind_derivative_current")
    provider_floor=ev.documented_start(raw,dataset) if raw else None
    label="fut" if dataset==rule.FUT_LARGE else "opt"
    accepted=[]
    authority_floor=None
    for name in (f"taifex_large_{label}", f"taifex_large_{label}_download"):
        doc,native=known(registry,name)
        if doc:
            fact=ev.large_series_start(native)
            authority_floor=authority_floor or fact
            accepted.append(compact(doc,"PUBLISHER_STATISTICAL_SERIES_RULE",effective_at=fact,
                          limit=("Query form availability is not a historical dated complete table.",)))
    for day in ("2004-06-30","2004-07-01","2004-07-02"):
        doc,native=known(registry,f"taifex_large_{label}_{day}")
        if doc:
            native_text=ev.text(native)
            words=day.replace("-","/")
            accepted.append(compact(doc,"NEARBY_BOUNDARY_QUERY_RESULT",observed_date=day if words in native_text else None,
                            limit=("Entered date and bare HTML do not establish historical publication completeness.",)))
    if declaration:
        accepted.append(compact(declaration,"PROVIDER_DATASET_CONTRACT",effective_at=provider_floor))
    result=held("PENDING_OFFICIAL","LARGE_TRADER_PUBLICATION_BOUNDARY_NEEDS_SCOPED_PROVIDER_RECONCILIATION",
                "TAIFEX exact historic publication roster plus FinMind product-specific continuity/earliest record for the case window")
    if authority_floor and provider_floor and provider_floor<authority_floor:
        result=held("EVIDENCE_CONFLICT","TAIFEX_AND_PROVIDER_STATED_STARTS_DIFFER",
                    "Resolve TAIFEX public-product start versus provider stated history, and identify any earlier alternate provider series")
    return result,accepted,{"official_series_floor_verified":authority_floor,"provider_documented_floor":provider_floor,
           "product":product,"native_empty_not_a_source_limit":row["evidence"]["archive_readback"]=="DUAL_SHA_VERIFIED"}


def twse_lending(raw, month):
    from calendar import monthrange
    import json
    import re
    try:
        doc=json.loads(raw)
        y,m=map(int,month.split("-")); expected=f"{y}{m:02d}"
        params=doc["params"]; rows=doc["data"]
        if (doc.get("stat")!="OK" or doc["fields"][:2]!=["成交日期","證券代號名稱"] or not rows or
            params["startDate"]!=expected+"01" or params["endDate"]!=expected+f"{monthrange(y,m)[1]:02d}" or
            set(doc)&ev.PAGINATION or doc.get("total",len(rows))!=len(rows)):
            return None
        days=Counter()
        for row in rows:
            match=re.fullmatch(r"(\d{2,3})年(\d{2})月(\d{2})日",row[0])
            if len(row)!=9 or not match or (int(match[1])+1911,int(match[2]))!=(y,m):
                return None
            days[date(y,m,int(match[3])).isoformat()]+=1
        return {"rows":len(rows),"days":dict(days),"month":month,"platform":"TWSE_T13SA710",
                "semantic_role":"SECURITIES_LENDING_TRANSACTION_PUBLICATION"}
    except (KeyError,IndexError,TypeError,ValueError):
        return None


def adjudicate(previous, intake, scopes, linked, registry, births, approved, provider_events, receipt_index, license_inventory):
    """All 602 cases stay addressable. Local decisions may add scoped facts independently of parent closure."""
    parsed={}
    stock={}
    targeted_months=("1994-05","1994-06","1994-07")
    for month in targeted_months:
        k="tpex_5301_"+month.replace("-","")
        original,raw=known(registry,k)
        if original and (valid:=ev.exact_tpex_month(raw,"5301",month)):
            stock[month]=(original,valid)
    borrowed={}
    for _,(record,raw) in registry.entries.items():
        src=record["source_key"]
        if src.startswith("TWSE-lending-"):
            month=src.removeprefix("TWSE-lending-")[:7]
            borrowed["lending",month]=(record,twse_lending(raw,month))
        elif src.startswith("TWSE_BFIF8U_"):
            month=src.removeprefix("TWSE_BFIF8U_")[:7]
            borrowed["fee",month]=(record,ev.fee_month(raw,month))
    events_by_case=defaultdict(list)
    for event in provider_events:
        for case_id in event["case_ids"]:
            events_by_case[case_id].append(event)
    before={x["case_id"]:x for x in previous}
    result=[]; bundles={}; externals=[]
    for scope in scopes:
        ident=scope["case_id"]; old=before[ident]; original_case=intake[ident]; dataset=scope["dataset"]
        start,end=scope["target_start"],scope["target_end"]
        receipt=receipt_index.get(old.get("original_receipt_id"))
        scoped=[]
        for ref in linked[ident]:
            record,_=registry.entries[ref]
            scoped.append(compact(record,"PRIOR_CASE_LINKED_REVERIFIED",
                          limit=("Legacy reference carries its original scope, not a new complete provider window.",)))
        old_layer="PASS" if old["evidence"].get("archive_readback")=="DUAL_SHA_VERIFIED" and receipt else rule.UNKNOWN
        gates=rule.acceptance(old_layer,rule.UNKNOWN,rule.UNKNOWN,rule.UNKNOWN)
        observed={"case_scope_is_complete":not scope["unknown_boundary_fields"],"receipt_ref":receipt}
        if old["closed"]:
            verdict={"state":old["state"],"reason":old["reason"],"closed":True,"next_requirement":None}
        else:
            verdict=held(old["state"],old["reason"],"Original dated publication and independent scope-specific provider contract")
        if not old["closed"] and scope["unknown_boundary_fields"]:
            observed["boundary_proof"]={"field_missing":scope["unknown_boundary_fields"],"recorded_native_identities":scope["declared_native_identifiers"],
                       "observed_not_inferred_bounds":scope["observed_archive_interval"]}
            if old["state"]!="EVIDENCE_CONFLICT":
                verdict=held("SCOPE_UNKNOWN","OPEN_BOUNDARY_OR_NATIVE_ROSTER_WITHOUT_AUTHORIZED_COMPLETE_INTERVAL",
                             "Original stable identifier list or attributable date evidence; open endpoints remain unknown")
        if dataset in {rule.FUT_LARGE,rule.OPT_LARGE} and not scope["unknown_boundary_fields"] and not old["closed"]:
            verdict,authority,observation=historical_series(scope,old,registry)
            scoped.extend(authority);observed["large_trader_boundary"]=observation
        if dataset==bronze.STOCK and scope["entity"]=="5301" and start and end:
            primary=set(rule.overlapping_months(start,end))
            if primary & set(targeted_months):
                for month,(source,packet) in stock.items():
                    is_target=month in primary
                    scoped.append(compact(source,"TARGET_PUBLISHER_MONTH" if is_target else "NEARBY_FORMAT_DIAGNOSTIC",
                          observed_date=month,grade="TPEx_NATIVE_MONTH_DUAL_SCOPE",
                          limit=() if is_target else ("This diagnostic month does not participate in case decisions.",)))
                    if is_target:
                        point_keys=[(d,"5301") for d in packet["positive_dates"] if start<=d<=end]
                        observed.setdefault("official_month_slices",[]).append({"month":month,"native_rows":packet["rows"],
                            "positive_rows":packet["positive_rows"],"same_month_exact_points":point_keys,
                            "historical_saturdays":packet["saturday_dates"],"scope":packet["scope"],"source_id":source["evidence_id"]})
                if not old["closed"] and primary<=set(stock):
                    verdict=held("SCOPE_UNKNOWN","TARGET_TPEX_NATIVE_DAILY_PUBLICATION_VERIFIED_PROVIDER_HISTORY_UNPROVEN",
                                 "Verified in-scope FinMind raw key or an explicit same-issuer provider vintage for the target date")
        if dataset in {rule.FEE,rule.LENDING} and start and end:
            tranche="fee" if dataset==rule.FEE else "lending"
            for month in rule.overlapping_months(start,end):
                if (proof:=borrowed.get((tranche,month))) and proof[1] is not None:
                    source,publication=proof
                    native={day:value for day,value in publication["days"].items() if start<=day<=end}
                    scoped.append(compact(source,"TARGET_PLATFORM_MONTH",observed_date=month,grade="VERIFIED_PUBLISHER_NATIVE_MONTH"))
                    observed.setdefault("platform_months",[]).append({"month":month,"native_values":native,"source_id":source["evidence_id"],
                            "declared_rows":publication.get("publication_rows",publication.get("rows")),"provider_scope_is_independent":True})
                    if dataset==rule.FEE and start==end=="2015-07-27" and any(
                            e[2]!="-" and e[3] in {"-","--",None} for e in native.get(start,())):
                        gates["values"]={"state":"PUBLISHER_NATIVE_NULL_SEMANTICS_VERIFIED","zero_substituted":False}
                        verdict=held("SCOPE_UNKNOWN","OFFICIAL_POSITIVE_VOLUME_AND_NATIVE_NULL_RATE_PROVIDER_SCOPE_UNPROVEN",
                             "FinMind contract for an omitted fee row or explicit null controls whether this provider request had an expected row")
            scoped.extend(refs_for_types(registry,
                          ("finmind_fee_quality",) if dataset==rule.FEE else ("finmind_lending_quality","finmind_fee_contract"),
                          "PROVIDER_CONTRACT_DOCUMENT"))
        if dataset==bronze.CBDAS:
            authorized=license_inventory.get(start)
            scoped+=refs_for_types(registry,("tpex_fixed_income_catalog","TPEX_ASSET_SWAP_ORDER.html"),
                                   "PUBLISHER_PRODUCT_AND_SCHEMA_ONLY",limit=("A catalog or format specimen does not certify a dated delivery.",))
            observed["licensed_candidates_for_day"]=authorized or []
            externals.append({"case_id":ident,"dataset":dataset,"product":"CBDAS002","target_day":start,
                "target_month":start[:7],"venue":"TPEx","existing_licensed_dated_original":None,
                "required":["Licensed daily delivery","Exact target date","Native schema edition","Declared and actual row count","Raw publication SHA"],
                "unproven":True})
            verdict=held("EXTERNAL_EVIDENCE_REQUIRED","TPEx_CBDAS002_DATED_LICENSED_NATIVE_ORIGINAL_REQUIRED",
                         "User's existing licensed archive, if available, for this exact date and native schema")
        if dataset==bronze.DEALER and start and end:
            doc,native=known(registry,"taifex_fcm_current_notice")
            if doc and "T5F、RTO及RHO資料欄位將自2023年1月3日起移除" in ev.text(native):
                edge="2023-01-03"
                observed["fcm_schema_edition"]={"before":end<edge or start<edge,"on_or_after":end>=edge,
                    "effective_at":edge,"removed_columns":["T5F","RTO","RHO"],
                    "source_id":doc["evidence_id"],"native_key":["date","dealer_code","futures_id","is_after_hour"]}
                scoped.append(compact(doc,"PUBLISHER_SCHEMA_CHANGE",effective_at=edge))
            verdict=held("PENDING_OFFICIAL","FCM_SESSION_AND_BROKER_ROSTER_STILL_OPEN",
                         "Dated TAIFEX broker/product/session volume table under its effective schema")
        if dataset in bronze.SETTLEMENT:
            scoped+=refs_for_types(registry,("taifex_option_contract","taifex_fut_settle_friday","taifex_opt_settle_friday"),
                          "SETTLEMENT_RULE_OR_ACTUAL_ROSTER",limit=("Rule effective date is not a first-expiry observation.",))
            observed["expiry_model"]={"native_dimensions":["product","contract_month_or_week","settlement_date","trade_session"],
                                      "first_friday_expiry_from_effective_date":False}
        if dataset=="InterestRate" and scope["entity"] in r125_sources.POLICY_TOOLS and start and end:
            symbol=scope["entity"]
            _,instrument,_=r125_sources.POLICY_TOOLS[symbol]
            supplied=original_case.get("evidence") or {}
            observed["policy_period"]={"tool":instrument,"from":start,"through":end,
                "BIS_diagnostic_change_dates":[d for d in supplied.get("rate_change_days",()) if start<=d<=end],
                "unit":"PERCENT_AS_PUBLISHED","policy_event_not_daily_census":True}
            scoped+=refs_for_types(registry,("central_"+symbol,"bis_contract"),"CENTRAL_BANK_TOOL_OR_BIS_DIAGNOSTIC")
        if dataset=="TaiwanStockHoldingSharesPer":
            scoped+=refs_for_types(registry,("tdcc_archive","tdcc_equity"),"HISTORICAL_WEEK_AND_HOLDING_LEVEL_RULE",
                             limit=("The portal's current retention does not prove earlier weeks absent.",))
        if dataset in {"GovernmentBondsYield","CrudeOilPrices"}:
            keys=("treasury_1989","treasury_1990") if dataset=="GovernmentBondsYield" else ("eia_crude",)
            scoped+=refs_for_types(registry,keys,"PRINCIPAL_PUBLISHER_SERIES_SCOPE")
        if dataset=="TaiwanStockCapitalReductionReferencePrice" and old["evidence"].get("preserved_native_anomaly"):
            observed["preserved_native_anomaly"]=old["evidence"]["preserved_native_anomaly"]
            observed["replacement_date"]=None
        if part:=events_by_case.get(ident):
            observed["incremental_provider_tasks"]=[{"task_id":x["task_id"],"receipt_id":x.get("receipt_id"),"status":x["status"],
                "keys":[v["logical_key"] for v in x["keys"] if v["current_native"] is not None]} for x in part]
            received=[x for x in part if any(v["current_native"] is not None for v in x["keys"])]
            if received:
                gates["original"]={"state":"PASS"}
                verdict=held("PENDING_OFFICIAL","PROVEN_FX_CHILD_KEYS_FILLED_PARENT_WINDOW_STILL_OPEN",
                             "Independent full native currency/day roster for parent period and independently comparable quote values")
        bundles[ident]={"case_id":ident,"dataset":dataset,"scope":scope,"evidence":scoped,"observation":observed,
                         "four_layer_acceptance":gates}
        result.append({"case_id":ident,"group_id":old["group_id"],"scope":scope,"kind":old["kind"],"lane":old["lane"],
                   "before":{"state":old["state"],"reason":old["reason"],"closed":old["closed"]},**verdict,
                   "evidence_ids":sorted({x["evidence_id"] for x in scoped}),
                   "new_provider_task_ids":[x["task_id"] for x in part] if part else [],
                   "acceptance":gates})
    return result,bundles,externals,stock,borrowed


def coverage(p3, decisions, events, stock):
    case_by_dataset=defaultdict(list)
    for row in decisions:
        case_by_dataset[row["scope"]["dataset"]].append(row)
    positive,changed=key_events(events)
    targets={tuple(x["logical_key"]) for row in events for x in row["keys"]}
    eligible={tuple(x["logical_key"]) for row in events for x in row["keys"] if x["current_native"] is not None}
    output=[]
    for old in p3:
        ds=old["dataset"]; partitions=list(old["partitions"])
        if ds==bronze.FX:
            for event in events:
                keys={tuple(x["logical_key"]) for x in event["keys"]}
                captured=keys&eligible
                if not keys:
                    continue
                sets=bronze.coverage_layers([],keys,captured,[],b_complete=True,
                    integrity={"state":"PASS" if captured else rule.UNKNOWN})
                partitions.append({"scope":"P4_NAMED_ZAR_EDITION_"+event["edition"][:12],"sets":sets,"provider_edition":event["edition"],
                                  "evidence":event.get("source"),"case_ids":event["case_ids"],"pit":event.get("pit_basis")})
        if ds==bronze.STOCK:
            for month,(record,info) in stock.items():
                expected={(d,info["issuer"]) for d in info["positive_dates"]}
                sets=bronze.coverage_layers(expected,set(),set(),expected,a_complete=bool(expected),integrity={"state":"PASS"})
                if not expected:
                    sets["A_denominator"]=0
                    sets["acceptance"]["publisher_key_coverage"]={"state":"N/A","reason":"NO_POSITIVE_VOLUME_ROWS_IN_COMPLETE_NATIVE_PUBLISHER_MONTH"}
                partitions.append({"scope":"P4_TPEx_5301_NATIVE_"+month,"nearby_role":"VIEW_CASE_BUNDLE_FOR_TARGET_VERSUS_DIAGNOSTIC",
                    "sets":sets,"evidence":record,"official_raw_rows":info["rows"],"counts_as_backer_coverage":False})
        eras={}
        for label,archive in old["core_and_extended"].items():
            a,b,c,d=(bronze.keyset(archive[x]) for x in "ABCD")
            if ds==bronze.FX:
                b.update(k for k in targets if bronze.era_of(k)==label)
                c.update(k for k in eligible if bronze.era_of(k)==label)
            if ds==bronze.STOCK:
                additions={(day,info["issuer"]) for _,info in stock.values() for day in info["positive_dates"]
                           if bronze.era_of((day,))==label}
                a.update(additions);d.update(additions)
            eras[label]=bronze.coverage_layers(a,b,c,d,a_complete=archive["A_denominator"]!=rule.UNKNOWN,
                b_complete=archive["B_denominator"]!=rule.UNKNOWN,integrity=archive["acceptance"]["original_integrity"],
                value=archive["acceptance"]["values"],pit=archive["acceptance"]["PIT"])
        rows=case_by_dataset[ds]
        output.append(old|{"partitions":partitions,"core_and_extended":eras,
                           "case_ids":sorted(x["case_id"] for x in rows),"open_cases":sum(not x["closed"] for x in rows),
                           "new_effective_provider_keys":sorted(positive) if ds==bronze.FX else [],
                           "same_key_value_revisions":sorted(changed) if ds==bronze.FX else []})
    require(len(output)==70,"P4_PRESERVE_APPROVED_70")
    return output
