"""Replay accepted captures and adjudicate the official Bronze cases without Backer HTTP."""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from . import r125_p2_rules as p2, r125_reconcile, r125_index
from . import r125_p3_contracts as rule
from . import r125_p3_evidence as source
from .integration_pilot import digest, encode
from .r122_intake import require
from .r122_verify import read_capture, verify_receipt


CLOSED = {"VERIFIED_CLOSED", "LIMITATION_DOCUMENTED"}
FX_WITNESS = ("2026-11-26", "USD")
LANES = tuple(f"E{i:02d}" for i in range(1, 9))


def reproduce(master, cases, coverage):
    fx = next(row for row in coverage if row["dataset"] == rule.FX)
    core = rule.keyset(fx["core_and_extended"][rule.CORE]["C"])
    delta = {key for item in fx["partitions"] if item["scope"] == "P2_INCREMENTAL_WITNESS"
             for key in rule.keyset(item["sets"]["C"])}
    old = master["state"]["terminal_fact"]["remaining"]
    current = sum(not row["closed"] for row in cases)
    fact = {"old_terminal_remaining": old, "case_ledger_remaining": current,
            "key": FX_WITNESS, "in_delta": FX_WITNESS in delta, "in_core": FX_WITNESS in core}
    if master["sequence"] == 25:
        require((old, current, fact["in_delta"], fact["in_core"]) == (394, 591, True, False),
                "P3_BASELINE_DEFECT_NOT_REPRODUCED")
    return fact


def accepted_captures(drive, b10, delta, scans, contracts):
    captures = []
    links = {x["receipt_id"]: x for x in delta["observations"] if x.get("receipt_id")}
    for item in b10["receipts"].values():
        dataset = item["dataset"]
        query = item["files"][0]["params"]
        verify_receipt({"receipt":item, "id":item["request_id"], "dataset":dataset,
                        "contract_version":item["contract_version"], "query":query})
        normalized = source.normalized_provider_raw(item, read_capture(drive, {"receipt":item}), contracts[dataset])
        match = links.get(item["receipt_id"])
        require(match is not None and match["file_id"] == item["file_id"] and
                match["packed_sha256"] == normalized["packed_sha256"] and
                match["raw_sha256"] == normalized["raw_sha256"], "P3_B10_CANARY_LINEAGE")
        confirmed = rule.keyset(match.get("expected_keys", ())) & rule.keyset(normalized["keys"])
        captures.append(normalized | {"case_ids":match["case_ids"], "cross_confirmed_keys":sorted(confirmed),
                                      "capture_role":"P2_NEWLY_ACCEPTED_INPUT", "publisher_basis":match.get("source_key")})
    for row in scans:
        receipt = row["receipt"]
        if receipt["dataset"] != rule.DEALER or row["status"] != "DUAL_SHA_VERIFIED" or not row["rows"]:
            continue
        original = receipt | {"file_id":receipt["files"][0]["file_id"],
                              "files":[receipt["files"][0] | {"params":receipt["query"]}]}
        require(len(receipt["files"]) == 1, "P3_DEALER_MULTIPAGE_REQUIRES_FULL_NATIVE_PARSER")
        entry = source.normalized_provider_raw(original, r125_index.read_native(drive, receipt), contracts[rule.DEALER])
        require(len(entry["keys"]) == entry["rows"], "P3_FCM_NATIVE_KEY_DUPLICATE_OR_MISSING")
        captures.append(entry | {"case_ids":[], "cross_confirmed_keys":[], "capture_role":"EXISTING_B10_NATIVE_KEY_REPLAY"})
    require(len(captures) == len({x["receipt_id"] for x in captures}), "P3_REPEATED_CAPTURE")
    return captures


def observed_inputs(scans, captures):
    observed = defaultdict(set)
    refs = defaultdict(list)
    shapes = defaultdict(Counter)
    for item in scans:
        receipt = item["receipt"]
        dataset = receipt["dataset"]
        shapes[dataset][item["query_shape"]] += 1
        refs[dataset].append(item)
        if item["status"] == "DUAL_SHA_VERIFIED" and item["query_shape"] != "RETURNED_OUTSIDE_QUERY_BOUNDS":
            observed[dataset].update(rule.normalize_scoped(dataset, item["keys"], receipt.get("entity")))
    for item in captures:
        observed[item["dataset"]].update(rule.keyset(item["keys"]))
    return observed, refs, shapes


def related_captures(cases, captures):
    """Only the supplied case ID and a matching native scope may trigger a linked reassessment."""
    before = {x["case_id"]:x for x in cases}
    matches = defaultdict(list)
    rejected = []
    for receipt in captures:
        for case_id in set(receipt["case_ids"]):
            row = before.get(case_id)
            scope = row["scope"] if row else {}
            keys = rule.keyset(receipt["keys"])
            entity = scope.get("product") or scope.get("entity")
            query = receipt["query"]
            venue = scope.get("venue")
            matched = [k for k in keys if rule.day(k[0]) and scope.get("start") and scope.get("end") and
                       scope["start"] <= k[0] <= scope["end"] and
                       (not entity or query.get("data_id") == entity or entity in k[1:])]
            if (row and receipt["dataset"] == scope["dataset"] and (not venue or venue == receipt["scope"]) and matched):
                matches[case_id].append({"receipt_id":receipt["receipt_id"], "file_id":receipt["file_id"],
                                         "raw_sha256":receipt["raw_sha256"], "native_keys":sorted(matched)})
            else:
                rejected.append({"case_id":case_id,"receipt_id":receipt["receipt_id"],"reason":"NO_EXACT_NATIVE_SCOPE_MATCH"})
    return matches, rejected


def days(start, end):
    if not (first := rule.day(start)) or not (last := rule.day(end)):
        return
    while first <= last:
        yield str(first)
        first += timedelta(days=1)


def policy_status(scope, candidates):
    """Scope exact positive events by central bank, instrument and effective day."""
    entity = scope.get("entity")
    retained = sorted(k for k in candidates if len(k) >= 2 and entity in k[1:] and
                      rule.day(k[0]) and scope.get("start") and scope["start"] <= k[0] <= scope["end"])
    return {"provider_keys_in_window":retained, "meaning":"CENTRAL_BANK_POLICY_EFFECTIVE_EVENT",
            "negative_requires":"Exact policy tool, effective dates, explicit event publication and Backer edition"}


def wide_case(row, evidence, trace):
    scope = row["scope"]
    ident = row["case_id"]
    old = evidence.old
    prior = old["wide"].get(ident, {})
    old_scope = row["witness"]
    calendar = dict(old_scope.get("calendar", {}))
    statuses = prior.get("days_by_state", {})
    exact_long = set(statuses.get("LONG_EXACT_DAY_DUAL_SHA", ()))
    old_negative = set(old_scope.get("verified_no_activity_days", ()))
    provider_positive = set(old_scope.get("native_positive_days", ()))
    by_venue = old["issuer_venue_days"].get(scope["entity"], {})
    witnesses, unmatched, collisions = [], [], []
    for current in days(scope["start"], scope["end"]):
        status = calendar.setdefault(current, "UNKNOWN")
        markets = set(by_venue.get(current, ())) or evidence.venue_on(scope["entity"],current)
        if not markets and scope.get("venue"):
            markets.add(scope["venue"])
        if len(markets) != 1:
            if status in {"TRADING", "CONFLICT"}:
                unmatched.append(current)
            continue
        venue = next(iter(markets))
        closed = evidence.calendar[venue].get(current)
        roster = evidence.institutional.get((venue, current))
        if closed and (roster or status == "TRADING"):
            calendar[current] = "CONFLICT"
        elif closed:
            calendar[current] = "NON_TRADING"
            witnesses.append({"day":current,"official_closure":closed})
        elif roster:
            calendar[current] = "TRADING"
        if calendar[current] != "TRADING":
            continue
        activity = bool(roster and scope["entity"] in roster[0])
        if activity or current in provider_positive:
            collisions.append(current)
            if roster:
                witnesses.append({"day":current,"official_issuer_activity":roster[1]})
        elif current in exact_long and roster:
            witnesses.append({"day":current,"official_no_issuer_row_in_complete_native_roster":roster[1],
                              "backer_exact_day_dual_sha":True, "backer_native_proof":trace["previous_witness"]})
        elif current not in old_negative:
            unmatched.append(current)
    trace.update(calendar=calendar, daily_counts=dict(Counter(calendar.values())), canary_link_count=len(trace["linked_captures"]),
                 official_daily_checks=witnesses, unresolved_trading_days=unmatched, active_issuer_days=collisions)
    if collisions or "CONFLICT" in calendar.values():
        return "EVIDENCE_CONFLICT", "SAME_MARKET_ACTIVITY_OR_CALENDAR_CONFLICT"
    if calendar and not unmatched and "UNKNOWN" not in calendar.values() and (witnesses or old_negative):
        return "VERIFIED_CLOSED", "COMPLETE_CALENDAR_AND_DUAL_NATIVE_SAME_VENUE"
    return "PENDING_OFFICIAL", "DATED_OFFICIAL_CALENDAR_AND_COMPLETE_SAME_VENUE_ROSTER_REQUIRED"


def classify(row, observed, evidence, contract, trace):
    scope, previous = row["scope"], row["witness"]
    dataset = scope["dataset"]
    kind = scope["meaning"]
    provider = observed.get(dataset, set())
    matched = trace["official_sources"]
    if dataset == rule.WIDE:
        return wide_case(row, evidence, trace)
    if dataset == rule.CALENDAR:
        trace["calendar_archives"] = evidence.provenance
        return "SCOPE_UNKNOWN", "PRE1999_COMPLETE_TWSE_AND_TPEX_NATIVE_SESSION_ROSTERS_REQUIRED"
    if dataset == rule.CBDAS:
        trace["product_catalog"] = evidence.cbdas_catalog
        trace["licensed_native_zero_proven"] = source.explicit_cbdas_empty(None, scope["start"])
        return "EXTERNAL_EVIDENCE_REQUIRED", "TPEx_CBDAS002_DATED_LICENSED_NATIVE_ORIGINAL_REQUIRED"
    if dataset == rule.DEALER:
        trace["native_parser"] = contract["primary_key"]
        trace["reread_provider_keys_in_scope"] = sum(1 for key in provider if scope["start"] <= key[0] <= scope["end"])
        trace["publisher_daily_route"] = evidence.fcm_landing
        return "PENDING_OFFICIAL", "TAIFEX_DATED_FCM_COMPLETE_SESSION_AND_BROKER_ROSTER_REQUIRED"
    if dataset == rule.WEIGHTS and row["kind"] != "boundary":
        trace["observed_days"] = sorted({k[0] for k in provider if scope["start"] <= k[0] <= scope["end"]})
        return "PENDING_OFFICIAL", "PROVE_NATIVE_MARKET_DAY_PUBLICATION_BEFORE_RANGE_REPAIR"
    if dataset == rule.FX and row["kind"] != "boundary":
        trace["observed_keys_in_scope"] = sorted(k for k in provider if scope["start"] <= k[0] <= scope["end"] and
                                                 (not scope["entity"] or scope["entity"] in k[1:]))
        return "PENDING_OFFICIAL", "MATCH_RATE_SERIES_CURRENCY_QUOTE_EDITION_AND_BACKER_DAYS"
    if previous.get("anomaly"):
        trace["preserved_native_anomaly"] = previous["anomaly"]
        return "EVIDENCE_CONFLICT", "INVALID_NATIVE_EVENT_DATE_RETAINED"
    if kind == "HISTORICAL_STOCK_TRADE":
        expected = rule.keyset(previous.get("official_keys", ()))
        present = (provider | rule.keyset(previous.get("native_keys", ()))) & expected
        trace.update(official_stock_keys=sorted(expected), captured_stock_keys=sorted(present),
                     missing_stock_keys=sorted(expected - present))
        if expected and previous.get("complete") and matched and expected <= present:
            return "VERIFIED_CLOSED", "EXACT_SCOPED_ISSUER_PRICE_KEYS_REPLAYED"
        return "SCOPE_UNKNOWN", "MATCH_ISSUER_SESSION_LISTING_AND_BACKER_STOCK_WINDOW"
    if dataset == "InterestRate" and row["kind"] != "boundary":
        trace.update(policy_status(scope, provider),official_policy_contract=evidence.policy_contract(scope["entity"]))
        return "SCOPE_UNKNOWN", "CENTRAL_BANK_TOOL_EFFECTIVE_EVENT_AND_PROVIDER_HISTORY_UNPROVEN"
    if dataset in rule.SETTLEMENT:
        trace["products_with_retained_observations"] = sorted({key[1] for key in provider if len(key) == 3})
        return "SCOPE_UNKNOWN", "ALL_PRODUCTS_AND_EXPIRY_SESSION_EXPECTED_ROSTER_REQUIRED"
    if previous.get("proof_state")=="PUBLISHED_VOLUME_WITHOUT_RATE":
        return "EVIDENCE_CONFLICT", "PUBLISHED_BORROWING_VOLUME_WITH_NATIVE_NULL_RATE"
    if dataset in {p2.LENDING,p2.FEE}:
        trace["publisher_month_tables"] = [current for current in matched if current["source_key"] in evidence.borrowing]
        if previous.get("proof_state") in {"COMPLETE_TWSE_MONTH_NEGATIVE","EXPLICIT_PUBLISHER_NO_TRANSACTION"}:
            return "SCOPE_UNKNOWN", "TWSE_NATIVE_NEGATIVE_ESTABLISHED_PROVIDER_MARKET_SCOPE_UNPROVEN"
        return "PENDING_OFFICIAL", "SHARED_MONTH_PUBLISHER_PUBLICATION_AND_NATIVE_NULL_SEMANTICS_REQUIRED"
    if kind in {"HISTORICAL_BOUNDARY","NATIVE_UNIVERSE","TREASURY_SERIES"}:
        return "SCOPE_UNKNOWN", "VERSIONED_NATIVE_SERIES_OR_HISTORICAL_ROSTER_REQUIRED"
    return "PENDING_OFFICIAL", "EXACT_ISSUER_MARKET_PERIOD_AND_PUBLICATION_EDITION_REQUIRED"


def assess_cases(previous, observed, captures, evidence, contracts, scans):
    attached, rejected = related_captures(previous,captures)
    physical = {item["receipt"]["receipt_id"]:item for item in scans}

    def worker(row):
        scope, ident = row["scope"], row["case_id"]
        dataset = scope["dataset"]
        prior_proof = row["witness"]
        existing = physical.get(row.get("original_receipt_id"))
        official = evidence.matched_refs(row)
        contract = contracts.get(dataset, {})
        refs = [x for x in (row.get("original_file_id"),) if x]
        replay = {"archive_readback":existing["status"] if existing else "ORIGINAL_REF_ONLY" if refs else "NOT_APPLICABLE",
                  "archived_file_ids":refs,"official_sources":official,"linked_captures":attached.get(ident,[]),
                  "previous_witness":prior_proof,"contract_sha256":contract.get("contract_sha256")}
        if existing and existing["status"] == "UNREADABLE":
            state, reason = "PENDING_RETRY", "ARCHIVED_SOURCE_READBACK_RETRY_REQUIRED"
        elif row["state"] == "LIMITATION_DOCUMENTED" and (
                (row["kind"] == "boundary" and prior_proof.get("contract_sha256")) or
                (prior_proof.get("negative_predicate") and official)):
            state, reason = row["state"], row["reason"]
        else:
            state, reason = classify(row, observed, evidence, contract, replay)
        closed = state in CLOSED
        return {k:row[k] for k in ("case_id","group_id","kind","lane","scope","original_receipt_id","original_request_id","original_file_id")} | {
                "before":{"state":row["state"], "reason":row["reason"], "closed":row["closed"]},
                "state":state, "reason":reason, "closed":closed,
                "transition":"NEWLY_CLOSED" if closed and not row["closed"] else "REOPENED" if row["closed"] and not closed
                             else "MAINTAINED" if state==row["state"] else "REROUTED",
                "execution":{"worker":row["lane"],"rule":rule.RULES,"ran":True,
                             "trigger":"CASE_LINKED_CAPTURE" if replay["linked_captures"] else "BASELINE_REPLAY"},
                "evidence":replay,"next_task":None if closed else {"queue":state,"action":reason,
                    "dataset":dataset,"scope":scope,"paid_dispatchable":False}}

    with ThreadPoolExecutor(max_workers=8) as pool:
        out=list(pool.map(worker, previous))
    return out,rejected


def integrity(verifiable):
    return {"state":"PASS" if verifiable else rule.UNKNOWN,"scope":"OBSERVED_ACCEPTED_CAPTURE_BYTES",
            "historical_completeness_inferred":False}


def build_coverage(contracts, historic, observed, physical, captures, evidence, graph, cases):
    by_case = {x["case_id"]:x for x in cases}
    monthly_source = source.ref_for(evidence.books, "ndc_monthly_native")
    monthly = {(d,) for d in r125_reconcile.ndc_months(evidence.books["ndc_monthly_native"]["data"])}
    require(len(monthly) >= 538 and ("1982-01-01",) in monthly and ("2026-10-01",) in monthly,
            "P3_NDC_REVISED_ARCHIVE_RETENTION")
    prior = {x["dataset"]:x for x in historic}
    output = []
    for dataset, contract in sorted(contracts.items()):
        c = observed[dataset]
        original = integrity(any(x["status"] == "DUAL_SHA_VERIFIED" for x in physical[dataset]) or
                             any(x["dataset"] == dataset for x in captures))
        partitions=[]
        verified_rosters = defaultdict(set)
        official_all, alternative_all = set(), set()

        def add(label,a,b,actual,d,*,official=None,provider=None,reference=None,reconciled=()):
            frequency = next(iter(contract["frequency"]), None) if len(contract["frequency"]) == 1 else None
            if not frequency:
                # Metadata queries may contain both observations and snapshots.
                frequency = rule.UNKNOWN
            a_ok = rule.compatible_basis(official,role="OFFICIAL_NATIVE_ROSTER",dataset=dataset,frequency=frequency,keys=a)
            b_ok = rule.compatible_basis(provider,role="PROVIDER_NATIVE_ROSTER",dataset=dataset,frequency=frequency,keys=b)
            if b_ok:
                verified_rosters[label].update(b)
            official_all.update(a);alternative_all.update(d)
            part = {"scope":label,"frequency":frequency,"source_ref":reference,"official_basis":official,"provider_basis":provider,
                    "cross_confirmed_keys":sorted(reconciled),
                    "sets":rule.coverage_layers(a,b,actual,d,a_complete=a_ok,b_complete=b_ok,integrity=original)}
            partitions.append(part)

        if dataset == rule.MONTHLY_BI:
            for label, months in [("CURRENT_NDC_REVISED_MONTHLY_FILE",monthly)]:
                basis={"role":"OFFICIAL_NATIVE_ROSTER","dataset":dataset,"frequency":contract["frequency"][0],
                       "source":monthly_source,"publication_edition":monthly_source["sha256"],
                       "native_contract_sha256":contract["contract_sha256"],"independent_of_capture":True,
                       "complete_explicit_roster":True,"keys":sorted(months)}
                add(label,months,c & months,c,set(),official=basis,reference=monthly_source)
        for old in prior[dataset]["partitions"]:
            label=old["scope"]
            if label in {"P2_INCREMENTAL_WITNESS","CURRENT_NDC_REVISED_MONTHLY_FILE"}:
                continue
            old_sets=old["sets"]
            product=label if dataset in rule.SETTLEMENT else None
            a=rule.normalize_scoped(dataset,old_sets["A"],product)
            d=rule.normalize_scoped(dataset,old_sets["D"],product)
            reference=old.get("source")
            basis=None
            group=evidence.settlements.get((dataset,product))
            if group and group["official_complete"] and len(group["products"])==1 and a:
                actual_doc=source.ref_for(evidence.books,group["source_key"])
                if actual_doc and actual_doc["origin"]=="TAIFEX" and rule.normalize_scoped(dataset,group["keys"],product)==a:
                    basis={"role":"OFFICIAL_NATIVE_ROSTER","dataset":dataset,"frequency":contract["frequency"][0],
                           "source":actual_doc,"publication_edition":actual_doc["sha256"],
                           "native_contract_sha256":contract["contract_sha256"],"independent_of_capture":True,
                           "complete_explicit_roster":True,"keys":sorted(a)}
                    reference=actual_doc
            add(label,a,c & a,c & a,d,official=basis,reference=reference)
        for provider in evidence.provider_rosters[dataset]:
            if provider.get("native_contract_sha256")!=contract["contract_sha256"] or not provider.get("scope"):
                continue
            keys=rule.keyset(provider["keys"])
            if not rule.compatible_basis(provider,role="PROVIDER_NATIVE_ROSTER",dataset=dataset,
                                         frequency=contract["frequency"][0],keys=keys):
                continue
            add("PROVIDER_NATIVE_ROSTER:"+provider["scope"],set(),keys,c & keys,set(),
                provider=provider,reference=provider["roster_archive"])
        for capture in captures:
            if capture["dataset"] == dataset:
                keys=rule.keyset(capture["keys"])
                add("RECEIPT:"+capture["receipt_id"],set(),keys,c & keys,set(),
                    reference={k:capture[k] for k in ("file_id","raw_sha256","packed_sha256")},
                    reconciled=rule.keyset(capture["cross_confirmed_keys"]))
        eras={}
        for era in (rule.CORE, rule.EXTENSION, "undated_native_keys"):
            def inside(keys):
                return {k for k in keys if rule.era_of(k) == era}
            a, actual, d=map(inside,(official_all,c,alternative_all))
            # Only the revised NDC file is a bounded official population. Provider history is independent.
            eras[era]=rule.coverage_layers(a,actual,actual,d,a_complete=dataset==rule.MONTHLY_BI and bool(a),integrity=original)
        case_ids=graph["dataset_cases"][dataset]
        output.append({"dataset":dataset,"contract":contract,"partitions":partitions,"core_and_extended":eras,
                       "case_ids":case_ids,"open_cases":sum(not by_case[x]["closed"] for x in case_ids),
                       "native_historical_certification":rule.UNKNOWN,"provider_closed_partition_count":len(verified_rosters)})
    require(len(output)==70,"P3_ALL_70_DATASETS_REASSESSED")
    return output


def finite_delta(coverage):
    """No task from an unknown provider denominator, a count difference, or an alias."""
    pending=[]
    for row in coverage:
        for partition in row["partitions"]:
            sets=partition["sets"]
            if sets["B_denominator"] != rule.UNKNOWN:
                pending.extend((row["dataset"],key,partition["scope"]) for key in sets["B_missing_from_C"])
    unique={(dataset,tuple(key)):scope for dataset,key,scope in pending}
    tasks=[{"dataset":name,"native_key":key,"scope":scope,"identity":digest(encode((name,key,scope,rule.RULES))),
            "state":"VERIFIED_GAP_REQUIRES_PHASE_ADMISSION"} for (name,key),scope in sorted(unique.items())]
    return {"tasks":tasks,"distinct_confirmed_missing_keys":len(tasks),"tasks_sha256":digest(encode(tasks)),
            "budget":{"suggested_distinct_ceiling":100,"suggested_total_http_ceiling":150,"attempt_limit":3,"deadline_minutes":30,
                      "new_paid_http_granted_to_this_zero_request_run":0,"prior_phase_budget_reused":False},
            "actual":{"new_backer_http":0,"retries":0,"uncertain_attempts":0,"new_receipts":0,"new_paid_bronze_keys":0}}


def decision_counts(cases, captures, scans):
    counts = Counter(x["state"] for x in cases)
    closed = sum(x["closed"] for x in cases)
    return {"cases":len(cases), "closed":closed, "remaining":len(cases)-closed, "states":dict(counts),
            "workers_completed":sum(x["execution"]["ran"] for x in cases),
            "previous_pending_executed":sum(x["execution"]["ran"] and not x["before"]["closed"] for x in cases),
            "newly_closed":sum(x["transition"]=="NEWLY_CLOSED" for x in cases),"reopened":sum(x["transition"]=="REOPENED" for x in cases),
            "lanes":{lane:dict(Counter(x["state"] for x in cases if x["lane"]==lane)) for lane in LANES},
            "archived_scan_rows":len(scans),"archived_scan_verified":sum(x["status"]=="DUAL_SHA_VERIFIED" for x in scans),
            "originals_reread":len(captures),"datasets":70}
