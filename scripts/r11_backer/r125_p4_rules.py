"""Scope, decision and edition rules for the R12.5 P4 Bronze phase."""
from datetime import date, datetime, timedelta, time
from decimal import Decimal, InvalidOperation
import re
from zoneinfo import ZoneInfo

from . import r125_p3_contracts as bronze, r125_p2_rules
from .integration_pilot import digest, encode
from .r122_intake import require

TASK="R12-5-P4-DATED-OFFICIAL-EVIDENCE-REPAIR-01"
RULES="R125P4-DATED-20261209.1"
PHASE="P4_DATED_RECONCILIATION"
WORKFLOW="r12-5-p4-dated-reconciliation.yml"
TAIPEI=ZoneInfo("Asia/Taipei")
UNKNOWN=bronze.UNKNOWN
LIMITS={"distinct_queries":100,"backer_http":150,"attempts_per_task":3,"official_http":300}
FUT_LARGE="TaiwanFuturesOpenInterestLargeTraders"
OPT_LARGE="TaiwanOptionOpenInterestLargeTraders"
FEE=r125_p2_rules.FEE
LENDING=r125_p2_rules.LENDING
TYPES={
    FUT_LARGE:("DERIVATIVE_LARGE_TRADER_OPEN_INTEREST",("TAIFEX",)),
    OPT_LARGE:("DERIVATIVE_LARGE_TRADER_OPEN_INTEREST",("TAIFEX",)),
    bronze.DEALER:("DERIVATIVE_FCM_TRADING_VOLUME",("TAIFEX",)),
    "TaiwanOptionDealerTradingVolumeDaily":("DERIVATIVE_FCM_TRADING_VOLUME",("TAIFEX",)),
    bronze.WEIGHTS:("PUBLISHED_WEIGHT_SNAPSHOT",("TWSE","TPEx")),
    bronze.WIDE:("INSTITUTIONAL_MARKET_DAILY_TOTALS",("TWSE","TPEx")),
    FEE:("DAY_TRADING_BORROWING_FEE_AND_VOLUME",("TWSE","TPEx")),
    LENDING:("SECURITIES_LENDING_MARKET_LEDGER",("TWSE","TPEx")),
    bronze.CBDAS:("LICENSED_CBDAS002_DATED_TRADES",("TPEx",)),
    bronze.CALENDAR:("HISTORICAL_MARKET_SESSION_CALENDAR",("TWSE","TPEx")),
    bronze.FX:("DAILY_CURRENCY_RATE_EDITION",("Bank of Taiwan","FinMind Backer")),
    bronze.MONTHLY_BI:("MONTHLY_REVISED_NDC_INDICATOR",("NDC",)),
    "InterestRate":("CENTRAL_BANK_TOOL_EFFECTIVE_EVENT",("Central banks","BIS")),
    "GovernmentBondsYield":("NATIVE_TREASURY_TENOR_AND_PUBLICATION",("US_TREASURY",)),
    "CrudeOilPrices":("NATIVE_EIA_DAILY_CRUDE_PRICE",("EIA",)),
    "TaiwanStockHoldingSharesPer":("WEEKLY_TDCC_HOLDING_LEVEL",("TDCC",)),
    "TaiwanStockShareholding":("FOREIGN_HOLDING_MARKET_PUBLICATION",("TWSE","TPEx")),
    "TaiwanStockMonthPrice":("MONTHLY_NATIVE_PRICE",("TWSE","TPEx")),
    "TaiwanStockWeekPrice":("WEEKLY_NATIVE_PRICE",("TWSE","TPEx")),
    "TaiwanStockPriceAdj":("ADJUSTED_NATIVE_PRICE_AND_CORPORATE_ACTION",("TWSE","TPEx","FinMind Backer")),
    "TaiwanStockPrice":("ISSUER_DAILY_MARKET_TRADE",("TWSE","TPEx")),
    "TaiwanStockMarketValue":("ISSUER_NATIVE_DAILY_VALUATION",("TWSE","TPEx")),
    "TaiwanStockMarginPurchaseShortSale":("MARKET_MARGIN_BALANCE_AND_FLOW",("TWSE","TPEx")),
    "TaiwanStockDayTrading":("MARKET_DAY_TRADING_FACT",("TWSE","TPEx")),
    "TaiwanStockCapitalReductionReferencePrice":("ISSUER_CAPITAL_REDUCTION_RESUMPTION",("MOPS","TWSE","TPEx")),
    **{d:("DERIVATIVE_PRODUCT_EXPIRY_SETTLEMENT",("TAIFEX",)) for d in bronze.SETTLEMENT},
}
STAGES=("original","coverage","values","pit")
FX_FIELDS=("cash_buy","cash_sell","spot_buy","spot_sell")
ZAR_PRIORITY=("2021-08-19","2021-09-17","2021-09-23")
CLOSED={"VERIFIED_CLOSED","REASONABLE_NO_DATA","LIMITATION_DOCUMENTED"}
KINDS={"VERIFY_PROVIDER_WINDOW","REPAIR_CONFIRMED_KEY","REFRESH_PUBLISHED_REVISION"}


def identity(value):
    return digest(encode(value))


def role_for(dataset):
    if dataset in TYPES:
        return TYPES[dataset]
    if "ConvertibleBond" in dataset:
        return "CONVERTIBLE_BOND_NATIVE_TPEX_PRODUCT",("TPEx",)
    if dataset.startswith(("TaiwanFutures","TaiwanOption")):
        return "NATIVE_DERIVATIVE_CONTRACT_SERIES",("TAIFEX",)
    if any(text in dataset for text in ("BalanceSheet","CashFlowsStatement","FinancialStatements","Revenue","Dividend","ShareholdersMeeting")):
        return "ISSUER_DISCLOSURE_PERIOD_AND_EDITION",("MOPS",)
    if dataset.startswith("TaiwanStock"):
        return "NATIVE_SECURITY_MARKET_PUBLICATION",("TWSE","TPEx")
    return "APPROVED_PROVIDER_NATIVE_CONTRACT",("FinMind Backer",)


def source_contracts(contracts):
    result={}
    for dataset, native in sorted(contracts.items()):
        semantic,publishers=role_for(dataset)
        result[dataset]={"dataset":dataset,"semantic_role":semantic,"publishers":list(publishers),
            "rule_version":RULES,"native_contract_sha256":native["contract_sha256"],"native_key":native["primary_key"],
            "frequency":native["frequency"],"unit":native["units"],"null_semantics":native["missing_values"],
            "markets":native["venue"],"variants":native["variants"],"historical_boundaries":native["provider_documented_floor"],
            "provider_publication_schedule":native.get("publication_rule",{}),
            "official_proof_separate_from_provider":True,
            "published_at_requires_original_document":True}
    result[bronze.CALENDAR]={"dataset":bronze.CALENDAR,"semantic_role":role_for(bronze.CALENDAR)[0],
        "publishers":["TWSE","TPEx"],"frequency":["session_day"],"native_key":["venue","date"],
        "unit":None,"null_semantics":"Missing session declaration is UNKNOWN; historical Saturdays are retained.",
        "rule_version":RULES,"approved_dependency_only":True}
    return result


def scope_for(row, intake, catalog):
    base=row["scope"]; dataset=base["dataset"]; original_query=intake.get("query") or {}
    target_start=base.get("start"); target_end=base.get("end")
    previous_evidence=intake.get("evidence") or {}
    official=previous_evidence.get("publisher_boundary") or {}
    native=previous_evidence.get("native_source_first_last") or {}
    # An anchored request may fill a missing boundary. An observed edge has its own field.
    scope_basis="BASELINE_CASE_SCOPE"
    if original_query.get("dataset",dataset)==dataset:
        if not target_start and bronze.day(original_query.get("start_date")):
            target_start=original_query["start_date"]; scope_basis="EXACT_ARCHIVED_REQUEST"
        if not target_end and bronze.day(original_query.get("end_date")):
            target_end=original_query["end_date"]; scope_basis="EXACT_ARCHIVED_REQUEST"
    anomaly=(row.get("evidence",{}).get("preserved_native_anomaly") or {})
    entity=base.get("product") or base.get("entity") or original_query.get("data_id") or anomaly.get("symbol")
    semantic,_=role_for(dataset)
    if row["kind"]=="boundary":
        semantic=(base["meaning"]+" / "+semantic)
    venue=base.get("venue")
    if not venue and (dataset.startswith(("TaiwanFutures","TaiwanOption")) or dataset==bronze.CBDAS):
        venue="TPEx" if dataset==bronze.CBDAS else "TAIFEX"
    if not venue and (row["kind"]=="stock" or (dataset==bronze.STOCK and entity in {"5301","5302"} and target_end and target_end<"1994-10-01")):
        venue="TPEx"
    dated=bool(bronze.day(target_start) and bronze.day(target_end) and target_start<=target_end)
    return {"case_id":row["case_id"],"dataset":dataset,"semantic_role":semantic,"intake_role":base["meaning"],"entity":entity,
            "baseline_closed":bool(row.get("closed")),
            "venue_platform":venue,"target_start":target_start,"target_end":target_end,"frequency":catalog[dataset]["frequency"],
            "native_key":catalog[dataset]["native_key"],"unit":catalog[dataset]["unit"],"null_semantics":catalog[dataset]["null_semantics"],
            "range_result":scope_basis if dated else "UNDATED_ROSTER_OR_OPEN_BOUNDARY",
            "unknown_boundary_fields":[key for key,value in (("target_start",target_start),("target_end",target_end)) if not value],
            "reported_observation_days":[d for d in intake.get("dates",()) if bronze.day(d)],
            "observed_archive_interval":[native.get("first"),native.get("last")],
            "provider_documented_start":official.get("finmind_documented_start"),
            "declared_native_identifiers":previous_evidence.get("explicit_native_ids",[]),
            "source_contract":catalog[dataset],"evidence_of_observed_span_is_not_a_requested_range":True}


def overlapping_months(first,last):
    if not first or not last:
        return []
    return [month for month,_,_ in r125_p2_rules.groups_of_months(first,last)]


def date_intersection(scope, keys):
    lo,hi=scope["target_start"],scope["target_end"]
    return {tuple(key) for key in keys if key and lo and hi and bronze.day(key[0]) and lo<=key[0]<=hi}


def acceptance(original,coverage,values,pit,*,denominator=UNKNOWN):
    if denominator==0:
        require(coverage in {"REASONABLE_NO_DATA","N/A"}, "P4_ZERO_DENOMINATOR_REQUIRES_REASON")
    return {k:{"state":v} for k,v in zip(STAGES,(original,coverage,values,pit),strict=True)}|{"coverage_denominator":denominator}


def available_time(published_at, *, historically_available_at=None):
    if not published_at:
        return None
    try:
        if len(published_at)==10:
            parsed=date.fromisoformat(published_at)
        else:
            stamp=datetime.fromisoformat(published_at)
            if not stamp.tzinfo:
                return None
            parsed=stamp.astimezone(TAIPEI).date()
        resume=datetime.combine(parsed+timedelta(days=1),time(),TAIPEI)
        if historically_available_at:
            original=datetime.fromisoformat(historically_available_at)
            if not original.tzinfo:
                return None
            resume=max(resume,original)
        return resume.isoformat()
    except (TypeError,ValueError):
        return None


def pit_evidence(published_at, revision, *, as_of=None, known_complete=False):
    earliest=available_time(published_at)
    if not (earliest and revision and known_complete and as_of):
        return {"state":UNKNOWN,"available_from_taipei":earliest,"rule":"DATE_IN_TAIPEI_PLUS_ONE_DAY_VERSIONED"}
    view=datetime.fromisoformat(as_of)
    if not view.tzinfo:
        return {"state":UNKNOWN,"available_from_taipei":earliest,"rule":"DATE_IN_TAIPEI_PLUS_ONE_DAY_VERSIONED"}
    return {"state":"PASS" if view>=datetime.fromisoformat(earliest) else "FAIL",
            "available_from_taipei":earliest,"vintage":revision,"rule":"DATE_IN_TAIPEI_PLUS_ONE_DAY_VERSIONED"}


def task(kind, params, keys, *, source_ref, case_ids, edition, question=None, prior=None, approved_window=None,
         shape="MARKET_DAY"):
    require(kind in KINDS and isinstance(source_ref,dict) and source_ref.get("member_sha256") and case_ids and
            source_ref.get("evidence_id") and question and edition,"P4_TASK_INSUFFICIENT_INFORMATION")
    query_hash=identity({"endpoint":"FinMind/v4/data","parameters":params})
    membership=[list(k) for k in sorted(bronze.keyset(keys))]
    require(approved_window and approved_window[0]<=params["start_date"]<=params["end_date"]<=approved_window[1],
            "P4_TASK_OUTSIDE_CURRENT_APPROVAL")
    if kind=="REFRESH_PUBLISHED_REVISION":
        require(prior and source_ref.get("published_at") and membership,"P4_UNPROVEN_REFRESH_EDITION")
    if kind=="REPAIR_CONFIRMED_KEY":
        require(membership and source_ref.get("provider_explicit_keys"),"P4_UNPROVEN_LOCAL_GAP")
    return {"kind":kind,"task_id":identity([TASK,kind,query_hash,edition]),"query_hash":query_hash,"parameters":params,
            "logical_keys":membership,"case_ids":sorted(set(case_ids)),"edition":edition,"information_value":question,
            "source":source_ref,"old_capture":prior,"approved_window":approved_window,"mode":shape,
            "attempt_limit":LIMITS["attempts_per_task"]}


def plan_budget(tasks, official_attempts):
    require(len({t["query_hash"] for t in tasks})==len(tasks)<=LIMITS["distinct_queries"] and
            all(1<=t["attempt_limit"]<=LIMITS["attempts_per_task"] for t in tasks) and
            sum(t["attempt_limit"] for t in tasks)<=LIMITS["backer_http"] and
            0<=official_attempts<=LIMITS["official_http"],"P4_PHASE_BUDGET")
    return {"limits":LIMITS,"max_planned_backer_attempts":sum(t["attempt_limit"] for t in tasks),
            "distinct_backer_queries":len(tasks),"official_attempts_charged":official_attempts,"finite_tasks":tasks}


def compare_row(prior, native, fields=FX_FIELDS):
    if prior is None:
        return "NEW_NATIVE_KEY" if native else "UNRESOLVED_EMPTY"
    if native is None:
        return "UNRESOLVED_EMPTY"
    def normalize(v):
        if v is None or v in {"-","--",""}:
            return v
        try:
            if type(v) is bool:
                return v
            number=Decimal(str(v))
            return number if number.is_finite() else v
        except InvalidOperation:
            return v
    return "OBSERVED_VALUE_REVISION" if any(normalize(prior.get(f))!=normalize(native.get(f)) for f in fields) else "SAME_NATIVE_VALUES"
