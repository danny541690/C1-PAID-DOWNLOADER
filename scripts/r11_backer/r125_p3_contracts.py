"""Native Bronze contracts and separate acceptance predicates for R12.5 P3."""

from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import re

from .integration_pilot import digest, encode
from .r122_intake import require


TASK = "R12-5-P3-OFFICIAL-ACCEPTANCE-01"
RULES = "R125P3-OFFICIAL-20261209.1"
UNKNOWN = "UNKNOWN"
CORE = "core_since_2000"
EXTENSION = "extension_before_2000"
FX = "TaiwanExchangeRate"
DEALER = "TaiwanFuturesDealerTradingVolumeDaily"
WEIGHTS = "TaiwanStockMarketValueWeight"
MONTHLY_BI = "TaiwanBusinessIndicator"
CBDAS = "TaiwanAssetSwapFixedIncomeDaily"
WIDE = "TaiwanStockInstitutionalInvestorsBuySellWide"
STOCK = "TaiwanStockPrice"
CALENDAR = "SHARED:MARKET_CALENDAR:PRE1999"
SETTLEMENT = {"TaiwanFuturesFinalSettlementPrice":"futures_id", "TaiwanOptionFinalSettlementPrice":"option_id"}
OVERRIDES = {DEALER:("date","dealer_code","futures_id","is_after_hour"), MONTHLY_BI:("date",),
             **{ds:("date",field,"contract_month") for ds,field in SETTLEMENT.items()}}
NATIVE_POLICIES = {
    FX:({k:"TWD_PER_NATIVE_CURRENCY_QUOTE_UNIT" for k in ("cash_buy","cash_sell","spot_buy","spot_sell")},
        {"fields":["cash_buy","cash_sell","spot_buy","spot_sell"],"provider_missing_sentinel":-1,"zero_is_distinct":True}),
    DEALER:({"volume":"CONTRACTS_AS_PUBLISHED"},{"fields":["volume"],"missing_is_not_zero":True}),
    WEIGHTS:({"weight_per":"PERCENT_AS_PUBLISHED"},{"fields":["weight_per"],"missing_is_not_zero":True}),
    WIDE:({"institutional_buy_sell_sizes":"SHARES_AS_PUBLISHED"},{"missing_is_not_zero":True}),
    MONTHLY_BI:({"leading":"INDEX_POINTS","coincident":"INDEX_POINTS","lagging":"INDEX_POINTS",
                 "monitoring":"SCORE"},{"missing_is_not_zero":True}),
    "TaiwanStockHoldingSharesPer":({"people":"PEOPLE","percent":"PERCENT","unit":"NATIVE_UNIT_FIELD"},
                                  {"native_frequency":"WEEKLY_RELEASES"}),
    "TaiwanStockDayTradingBorrowingFeeRate":({"volume":"NATIVE_PUBLISHED_BORROWING_QUANTITY","rate":"NATIVE_PUBLISHED_RATE"},
                                             {"official_dash_rate":"NULL_NOT_ZERO","positive_volume_is_distinct":True}),
}
PUBLISHER_RULES = {
    "TWSE":{"scope":"TWSE_LISTED_NATIVE_MARKET", "role":"INSTITUTIONAL_MARKET_DAY_AND_CALENDAR",
            "native_key":["session_date","venue","stock_id"],"frequency":"DAILY",
            "required_proof":"Exact date, complete same-market issuer roster and publication contract"},
    "TPEx":{"scope":"TPEx_OTC_NATIVE_MARKET", "role":"OTC_DAILY_TRADES_AND_CBDAS002",
            "native_key":["trade_date","venue","stock_id_or_bond_id"],"frequency":"DAILY_OR_PRODUCT_RELEASE",
            "required_proof":"Exact dated native publication; CBDAS002 catalog availability gives product scope only"},
    "MOPS":{"scope":"DISCLOSED_ISSUER_AND_REPORT", "role":"PERIOD_AND_DISCLOSURE_EDITION",
            "native_key":["issuer","filing_period","form","edition"],"frequency":"MONTHLY_QUARTERLY_OR_EVENT",
            "required_proof":"Issuer, form, period, announced time and effective revision"},
    "NDC":{"scope":"CURRENT_REVISED_COMPOSITE_BUSINESS_INDICATOR", "role":"PUBLISHER_MONTHLY_KEY_ROSTER",
           "native_key":["observation_month"],"frequency":"MONTHLY",
           "required_proof":"Versioned original CSV plus complete month roster. Revision time required for PIT"},
    "TAIFEX":{"scope":"TAIFEX_PUBLISHED_PRODUCT_AND_SESSION", "role":"SETTLEMENT_PRODUCT_MONTH_AND_FCM_SESSION",
              "native_key":["date","product","contract_month_or_session"],"frequency":"DAILY_OR_EXPIRY_EVENT",
              "required_proof":"Actual published product, contract month and venue/session. Shared settlement tables require explicit mapping"},
    "TDCC":{"scope":"TDCC_WEEKLY_SHAREHOLDING_DISTRIBUTION", "role":"WEEKLY_ISSUER_LEVEL_ROSTER",
            "native_key":["publication_week","stock_id","holding_level"],"frequency":"WEEKLY",
            "required_proof":"Week-specific publication, issuer eligibility and shareholding level"},
    "FinMind Backer":{"scope":"AUTHORIZED_PROVIDER_NATIVE_DATASET", "role":"ORIGINAL_PAYLOAD_AND_PROVIDER_CONTRACT",
                      "frequency":"APPROVED_NATIVE_BY_DATASET","required_proof":"Sealed dataset, mode, parameters and edition; raw and packed SHA"},
}


def keyset(items):
    return {tuple(map(str,item)) for item in items}


def stamp(inputs, revision):
    return {"input_manifest_hash":digest(encode(inputs)),"rules_version":RULES,"revision":revision}


def identity_item(identity, body):
    return {"identity":identity,"payload":body}


def day(value):
    if isinstance(value,str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}",value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    return None


def era_of(key):
    parsed=day(key[0]) if key else None
    if parsed is None:
        return "undated_native_keys"
    return CORE if parsed.year>=2000 else EXTENSION


def native_tuple(row, fields):
    if not fields or any(row.get(f) is None or type(row[f]) not in {str,int,bool,float} or str(row[f])=="" for f in fields):
        return None
    if fields[0]=="date" and day(row["date"]) is None:
        return None
    return tuple(str(int(row[f])) if type(row[f]) is bool else str(row[f]).strip().upper() if f=="contract_month" else str(row[f]) for f in fields)


def approved_contract(row, docs):
    dataset=row["dataset"]
    variants=[]
    for p in row["normal"]:
        c=p["contract"]
        allowed_range=p.get("interval")
        variants.append({"mode":p["mode"],"frequency":c["grain"],"market":p.get("market") or UNKNOWN,
                         "target_field":c.get("identity_field"),"required_parameters":c["required_parameters"],
                         "allowed_parameters":c["allowed_parameters"],"fields":c["fields"],"key_policy":c["key_policy"],
                         "native_official_key":list(OVERRIDES.get(dataset,tuple(c["key_fields"]))),
                         "authorized_service_window":allowed_range,"scope_basis":"SEALED_APPROVED_QUERY_SHARD"})
    fields=list(OVERRIDES.get(dataset,tuple(variants[0]["native_official_key"]) if variants else ()))
    if dataset==DEALER:
        for variant in variants:
            variant["observed_additional_fields"]=["is_after_hour"]
    units,missing=NATIVE_POLICIES.get(dataset,({},{}))
    boundaries=docs.get("finmind_documented_start")
    return {"dataset":dataset,"frequency":sorted({v["frequency"] for v in variants}),"primary_key":fields,
            "venue":sorted({v["market"] for v in variants}),"provider_series_or_product_field":sorted({
                *[v["target_field"] for v in variants if v["target_field"]],
                *[v for v in fields if v in {"futures_id","option_id","dealer_code","stock_id","currency","type"}]}),
            "units":units or UNKNOWN,"missing_values":missing or UNKNOWN,"variants":variants,
            "publisher_history_boundary":UNKNOWN,"provider_documented_floor":boundaries or UNKNOWN,
            "floor_usage":"DOCUMENTATION_REFERENCE_PRESERVE_EARLIER_VALID_KEYS",
            "provider_closed_native_roster":UNKNOWN,
            "publication_time_taipei":sorted({str(x["publish_at_taipei"]) for x in docs.get("official_sections",())
                                              if x.get("publish_at_taipei")}) or UNKNOWN,
            "publication_rule":docs.get("publication_rule",{}),
            "other_official_sources":docs.get("other_official_sources",[]),
            "official_sections":docs.get("official_sections",[]),"contract_sha256":digest(encode(row)),
            "unknown_scope_behavior":"NO_CLOSED_DENOMINATOR_WITHOUT_SCOPED_PROOF"}


def normalize_scoped(dataset, keys, product=None):
    if dataset in SETTLEMENT:
        if not product:
            return {x for x in keyset(keys) if len(x)==3}
        return {(x[0],product,x[1].upper()) if len(x)==2 else x for x in keyset(keys) if len(x) in {2,3}}
    return keyset(keys)


def compatible_basis(evidence, *, role, dataset, frequency, keys=None):
    """An explicit, independently source-backed roster may close A or B."""
    if not evidence or evidence.get("role")!=role or evidence.get("dataset")!=dataset or evidence.get("frequency")!=frequency:
        return False
    if not (evidence.get("source") and evidence.get("publication_edition") and evidence.get("native_contract_sha256") and
            evidence.get("independent_of_capture") is True and evidence.get("complete_explicit_roster") is True):
        return False
    if role=="PROVIDER_NATIVE_ROSTER" and evidence.get("publisher_role")!="FINMIND_BACKER_CONTRACT_OR_ROSTER":
        return False
    expected=keyset(evidence.get("keys",()))
    if (keys is not None and expected!=keyset(keys)) or (not expected and not evidence.get("explicit_empty_coverage_proof")):
        return False
    return True


def compare_values(left,right,fields,*,left_revision,right_revision,left_units,right_units):
    """Only compare equal versioned scope and identical documented units."""
    if not left_revision or left_revision!=right_revision or not fields or set(left)!=set(right) or not left:
        return {"state":UNKNOWN,"reason":"NO_ALIGNED_VERSIONED_SAME_KEY_ROWS"}
    if not all(k in left_units and left_units[k]==right_units.get(k) for k in fields):
        return {"state":UNKNOWN,"reason":"UNITS_NOT_ALIGNED"}
    mismatches=[]
    for k in sorted(left):
        for f in fields:
            x,y=left[k].get(f),right[k].get(f)
            if x is None or y is None or type(x) is bool or type(y) is bool:
                return {"state":UNKNOWN,"reason":"UNRESOLVED_NATIVE_NULL"}
            try:
                a,b=Decimal(str(x)),Decimal(str(y))
                if not a.is_finite() or not b.is_finite():
                    return {"state":UNKNOWN,"reason":"UNRESOLVED_NATIVE_SENTINEL"}
                if a!=b:
                    mismatches.append([list(k),f])
            except InvalidOperation:
                return {"state":UNKNOWN,"reason":"UNPARSED_NATIVE_VALUE"}
    return {"state":"FAIL" if mismatches else "PASS","mismatch_keys":mismatches,"rows_checked":len(left)}


def certify_pit(revisions, *, as_of):
    def at(value):
        parsed=datetime.fromisoformat(value)
        require(parsed.tzinfo is not None,"P3_PUBLICATION_TIME_ZONE")
        return parsed

    if not revisions or not as_of:
        return {"state":UNKNOWN,"reason":"ACTUAL_PUBLICATION_AND_AS_OF_EVIDENCE_REQUIRED"}
    try:
        cutoff=at(as_of)
        for revision in revisions:
            if not (revision.get("original_ref") and revision.get("revision_id") and revision.get("history_complete_for_cutoff")):
                return {"state":UNKNOWN,"reason":"AS_OF_EDITION_UNPROVEN"}
            if at(revision["published_at"])>cutoff:
                return {"state":"FAIL","reason":"REVISION_FIRST_PUBLISHED_AFTER_CUTOFF"}
    except (KeyError,TypeError,ValueError):
        return {"state":UNKNOWN,"reason":"PUBLICATION_TIME_OR_TIMEZONE_UNPROVEN"}
    return {"state":"PASS","as_of":as_of,"revisions_checked":len(revisions)}


def coverage_layers(a,b,c,d,*,a_complete=False,b_complete=False,integrity=None,value=None,pit=None):
    a,b,c,d=map(keyset,(a,b,c,d))
    complete=lambda keys, present: "PASS" if keys<=present else "FAIL"
    return {"A":sorted(a),"B":sorted(b),"C":sorted(c),"D":sorted(d),
            "A_denominator":len(a) if a_complete else UNKNOWN,"B_denominator":len(b) if b_complete else UNKNOWN,
            "B_missing_from_C":sorted(b-c),"A_missing_from_research":sorted(a-(c|d)),
            "A_not_proven_at_provider":sorted(a-b),"B_covered_by_C":len(b&c),"A_covered_by_research":len(a&(c|d)),
            "acceptance":{"original_integrity":integrity or {"state":UNKNOWN},
                "publisher_key_coverage":{"state":complete(a,c|d) if a_complete else UNKNOWN},
                "provider_key_coverage":{"state":complete(b,c) if b_complete else UNKNOWN},
                "values":value or {"state":UNKNOWN,"reason":"EQUIVALENT_UNITS_AND_COMMON_EDITION_REQUIRED"},
                "PIT":pit or certify_pit([],as_of=None)}}
