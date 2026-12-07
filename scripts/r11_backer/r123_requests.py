"""Build the authorized delta from independent observation dates and verified originals."""

from collections import defaultdict
from dataclasses import replace

from . import bulk_manifest
from .executable_manifest_v26 import exact_query_key
from .r123_scope import FUTURES, INTEREST, LENDING, OPTIONS, SETTLEMENT, WEIGHTS, dates, range_items, require
from .v2_registry import NativeContract

PRIMARY = {FUTURES: "futures_id", OPTIONS: "option_id"}
BORROWING_FEE = "TaiwanStockDayTradingBorrowingFeeRate"
MAX_REQUESTS = 180


def keyset(raw_rows, dataset, item):
    if dataset in SETTLEMENT:
        return {(r["date"], str(r["contract_month"]).strip().upper()) for r in raw_rows
                if isinstance(r, dict) and r.get(PRIMARY[dataset]) == item and r.get("date") and r.get("contract_month")}
    if dataset == BORROWING_FEE:
        return {(r["date"],r["stock_id"]) for r in raw_rows if isinstance(r, dict) and r.get("date") and r.get("stock_id")}
    return {(r["date"], "") for r in raw_rows if isinstance(r, dict) and r.get("date")}


def exact_bound_rows(rows, item):
    q = item["parameters"]
    identifier = PRIMARY.get(item["dataset"])
    return bool(rows) and all(isinstance(r,dict) and
        isinstance(r.get("date"),str) and q["start_date"] <= r["date"] <= q["end_date"] and
        (identifier is None or r.get(identifier)==q.get("data_id")) for r in rows)


def settlements(public):
    """Index principal published expiry keys and split around covered original dates."""
    manifest = []
    for dataset, symbol in SETTLEMENT.items():
        authority = public["settlement"][dataset]
        physical = {(day, month.upper()) for day,month in authority["keys"]}
        prior = {(day,month.upper()) for row in public["previous_settlement_receipts"][dataset]
                 for day,ident,month in row["keys"] if ident==symbol}
        already_complete = {day for day in {d for d,_ in prior}
                            if {pair for pair in physical if pair[0]==day} <= prior}
        by_year = defaultdict(list)
        for key in sorted(physical-prior):
            year=key[0][:4]
            block=sum(day<key[0] for day in already_complete if day.startswith(year))
            by_year[(year,block)].append(key)
        windows = list(sorted(by_year))
        if not windows:
            continue
        determine = {windows[0],windows[-1]}
        for bucket in windows:
            needed = by_year[bucket]
            manifest.append({"dataset":dataset,"symbol":symbol,"start":needed[0][0],"end":needed[-1][0],
                             "expected_keys":needed,"source_key":authority["source_key"],"case_ids":[],
                             "mode":"EVENT_RANGE","phase":"probe" if bucket in determine else "repair",
                             "year":int(bucket[0]),"already_credited":sorted(prior)})
    return manifest


def candidates(public, classified):
    windows = settlements(public)
    keep=set()
    paired=[]
    for row in classified:
        dataset, reason = row.get("dataset"), row["r123_state"]
        if reason == "OFFICIAL_LENDING_OBSERVATION_REQUIRES_PROVIDER_CHECK":
            stamp = row["query"]["start_date"]
            paired.append({"dataset":dataset,"symbol":None,"start":stamp,"end":stamp,"expected_keys":[(stamp,"")],
                           "source_key":row["evidence"]["source_key"],"case_ids":[row["case_id"]],
                           "mode":"MARKET_DAY","phase":"repair","year":int(stamp[:4])})
        if reason == "OFFICIAL_RATE_CHANGE_PROVIDER_COVERAGE_PENDING":
            meta=row["evidence"]
            previous=meta["previous_finmind_positive_bounds"]
            bank=row["query"]["data_id"]
            if previous and public["rates"][bank]["comparable_unchanged_policy"]:
                selected=[day for day in meta["rate_change_days"] if previous[0]<=day<=previous[1]]
                if not selected:
                    continue
                lo,hi=selected[0],selected[-1]
                if (bank,lo,hi) in keep:
                    continue
                keep.add((bank,lo,hi))
                paired.append({"dataset":INTEREST,"symbol":bank,"start":lo,"end":hi,
                    "expected_keys":[(day,"") for day in selected],"source_key":"CBPOL.zip",
                    "case_ids":[row["case_id"]],"mode":"EVENT_RANGE","phase":"probe","year":int(lo[:4])})
        if dataset==WEIGHTS and reason=="WEIGHT_RANGE_QUERY_REQUIRES_PROVIDER_CHECK":
            # The provider publishes weight snapshots at month boundaries. Its
            # trading-day calendar does not establish daily weight observations.
            start,end=row["query"]["start_date"],row["query"]["end_date"]
            first,last=dates(start,end)
            source_key="WeightContract.html"
            require("每月" in public["weight_documentation"]["excerpt"] and "2330" in public["weight_documentation"]["excerpt"],
                    "R123_WEIGHT_NATIVE_FREQUENCY_UNPROVEN")
            paired.append({"dataset":WEIGHTS,"symbol":"2330","start":str(first),"end":str(last),
                          "expected_keys":[],"source_key":source_key,"case_ids":[row["case_id"]],
                          "mode":"SERIES_RANGE","phase":"probe","year":first.year})
    for row in windows:
        for case in classified:
            if case.get("dataset")!=row["dataset"] or case["kind"]!="empty":
                continue
            q=case["query"]
            if q["start_date"]<=row["end"] and q["end_date"]>=row["start"]:
                row["case_ids"].append(case["case_id"])
    require(len(windows)+len(paired)<=MAX_REQUESTS,"R123_CANDIDATE_MANIFEST_BOUND")
    return windows+paired


def compile_item(row, shard, evidence_file):
    dataset,symbol,mode=row["dataset"],row["symbol"],row["mode"]
    original,=shard["normal"]
    require(dataset==shard["dataset"] and dataset==original["dataset"] and dataset in {*SETTLEMENT,INTEREST,LENDING,WEIGHTS,BORROWING_FEE},
            "R123_UNAPPROVED_REPAIR_DATASET")
    params={"dataset":dataset,"start_date":row["start"],"end_date":row["end"]}
    first,last=dates(row["start"],row["end"])
    require(original["interval"][0]<=row["start"]<=row["end"]<=original["interval"][1],
            "R123_CORRECTION_OUTSIDE_SEALED_RANGE")
    # InterestRate's canonical entity-specific anchors are retained in the
    # case and every sample is bounded by prior positive observed dates.
    active=NativeContract(**original["contract"])
    if symbol is not None:
        params["data_id"]=symbol
        active=replace(active,identity_field=PRIMARY.get(dataset, "stock_id" if dataset==WEIGHTS else active.identity_field),
                       allowed_parameters=tuple(sorted(set(active.allowed_parameters)|{"data_id"})),
                       required_parameters=tuple(sorted(set(active.required_parameters)|{"data_id","end_date"})))
    else:
        active=replace(active,required_parameters=tuple(sorted(set(active.required_parameters)|{"end_date"})))
    if dataset in SETTLEMENT:
        require(mode=="EVENT_RANGE" and symbol==SETTLEMENT[dataset] and 0<=(last-first).days<=365,
                "R123_SETTLEMENT_CONTRACT")
        active=replace(active,key_policy="native_unique",key_fields=("date",active.identity_field,"contract_month"))
    if dataset==LENDING:
        require(mode=="MARKET_DAY" and first==last and symbol is None, "R123_LENDING_CONTRACT")
    if dataset==BORROWING_FEE:
        require(mode=="MARKET_DAY" and first==last and symbol is None and row["phase"]=="probe" and
                len(row["expected_keys"])==1 and row["expected_keys"][0][0]==str(first), "R123_BORROWING_FEE_BOUNDED_PROBE")
    if dataset==WEIGHTS:
        probe=row["phase"]=="probe" and mode=="SERIES_RANGE" and symbol=="2330" and (last-first).days<=31
        support=row["phase"]=="repair" and mode=="MARKET_DAY" and symbol is None and first==last and bool(row.get("probe_receipt"))
        require(probe or support,"R123_WEIGHT_PROBE_SCOPE")
    witness={"file_id":evidence_file["file_id"],"sha256":evidence_file["sha256"],"source_key":row["source_key"]}
    coverage = [{"subject": symbol or dataset, "native_key": list(key)} for key in row["expected_keys"]]
    native=bulk_manifest.compile_window(rule=active,mode=mode,params=params,lane=original["lane"],
              venue=original.get("market"),version="FinMind_v4_native_history_v26",
              completeness={"method":"deferred_source_reconciliation","verifier":"OFFICIAL_EXPECTED_KEYS",
                            "native_universe":"FULL_RESPONSE_SCOPE"},
              coverage=coverage,evidence={"r123_verified_source":witness,"previous_case_ids":row["case_ids"]},
              raw_limit=original["raw_limit"],max_pages=1)
    return native|{"legacy_repair":True,"r123_candidate":row}


def repair_ready(rows, records):
    by_dataset=defaultdict(list)
    for r in records:
        if r["phase"]=="probe":
            by_dataset[r["dataset"]].append(r)
    ranges = {ds: bool(r) and all(x["outcome"]=="PROBE_CONFIRMED" for x in r) for ds,r in by_dataset.items()}
    ready=[row for row in rows if row["phase"]=="repair" and
           (row["dataset"] not in SETTLEMENT or ranges.get(row["dataset"],False))]
    for record in by_dataset.get(WEIGHTS, ()):
        if record["outcome"]!="PROBE_CONFIRMED":
            continue
        for day in record["new_actual_days"]:
            require(record["start"]<=day<=record["end"],"R123_WEIGHT_OBSERVATION_OUTSIDE_PRIOR_REQUEST")
            ready.append({"dataset":WEIGHTS,"symbol":None,"start":day,"end":day,"expected_keys":[(day,"")],
                          "source_key":record["source_key"],"case_ids":record["case_ids"],"mode":"MARKET_DAY",
                          "phase":"repair","year":int(day[:4]),"probe_receipt":record["receipt_id"]})
    require(len(ready)+sum(len(v) for v in by_dataset.values())<=MAX_REQUESTS,"R123_LIVE_SOURCE_CEILING")
    return ready
