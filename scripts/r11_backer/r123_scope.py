"""Adjudicate the locked R12.3 Bronze exception ledger from preserved source evidence."""

from bisect import bisect_left, bisect_right
from collections import Counter
from datetime import date, timedelta

from .integration_pilot import digest, encode
from .r122_intake import require

TASK = "R12-3-BRONZE-EXCEPTION-01"
SPEC_SHA = "6398abfab418d356ebeff71ef606cbff67cea111fd9c8e19e8eac38374570cfe"
BRONZE_COMPLETE = "COMPLETE_BRONZE"
OPEN = "COMPLETE_WITH_DOWNLOAD_GAPS"
EMPTY_STATES = {"EMPTY_DURING_FROZEN_TRADING_CALENDAR", "EMPTY_EVENT_NO_INDEPENDENT_CONFIRMATION",
                "EMPTY_UNCLASSIFIED_EVIDENCE_PENDING"}
FUTURES = "TaiwanFuturesFinalSettlementPrice"
OPTIONS = "TaiwanOptionFinalSettlementPrice"
SETTLEMENT = {FUTURES: "TX", OPTIONS: "TXO"}
LENDING = "TaiwanStockSecuritiesLending"
WEIGHTS = "TaiwanStockMarketValueWeight"
INTEREST = "InterestRate"
DAILY_DAYS = {"TaiwanStockDayTradingBorrowingFeeRate", "TaiwanStockDayTrading",
              "TaiwanStockShareholding", "TaiwanStockMarginPurchaseShortSale", LENDING, WEIGHTS}


def dates(lo, hi):
    first, last = date.fromisoformat(lo), date.fromisoformat(hi)
    require(first <= last, "R123_INVALID_DATE_WINDOW")
    return first, last


def options_for(row):
    q = row.get("query") or {}
    if row["kind"] == "empty":
        start = q.get("start_date")
        return q.get("data_id"), start, q.get("end_date", start)
    if row["kind"] == "stock":
        return row["scope"], row["observation_month"] + "-01", (row["observation_month"] + "-01")
    allowed = row.get("range") or (None, None)
    return row.get("scope"), allowed[0], allowed[1]


def cases(empty_rows, history):
    found = {"empty": 0, "stock": 0, "boundary": 0, "calendar": 0}
    result = []
    for row in empty_rows:
        if row["state"] in EMPTY_STATES:
            result.append(row | {"kind": "empty", "case_id": "EMPTY_" + row["request_id"]})
            found["empty"] += 1
    for kind, array in (("stock", "historical_stock_source_tracks"), ("boundary", "historical_scope_boundaries"),
                        ("calendar", "historical_market_calendar")):
        for row in history[array]:
            result.append(row | {"kind": kind, "case_id": f"{kind.upper()}_{row.get('task_id') or digest(encode(row))}"})
            found[kind] += 1
    require(found == {"empty": 504, "stock": 54, "boundary": 43, "calendar": 1}, "R123_CASE_COUNTS")
    require(len({row["case_id"] for row in result}) == len(result), "R123_CASE_ID_COLLISION")
    return result


def range_items(items, start, end):
    return items[bisect_left(items, start):bisect_right(items, end)]


def group_id(row):
    grain, low, high = options_for(row)
    dataset = row.get("dataset")
    if row["kind"] == "calendar":
        value = ("market_calendar", row.get("range_before"))
    elif dataset == "TaiwanStockPrice" and grain in {"5301", "5302"}:
        value = (dataset, grain, "HISTORICAL_STOCK_HISTORY")
    elif row["kind"] == "empty":
        value = (dataset, grain, "FROZEN_REQUEST", low, high)
    elif row["kind"] == "boundary" and dataset in {INTEREST, FUTURES, OPTIONS, "GovernmentBondsYield"}:
        value = (dataset, grain, row["reason"])
    else:
        value = (dataset, row.get("task_id") or row["case_id"])
    return digest(encode(value))


def result(row, state, proof, *, verified_case=False):
    return row | {"group_id": group_id(row), "r123_state": state, "evidence": proof, "case_closed": verified_case}


def empty_decision(row, public, boundaries, accepted, observed):
    dataset, q = row["dataset"], row["query"]
    item, low, high = options_for(row)
    if not low or not high:
        return result(row, "SNAPSHOT_DATE_OR_WINDOW_UNPROVEN", {"capture_source": row["file_id"]})
    stats = public.get("finmind_quality", {}).get(dataset, {})
    if dataset == LENDING and (authority := public["lending"].get(low[:7])) and low == high:
        if authority.get("complete"):
            proof = {"source_key": authority["source_key"], "source_row_count_for_day": authority["days"].get(low, 0)}
            if not proof["source_row_count_for_day"]:
                return result(row, "OFFICIAL_NO_LENDING_TRANSACTION", proof, verified_case=True)
            return result(row, "OFFICIAL_LENDING_OBSERVATION_REQUIRES_PROVIDER_CHECK", proof)
    if dataset == INTEREST and (series := public["rates"].get(item)):
        ref = {"authority": "BIS_DAILY", "series": series["series"], "first": series["first"], "last": series["last"],
               "previous_finmind_positive_bounds": observed.get((dataset, item))}
        if low > series["first"] and high <= series["last"] and not any(a <= high and b >= low for a, b in series["breaks"]):
            events = range_items(series["changes"], low, high)
            ref["rate_change_days"] = events
            if not events and series["comparable_unchanged_policy"]:
                return result(row, "OFFICIAL_POLICY_RATE_UNCHANGED", ref, verified_case=True)
            if not events:
                return result(row, "NO_BIS_CHANGE_PROVIDER_BENCHMARK_UNPROVEN", ref)
            return result(row, "OFFICIAL_RATE_CHANGE_PROVIDER_COVERAGE_PENDING", ref)
        return result(row, "RATE_SERIES_BOUNDARY_EVIDENCE_PENDING", ref)
    if dataset in SETTLEMENT:
        series = public["settlement"][dataset]
        events = range_items(series["days"], low, high)
        ref = {"source_key": series["source_key"], "product": SETTLEMENT[dataset], "official_event_days": events,
               "old_query_scope": "ALL_PRODUCTS_WITHOUT_DATA_ID"}
        if high < series["days"][0]:
            return result(row, "PRIMARY_PRODUCT_BEFORE_OFFICIAL_FIRST_SETTLEMENT", ref, verified_case=True)
        return result(row, "SETTLEMENT_QUERY_SCOPE_CORRECTION_REQUIRED" if events else "SETTLEMENT_EXTERNAL_EVIDENCE_PENDING", ref)
    if dataset == WEIGHTS:
        return result(row, "WEIGHT_RANGE_QUERY_REQUIRES_PROVIDER_CHECK",
                      {"positive_prior_originals": public["previous_weight_receipts"], "finmind_quality": stats})
    if dataset == "TaiwanStockDayTrading" and high < public.get("day_trading_start", {}).get("day", ""):
        return result(row, "BEFORE_TWSE_DAY_TRADING_LAUNCH", public["day_trading_start"], verified_case=True)
    if dataset == "GovernmentBondsYield" and high < (observed.get((dataset, item)) or ["0000"])[0]:
        ref={"documented_provider_observation": stats, "treasury_series_observations_in_window": public.get("treasury_1989_rows"),
             "previous_finmind_positive_bounds": observed.get((dataset,item))}
        return result(row, "TREASURY_SOURCE_EXISTS_FINMIND_BOUNDARY_PENDING", ref)
    if dataset in {"TaiwanOptionOpenInterestLargeTraders", "TaiwanFuturesOpenInterestLargeTraders"}:
        launch = public.get("index_product_launch", {}).get(item)
        if launch and high < launch["day"]:
            return result(row, "BEFORE_PRODUCT_LISTING", launch, verified_case=True)
    if dataset=="TaiwanStockPrice" and item in {"5301","5302"}:
        return result(row, "EARLY_TPEX_PROVIDER_EMPTY_NEEDS_DAILY_SOURCE_WITNESS", {"previous_receipt":row["receipt_id"]})
    evidence = {"finmind_quality": stats, "archived_publisher_boundaries": boundaries.get(dataset, {}),
                "previous_finmind_positive_bounds": observed.get((dataset, item))}
    if accepted.get((dataset, item)):
        evidence["accepted_original_count_for_entity_scope"] = accepted[(dataset, item)]
    if row["state"] == "EMPTY_EVENT_NO_INDEPENDENT_CONFIRMATION":
        label = "EVENT_SOURCE_EVIDENCE_PENDING"
    elif row["state"] == "EMPTY_DURING_FROZEN_TRADING_CALENDAR":
        label = "TRADING_ACTIVITY_OR_PROVIDER_WITNESS_PENDING"
    else:
        label = "PUBLISHER_OR_LISTING_SCOPE_WITNESS_PENDING"
    return result(row, label, evidence)


def archival_decision(row, public, shards, boundaries, archived_bounds):
    dataset = row.get("dataset")
    kind = row["kind"]
    if kind == "calendar":
        return result(row, "PRE_1999_AUTHORITATIVE_MARKET_CALENDAR_INCOMPLETE",
                      {"range_before": row.get("range_before"), "confirmed_source": "R12.2 history register"})
    if kind == "stock":
        evidence = {"receipt_witness":row.get("current_evidence"), "publisher_boundary": boundaries["TaiwanStockPrice"]}
        state = row["r122_disposition"]
        if state == "CURRENT_ORIGINAL_READBACK_HAS_NATIVE_OBSERVATIONS":
            return result(row, "EXISTING_MONTHLY_ORIGINAL_OBSERVED_EXACT_COVERAGE_PENDING", evidence)
        if state == "BEFORE_FINMIND_DOCUMENTED_HISTORY":
            return result(row, "BEFORE_DOCUMENTED_FINMIND_HISTORY_SOURCE_UNPROVEN", evidence)
        return result(row,"EARLY_TPEX_PROVIDER_EMPTY_NEEDS_DAILY_SOURCE_WITNESS",evidence)
    original = row["reason"]
    shard = shards[dataset]
    evidence = {"reference_quality_report": public.get("finmind_quality", {}).get(dataset, {}),
                "publisher_boundary": boundaries[dataset], "native_source_first_last": archived_bounds.get(dataset)}
    if original == "HISTORICAL_SNAPSHOTS_EXIST_ONLY_IN_ARCHIVE":
        evidence["contract_parameters"]=[r["contract"]["allowed_parameters"] for r in shard["normal"]]
        if shard["normal"] and all(r["mode"]=="SNAPSHOT" for r in shard["normal"]):
            require(all("start_date" not in r["contract"]["allowed_parameters"] and
                        "end_date" not in r["contract"]["allowed_parameters"] for r in shard["normal"]), "R123_SNAPSHOT_HAS_DATES")
            return result(row,"PROVIDER_SNAPSHOT_NO_HISTORICAL_AS_OF",evidence,verified_case=True)
        return result(row,"HISTORICAL_SNAPSHOT_WITNESS_PENDING",evidence)
    if original == "ARCHIVE_PRECEDES_DOCUMENTED_CUTOFF":
        example=archived_bounds.get(dataset)
        documented=sorted(boundaries[dataset].get("finmind_documented_start") or ())
        if example and documented and example["first"] < documented[0]:
            evidence["documented_start"] = documented[0]
            return result(row,"EARLIER_NATIVE_CAPTURE_PRESERVED",evidence,verified_case=True)
        return result(row,"EARLIER_ARCHIVE_BOUNDARY_NOT_SUPPORTED_BY_CURRENT_INDEX",evidence)
    if original == "AUTHORIZED_NATIVE_ID_UNIVERSE_REQUIRES_SOURCE_INDEX":
        evidence["frozen_query_modes"]=sorted({plan["mode"] for plan in shard["normal"]})
        evidence["explicit_native_ids"]=sorted({ident for plan in shard["normal"] for ident in plan.get("identities",())})
        return result(row,"AUTHORIZED_NATIVE_UNIVERSE_WITNESS_PENDING",evidence)
    if original == "SOURCE_NOT_PROVIDED":
        return result(row,"UPSTREAM_MISSING_OBSERVATIONS_LIMITATION",evidence)
    return result(row,"EARLIEST_PROVIDER_BOUNDARY_WITNESS_PENDING",evidence)


def inventory(records, dataset_names):
    count, observed, first_last, receipts, requests = Counter(), {}, {}, set(), set()
    for row in records:
        if not (r := row.get("receipt")):
            continue
        require(row["dataset"] in dataset_names, "R123_DATASET_SCOPE")
        requests.add(row["id"])
        receipts.add(r["receipt_id"])
        q = row["query"]
        if r["proof"]["rows"]:
            key = (row["dataset"],q.get("data_id"))
            lo,hi=r["proof"]["actual_start"],r["proof"]["actual_end"]
            count[key]+=1
            if lo and hi:
                prior = observed.get(key,[lo,hi])
                observed[key] = [min(prior[0],lo),max(prior[1],hi)]
                had=first_last.setdefault(row["dataset"],{"first":lo,"last":hi,"first_receipt_id":r["receipt_id"],"first_file_id":r["file_id"]})
                if had["first"]>lo:
                    had.update({"first":lo,"first_receipt_id":r["receipt_id"],"first_file_id":r["file_id"]})
                had["last"]=max(had["last"],hi)
    return count, observed, first_last, receipts, requests


def assess(queue, public, axes, shards, records):
    scope = {r["dataset"]:r for r in shards["rows"]}
    boundaries = {r["dataset"]:r for r in axes["rows"]}
    require(len(scope)==len(boundaries)==70,"R123_EXPECTED_DATASET_SCOPE")
    count, bounds, old_bounds, receipts, requests = inventory(records, set(scope))
    require(len(receipts)==len(requests)==123789,"R123_PRIOR_RECEIPT_INVENTORY")
    results=[]
    for row in queue:
        if row["kind"]=="empty":
            results.append(empty_decision(row,public,boundaries,count,bounds))
        else:
            results.append(archival_decision(row,public,scope,boundaries,old_bounds))
    return results, {"episode_rows":len(results),"merged_groups":len({x["group_id"] for x in results}),
                     "original_receipts":len(receipts),"archive_native_bounds":old_bounds,
                     "case_classes":dict(Counter(x["r123_state"] for x in results)),
                     "evidence_closed":sum(x["case_closed"] for x in results)}
