"""Independent historical exception lanes and evidence-bound candidate selection."""

from collections import Counter, defaultdict
from calendar import monthrange

from .r122_intake import require
from .r123_scope import FUTURES, INTEREST, OPTIONS, WEIGHTS

LANES = {"E01":175,"E02":92,"E03":59,"E04":31,"E05":26,"E06":15,"E07":19,"E08":4}
ROUTING = {
    "TRADING_ACTIVITY_OR_PROVIDER_WITNESS_PENDING":"E01", "PUBLISHER_OR_LISTING_SCOPE_WITNESS_PENDING":"E01",
    "OFFICIAL_RATE_CHANGE_PROVIDER_COVERAGE_PENDING":"E02", "RATE_SERIES_BOUNDARY_EVIDENCE_PENDING":"E02",
    "NO_BIS_CHANGE_PROVIDER_BENCHMARK_UNPROVEN":"E02", "TREASURY_SOURCE_EXISTS_FINMIND_BOUNDARY_PENDING":"E02",
    "EARLY_TPEX_PROVIDER_EMPTY_NEEDS_DAILY_SOURCE_WITNESS":"E03", "BEFORE_DOCUMENTED_FINMIND_HISTORY_SOURCE_UNPROVEN":"E03",
    "EXISTING_MONTHLY_ORIGINAL_OBSERVED_EXACT_COVERAGE_PENDING":"E03", "PRE_1999_AUTHORITATIVE_MARKET_CALENDAR_INCOMPLETE":"E03",
    "TPEX_FIXED_INCOME_ORIGINAL_REQUIRES_ARCHIVE_SOURCE":"E04", "SETTLEMENT_PRIMARY_VERIFIED_BROADER_PRODUCT_PENDING":"E05",
    "AUTHORIZED_NATIVE_UNIVERSE_WITNESS_PENDING":"E06", "EARLIER_ARCHIVE_BOUNDARY_NOT_SUPPORTED_BY_CURRENT_INDEX":"E07",
    "EARLIEST_PROVIDER_BOUNDARY_WITNESS_PENDING":"E07", "WEIGHT_RANGE_QUERY_REQUIRES_PROVIDER_CHECK":"E08",
    "OFFICIAL_BORROWING_VOLUME_RATE_UNPUBLISHED":"E08", "UPSTREAM_MISSING_OBSERVATIONS_LIMITATION":"E08",
}
FEE = "TaiwanStockDayTradingBorrowingFeeRate"
WIDE = "TaiwanStockInstitutionalInvestorsBuySellWide"
STOCK = "TaiwanStockPrice"
SETTLEMENTS = (FUTURES, OPTIONS)


def partition(cases):
    groups = defaultdict(list)
    require(len(cases) == len({x["case_id"] for x in cases}) == 602, "R124_EXCEPTION_ID_ROSTER")
    for row in cases:
        if not row["case_closed"]:
            groups[ROUTING[row["r123_state"]]].append(row)
    require({lane:len(items) for lane,items in groups.items()} == LANES and
            len({r["group_id"] for rows in groups.values() for r in rows}) == 365,"R124_EXCEPTION_LOCKED_COUNTS")
    return groups


def policy_position(first, last, previous):
    if not previous:
        return "ARCHIVE_SERIES_BOUNDS_UNKNOWN"
    if last < previous[0]:
        return "BEFORE_EARLIEST_POSITIVE_ORIGINAL"
    if first > previous[1]:
        return "AFTER_LAST_POSITIVE_ORIGINAL"
    return "OVERLAPS_POSITIVE_OBSERVATION_INTERVAL"


def find_facts(row, facts):
    """Require the fact's scope to cover the exact source case before closure."""
    q = row.get("query") or {}
    day, end = q.get("start_date"), q.get("end_date") or q.get("start_date")
    for fact in facts.get(row.get("dataset"), ()):
        if fact.get("case_id") == row["case_id"]:
            yield fact
        elif ("case_id" not in fact and day and end and fact.get("entity") == q.get("data_id") and
              fact.get("start") and fact["start"] <= day <= end <= fact["end"]):
            yield fact


def do_lane(lane, cases, evidence):
    rows = []
    for prior in cases:
        q = prior.get("query", {})
        ds = prior.get("dataset")
        row = prior | {"processing_lane":lane,"r124_state":"SOURCE_WITNESS_PENDING","r124_evidence":[]}
        facts = list(find_facts(prior, evidence["case_facts"]))
        if lane == "E02" and ds == INTEREST:
            row["policy_observation_position"] = policy_position(q["start_date"],q["end_date"],prior["evidence"].get("previous_finmind_positive_bounds"))
            row["r124_state"] = "POLICY_TOOL_OR_FINMIND_BOUNDARY_PENDING"
        if lane == "E03":
            row["r124_state"] = "HISTORICAL_DAILY_SOURCE_OR_IDENTITY_PENDING"
        if lane == "E04":
            row["r124_state"] = "CBDAS002_DAILY_ORIGINAL_ACCESS_PENDING"
        if lane == "E05":
            row["r124_state"] = "OTHER_PRODUCT_COVERAGE_PENDING"
        if lane == "E06":
            row["r124_state"] = "NATIVE_ENTITLEMENT_AND_UNIVERSE_PENDING"
        if lane == "E07":
            row["r124_state"] = "EARLIEST_CAPTURE_OR_PUBLISHER_SCOPE_PENDING"
        row["r124_source_candidates"] = evidence["source_map"].get(ds or "MARKET_CALENDAR", [])
        for fact in facts:
            row["r124_evidence"].append(fact)
            if fact["disposition"] in {"LEGAL_EMPTY_SCOPE_VERIFIED","SOURCE_LIMITATION_CONFIRMED","EXISTING_EXACT_COVERAGE_VERIFIED"}:
                row["case_closed"] = True
                row["r124_state"] = fact["disposition"]
            elif not row["case_closed"]:
                row["r124_state"] = fact["disposition"]
        rows.append(row)
    return rows


def lane_stats(rows):
    packed={}
    for lane,den in LANES.items():
        same=[row for row in rows if row.get("processing_lane")==lane]
        require(len(same)==den,"R124_LANE_RECONCILIATION")
        done=sum(x["case_closed"] for x in same)
        packed[lane] = {"input":den,"closed":done,"remaining":den-done,"pct":round(100*done/den,2),
                        "states":dict(Counter(x["r124_state"] for x in same))}
    return packed


def settlement_windows(group, keys, cases, *, phase):
    """Collapse only independently listed keys. No dates beyond the frozen scope."""
    if not keys:
        return []
    ds, code, ref = group["dataset"], group["product"], group["source_key"]
    by_block=defaultdict(list)
    for key in sorted(set(map(tuple,keys))):
        year=int(key[0][:4])
        by_block[(year-1998)//2].append(key)
    stages=[]
    for block in sorted(by_block):
        expected=by_block[block]
        lo,hi=expected[0][0],expected[-1][0]
        cases_covered=[r["case_id"] for r in cases if r["dataset"]==ds and r["query"]["start_date"]<=hi and r["query"]["end_date"]>=lo]
        stages.append({"dataset":ds,"symbol":code,"start":lo,"end":hi,"phase":phase,
                       "case_ids":cases_covered,"source_key":ref,"expected_keys":expected,"mode":"EVENT_RANGE",
                       "lane":"E05","qualified_product":code})
    return stages


def samples_and_roster(evidence,cases):
    qual=[]
    roster=evidence["settlement_groups"]
    for group in roster:
        keys=group["keys"]
        if len(keys)>=2:
            year_block=(int(keys[-1][0][:4])-1998)//2
            sample=[k for k in keys[-4:] if (int(k[0][:4])-1998)//2==year_block]
            qual+=settlement_windows(group,sample,cases,phase="probe")
    for group in evidence.get("stock_groups", []):
        if group["missing_keys"]:
            keys=group["missing_keys"][:4]
            qual.append(stock_window(group,keys,"probe"))
    qual.extend(evidence["weight_probes"][:1]);qual.extend(evidence.get("native_probes",[]))
    return qual,roster


def eligible_after_samples(qual,result,roster,cases,evidence):
    proof={(r["dataset"],r["symbol"]):r for r in result if r["dataset"] in SETTLEMENTS and r["outcome"]=="PROBE_CONFIRMED"}
    repair=[]
    for group in roster:
        key=(group["dataset"],group["product"])
        if key not in proof:
            continue
        verified={tuple(k) for k in proof[key]["truth_keys"]}
        lo,hi=proof[key]["start"],proof[key]["end"]
        outstanding=[k for k in group["keys"] if tuple(k) not in verified and not lo<=k[0]<=hi]
        repair+=settlement_windows(group,outstanding,cases,phase="repair")
    for group in evidence.get("stock_groups", []):
        good=next((x for x in result if x.get("stock_scope_id")==group["stock_scope_id"] and x["outcome"]=="PROBE_CONFIRMED"),None)
        if not good:
            continue
        proven={tuple(k) for k in good["truth_keys"]}
        dates=defaultdict(list)
        for pair in group["missing_keys"]:
            if tuple(pair) not in proven and not good["start"]<=pair[0]<=good["end"]:
                dates[pair[0][:4]].append(pair)
        for keys in dates.values():
            repair.append(stock_window(group,keys,"repair"))
    if any(x["dataset"]==WEIGHTS and x["outcome"]=="PROBE_CONFIRMED" for x in result):
        repair.extend(evidence["weight_probes"][1:])
    return repair


def stock_window(group,keys,phase):
    lo,hi=keys[0][0],keys[-1][0]
    return {"dataset":STOCK,"symbol":group["issuer"],"start":lo,"end":hi,"phase":phase,"mode":"ENTITY_RANGE","lane":"E03",
            "source_key":group["source_for_day"][lo],"source_keys":sorted({group["source_for_day"][key[0]] for key in keys}),
            "stock_scope_id":group["stock_scope_id"],"case_ids":group["case_ids"],"expected_keys":keys}


def stock_case_window(row):
    if month:=row.get("observation_month"):
        year,mon=map(int,month.split("-"))
        return month+"-01", f"{month}-{monthrange(year,mon)[1]:02d}", row["scope"]
    q=row["query"]
    return q["start_date"],q["end_date"],q["data_id"]
