"""Scope-bound evidence and decisions for the Bronze P2 replay."""

from calendar import monthrange
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import date, timedelta

from .integration_pilot import digest, encode
from .r122_intake import require
from .r124_adjudicate import FEE, STOCK, WIDE
from .r125_index import days
from .r125_sources import BI, DV, FX, POLICY_TOOLS, SWAP, WEIGHTS

RULE = "R125P2-20261208.1"
SEVEN = ("TWSE", "TPEx", "MOPS", "NDC", "TAIFEX", "TDCC", "FinMind Backer")
CALENDAR = "SHARED:MARKET_CALENDAR:PRE1999"
LENDING = "TaiwanStockSecuritiesLending"
SETTLEMENT = {"TaiwanFuturesFinalSettlementPrice", "TaiwanOptionFinalSettlementPrice"}
RISKS = {FX, DV, WEIGHTS, BI, "TaiwanStockTradingDate", "TaiwanStockCapitalReductionReferencePrice"}
CLOSED = {"VERIFIED_CLOSED", "LIMITATION_DOCUMENTED"}
TYPES = {
    WIDE: ("E01", "INSTITUTIONAL_NATIVE_PUBLICATION"), LENDING: ("E01", "LENDING_NATIVE_PUBLICATION"),
    "InterestRate": ("E02", "CENTRAL_BANK_POLICY_EVENT"), "GovernmentBondsYield": ("E02", "TREASURY_SERIES"),
    SWAP: ("E04", "CBDAS002_NATIVE_DAILY"), FEE: ("E08", "BORROWING_VOLUME_AND_RATE"),
    WEIGHTS: ("E08", "PUBLISHED_WEIGHT_DAY"), FX: ("E01", "CURRENCY_AND_QUOTE_KIND"),
    DV: ("E01", "DEALER_PRODUCT_AND_SIDE"),
}
TASKS = {
    "INSTITUTIONAL_NATIVE_PUBLICATION": ("RECONCILE_SESSIONS_AND_ISSUER", "交易日、標的有效期、同市場發布原件及 Backer 長表"),
    "LENDING_NATIVE_PUBLICATION": ("PARSE_COMPLETE_LENDING_MONTH", "同市場完整月份、合法零發行政策與資料商供應範圍"),
    "CENTRAL_BANK_POLICY_EVENT": ("MATCH_EFFECTIVE_POLICY_TOOL", "央行、工具、有效日與 FinMind 原生事件版本"),
    "TREASURY_SERIES": ("MATCH_TENOR_AND_PROVIDER_PERIOD", "國家、殖利率天期、發布日與資料商明示期間"),
    "HISTORICAL_STOCK_TRADE": ("MATCH_NATIVE_STOCK_DAY_KEYS", "完整逐日發布、歷史證券身分及同範圍 Backer 原件"),
    "SHARED_MARKET_CALENDAR": ("SOURCE_DATED_EXCHANGE_SESSION_ROSTER", "早期市場開休市原件與生效年代"),
    "CBDAS002_NATIVE_DAILY": ("LOCATE_LICENSED_DAILY_ORIGINAL", "可合法取得的 CBDAS002 歷史日原件和發布涵蓋證明"),
    "ALL_PRODUCT_SETTLEMENT": ("RESOLVE_PRODUCT_MONTH_AND_EXPIRY", "完整原生商品、契約月、實際最後結算日以及資料商代碼映射"),
    "NATIVE_UNIVERSE": ("PIN_NATIVE_UNIVERSE_AND_VALIDITY", "資料商原生標的及有效期清冊，並用獨立證據建立分母"),
    "HISTORICAL_BOUNDARY": ("VERIFY_PUBLICATION_BOUNDARY", "有效的更早原件或有適用範圍的供應界點"),
    "BORROWING_VOLUME_AND_RATE": ("DISTINGUISH_VOLUME_AND_NULL_RATE", "同原生發布欄位的券差量與費率缺值測試及市場範圍"),
    "PUBLISHED_WEIGHT_DAY": ("PARSE_PUBLISHER_RELEASE_DATES", "對應指數與供應商歷史實際發布日及市場標的清冊"),
    "CURRENCY_AND_QUOTE_KIND": ("VERIFY_CURRENCY_PUBLICATION_AND_BACKER_DAY", "來源同日幣別活動及 Backer 日鍵，不混同現金和即期欄位"),
    "DEALER_PRODUCT_AND_SIDE": ("PARSE_DEALER_CONTRACT_PUBLICATION", "期交所同日、自營商、商品和盤別的原生公布鍵"),
    "ISSUER_ACTIVITY": ("MATCH_VENUE_AND_PUBLICATION_CONTRACT", "同標的有效期、交易市場和原生發布契約"),
}


@dataclass(frozen=True)
class Scope:
    dataset: str
    entity: str | None
    venue: str | None
    start: str | None
    end: str | None
    meaning: str
    product: str | None = None


def legal_window(start, end):
    return bool(start and end and date.fromisoformat(start) <= date.fromisoformat(end))


def groups_of_months(start, end):
    require(legal_window(start, end), "P2_RANGE_MONTHS")
    current = date.fromisoformat(start).replace(day=1)
    while current.isoformat() <= end:
        tail = current.replace(day=monthrange(current.year, current.month)[1]).isoformat()
        yield (current.isoformat()[:7], max(start, current.isoformat()), min(end, tail))
        current = current.replace(day=monthrange(current.year, current.month)[1]) + timedelta(days=1)


def typed_case(row):
    q = row.get("query") or {}
    ds, kind = row.get("dataset"), row["kind"]
    lane, rule = TYPES.get(ds, ("E01", "ISSUER_ACTIVITY"))
    entity = q.get("data_id") or row.get("scope")
    start = q.get("start_date")
    end = q.get("end_date") or start
    if kind == "stock":
        lane, rule = "E03", "HISTORICAL_STOCK_TRADE"
        y, m = map(int, row["observation_month"].split("-"))
        start, end = str(date(y, m, 1)), str(date(y, m, monthrange(y, m)[1]))
    elif kind == "calendar":
        ds, lane, rule = CALENDAR, "E03", "SHARED_MARKET_CALENDAR"
        end = row.get("range_before")
    elif kind == "boundary":
        lane = row.get("processing_lane") or "E07"
        rule = "NATIVE_UNIVERSE" if lane == "E06" else "HISTORICAL_BOUNDARY"
        interval = row.get("range")
        if isinstance(interval, list) and len(interval) == 2:
            start, end = interval
    elif ds in SETTLEMENT:
        lane, rule = "E05", "ALL_PRODUCT_SETTLEMENT"
    elif ds == STOCK and row.get("processing_lane") == "E03":
        lane, rule = "E03", "HISTORICAL_STOCK_TRADE"
    lane = row.get("processing_lane") or lane
    venue = row.get("market") or (row.get("supplemental") or {}).get("market")
    if ds == SWAP:
        venue = "TPEx"
    if ds in SETTLEMENT:
        venue = "TAIFEX"
    return lane, Scope(ds, entity, venue, start, end, rule, entity if ds in SETTLEMENT else None)


def valid_source(record, scope, *, effect, exact_native_keys=None):
    """No cross-market, cross-product, incompatible editions or unbounded negative evidence."""
    if record.get("effect") != effect or not record.get("original_ref") or not record.get("upstream"):
        return False
    if not record.get("release_version") or not record.get("raw_sha256") or not scope.start or not scope.end:
        return False
    r = record["scope"]
    if any(r.get(field) != getattr(scope, field) for field in ("dataset", "entity", "venue", "product", "meaning")):
        return False
    if not all((r.get("start"), r.get("end"), record.get("valid_from"), record.get("valid_through"))):
        return False
    if not (r["start"] <= scope.start <= scope.end <= r["end"] and
            record["valid_from"] <= scope.start <= scope.end <= record["valid_through"]):
        return False
    if effect in {"COMPLETE_NEGATIVE", "PROVIDER_LIMITATION"}:
        return record.get("explicit_scope") is True and record.get("complete") is True and record.get("negative_predicate") in {
            "BEFORE_OFFICIAL_PRODUCT_LAUNCH", "DOCUMENTED_UNSUPPORTED_NATIVE_WINDOW", "COMPLETE_PUBLISHER_ROSTER_NO_ACTIVITY"}
    return exact_native_keys is None or set(map(tuple, exact_native_keys)) <= set(map(tuple, record.get("keys", ())))


def distinct_publishers(evidence):
    return {r["upstream"] for r in evidence if r.get("upstream")}


def full_calendar(scope, *, positive, closed, out_of_scope):
    if not legal_window(scope.start, scope.end):
        return {}
    result = {}
    for day in days(scope.start, scope.end):
        votes = [label for label, keys in (("TRADING", positive), ("NON_TRADING", closed), ("NOT_APPLICABLE", out_of_scope)) if day in keys]
        if set(votes) == {"TRADING", "NOT_APPLICABLE"}:
            votes = ["NOT_APPLICABLE"]
        result[day] = votes[0] if len(votes) == 1 else "UNKNOWN" if not votes else "CONFLICT"
    return result


def obligations(scope, case_id, venues):
    if not legal_window(scope.start, scope.end):
        return [{"case_id":case_id,"kind":"NATIVE_BOUNDED_SCOPE_REQUIRED","scope":asdict(scope)}]
    if scope.meaning in {"INSTITUTIONAL_NATIVE_PUBLICATION", "ISSUER_ACTIVITY", "LENDING_NATIVE_PUBLICATION",
                         "HISTORICAL_STOCK_TRADE", "BORROWING_VOLUME_AND_RATE"}:
        return [{"case_id":case_id,"kind":"PUBLISHER_MONTH_AND_MATCHING_NATIVE_KEYS", "month":month,
                 "scope":asdict(scope)|{"venue":venue,"start":first,"end":last}}
                for month, first, last in groups_of_months(scope.start,scope.end) for venue in venues or [None]]
    return [{"case_id":case_id,"kind":"EXACT_NATURAL_SCOPE_WITNESS","scope":asdict(scope)}]


def next_task(scope, case_id, status):
    verb, requirement = TASKS[scope.meaning]
    return {"task_id":digest(encode([RULE, case_id, asdict(scope), verb])), "action":verb, "required":requirement,
            "queue":status, "scope":asdict(scope), "provider_dispatchable":False}


def wide_decision(scope, prior, evidence):
    mark = evidence["wide"].get(prior["case_id"])
    if not mark or not legal_window(scope.start, scope.end):
        return "PENDING_PARSE", "NATIVE_DAILY_WIDE_PROOF_MISSING", {}
    venue_by_day = evidence.get("issuer_venue_days", {}).get(scope.entity, {})
    eligible_venue = {v for v in mark["known_markets"] if v in {"TWSE", "TPEx"}}
    source_days = evidence.get("market_days", {})
    states = mark["days_by_state"]
    positive = set(states.get("LONG_EXACT_DAY_DUAL_SHA", ())) | set().union(*(set(source_days.get(v, ())) for v in eligible_venue))
    closed = set().union(*(set(evidence.get("closed_days", {}).get(v, ())) for v in eligible_venue)) if len(eligible_venue)==1 else set()
    calendar = full_calendar(scope, positive=positive, closed=closed, out_of_scope=set())
    native_positive = set(states.get("LIVE_LONG_INSTITUTIONAL_ACTIVITY", ()))
    exact_negative, unmatched = [], []
    for day, flag in calendar.items():
        if flag != "TRADING":
            continue
        venues = set(venue_by_day.get(day, ()))
        if len(venues) != 1 or day not in states.get("LONG_EXACT_DAY_DUAL_SHA", ()) or day in native_positive:
            unmatched.append(day)
            continue
        venue = next(iter(venues))
        # A complete TWSE/TPEx native roster and an independently archived Backer response are both required.
        if day in evidence.get("full_institutional_days", {}).get(venue, ()) and day in states.get(f"{venue}_OFFICIAL_NO_MATCH_PUBLISHED", ()):
            exact_negative.append(day)
        else:
            unmatched.append(day)
    trace = {"calendar":calendar,"daily_counts":dict(Counter(calendar.values())),"unmatched_trading_days":unmatched,
             "verified_no_activity_days":exact_negative,"native_positive_days":sorted(native_positive),
             "priority_replay":scope.entity in {"3536", "3584", "5259", "6452"}}
    if "CONFLICT" in calendar.values() or native_positive:
        return "EVIDENCE_CONFLICT", "NATIVE_ACTIVITY_OR_CALENDAR_CONFLICT", trace
    if "UNKNOWN" not in calendar.values() and not unmatched and exact_negative:
        return "VERIFIED_CLOSED", "COMPLETE_CALENDAR_AND_SAME_MARKET_NEGATIVE_ROSTER", trace
    return "PENDING_PARSE", "CALENDAR_OR_MARKET_NATIVE_NEGATIVE_NOT_FULLY_PROVEN", trace


def scoped_rule(row, scope, evidence):
    ds = scope.dataset
    ident = row["case_id"]
    archived = evidence["case_sources"].get(ident, {})
    if ds == WIDE and ident in evidence["wide"]:
        status, reason, trace = wide_decision(scope,row,evidence)
        return status, reason, trace|{"matched_input":archived}
    if archived.get("proof_state") == "UNREADABLE":
        return "PENDING_RETRY", "ARCHIVED_ORIGINAL_READBACK_FAILED", archived
    if ds == WIDE:
        if archived.get("proof_state") == "EXACT_DUAL_INSTITUTIONAL_NEGATIVE":
            return "VERIFIED_CLOSED", "SAME_ISSUER_DAY_AND_COMPLETE_MARKET_ROSTER", archived
        return "PENDING_PARSE", "MATCH_ISSUER_VENUE_AND_FULL_INSTITUTIONAL_ROSTER", archived
    if ds == LENDING and archived.get("proof_state") == "COMPLETE_TWSE_MONTH_NEGATIVE":
        if archived.get("provider_venue_bound"):
            return "VERIFIED_CLOSED", "NATIVE_LENDING_NEGATIVE_IN_FULL_PROVIDER_VENUE", archived
        return "SCOPE_UNKNOWN", "TWSE_LENDING_ABSENCE_VERIFIED_PROVIDER_VENUE_UNPROVEN", archived
    if ds == FEE and archived.get("proof_state") == "EXPLICIT_PUBLISHER_NO_TRANSACTION":
        if archived.get("provider_venue_bound"):
            return "VERIFIED_CLOSED", "OFFICIAL_FEE_MARKER_IN_FULL_PROVIDER_VENUE", archived
        return "SCOPE_UNKNOWN", "FEE_MARKER_VERIFIED_PROVIDER_VENUE_UNPROVEN", archived
    if ds == FEE and archived.get("proof_state") == "PUBLISHED_VOLUME_WITHOUT_RATE":
        return "EVIDENCE_CONFLICT", "PUBLISHED_VOLUME_RATE_NOT_AVAILABLE", archived
    if archived.get("proof_state") == "VERIFIED_PRELISTING_LIMITATION":
        return "LIMITATION_DOCUMENTED", "SCOPED_OFFICIAL_NOT_APPLICABLE_BEFORE_LISTING", archived
    if row["kind"] == "boundary" and archived.get("proof_state") == "SNAPSHOT_CONTRACT_WITHOUT_AS_OF":
        return "LIMITATION_DOCUMENTED", "PINNED_BACKER_SNAPSHOT_CONTRACT_NO_HISTORICAL_AS_OF", archived
    if scope.meaning == "HISTORICAL_STOCK_TRADE":
        expected = set(map(tuple,archived.get("official_keys",())))
        captured = set(map(tuple,archived.get("native_keys",())))
        if archived.get("complete") and expected and not expected - captured:
            return "VERIFIED_CLOSED", "EXACT_ISSUER_DAILY_KEYS_COVERED_BY_B10", archived
        if archived.get("proof_state") == "EXPLICIT_NO_TRADE_PRICE" and archived.get("no_trade_fields_verified"):
            return "VERIFIED_CLOSED", "PUBLISHER_EXPLICIT_NO_EXECUTABLE_DAILY_PRICE", archived
        return "SCOPE_UNKNOWN", "TPEx_EXACT_KEYS_AND_BACKER_RANGE_REMAIN_SEPARATE", archived
    if ds == "InterestRate" and row["kind"] != "boundary":
        if archived.get("proof_state") == "EXACT_PROVIDER_EVENT_COVERED":
            return "VERIFIED_CLOSED", "CENTRAL_BANK_TOOL_EFFECTIVE_DATE_AND_NATIVE_KEY_MATCH", archived
        return "SCOPE_UNKNOWN", "POLICY_EVENT_OR_HISTORICAL_PROVIDER_BOUND_UNVERIFIED", archived
    if ds in SETTLEMENT:
        official, provider = (set(map(tuple,archived.get(name, ()))) for name in ("official_parent_keys", "captured_parent_keys"))
        if official and archived.get("all_products_proven") and not official - provider:
            return "VERIFIED_CLOSED", "ALL_PRODUCT_EXPIRY_AND_CONTRACT_MONTHS_COVERED", archived
        return "SCOPE_UNKNOWN", "SUBPARTITION_DOES_NOT_SETTLE_ALL_PRODUCTS", archived
    if archived.get("proof_state") == "EXACT_EARLIER_NATIVE_CAPTURE" or archived.get("proof_state") == "EXACT_AUTHORIZED_UNIVERSE":
        return "VERIFIED_CLOSED", archived["proof_state"], archived
    if row.get("r125_native_date_anomaly"):
        return "EVIDENCE_CONFLICT", "INVALID_NATIVE_EVENT_DATE_RETAINED", archived|{"anomaly":row["r125_native_date_anomaly"]}
    if ds == SWAP:
        return "PENDING_PARSE", "CBDAS002_DAILY_NOT_LOCATED_LICENSED_ROUTE_RECORDED", archived
    if ds in {FX, DV, WEIGHTS} and evidence.get("eligible_download_cases", {}).get(ident):
        return "PENDING_DOWNLOAD", "SCOPED_CANDIDATE_HAS_DELTA_TASK", archived
    if ds == DV:
        return "PENDING_IMPLEMENTATION", "EXACT_FCM_BROKER_SCOPE_PARSER_AND_LEDGER_MAPPING_NEEDED", archived
    if scope.meaning in {"SHARED_MARKET_CALENDAR", "HISTORICAL_BOUNDARY", "NATIVE_UNIVERSE", "TREASURY_SERIES"}:
        return "SCOPE_UNKNOWN", "INDEPENDENT_SCOPE_OR_VERSIONED_BOUNDARY_UNPROVEN", archived
    return "PENDING_PARSE", "MATCH_NATIVE_SCOPE_BEFORE_CERTIFICATION", archived


def adjudicate(row, evidence):
    lane, scope = typed_case(row)
    status, reason, trace = scoped_rule(row, scope, evidence)
    held = status in CLOSED
    prior = row["case_closed"]
    return {"case_id":row["case_id"],"group_id":row["group_id"],"kind":row["kind"],"lane":lane,
            "scope":asdict(scope),"rule":RULE,"state":status,"reason":reason,"closed":held,"prior_closed":prior,
            "transition":"MAINTAINED" if prior and held else "REOPENED" if prior else "NEWLY_CLOSED" if held else "CONTINUES",
            "original_request_id":row.get("request_id"),"original_receipt_id":row.get("receipt_id"),
            "original_file_id":row.get("file_id"),"witness":trace,
            "next_task":None if held else next_task(scope,row["case_id"],status)}


def coverage_set(a, b, c, d, *, a_complete=False, b_complete=False):
    """Determine each denominator from a separately closed evidence population."""
    a,b,c,d = (set(map(tuple, keys)) for keys in (a,b,c,d))
    return {"A":sorted(a),"B":sorted(b),"C":sorted(c),"D":sorted(d),
            "A_denominator":len(a) if a_complete else "UNKNOWN", "B_denominator":len(b) if b_complete else "UNKNOWN",
            "A_missing_from_research":sorted(a-(c|d)),"A_not_proven_at_provider":sorted(a-b),"B_missing_from_C":sorted(b-c),
            "B_covered_by_C":len(b&c), "research_covered":len(a&(c|d)),
            "PIT":"UNVERIFIED","value_equality":"UNVERIFIED"}


def dependency_graph(decisions, registry):
    names = {r["dataset"] for r in registry}
    graph = defaultdict(list)
    for row in decisions:
        label = row["scope"]["dataset"]
        require(label in names or label == CALENDAR, "P2_ORPHAN_DATASET")
        graph[label].append(row["case_id"])
    require(len({c for rows in graph.values() for c in rows}) == len(decisions) == sum(map(len,graph.values())),"P2_ORPHAN_CASE")
    # Pre-1999 case applicability is explicit; the shared case stays independently addressable.
    shared = [key for key in sorted(names) if key in {STOCK,"TaiwanStockPriceAdj","TaiwanStockTradingDate"}]
    return {"dataset_cases": {k: sorted(graph[k]) for k in sorted(names)},
            "shared_dependencies": {CALENDAR:{"cases":graph[CALENDAR],"consumers":shared}},
            "originally_open_direct":sum(not r["prior_closed"] and r["scope"]["dataset"]!=CALENDAR for r in decisions),
            "originally_open_shared":sum(not r["prior_closed"] and r["scope"]["dataset"]==CALENDAR for r in decisions)}
