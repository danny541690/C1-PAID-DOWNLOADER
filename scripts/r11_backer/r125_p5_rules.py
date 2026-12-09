"""P5 case scopes, native evidence predicates and contract-driven repair admission."""
from bisect import bisect_left
from calendar import monthrange
from collections import Counter, defaultdict
import csv
from datetime import date, timedelta
from io import StringIO

from . import bulk_manifest, r125_p3_contracts as bronze, r125_p4_rules as prior
from .integration_pilot import digest, encode
from .r122_intake import require
from .v2_registry import NativeContract

TASK = "R12-5-P5-EVIDENCE-RECONCILIATION"
RULES = "R125P5-EVIDENCE-20261209.1"
PHASE = "P5_EVIDENCE_CAMPAIGN"
WORKFLOW = "r12-5-p5-evidence-campaign.yml"
LIMITS = {"distinct_backer": 96, "backer_http": 146, "public_http": 260, "nonofficial_http": 40, "attempts": 3}
AUTHORITIES = ("TWSE", "TPEx", "MOPS", "NDC", "TAIFEX", "TDCC", "FinMind Backer")
HOLDINGS = "TaiwanStockHoldingSharesPer"
NULLS = (None, "", "-", "--")
REQUIRED = {
    "EXISTING": ("provider_expected", "backer_existing"),
    "REPAIRED": ("provider_expected", "backer_repair"),
    "NATIVE_NULL": ("native_null_rule", "provider_expected", "backer_existing"),
    "NO_DATA": ("complete_authoritative_no_data", "provider_no_data_rule"),
    "SOURCE_LIMIT": ("provider_limit", "independent_boundary"),
}


def canonical(value):
    return digest(encode(value))


def work_class(scope):
    if scope["intake_role"] != "ISSUER_ACTIVITY":
        return scope["intake_role"]
    dataset = scope["dataset"]
    if dataset.startswith(("TaiwanFutures", "TaiwanOption")):
        return "DERIVATIVES_OPEN_INTEREST_PUBLICATION"
    if "ConvertibleBond" in dataset:
        return "CONVERTIBLE_BOND_PUBLICATION"
    return {
        "TaiwanStockPrice": "ISSUER_DAILY_TRADE",
        "TaiwanStockPriceAdj": "ISSUER_ADJUSTED_PRICE",
        "TaiwanStockWeekPrice": "ISSUER_PERIOD_PRICE",
        "TaiwanStockMonthPrice": "ISSUER_PERIOD_PRICE",
        HOLDINGS: "TDCC_HISTORICAL_PUBLICATION",
        "TaiwanStockMarketValue": "ISSUER_VALUE_AND_OWNERSHIP",
        "TaiwanStockShareholding": "ISSUER_VALUE_AND_OWNERSHIP",
        "TaiwanStockMarginPurchaseShortSale": "ISSUER_MARGIN_AND_DAY_TRADING",
        "TaiwanStockDayTrading": "ISSUER_MARGIN_AND_DAY_TRADING",
    }[dataset]


def draft_rows(base, intake, attachment=None):
    ids = {r["case_id"] for r in base if not r["closed"]}
    require(len(base) == len({r["case_id"] for r in base}) == len(intake) == 602 and
            {r["case_id"] for r in base} == set(intake) and len(ids) == 591, "P5_M27_COHORT")
    draft = {}
    if attachment is not None:
        reader = csv.DictReader(StringIO(attachment.decode("utf-8-sig")))
        require(reader.fieldnames and "case_id" in reader.fieldnames, "P5_CSV_MISSING_CASE_ID")
        for row in reader:
            require(row["case_id"] not in draft and None not in row, "P5_CSV_DUPLICATE_OR_INVALID")
            draft[row["case_id"]] = row
        require(set(draft) == ids, "P5_CSV_NOT_THE_591_COHORT")
    result = []
    for row in base:
        scope = row["scope"] | {"work_class": work_class(row["scope"])}
        claim = intake[row["case_id"]]
        result.append(scope | {"cohort": "M27_OPEN_591" if row["case_id"] in ids else "M27_EXISTING_11",
                              "original_claim": {k: claim[k] for k in
                                                 ("kind", "state", "reason", "query", "dates", "evidence", "request_id", "receipt_id")
                                                 if k in claim},
                              "draft": draft.get(row["case_id"]),
                              "draft_origin": "USER_CSV" if draft else "RECONSTRUCTED_FROM_M27_AND_ORIGINAL_INTAKE"})
    require(len({r["work_class"] for r in result if r["cohort"] == "M27_OPEN_591"}) == 22, "P5_WORK_CLASS_CENSUS")
    return sorted(result, key=lambda r: (not r["unknown_boundary_fields"], r["dataset"], r["case_id"]))


def month_offset(period, count):
    year, month = map(int, period[:7].split("-"))
    year, month = divmod(12 * year + month - 1 + count, 12)
    return f"{year:04}-{month + 1:02}"


def neighbors(target, frequency, actual=(), revisions=()):
    """Return diagnostic search candidates only. Actual observations never imply a calendar."""
    if not bronze.day(target):
        return []
    if frequency == "monthly":
        return [month_offset(target, n) for n in (-1, 0, 1)]
    if frequency == "quarterly":
        month = (int(target[5:7]) - 1) // 3 * 3 + 1
        quarter = target[:4] + f"-{month:02}"
        return [month_offset(quarter, n) for n in (-12, -3, 0)] + sorted(set(revisions))
    if frequency not in {"daily", "weekly"}:
        return []
    count = 3 if frequency == "daily" else 2
    days = sorted(set(d for d in actual if bronze.day(d)))
    at = bisect_left(days, target)
    after = at + (days[at:at + 1] == [target])
    return days[max(0, at - count):at] + [target] + days[after:after + count]


def tdcc_frequency(first, last):
    if not (bronze.day(first) and bronze.day(last)):
        return "UNKNOWN"
    if first >= "2005-03-01" and last < "2015-05-01":
        return "MONTHLY_BEFORE_TRANSITION"
    if first > "2015-05-31":
        return "WEEKLY_AFTER_TRANSITION"
    return "SPLIT_OR_UNCERTAIN_TRANSITION" if last >= "2015-05-01" else "UNKNOWN"


def scope_identity(scope):
    return [scope[k] for k in ("dataset", "entity", "venue_platform", "target_start", "target_end", "frequency")]


def multiset(rows):
    # Canonical JSON preserves native null, blank, hyphens, zero and multiplicity.
    return Counter(encode(row).decode("utf-8") for row in rows)


def selected_rows(rows, selectors):
    return [row for row in rows if all(field in row and row[field] == value for field, value in selectors.items())]


def tagged_key(row, fields):
    return tuple(encode(row[k]).decode("utf-8") for k in fields) if fields and all(k in row for k in fields) else ()


ECONOMIC_DIMENSIONS = {
    "InterestRate": ("central_bank", "policy_tool", "series", "date_role"),
    bronze.FX: ("currency", "quote_kind", "publisher", "date_role"),
    "GovernmentBondsYield": ("publisher", "series", "date_role"),
    "CrudeOilPrices": ("publisher", "series", "date_role"),
    "TaiwanBusinessIndicator": ("publisher", "series", "date_role"),
}


def typed_scope(scope):
    """Use explicit source-specific resolutions without changing the requested parent scope."""
    identity = scope_identity(scope)
    values = {"entity": identity[1], "venue": identity[2]} | scope.get("resolved_dimensions", {})
    needed = ECONOMIC_DIMENSIONS.get(identity[0])
    if needed is None:
        needed = ("venue", "entity") if identity[1] is not None else ("venue",)
        if identity[0].startswith(("TaiwanFutures", "TaiwanOption")) and "product" in values:
            needed += ("product",)
    dimensions = {n: values.get(n) for n in needed}
    status = {n: "UNKNOWN" if v in (None, "", "UNKNOWN") else
              ("NOT_APPLICABLE" if v == "NOT_APPLICABLE" else "KNOWN") for n,v in dimensions.items()}
    return {"dataset": identity[0], "start": identity[3], "end": identity[4], "frequency": identity[5],
            "dimensions": dimensions, "dimension_status": status, "edition": values.get("edition")}


def certificate_scope(scope, certificate):
    value = certificate.get("scope")
    if isinstance(value, dict):
        return value
    if isinstance(value, (list, tuple)) and len(value) == 6:
        dataset, entity, venue, first, last, frequency = value
        return typed_scope({"dataset":dataset,"entity":entity,"venue_platform":venue,"target_start":first,
                            "target_end":last,"frequency":frequency})
    return {}


def compatible_scope(target, candidate, *, overlap=False):
    if (target["dataset"]!=candidate.get("dataset") or target["frequency"]!=candidate.get("frequency") or
            not all(bronze.day(v) for v in (target["start"],target["end"],candidate.get("start"),candidate.get("end")))):
        return False
    if target["start"]>target["end"] or candidate["start"]>candidate["end"]:
        return False
    if target.get("edition") is not None and target["edition"]!=candidate.get("edition"):
        return False
    source_dims = candidate.get("dimensions", {})
    if any(value in (None,"","UNKNOWN","NOT_APPLICABLE") or source_dims.get(name)!=value
           for name,value in target["dimensions"].items()):
        return False
    if overlap:
        return max(target["start"],candidate["start"])<=min(target["end"],candidate["end"])
    return candidate["start"]<=target["start"]<=target["end"]<=candidate["end"]


def same_scope(scope, certificate):
    return certificate.get("complete_for_scope") is True and compatible_scope(typed_scope(scope),certificate_scope(scope,certificate))


def physical_capture(capture):
    source = capture["original"]
    if isinstance(source, dict):
        if identity := source.get("receipt_id"):
            return identity
        if file := source.get("file_id"):
            return canonical([file, source.get("raw_sha256")])
    return canonical(source)


def decision_detail(scope, certificates, observations):
    """Keep all source editions and use positive intersections to refute scoped negatives."""
    target = typed_scope(scope)
    proofs = defaultdict(list)
    matched_observations = defaultdict(list)
    intersecting = []
    for proof in certificates:
        if proof.get("original") and compatible_scope(target,certificate_scope(scope,proof),overlap=True):
            if same_scope(scope,proof):
                proofs[proof["role"]].append(proof)
            if proof.get("conflict"):
                intersecting.append(proof)
    for observation in observations:
        if observation.get("original") and compatible_scope(target,certificate_scope(scope,observation),overlap=True):
            intersecting.append(observation)
            if same_scope(scope,observation):
                matched_observations[observation["role"]].append(observation)
    facts = [x for v in proofs.values() for x in v] + intersecting
    def result(status, **other):
        return {"predicate":status,"all_evidence":[p["original"] for p in facts],**other}
    if any(x.get("conflict") for x in facts):
        return result("CONFLICT", reason="SCOPED_EXPLICIT_CONTRADICTION")
    expected_sets = {canonical([x.get("fields"),sorted(x.get("keys", [])),x.get("rows")]) for x in proofs["provider_expected"]
                     if x.get("provider_population_proven") is True}
    if len(expected_sets)>1:
        return result("CONFLICT", reason="COMPETING_COMPLETE_PROVIDER_POPULATIONS")
    provider_positive = [p for p in intersecting if p.get("rows") and
                         (p["role"].startswith("backer_") or p["role"] in {"provider_positive","provider_expected"})]
    official_positive = [p for p in intersecting if p.get("rows") and p["role"] in {"official_positive","publisher_positive"}]
    native_expectation = any(p.get("keys") for p in proofs["provider_expected"])
    limit = any(p.get("bounded_explicit_negative") for p in proofs["provider_limit"])
    no_data = any(p.get("published_complete_native_zero") for p in proofs["complete_authoritative_no_data"])
    if (limit and (provider_positive or native_expectation)) or (no_data and (provider_positive or official_positive or native_expectation)):
        return result("CONFLICT", reason="POSITIVE_OBSERVATION_INTERSECTS_NEGATIVE_CLAIM")
    for reason, roles in REQUIRED.items():
        if reason in {"SOURCE_LIMIT","NO_DATA"}:
            if scope.get("allow_source_limit",True) is not True and reason=="SOURCE_LIMIT":
                continue
            if reason=="SOURCE_LIMIT":
                valid = [(a,b) for a in proofs[roles[0]] for b in proofs[roles[1]]
                         if a.get("bounded_explicit_negative") and b.get("bounded_explicit_negative") and
                         a.get("upstream") and b.get("upstream") and a["upstream"]!=b["upstream"]]
            else:
                valid = [(a,b) for a in proofs[roles[0]] for b in proofs[roles[1]]
                         if a.get("published_complete_native_zero") and b.get("bounded_explicit_negative")]
            if valid:
                return result("SATISFIED", state="LIMITATION_DOCUMENTED" if reason=="SOURCE_LIMIT" else "REASONABLE_NO_DATA",
                              closure=reason,closed=True,evidence=[p["original"] for pair in valid for p in pair],
                              denominator="N/A" if reason=="NO_DATA" else "UNKNOWN")
            continue
        candidates = {physical_capture(x):x for x in matched_observations[roles[-1]]}
        if not candidates:
            continue
        rows = [row for capture in candidates.values() for row in capture["rows"]]
        for expected in proofs["provider_expected"]:
            keys = Counter(tuple(k) for k in expected.get("keys", []))
            if not keys or expected.get("provider_population_proven") is not True:
                continue
            if Counter(tagged_key(r,expected["fields"]) for r in rows)!=keys:
                continue
            if "rows" in expected and multiset(expected["rows"])!=multiset(rows):
                continue
            facts_used = [expected]
            if reason=="NATIVE_NULL":
                native_null = [x for x in proofs["native_null_rule"] if x.get("column") and
                               all(x["column"] in r and r[x["column"]] in NULLS and r[x["column"]]==x["token"] for r in rows)]
                if not native_null:
                    continue
                facts_used.extend(native_null)
            elif expected.get("requires_native_null_proof"):
                continue
            return result("SATISFIED", state="VERIFIED_CLOSED",closure=reason,closed=True,
                          evidence=[p["original"] for p in [*facts_used,*candidates.values()]],denominator=sum(keys.values()))
    return result("INSUFFICIENT",reason="WHOLE_PARENT_PREDICATES_AWAIT_EVIDENCE")


def decide(scope, certificates, observations):
    result = decision_detail(scope,certificates,observations)
    return result if result["predicate"]=="SATISFIED" else None


def recipe_for(params, recipes, modes=None):
    dataset = params["dataset"]
    start, end = params.get("start_date"), params.get("end_date")
    is_dated = bronze.day(start) and bronze.day(end) and start <= end
    for recipe in recipes[dataset]["normal"]:
        mode = recipe["mode"]
        if modes and mode not in modes:
            continue
        if mode == "SNAPSHOT":
            if start is None and end is None and "data_id" not in params:
                return recipe
            continue
        if not is_dated or not recipe["interval"][0] <= start <= end <= recipe["interval"][1]:
            continue
        if mode == "MARKET_DAY" and start != end:
            continue
        if (date.fromisoformat(end) - date.fromisoformat(start)).days >= recipe["maximum_days"]:
            continue
        ids = recipe["identities"]
        if "data_id" in params and params["data_id"] not in ids:
            continue
        if recipe["ids_required"] and "data_id" not in params:
            continue
        if "data_id" in params and mode in {"MARKET_DAY", "MARKET_RANGE"}:
            continue
        return recipe
    return None


def admit(kind, scope, params, proof, recipes, *, known, capture_at=None):
    """Issue a finite typed task only after evidence proves a useful, approved query."""
    require(kind in prior.KINDS and params["dataset"] == scope["dataset"] and proof.get("original") and
            proof.get("question") and proof.get("case_id") == scope["case_id"] and
            proof.get("scope") == scope_identity(scope), "P5_TASK_PROOF_AND_CASE_SCOPE")
    recipe = recipe_for(params, recipes, proof.get("modes"))
    require(recipe is not None, "P5_QUERY_NOT_IN_APPROVED_RECIPE")
    require(params.get("data_id") is None or scope["entity"] == params["data_id"], "P5_TASK_ENTITY")
    start, end = params.get("start_date"), params.get("end_date")
    require((start is None and capture_at and recipe["mode"] == "SNAPSHOT") or
            (scope["target_start"] and scope["target_end"] and scope["target_start"] <= start <= end <= scope["target_end"]),
            "P5_TASK_OUTSIDE_CASE_INTERVAL")
    query = canonical(["FinMind/v4/data", params])
    keys = proof.get("keys", [])
    edition = None
    if kind == "REPAIR_CONFIRMED_KEY":
        require(keys and proof.get("provider_explicit_keys") and any(tuple(k) not in known["keys"] for k in keys),
                "P5_UNPROVEN_PROVIDER_GAP")
    if kind == "VERIFY_PROVIDER_WINDOW":
        require(proof.get("new_information") and not known.get("same_query_without_new_evidence"),
                "P5_UNINFORMATIVE_PROVIDER_PROBE")
    if kind == "REFRESH_PUBLISHED_REVISION":
        require(keys and known.get("previous_capture") and bronze.day(proof.get("published_at")) and
                known.get("capture_day") and proof["published_at"] > known["capture_day"] and
                proof.get("revision_applies_to_keys") is True, "P5_UNPROVEN_PUBLICATION_REFRESH")
        edition = canonical([proof["published_at"], proof["original"], params, keys])
    evidence = {"p5_proof": proof["original"]}
    if edition:
        evidence["p4_published_revision"] = edition
    if recipe["mode"] == "SNAPSHOT":
        require(not edition, "P5_SNAPSHOT_EDITION_IS_CAPTURE_TIME")
    limit = recipe["raw_limit"]
    item = bulk_manifest.compile_window(rule=NativeContract(**recipe["contract"]), mode=recipe["mode"], params=params,
        lane=recipe["lane"], venue=recipe.get("market") or scope["venue_platform"], version="FinMind_v4_native_history_v26",
        coverage=[{"subject": scope["dataset"], "native_key": list(k)} for k in sorted(set(map(tuple, keys)))],
        evidence=evidence, raw_limit=limit, max_pages=recipe.get("max_pages", 1), capture=capture_at,
        completeness={"method": "deferred_source_reconciliation", "verifier": "OFFICIAL_EXPECTED_KEYS",
                      "native_universe": "FULL_RESPONSE_SCOPE"}, publication_revision=edition)
    bulk_manifest.check_window(item)
    return {"id": canonical([RULES, kind, item["request_id"], proof["original"]]),
            "kind": kind, "query_hash": query, "host": "api.finmindtrade.com", "channel": "backer",
            "case_ids": [scope["case_id"]], "keys": keys, "edition": edition, "proof": proof, "window": item}


def after_pit(publication, available, edition, as_of):
    earliest = prior.available_time(publication, historically_available_at=available)
    if not (earliest and available and edition and as_of):
        return "UNKNOWN"
    from datetime import datetime
    view = datetime.fromisoformat(as_of)
    return "UNKNOWN" if view.tzinfo is None else ("PASS" if view >= datetime.fromisoformat(earliest) else "FAIL")
