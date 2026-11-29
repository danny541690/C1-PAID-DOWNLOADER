"""Verified, dataset-specific request revisions over the immutable V26 manifest."""

from collections import Counter
from datetime import date, timedelta

from . import bronze_capture, bulk_manifest
from .integration_pilot import digest, encode
from .release_rehearsal import require
from .v2_registry import NativeContract

FIXED = "TaiwanAssetSwapFixedIncomeDaily"
ASSET_OPTION = "TaiwanAssetSwapOptionDaily"
BALANCE = "TaiwanStockBalanceSheet"
OPTIONS = "TaiwanOptionDaily"
BOUND_DAY = frozenset({FIXED, ASSET_OPTION, BALANCE})
DETERMINISTIC = frozenset({"NATIVE_RESPONSE_LIMIT", "NATIVE_ENCODED_RESPONSE_LIMIT", "BRONZE_WRONG_RESPONSE_PERIOD",
                           "RD_RESPONSE_OUTSIDE_REVISED_WINDOW"})
RANGE_DAYS = 180
OPTION_REPAIR_DAYS = 60
OPTION_REPAIR = "ENTITY_RANGE_60_DAYS_BOUNDED"
OPTION_EVIDENCE = "RD_OPTIONS_RANGE_REPAIR.json"


def option_witness(document, reference):
    failures = document["source_failures"]
    parents = document["reopen_parent_ids"]
    require(document["dataset"] == OPTIONS and document["revision"] == OPTION_REPAIR and
            document["verified_native_shape"].get("http_verified") is True and len(failures) >= 2 and
            len({event["request_id"] for event in failures}) == len(failures) and
            all(event["reason"] == "NATIVE_RESPONSE_LIMIT" and event["raw_limit"] == 8 * 1024**2 and
                event["query"]["dataset"] == OPTIONS and event["query"].get("data_id") == "TXO" for event in failures) and
            parents and {event["parent_request_id"] for event in failures} <= set(parents), "RD_OPTIONS_EVIDENCE")
    return reference | {"dataset": OPTIONS, "revision": OPTION_REPAIR, "reopen_parent_ids": parents}


def circuit_key(item):
    return "/".join((item["dataset"], item["mode"], item["source_version"]))


def mark_failure(circuit, item, reason):
    key = circuit_key(item)
    before = circuit.get(key, {"request_ids": [], "reasons": []})
    circuit[key] = {"request_ids": sorted(set(before["request_ids"]) | {item["request_id"]}),
                    "reasons": sorted(set(before["reasons"]) | {reason})}


def closed_tasks(items, tasks, circuit):
    updates = {}
    for key, item in items.items():
        rule = circuit.get(circuit_key(item))
        if tasks[key]["status"] == "READY" and rule and len(rule["request_ids"]) >= 2:
            updates[key] = tasks[key] | {"status": "BLOCKED", "reason": "RD_DATASET_CONTRACT_ISOLATED",
                                        "rd_circuit_evidence": rule}
    return updates


def revised(item, params, witness, *, repair=None):
    dataset = item["dataset"]
    require(params["dataset"] == dataset and witness["dataset"] == dataset, "RD_CONTRACT_DATASET_BINDING")
    rule = NativeContract(**item["native_contract"])
    provenance = {"witness_file_id": witness["file_id"], "witness_sha256": witness["sha256"],
                  "dataset": dataset, "revision": witness["revision"], "parent_request_id": item["request_id"]}
    large = witness["revision"] == "MARKET_DAY_LARGE_STREAM"
    narrowed = witness["revision"] == OPTION_REPAIR
    version = bulk_manifest.RD_LARGE_VERSION if large else bulk_manifest.RD_OPTIONS_VERSION if narrowed else bulk_manifest.RD_SOURCE_VERSION
    limit = bulk_manifest.RD_LARGE_RAW if large else bulk_manifest.MAX_RAW if narrowed else item["raw_limit"]
    change = bulk_manifest.compile_window(rule=rule, mode=item["mode"], params=params, lane=item["lane"],
              venue=item["market"], version=version,
              completeness=item["completeness"],
              coverage=item["coverage"]["native_observations"], evidence=item["evidence"] | {"rd_contract": provenance},
              raw_limit=limit, max_pages=item["max_pages"], capture=item["capture_at"],
              legacy_query=item.get("legacy_query_key"))
    return change | {"rd_parent_request_id": item["request_id"], "rd_contract": provenance} | ({"rd_repair_parent": repair} if repair else {})


def split_dates(start, end, days=RANGE_DAYS):
    first, finish = date.fromisoformat(start), date.fromisoformat(end)
    require(first <= finish and 1 <= days <= RANGE_DAYS, "RD_RANGE_SPLIT")
    while first <= finish:
        last = min(finish, first + timedelta(days=days - 1))
        yield str(first), str(last)
        first = last + timedelta(days=1)


def adjust(item, witnesses, *, repair=None):
    witness = witnesses.get(item["dataset"])
    params = item["parameters"]
    if not witness:
        return [item]
    if witness["revision"] in {"MARKET_DAY_EXPLICIT", "MARKET_DAY_LARGE_STREAM"} and item["mode"] == "MARKET_DAY" and "end_date" not in params:
        return [revised(item, params | {"end_date": params["start_date"]}, witness, repair=repair)]
    if witness["revision"] in {"ENTITY_RANGE_180_DAYS", OPTION_REPAIR} and item["mode"] == "ENTITY_RANGE":
        narrowed = witness["revision"] == OPTION_REPAIR
        parts = list(split_dates(params["start_date"], params["end_date"], OPTION_REPAIR_DAYS if narrowed else RANGE_DAYS))
        if narrowed or len(parts) > 1:
            return [revised(item, params | {"start_date": first, "end_date": last}, witness, repair=repair) |
                    {"rd_fragment": {"index": n, "total": len(parts), "parent_start": params["start_date"],
                                     "parent_end": params["end_date"]}} for n, (first, last) in enumerate(parts)]
    return [item]


def inspect_page(item, raw):
    cursor, rows, observation = bronze_capture.page_response(item, item["parameters"], raw)
    rule = bulk_manifest.check_window(item)
    dated = [bronze_capture.observation(rule, row) for row in rows if isinstance(row, dict)]
    dates = [value for value in dated if value is not None]
    day = item["parameters"].get("start_date")
    requested_day_rows = Counter(digest(encode(row)) for row in rows if isinstance(row, dict) and
                                 bronze_capture.observation(rule, row) == day)
    return {"raw_sha256": digest(raw), "row_count": len(rows), "observed_start": observation["actual_start"],
            "observed_end": observation["actual_end"], "dated_rows": len(dates), "has_more": cursor is not None,
            "fields": observation["fields"], "requested_day_rows": sum(requested_day_rows.values()),
            "requested_day_multiset_sha256": digest(encode(sorted(requested_day_rows.items()))),
            "native_key_set_sha256": digest(encode(sorted(bronze_capture.logical_keys(item, rows)))),
            "issues": observation["issues"]}


def can_activate(dataset, results):
    if dataset == OPTIONS:
        return any(r.get("revision") == "ENTITY_RANGE_180_DAYS" and r.get("http_verified") and
                   (proof := r.get("proof")) and proof["row_count"] > 0 and not proof["has_more"] and
                   r["parameters"]["start_date"] <= proof["observed_start"] <= proof["observed_end"] <= r["parameters"]["end_date"]
                   for r in results)
    if dataset not in BOUND_DAY:
        return False
    bounded = [r for r in results if r.get("revision") == "MARKET_DAY_EXPLICIT" and r.get("http_verified") and
               (proof := r.get("proof")) and not proof["has_more"] and
               (not proof["row_count"] or proof["row_count"] == proof["dated_rows"] == proof["requested_day_rows"])]
    required = {"historical_failure", "normal"} if dataset in {FIXED, ASSET_OPTION} else {"historical_failure"}
    return required <= {r["selection"] for r in bounded} and any(r["proof"]["row_count"] > 0 for r in bounded)


def completed_repairs(batch, tasks):
    parents = {}
    for item in batch["items"]:
        if parent := item.get("rd_repair_parent"):
            parents.setdefault(parent["request_id"], []).append((item, tasks[item["task_id"]]))
    closed, fixed = [], []
    for parent, children in sorted(parents.items()):
        sizes = {item.get("rd_fragment", {}).get("total", 1) for item, _ in children}
        require(sizes == {len(children)} and {item.get("rd_fragment", {}).get("index", 0) for item, _ in children} ==
                set(range(len(children))), "RD_REPAIR_FRAGMENTS_INCOMPLETE")
        closed.append(parent)
        if all(task["status"] in {bronze_capture.VERIFIED, "REUSED"} for _, task in children):
            fixed.append(parent)
    return closed, fixed
