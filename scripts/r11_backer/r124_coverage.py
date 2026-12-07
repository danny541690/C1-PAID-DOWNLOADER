"""B11 native coverage accounting. A, B and C have independent evidence."""

from collections import Counter, defaultdict

from .integration_pilot import digest, encode
from .r122_intake import require

CORE_START = "2000-01-01"


def native_sets(official, obtainable, captured, *, complete_a=False, complete_b=False):
    """An observed key is creditable only in the population its evidence witnesses."""
    a, b, c = (set(map(tuple, source)) for source in (official, obtainable, captured))
    return {"official_observed_a": len(a), "provider_observed_b": len(b), "backer_captured_c": len(c),
            "official_provider_captured": len(a & b & c), "verified_provider_missing": sorted(b - c),
            "official_not_yet_proven_at_provider": sorted(a - b), "capture_outside_current_official_roster": sorted(c - a),
            "a_denominator": len(a) if complete_a else None, "b_denominator": len(b) if complete_b else None,
            "backer_native_coverage_rate": len(b & c) / len(b) if complete_b and b else None,
            "seven_source_research_coverage_rate": None,
            "official_keys_sha256": digest(encode(sorted(a))), "provider_keys_sha256": digest(encode(sorted(b))),
            "captured_keys_sha256": digest(encode(sorted(c)))}


def add_receipt(totals, request_ids, receipt_ids, row):
    ds, receipt = row["dataset"], row["receipt"]
    request = row["request_id"]
    require(request not in request_ids and receipt["receipt_id"] not in receipt_ids, "R124_DUPLICATE_BASE_RECEIPT")
    require(len(receipt["files"]) and receipt["request_id"] == request, "R124_RECEIPT_IDENTITY")
    request_ids.add(request)
    receipt_ids.add(receipt["receipt_id"])
    stat = totals[ds]
    stat["receipts"] += 1
    proof = receipt["proof"]
    low, high = proof.get("actual_start"), proof.get("actual_end")
    if not proof["rows"]:
        stat["empty"] += 1
    if low and high:
        require(low <= high, "R124_RECEIPT_PERIOD")
        stat["starts"].add(low)
        stat["ends"].add(high)
        if high < CORE_START:
            stat["pre_2000"] += 1
        elif low >= CORE_START:
            stat["since_2000"] += 1
        else:
            stat["cross_era"] += 1


def summarize(shards, bounds, archive_counts, cases, observation_counts, partitions, sources):
    by_dataset = defaultdict(Counter)
    for row in cases:
        by_dataset[row.get("dataset")]["closed" if row["case_closed"] else "open"] += 1
    registry = {r["dataset"]:r for r in shards["rows"]}
    boundary = {r["dataset"]:r for r in bounds["rows"]}
    require(len(registry) == len(boundary) == 70 and set(registry) == set(boundary), "R124_70_DATASET_ROSTER")
    results = []
    for name, shard in sorted(registry.items()):
        prior = boundary[name]
        counts = archive_counts[name]
        accepted = {"count":counts["receipts"], "empty_response_receipts":counts["empty"],
                    "positive_archive_observed_first":min(counts["starts"],default=None),
                    "positive_archive_observed_last":max(counts["ends"],default=None),
                    "receipts_before_2000":counts["pre_2000"], "receipts_since_2000":counts["since_2000"],
                    "receipts_crossing_2000":counts["cross_era"], "new_verified_receipts":observation_counts[name]}
        local = partitions.get(name, [])
        results.append({"dataset":name,"contract_state":"CONTRACT_READY_INHERITED" if shard["normal"] else "CONTRACT_REQUIRES_CHECK",
                        "contract_versions":sorted({p.get("verification","UNKNOWN") for p in shard["normal"]}),
                        "contract_sha256":digest(encode(shard)),"modes":sorted({p["mode"] for p in shard["normal"]}),
                        "native_grain":shard.get("grain") or prior["grain"],"official_references":sources.get(name, []),
                        "provider_documented_start":prior["finmind_documented_start"],
                        "provider_quality_observation":prior.get("quality_sample"),"provider_full_scope_denominator":None,
                        "research_full_scope_denominator":None,"prior_archive":accepted,"exceptions":dict(by_dataset[name]),
                        "core_history":{"from":CORE_START,"through":prior["publication_target"],"certification":"FULL_SCOPE_UNPROVEN"},
                        "extended_history":{"through":"1999-12-31","certification":"FULL_SCOPE_UNPROVEN"},
                        "verified_partitions":local,"full_hist_certification":"PENDING_SOURCE_AND_NATIVE_DENOMINATOR"})
    return results


def empty_counts():
    return defaultdict(lambda: {"receipts":0,"empty":0,"pre_2000":0,"since_2000":0,"cross_era":0,"starts":set(),"ends":set()})
