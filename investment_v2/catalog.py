"""Backer catalog accounting only. This module never builds or dispatches requests.

Use the original bronze_daily FM definitions. A parameter builder, inventory
filename, old sample, or generic parser alone does not approve a collection.
New bindings require an implemented dataset validator in finmind.FIELDS and
a separate update to the main plan. CP evidence never creates a binding.
"""
from collections import defaultdict
from collections.abc import Mapping

from bronze_daily.catalog import FM

if __package__:
    from . import finmind
else:
    import finmind


# The earlier catalog.request supports all six shapes. Each needs separate
# evidence for its scope and frequency before any new paid request is safe.
_REASONS = {
    "MARKET_DAY": "HOLD_MARKET_DAY_NATIVE_EVIDENCE_REQUIRED",
    "ENTITY_RANGE": "HOLD_ENTITY_RANGE_DATED_COHORT_REQUIRED",
    "EVENT_RANGE": "HOLD_EVENT_RANGE_RELEASE_SCOPE_REQUIRED",
    "SERIES_RANGE": "HOLD_SERIES_RANGE_FREQUENCY_REQUIRED",
    "SNAPSHOT": "HOLD_SNAPSHOT_OBSERVATION_SCOPE_REQUIRED",
    "MARKET_RANGE": "HOLD_MARKET_RANGE_NATIVE_EVIDENCE_REQUIRED",
}


def _reason(contract, entries):
    family, mode, fields = contract
    if not entries:
        return "HOLD_BACKER_CP_BINDING_MISSING"
    if len(entries) != 1:
        return "HOLD_BACKER_CP_BINDING_CONFLICT"
    entry = entries[0]
    spec = entry["spec"]
    expected = ("DATED_COHORT_OR_PROVEN_GAP_REQUIRED" if mode == "ENTITY_RANGE"
                else "ROUTE_OR_NATIVE_EVIDENCE_REQUIRED")
    if entry.get("code") != expected or spec.get("api_mode", mode) != mode:
        return "HOLD_BACKER_CP_BINDING_REVIEW"
    if mode == "MARKET_DAY" and family in ("filing", "monthly_filing"):
        # A fiscal period is not necessarily the public release date.
        return "HOLD_MARKET_DAY_FILING_RELEASE_AND_VINTAGE_REQUIRED"
    if mode == "ENTITY_RANGE" and "date" not in fields:
        return "HOLD_ENTITY_RANGE_COHORT_AND_PERIOD_DECODER_REQUIRED"
    return _REASONS.get(mode, "HOLD_BACKER_UNKNOWN_CONTRACT")


def coverage(state):
    """List each unbound contract once, with no account, URL or payload data.

    CP13443 has 70 total Backer contracts. Seven MARKET_DAY datasets already
    have dedicated IV2 checks. Count the other 63 separately from date-level
    task failures. Missing CP entries stay visible rather than shrinking scope.
    """
    catalog = state.get("catalog") if isinstance(state, Mapping) else None
    entries = defaultdict(list)
    for item in catalog.values() if isinstance(catalog, Mapping) else ():
        spec = item.get("spec") if isinstance(item, Mapping) else None
        if not isinstance(spec, Mapping) or spec.get("provider") != finmind.BACK:
            continue
        name = spec.get("dataset")
        if isinstance(name, str) and name in FM:
            entries[name].append(item)
    return [dict(provider=finmind.BACK, dataset=name, code=_reason(FM[name], entries[name]))
            for name in sorted(FM.keys() - finmind.FIELDS.keys())]
