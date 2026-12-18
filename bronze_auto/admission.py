"""Evidence-bound catalogue closure and the optional history maintenance gate.

This module does not discover an official catalogue or infer historical bounds.
Its inputs are a sealed census, replayable availability observations and the
independent native-record acceptance results. Missing evidence returns UNKNOWN;
normal downloads remain enabled. Original catalogue observations are never
deleted or rewritten when a resolution is projected.

The controller must commit mutations returned by ``record_catalog_resolution``
through its existing master journal. No extra writer, schedule or permission is
introduced here.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json

from . import coverage
from .quality_projection import project_state_parts


OFFICIAL = ("TWSE", "TPEx", "MOPS", "TAIFEX", "TDCC", "NDC")
KNOWN_AVAILABILITY = {"PUBLISHED", "PROVEN_UNAVAILABLE", "NOT_APPLICABLE",
                      "NOT_YET_PUBLISHED"}


class AdmissionError(ValueError):
    pass


def _need(condition, code):
    if not condition:
        raise AdmissionError(code)


def _time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    _need(parsed.tzinfo is not None, "TIMEZONE_REQUIRED")
    return parsed


def _now(value):
    return _time(value) if isinstance(value, str) else value or datetime.now(timezone.utc)


def _digest(value):
    return hashlib.sha256(coverage.encode(value)).hexdigest()


def _sealed(ref, evidence):
    sha = ref.get("sha256") if isinstance(ref, dict) else ref
    _need(isinstance(sha, str) and len(sha) == 64, "SEALED_EVIDENCE_REFERENCE_REQUIRED")
    raw = evidence.get(sha)
    _need(isinstance(raw, bytes) and hashlib.sha256(raw).hexdigest() == sha,
          "SEALED_EVIDENCE_UNAVAILABLE_OR_CHANGED")
    try:
        document = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise AdmissionError("SEALED_EVIDENCE_JSON_REQUIRED") from exc
    _need(isinstance(document, dict), "SEALED_EVIDENCE_OBJECT_REQUIRED")
    return document


def catalog_provider(entry):
    """A FinMind spec nested in an observation is still optional FinMind."""
    return entry.get("provider") or entry.get("spec", {}).get("provider")


def _availability(items, evidence, now):
    _need(isinstance(items, list) and bool(items), "SCOPED_AVAILABILITY_EVIDENCE_REQUIRED")
    checked = {}
    for item in items:
        scope, observation = item["scope"], item["observation"]
        result = coverage.assess_availability(scope, observation, evidence)
        _need(result.get("state") in KNOWN_AVAILABILITY, "AVAILABILITY_STILL_UNKNOWN")
        _need(_time(observation["as_of"]) <= now, "FUTURE_AVAILABILITY_OBSERVATION")
        if result.get("valid_until"):
            _need(now < _time(result["valid_until"]), "AVAILABILITY_EVIDENCE_EXPIRED")
        key = coverage.scope_key(scope)
        _need(key not in checked, "DUPLICATE_AVAILABILITY_SCOPE")
        checked[key] = {"scope": scope, "result": result, "observation": observation}
    return checked


def _resolution(entry, key, reference, evidence, now):
    proof = _sealed(reference, evidence)
    _need(proof.get("kind") == "CATALOG_RESOLUTION_V1", "CATALOG_RESOLUTION_KIND")
    _need(proof.get("catalog_key") == key and
          proof.get("catalog_entry_sha256") == _digest(entry), "CATALOG_RESOLUTION_BINDING")
    _need(bool(proof.get("epoch_id")), "CATALOG_RESOLUTION_EPOCH_REQUIRED")
    _need(_time(proof["checked_at"]) <= now, "FUTURE_CATALOG_RESOLUTION")
    checked = _availability(proof.get("availability"), evidence, now)
    provider = catalog_provider(entry)
    seen = {x["scope"]["provider"] for x in checked.values()}
    _need(seen == {provider} if provider else set(OFFICIAL) <= seen,
          "CATALOG_PROVIDER_SCOPE_INCOMPLETE")
    dataset = entry.get("dataset") or entry.get("spec", {}).get("dataset")
    if dataset:
        _need(all(x["scope"]["dataset"] == dataset for x in checked.values()),
              "CATALOG_DATASET_SCOPE_MISMATCH")
    # A resolution does not silently replace a precisely frozen scope with a
    # convenient subset. Broader catalogue bindings are checked by the epoch.
    required = entry.get("required_scope_keys")
    if required is not None:
        _need(set(required) == set(checked), "CATALOG_SCOPE_POPULATION_MISMATCH")
    if isinstance(entry.get("scope"), dict):
        _need(set(checked) == {coverage.scope_key(entry["scope"])}, "CATALOG_EXACT_SCOPE_REQUIRED")
    return {"state": "RESOLVED", "catalog_key": key,
            "catalog_entry_sha256": _digest(entry), "epoch_id": proof["epoch_id"],
            "scope_keys": sorted(checked), "receipt": deepcopy(reference),
            "checked_at": proof["checked_at"],
            "availability_states": sorted({x["result"]["state"] for x in checked.values()})}


def record_catalog_resolution(state, catalog_key, receipt, evidence, *, as_of=None):
    """Validate and append a resolution; preserve the original observation.

    ``receipt`` references saved JSON bytes of CATALOG_RESOLUTION_V1. Its
    ``availability`` contains scope/observation pairs produced by the existing
    coverage builders; their raw responses and contracts must be in evidence.
    Caller commits the returned event and changed state through the sole writer.
    """
    catalog = state.get("catalog", {})
    _need(catalog_key in catalog, "CATALOG_ENTRY_NOT_FOUND")
    projection = _resolution(catalog[catalog_key], catalog_key, receipt, evidence, _now(as_of))
    active = state.setdefault("catalog_resolutions", {})
    previous = active.get(catalog_key)
    if previous == projection:
        return {"type": "CATALOG_RESOLUTION_ALREADY_RECORDED", "catalog_key": catalog_key,
                "receipt": deepcopy(receipt)}
    history = state.setdefault("catalog_resolution_history", {}).setdefault(catalog_key, [])
    if previous:
        history.append(deepcopy(previous))
    active[catalog_key] = projection
    return {"type": "CATALOG_RESOLVED", "catalog_key": catalog_key,
            "receipt": deepcopy(receipt), "epoch_id": projection["epoch_id"],
            "original_observation_retained": True}


def catalog_view(state, evidence, *, as_of=None, epoch_id=None):
    """Recheck active proofs; expired or unavailable proofs become unresolved."""
    now = _now(as_of)
    resolved, unresolved = {}, {}
    for key, entry in state.get("catalog", {}).items():
        resolution = state.get("catalog_resolutions", {}).get(key)
        try:
            _need(resolution is not None, "RESOLUTION_NOT_RECORDED")
            current = _resolution(entry, key, resolution["receipt"], evidence, now)
            if epoch_id is not None:
                _need(current["epoch_id"] == epoch_id, "RESOLUTION_FROM_OTHER_EPOCH")
            resolved[key] = current
        except (ValueError, KeyError, TypeError, UnicodeError) as exc:
            unresolved[key] = {"provider": catalog_provider(entry),
                               "reason": str(exc) or type(exc).__name__}
    return {"resolved": resolved, "unresolved": unresolved,
            "required_unresolved": sorted(k for k, value in unresolved.items()
                if value["provider"] in (None,) + OFFICIAL),
            "original_observation_count": len(state.get("catalog", {}))}


def _parts_from_state(state):
    return project_state_parts(state, providers=OFFICIAL)


def maintenance_gate(state, *, epoch=None, latest_publications=None, evidence=None,
                     financial_parts=None, as_of=None, artifact_issues=()):
    """Pause only historical catch-up after a complete, current official epoch.

    Sealed OFFICIAL_FULL_SCOPE_EPOCH_V1 must bind all six providers, exact native
    scope keys, official-catalog evidence, historical bounds and each active
    catalogue resolution. Latest-publication receipts are independent sealed
    LATEST_OFFICIAL_PUBLICATION_V1 objects with replayable official observations.
    They state the source's publication date, which need not be today's date.

    This gate never stops the Hub, daily updates, local repairs or acceptance.
    A missing census leaves history running; it is not a failure prerequisite.
    """
    evidence = evidence or {}
    now = _now(as_of)
    reasons = []
    parts = list(financial_parts) if financial_parts is not None else _parts_from_state(state)
    parts = [p for p in parts if p.get("scope", {}).get("provider") in OFFICIAL]
    quality = coverage.rollup_financial(parts)
    scope_keys = {p.get("scope_key") for p in parts}
    if not quality.get("threshold_met"):
        reasons.append("OFFICIAL_NATIVE_COMPOSITE_BELOW_99_OR_UNKNOWN")
    if {p["scope"]["provider"] for p in parts} != set(OFFICIAL):
        reasons.append("SIX_OFFICIAL_PROVIDERS_NOT_ALL_BOUND")
    # Isolated, identified business failures already contribute zero to their
    # proven population. They are allowed inside the inclusive 1% residual.
    # Unmapped impact still prevents a false full-scope completion claim.
    for issue in list(artifact_issues) + state.get("current_artifact_issues", []):
        keys = issue.get('task_keys', [])
        affected = []
        for key in keys:
            if key in state.get('tasks', {}):
                affected.extend(project_state_parts(
                    {'tasks': {key: state['tasks'][key]}, 'acceptance': state.get('acceptance', {}),
                     'current_artifact_issues': state.get('current_artifact_issues', [])}))
        if not keys or not affected or any(not p.get('known') or p.get('correct') != 0 for p in affected):
            reasons.append("CURRENT_ARTIFACT_READBACK_UNRESOLVED")
    frozen = None
    publication_frontiers = {}
    try:
        frozen = _sealed(epoch, evidence)
        _need(frozen.get("kind") == "OFFICIAL_FULL_SCOPE_EPOCH_V1", "FULL_SCOPE_EPOCH_KIND")
        _need(frozen.get("epoch_id") and frozen.get("scope_complete") is True,
              "OFFICIAL_FULL_SCOPE_CENSUS_REQUIRED")
        _need(_time(frozen["frozen_at"]) <= now, "FUTURE_SCOPE_EPOCH")
        _need(set(frozen.get("providers", {})) == set(OFFICIAL), "SIX_PROVIDER_CENSUS_REQUIRED")
        expected_keys = set()
        for provider, census in frozen["providers"].items():
            _need(census.get("historical_inventory_complete") is True,
                  "HISTORICAL_INVENTORY_UNKNOWN")
            checked = _availability(census.get("availability"), evidence, now)
            _need(all(x["scope"]["provider"] == provider for x in checked.values()), "CENSUS_PROVIDER_BINDING")
            _need(set(census.get("scope_keys", [])) == set(checked), "CENSUS_SCOPE_KEYSET_MISMATCH")
            # Official raw catalogue bytes are retained independently from a
            # boolean census claim. The acquisition layer supplies this proof.
            catalog_proof = _sealed(census.get("catalog_receipt"), evidence)
            _need(catalog_proof.get("kind") == "OFFICIAL_CATALOG_CENSUS_V1"
                  and catalog_proof.get("provider") == provider
                  and catalog_proof.get("epoch_id") == frozen["epoch_id"]
                  and catalog_proof.get("scope_keys") == sorted(checked)
                  and catalog_proof.get("complete") is True, "OFFICIAL_CATALOG_CENSUS_BINDING")
            catalog_observations = _availability(catalog_proof.get("availability"), evidence, now)
            _need(set(catalog_observations) == set(checked), "OFFICIAL_CATALOG_PROOF_SCOPE_MISMATCH")
            first = census.get("earliest_downloadable")
            latest = census.get("latest_published")
            _need(first and latest and first <= latest, "OFFICIAL_HISTORY_BOUNDARIES_REQUIRED")
            bounds = [coverage._bounds(x["scope"]["period"]) for x in checked.values()]
            _need(str(min(x[0] for x in bounds)) == first and
                  str(max(x[1] for x in bounds)) == latest, "CENSUS_HISTORY_BOUNDARIES_MISMATCH")
            # A provider's newest price date cannot stand in for every other
            # dataset's weekly/monthly release. Bind each native scope family.
            families = {}
            for key, item in checked.items():
                if item["result"]["state"] != "PUBLISHED":
                    continue
                scope = item["scope"]
                family = _digest({field: scope[field] for field in coverage.SCOPES
                                  if field not in ("schema", "period")})
                end = coverage._bounds(scope["period"])[1]
                prior = families.get(family)
                if prior is None or end > prior[0]:
                    families[family] = (end, {key})
                elif end == prior[0]:
                    prior[1].add(key)
            publication_frontiers[provider] = set().union(*(value[1] for value in families.values()))
            # Official no-data notices close a scope without inventing zero
            # financial records or requiring a database file for that scope.
            expected_keys.update(key for key, item in checked.items()
                                 if item["result"]["state"] == "PUBLISHED")
        _need(expected_keys == scope_keys, "FROZEN_EPOCH_ACCEPTANCE_SCOPE_MISMATCH")
    except (ValueError, KeyError, TypeError, UnicodeError) as exc:
        reasons.append(str(exc) or "FULL_SCOPE_EPOCH_UNKNOWN")
    epoch_id = frozen.get("epoch_id") if frozen else None
    catalog = catalog_view(state, evidence, as_of=now, epoch_id=epoch_id)
    if catalog["required_unresolved"]:
        reasons.append("REQUIRED_CATALOG_RESOLUTIONS_PENDING")
    if frozen:
        bindings = frozen.get("catalog_bindings", {})
        for key, resolution in catalog["resolved"].items():
            if catalog_provider(state["catalog"][key]) in (None,) + OFFICIAL:
                if set(bindings.get(key, [])) != set(resolution["scope_keys"]):
                    reasons.append("CATALOG_RESOLUTION_NOT_BOUND_TO_FROZEN_EPOCH")
        for provider in OFFICIAL:
            try:
                receipt = _sealed((latest_publications or {}).get(provider), evidence)
                _need(receipt.get("kind") == "LATEST_OFFICIAL_PUBLICATION_V1"
                      and receipt.get("provider") == provider, "LATEST_PUBLICATION_BINDING")
                _need(_time(receipt["observed_at"]) <= now < _time(receipt["next_check_at"]),
                      "LATEST_PUBLICATION_CHECK_EXPIRED")
                checked = _availability(receipt.get("availability"), evidence, now)
                _need(all(x["scope"]["provider"] == provider for x in checked.values()),
                      "LATEST_PUBLICATION_PROVIDER_MISMATCH")
                _need(receipt.get("latest_published") == frozen["providers"][provider]["latest_published"],
                      "NEW_PUBLICATION_OUTSIDE_COMPLETED_EPOCH")
                _need(str(max(coverage._bounds(item["scope"]["period"])[1]
                              for item in checked.values())) == receipt["latest_published"],
                      "LATEST_PUBLICATION_DATE_NOT_PROVEN")
                _need(set(checked) <= scope_keys, "LATEST_PUBLICATION_NOT_ACCEPTED")
                _need(publication_frontiers.get(provider, set()) <= set(checked),
                      "LATEST_DATASET_PUBLICATIONS_INCOMPLETE")
            except (ValueError, KeyError, TypeError, UnicodeError) as exc:
                reasons.append(provider + ":" + (str(exc) or "LATEST_PUBLICATION_UNKNOWN"))
    allowed = not reasons
    return {"decision": "MAINTENANCE" if allowed else "CONTINUE_INCREMENTAL",
            "history_paused": allowed, "hub_enabled": True, "daily_updates_allowed": True,
            "repairs_allowed": True, "acceptance_allowed": True,
            "epoch_id": epoch_id, "threshold_operator": ">=", "threshold_percent": 99,
            "official_native_quality": quality, "catalog": catalog,
            "reasons": sorted(set(reasons)), "checked_at": now.isoformat(),
            "scope": "Only the sealed six-provider official native financial population"}
