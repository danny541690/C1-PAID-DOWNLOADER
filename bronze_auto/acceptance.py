"""Independent native-byte capture acceptance, including multiple partitions.

This module never downloads, normalizes, writes cloud state, or certifies numeric
types/units from an adapter's observations. Coverage is relative to the frozen
official response and is independent of downstream research/PIT readiness.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import re

from . import coverage, lineage


SCHEMA = "JARVIS-CAPTURE-ACCEPTANCE-1"


def _hash(raw):
    return hashlib.sha256(raw).hexdigest()


def _error(exc):
    value = str(exc)
    return value if re.fullmatch(r"[A-Z][A-Z_0-9]{0,100}", value) else type(exc).__name__.upper()


def _valid_time(value):
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).utcoffset() is not None
    except ValueError:
        return False


def _scope(task):
    return coverage.normalize_scope({k: task[k] for k in coverage.SCOPES})


def _unknown(scope, as_of, reason, *, availability="UNKNOWN"):
    return dict(scope=scope, scope_key=coverage.scope_key(scope) if scope else None,
                decision="HOLD", availability=availability, expected=None, verified=None,
                as_of=as_of, percent=None, errors=[reason], raw_authorized=False)


def validate_capture(task, raw, readback, parsed, response, *, controls=None):
    """Reparse each registered native scope from saved original bytes.

    ``parsed`` is an adapter observation, never the coverage denominator. It
    supplies either coverage_partitions=[{scope, contract}], or the legacy
    coverage_scope/coverage_contract pair. All partitions consume the ORIGINAL
    bytes, including NDC full native bundles and MOPS native HTML.

    The caller must independently prove the ledger, capture-lineage and systemic
    fault controls. Missing controls hold formal acceptance; this function proves
    readback equality itself. Numeric type/unit semantic validation remains HOLD.
    """
    evidence, errors, partitions, populations, observations, comparisons = {}, [], [], [], [], []
    financial_parts = []
    actual_records, counts = {}, {}
    requested_scope = None
    try:
        requested_scope = _scope(task)
    except (ValueError, TypeError, KeyError) as exc:
        errors.append("TASK_" + _error(exc))
    response = response if isinstance(response, dict) else {}
    parsed = parsed if isinstance(parsed, dict) else {}
    controls = controls if isinstance(controls, dict) else {}
    as_of = response.get("observed_at")
    raw_hash = _hash(raw) if isinstance(raw, bytes) else None
    stored_hash = _hash(readback) if isinstance(readback, bytes) else None
    for data in (raw, readback):
        if isinstance(data, bytes):
            evidence[_hash(data)] = data
    readback_equal = isinstance(raw, bytes) and isinstance(readback, bytes) and raw == readback
    if raw_hash is None or stored_hash is None:
        errors.append("ORIGINAL_AND_READBACK_BYTES_REQUIRED")
    if response.get("status") != 200:
        errors.append("SOURCE_REQUEST_FAILED")
    if response.get("complete") is not True:
        errors.append("COMPLETE_RESPONSE_NOT_PROVEN")
    if not _valid_time(as_of):
        errors.append("OBSERVATION_TIME_UNPROVEN")
    if parsed.get("status") != "PARSED" or parsed.get("eligible_for_acceptance") is not True:
        errors.append("ADAPTER_SCHEMA_OR_PARSE_HOLD")
    parser_hashes = [parsed[k] for k in ("raw_sha256", "content_sha256") if k in parsed]
    if any(h != raw_hash for h in parser_hashes):
        errors.append("ADAPTER_ORIGINAL_BYTES_MISMATCH")
    diagnostics = parsed.get("diagnostics", [])
    if not isinstance(diagnostics, list):
        diagnostics = []
        errors.append("ADAPTER_DIAGNOSTICS_INVALID")
    for diagnostic in diagnostics:
        if isinstance(diagnostic, dict) and diagnostic.get("severity") in ("HOLD", "ERROR"):
            errors.append("ADAPTER_DIAGNOSTIC_HOLD")
    entries = parsed.get("coverage_partitions")
    if entries is None:
        entries = [dict(scope=parsed.get("coverage_scope") or requested_scope,
                        contract=parsed.get("coverage_contract"))]
    if not isinstance(entries, list) or not entries:
        entries = []
        errors.append("NO_NATIVE_PARTITION_CONTRACT")
    # Controls here concern capture provenance, not Raw/Silver/Gold certification.
    effective_controls = {name: controls.get(name) is True for name in coverage.CONTROLS}
    effective_controls["readback"] = readback_equal and controls.get("readback", True) is not False
    initial_errors = list(errors)
    seen, enrolled = set(), []
    actual_complete = not initial_errors
    for entry in entries:
        current_scope, contract = None, None
        try:
            if not isinstance(entry, dict):
                raise coverage.CoverageError("INVALID_PARTITION_CONTRACT")
            current_scope = coverage.normalize_scope(entry.get("scope"))
            contract = entry.get("contract")
            if not isinstance(contract, dict):
                raise coverage.CoverageError("NATIVE_CONTRACT_REQUIRED")
            if requested_scope is None:
                raise coverage.CoverageError("TASK_SCOPE_REQUIRED")
            # Actual published periods may differ from a content-observed request.
            # Provider/dataset/mode/market/session/unit/schema must not change.
            if any(current_scope[k] != requested_scope[k] for k in coverage.CONTRACT_SCOPE if k != 'schema'):
                raise coverage.CoverageError("TASK_SCOPE_BINDING_MISMATCH")
            if current_scope["entity"] != requested_scope["entity"] and requested_scope["entity"] != "all":
                raise coverage.CoverageError("TASK_ENTITY_BINDING_MISMATCH")
            if task.get("period_mode") != "CONTENT_OBSERVED":
                requested_lo, requested_hi = coverage._bounds(requested_scope["period"])
                actual_lo, actual_hi = coverage._bounds(current_scope["period"])
                if actual_lo < requested_lo or actual_hi > requested_hi:
                    raise coverage.CoverageError("TASK_PERIOD_BINDING_MISMATCH")
            signature = coverage.scope_key(current_scope)
            if signature in seen:
                raise coverage.CoverageError("DUPLICATE_PARTITION")
            seen.add(signature)
            enrolled.append(current_scope)
            if contract.get("raw_sha256") not in (None, raw_hash):
                raise coverage.CoverageError("CONTRACT_ORIGINAL_BYTES_MISMATCH")
            if initial_errors:
                raise coverage.CoverageError(initial_errors[0])
            source_url = response.get("request_url") or task.get("request", {}).get("url")
            observation = coverage.build_published_snapshot(current_scope, raw, contract,
                source_url=source_url, as_of=as_of, evidence=evidence, http_status=response["status"])
            population = coverage.build_population(current_scope, observation, evidence)
            observations.append(observation)
            populations.append(population)
            decisions = []
            if population.get("state") == "PUBLISHED":
                decisions = coverage.compare_published(population, readback, evidence)
                # Do not replace actual keys/count with expected population keys.
                try:
                    actual = coverage.parse_records(current_scope, readback, contract)
                    if set(actual_records) & set(actual):
                        raise coverage.CoverageError("DUPLICATE_ACTUAL_NATIVE_KEY")
                    actual_records.update(actual)
                    counts[signature] = len(actual)
                except (ValueError, TypeError, KeyError, IndexError, UnicodeError) as exc:
                    counts[signature] = None
                    actual_complete = False
                    errors.append("READBACK_" + _error(exc))
            else:
                actual_complete = False
                counts[signature] = None
            result = coverage.evaluate_partition(population, decisions, effective_controls,
                                                  evidence, include_keys=True)
            partitions.append(result)
            financial_parts.append(coverage.financial_quality(population, readback, evidence,
                source_verified_keys=result.get('admitted', [])))
            comparisons.append(dict(scope_key=signature, decisions=decisions,
                                    actual_count=counts[signature]))
        except (ValueError, TypeError, KeyError, IndexError, UnicodeError) as exc:
            reason = _error(exc)
            errors.append(reason)
            actual_complete = False
            scope = current_scope or requested_scope
            partitions.append(_unknown(scope, as_of, reason,
                availability="REQUEST_FAILED" if response.get("status") != 200 else "UNKNOWN"))
    if not partitions:
        partitions.append(_unknown(requested_scope, as_of, "NO_NATIVE_PARTITION_CONTRACT"))
        actual_complete = False
    rolled = None
    if enrolled and all(p.get("scope_key") is not None for p in partitions):
        try:
            rolled = coverage.rollup(partitions, enrolled)
            errors.extend(rolled.get("errors", []))
            for group in rolled.get("by_partition", {}).values():
                if "OVERLAPPING_POPULATIONS" in group.get("errors", []):
                    errors.append("OVERLAPPING_POPULATIONS")
                    actual_complete = False
        except (ValueError, TypeError, KeyError) as exc:
            errors.append(_error(exc))
            actual_complete = False
    if "DUPLICATE_PARTITION" in errors:
        actual_complete = False
    if not readback_equal:
        errors.append("CAPTURE_READBACK_CHANGED")
    verified_all = (not errors and bool(partitions) and readback_equal
        and all(p.get("decision") == "VERIFIED_SCOPE" for p in partitions)
        and all(c["decisions"] and all(row.get("state") == "VERIFIED" for row in c["decisions"])
                for c in comparisons) and len(comparisons) == len(partitions))
    rows = dict(count=len(actual_records), keys_sha256=lineage.digest(sorted(actual_records))) if actual_complete else None
    # Neither the adapter's units label nor exact source-byte equality proves the
    # reviewed numeric types/units/PIT needed by downstream transformations.
    financial = coverage.rollup_financial(financial_parts)
    financial_all = (verified_all and financial['known'] and financial.get('correct') == financial.get('expected')
                     and financial.get('expected', 0) > 0)
    semantic_reasons = ["RAW_SILVER_TYPES_UNITS_AND_PIT_REQUIRE_SEPARATE_ACCEPTANCE"]
    units = parsed.get("units")
    if not isinstance(units, dict) or not units:
        semantic_reasons.append("UNITS_CONTRACT_UNKNOWN")
    summary = dict(schema=SCHEMA, decision=(rolled or {}).get("decision", "HOLD"),
        partitions=partitions, observations=observations, populations=populations,
        comparisons=comparisons, rollup=rolled, evidence=evidence,
        verified_all=verified_all, source_bytes_verified=verified_all, raw_verified=verified_all,
        financial_quality=financial, threshold_met=financial["threshold_met"] and verified_all,
        bronze_eligible=financial["threshold_met"] and verified_all,
        admitted_keys=financial["admitted_keys"], domain_semantics=financial["domain_semantics"],
        admission=dict(expected=financial["expected"], accepted=len(financial["admitted_keys"]),
            native_keys=financial["admitted_keys"], rule="SOURCE_BOUND_FINANCIAL_ROWS",
            artifact_fully_accepted=financial_all, raw_preserved=True,
            research_excluded_keys=sorted({i["key"] for i in financial["record_issues"]}),
            research_eligible_keys=financial["domain_semantics"]["research_eligible_keys"]),
        raw_sha256=raw_hash, readback_sha256=stored_hash, readback_equal=readback_equal,
        rows=rows, actual_keys=sorted(actual_records), actual_counts=counts,
        native_count_unit=parsed.get("native_count_unit", "SOURCE_RECORDS"),
        parser_count_unit=parsed.get("parser_count_unit", "OBSERVATION_ROWS"),
        observed_at=as_of, controls=effective_controls, errors=sorted(set(errors)),
        semantics=dict(status="HOLD", reasons=semantic_reasons,
                       rule_scope=financial.get("rules_scope")),
        content_checks=dict(source_scope=verified_all, dates=verified_all,
                            keys=verified_all, content=verified_all, types_units=False),
        conversion_executed=False, release_authorized=False)
    if summary["errors"]:
        summary["decision"] = "HOLD"
    return summary


def content_receipt(acceptance, artifact, contract, *, checked_at, validator):
    """Bind actual coverage observations to an honest, incomplete CONTENT receipt.

    types_units remains false because this module has no independent numeric-unit
    verifier. This is useful saved evidence, but lineage must retain semantic HOLD.
    It cannot be used to manufacture a fully VERIFIED lineage result.
    """
    if not isinstance(acceptance, dict) or acceptance.get("schema") != SCHEMA:
        raise ValueError("CAPTURE_ACCEPTANCE_REQUIRED")
    evidence = acceptance.get("evidence", {})
    raw = evidence.get(acceptance.get("readback_sha256"))
    if (not isinstance(raw, bytes) or not isinstance(artifact, dict)
            or artifact.get("sha256") != _hash(raw) or artifact.get("size") != len(raw)
            or not isinstance(artifact.get("id"), str) or not artifact["id"]
            or not isinstance(artifact.get("version"), str) or not artifact["version"]):
        raise ValueError("CONTENT_RECEIPT_ARTIFACT_BINDING")
    if not _valid_time(checked_at):
        raise ValueError("CONTENT_RECEIPT_TIME_REQUIRED")
    if (not isinstance(validator, dict) or not validator.get("id") or not validator.get("version")
            or not re.fullmatch(r"[0-9a-f]{64}", str(validator.get("code_sha256", "")))):
        raise ValueError("CONTENT_RECEIPT_VALIDATOR_REQUIRED")
    checks = deepcopy(acceptance.get("content_checks", {}))
    financial = acceptance.get("financial_quality", {})
    checks["types_units"] = bool(checks.get("types_units") and financial.get("known")
        and financial.get("expected", 0) > 0 and financial.get("correct") == financial.get("expected"))
    return dict(schema=lineage.RECEIPT_SCHEMA, kind="CONTENT", subject=deepcopy(artifact),
                contract_sha256=lineage.digest(contract), rows=deepcopy(acceptance.get("rows")),
                inputs=[], transform_sha256=None, validator=deepcopy(validator),
                checked_at=checked_at, checks=checks,
                observations=deepcopy(acceptance.get("observations", [])),
                validation_refs=[p.get("validation_sha256") for p in acceptance.get("partitions", [])
                                 if p.get("validation_sha256")],
                native_count_unit=acceptance.get("native_count_unit"),
                semantics="VERIFIED_NATIVE_PRICE_FIELDS" if checks["types_units"] else "HOLD_TYPES_UNITS",
                financial_quality=deepcopy(financial),
                admission=deepcopy(acceptance.get("admission")), numeric_research_authorized=False)
