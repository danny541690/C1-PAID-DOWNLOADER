"""Current quality views retain proven denominators across local failures.

This module is a projection, not an evidence validator or a writer. Its inputs
must come from the independently read immutable journal and acceptance receipts.
Missing/corrupt market files reduce the current verified numerator to zero for
their scope; they do not erase a separately established official population.

``receipt_validated`` is the caller's evidence boundary. When omitted, a saved
acceptance reference in the verified journal is required. A caller that has just
replayed equivalent population evidence may pass True; a known missing/changed
acceptance receipt must pass False. A hash-looking string by itself is not an
independent proof and cannot be used to bootstrap these inputs.

No status here authorizes publication, changes the immutable acceptance receipt,
or bypasses a broken master journal. FinMind's unknown official equivalence stays
unknown; a known vendor row count does not turn it into official correctness.
"""

from __future__ import annotations

from copy import deepcopy
from fractions import Fraction
import re

from . import coverage


ACCEPTED_STATES = frozenset(("VERIFIED", "SOURCE_VERIFIED", "ADMITTED_99"))


def _saved_receipt(reference):
    # Shape check only: journal replay, not this function, verifies saved bytes.
    return (isinstance(reference, dict)
            and bool(reference.get("id"))
            and isinstance(reference.get("sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", reference["sha256"]) is not None)


def _clear_admission(part):
    for key in ("admitted_keys", "rules_passed_keys", "source_candidate_keys",
                "research_eligible_keys"):
        if key in part or key == "admitted_keys":
            part[key] = []
    if isinstance(part.get("domain_semantics"), dict):
        part["domain_semantics"].update(status="CURRENT_RESULT_UNAVAILABLE",
            research_eligible_keys=[], types_units_and_pit_authorized=False)
    part["vendor_native_correct"] = 0


def project_task_parts(row, saved_acceptance, *, receipt_validated=None):
    """Return current financial parts, preserving independently proven E.

    An accepted, known part keeps its verified V. A currently unaccepted part
    with a proven population keeps E and contributes V=0, marked lower_bound.
    Only an unproven population/equivalence remains UNKNOWN. Compact summaries
    may omit native key masks, which stay in the immutable admission receipt.
    """
    saved_acceptance = saved_acceptance or {}
    saved = saved_acceptance.get("financial_parts") or []
    if not saved:
        scope = {field: row["task"][field] for field in coverage.SCOPES}
        return [dict(scope_key=coverage.scope_key(scope), scope=scope,
            known=False, expected=None, checked=0, correct=None, percent=None,
            threshold_met=False, threshold_operator=">=", threshold_percent=99,
            decision="UNKNOWN", reason="INDEPENDENT_POPULATION_NOT_ESTABLISHED",
            denominator_proven=False, lower_bound=False, admitted_keys=[])]
    trusted = (_saved_receipt(saved_acceptance.get("receipt"))
               if receipt_validated is None else receipt_validated is True)
    result = []
    for original in saved:
        part = deepcopy(original)
        expected = part.get("expected")
        population_known = (trusted and part.get("known") is True
                            and type(expected) is int and expected >= 0)
        part.update(current_result_status=row.get("status"),
                    threshold_operator=">=", threshold_percent=99,
                    denominator_proven=population_known)
        if not population_known:
            part.update(known=False, correct=None, checked=0, percent=None,
                threshold_met=False, decision="UNKNOWN", lower_bound=False,
                reason="INDEPENDENT_ACCEPTANCE_RECEIPT_UNAVAILABLE" if not trusted
                       else "OFFICIAL_POPULATION_OR_EQUIVALENCE_UNKNOWN")
            if not trusted or type(expected) is not int or expected < 0:
                part["expected"] = None
            _clear_admission(part)
        else:
            correct = part.get("correct")
            accepted = (row.get("status") in ACCEPTED_STATES
                        and type(correct) is int and 0 <= correct <= expected)
            if not accepted:
                # Quarantine the current result, not the already-proven scope.
                correct = 0
                _clear_admission(part)
                part.update(checked=0,
                    reason="KNOWN_POPULATION_CURRENT_RESULT_NOT_ADMITTED")
            threshold = expected > 0 and 100 * correct >= 99 * expected
            part.update(known=True, correct=correct,
                percent=str(Fraction(100 * correct, expected)) if expected else None,
                threshold_met=threshold,
                lower_bound=not accepted or bool(part.get("lower_bound")),
                decision="VERIFIED_SCOPE" if threshold and correct == expected else
                    "PASS_WITH_EXCEPTIONS" if threshold else "BELOW_THRESHOLD")
        result.append(part)
    return result


def project_state_parts(state, *, providers=None, receipt_validations=None):
    """Shared projection for controller reports and maintenance admission.

    ``receipt_validations`` optionally overrides trust by task key. The caller
    remains responsible for selecting active source revisions. Exact scope keys
    are deduplicated, matching the existing master-task view; dataset/period
    overlap checks remain the responsibility of ``coverage.rollup_financial``.
    """
    receipt_validations = receipt_validations or {}
    invalid_receipts = {issue.get("expected", {}).get("id")
                        for issue in state.get("current_artifact_issues", [])
                        if isinstance(issue, dict)}
    projected = {}
    for key, row in state.get("tasks", {}).items():
        task = row["task"]
        if task.get("api_mode") == "CATALOG_DISCOVERY":
            continue
        if providers is not None and task.get("provider") not in providers:
            continue
        saved = state.get("acceptance", {}).get(key, {})
        valid = receipt_validations.get(key)
        if saved.get("receipt", {}).get("id") in invalid_receipts:
            valid = False
        for part in project_task_parts(row, saved, receipt_validated=valid):
            projected[part["scope_key"]] = part
    for older, binding in state.get('superseded_scopes', {}).items():
        successor = projected.get(binding['current'])
        if successor and successor.get('known') and successor.get('current_result_status') in ACCEPTED_STATES:
            projected.pop(older,None)
    return list(projected.values())
