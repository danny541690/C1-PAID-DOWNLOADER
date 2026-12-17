"""Conservative separation of original completeness and research usability."""

from .access import FREE, BACK, require, sha, encode
from .transfer import logical
from .plan import gap_fields


def field_evidence(required, observations, capability):
    """Field identities include original basis, market, currency, session and release cutoff."""
    if required is None:
        return dict(free="UNKNOWN", missing=None, usable=None, alternatives=0)
    expected = set(required)
    require(len(expected) == len(required), "DUPLICATE_RESEARCH_FIELD")
    official = set()
    vendor = set()
    fallback = set()
    conflicts = set()
    for r in observations:
        k = r["key"]
        if k not in expected:
            continue
        if r.get("conflict"):
            conflicts.add(k)
        if not all(
            r.get(n) is True
            for n in (
                "identity",
                "applicable",
                "same_basis",
                "same_unit",
                "asof_ok",
                "readback",
            )
        ):
            continue
        if r.get("value") is None:
            continue
        if r["source"] == FREE:
            fallback.add(k)
        elif r["source"] == BACK:
            vendor.add(k)
        elif r["source"] in ("TWSE", "TPEx", "TDCC", "MOPS", "NDC", "TAIFEX"):
            official.add(k)
    status, gaps = gap_fields(expected, official, vendor)
    need = set(gaps) - fallback
    if conflicts:
        status = "UNKNOWN"
    elif need:
        status = "NEEDED" if capability == "ELIGIBLE" else "BLOCKED"
    elif gaps:
        status = "SUPPLIED"
    return dict(
        free=status,
        missing=sorted(need - conflicts),
        usable=bool(expected) and not need and not conflicts,
        alternatives=len(fallback & set(gaps)),
        conflicts=len(conflicts),
    )


def assess(before, mask, final, execution, requests):
    require(
        len(final) == len(before["scope"])
        and [logical(x) for x in final] == [logical(x) for x in before["scope"]]
        and mask["universe"] == before["universe"] == sha(encode(before["scope"])),
        "SCOPE_CHANGED",
    )
    # No fallback is inferred from a row count or an official blank.
    research = field_evidence(
        before.get("required_research_fields"),
        before.get("verified_fields", []),
        mask.get("free_capability"),
    )
    state = "PARTIAL"
    actionable = [
        v
        for v in final
        if v["source"] != FREE
        and v["status"] not in ("NOT_APPLICABLE", "NOT_YET_PUBLISHED")
    ]
    skips = [v for v in actionable if v["status"] == "POLICY_SKIPPED"]
    for v in skips:
        require(
            v["source"] == BACK
            and mask["capabilities"].get(v["dataset"], "").startswith("SKIPPED_"),
            "MASK_SHRINK",
        )
    required = [v for v in actionable if v["status"] != "POLICY_SKIPPED"]
    complete = (
        before.get("universe_status") == "VERIFIED"
        and execution == "FINISHED"
        and not before.get("errors")
        and required
        and {v["source"] for v in required}
        >= set(("TWSE", "TPEx", "NDC", "MOPS", "TAIFEX", "TDCC"))
        and all(
            v["status"] == "VERIFIED_ORIGINAL"
            and v.get("native_key_evidence")
            and v.get("revision_verified")
            and v.get("readback_verified")
            for v in required
        )
    )
    if complete and research["free"] == "NOT_NEEDED":
        state = (
            "COMPLETED_WITH_BACKER_SKIPPED"
            if skips
            else ("COMPLETED" if requests else "UP_TO_DATE_VERIFIED")
        )
    elif (
        research["usable"]
        and execution == "FINISHED"
        and any(v["status"] != "VERIFIED_ORIGINAL" for v in required)
        and any(
            x.get("substitution_verified") for x in before.get("verified_fields", [])
        )
    ):
        state = "PARTIAL_WITH_USABLE_FALLBACK"
    return state, research
