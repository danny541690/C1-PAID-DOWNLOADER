"""Receipt roll-up. An unknown expected denominator stays null."""

import collections


def summarize(plan, rows, run, links):
    groups = collections.defaultdict(list)
    done = collections.defaultdict(list)
    for item in plan:
        groups[item["source"], item["dataset"]].append(item)
    for r in rows:
        done[r["source"], r["dataset"]].append(r)
    out = []
    for key, units in groups.items():
        detail = done[key]
        valid = [r for r in detail if r["status"] in ("EXISTING", "NEW")]
        counts = collections.Counter(r["status"] for r in detail)
        wanted = len(units)
        good = len(valid)
        fixed = [r for r in detail if r.get("repair") and r["status"] == "NEW"]
        failures = [
            r for r in detail if r.get("repair") and r["status"] in ("REVIEW", "HOLD")
        ]
        out.append(
            dict(
                source=key[0],
                dataset=key[1],
                last_success=max(
                    [x.get("target_period", "") for x in valid], default=None
                ),
                published=max(u["target_period"] for u in units),
                expected=wanted,
                existing=counts["EXISTING"],
                new=counts["NEW"],
                gap=wanted - good,
                repair_ok=len(fixed),
                repair_failed=len(failures),
                deferred=wanted - len(detail),
                calls=None
                if any(r.get("calls") is None for r in detail)
                else sum(r["calls"] for r in detail),
                bytes=sum(r.get("bytes", 0) for r in valid),
                seconds=round(sum(r["seconds"] for r in detail), 3),
                completion=good / wanted if wanted else None,
                run=run,
                drive=links[key[0]],
            )
        )
    return out


import io, csv, json, datetime as dt
from .access import require, encode, sha, stamp, put, BACK, FREE
from .state import record, load, unique
from .transfer import params, logical


def watermarks(rows):
    a = collections.defaultdict(list)
    for x in rows:
        if x["period"] and x["status"] not in ("NOT_APPLICABLE", "NOT_YET_PUBLISHED"):
            a[x["period"]].append(x)
    observed = sorted(t for t in a if any(x["observed"] for x in a[t]))
    verified = sorted(
        t for t in a if all(x["status"] == "VERIFIED_ORIGINAL" for x in a[t])
    )
    contiguous = None
    for t in sorted(a):
        if t not in verified:
            break
        contiguous = t
    expected = [
        t
        for t in a
        if any(
            x.get("released")
            or x.get("policy") in ("OFFICIAL", "CONDITIONAL")
            and x.get("reason") != "RELEASE_NOT_CONFIRMED"
            for x in a[t]
        )
    ]
    return dict(
        latest_observed_period=max(observed, default=None),
        latest_verified_period=max(verified, default=None),
        latest_contiguous_complete_period=contiguous,
        latest_released_expected_period=max(expected, default=None),
        holes="|".join(sorted(set(a) - set(verified))),
    )


def apply_mask(x, mask):
    if x["source"] == BACK and x["status"] != "NOT_APPLICABLE":
        why = mask["capabilities"].get(x["dataset"], "DATASET_UNSUPPORTED")
        if why.startswith("SKIPPED_"):
            return dict(x, status="POLICY_SKIPPED", reason=why)
        if why in ("IP_BANNED", "DEFERRED_QUOTA") and not x["observed"]:
            return dict(x, status="DEFERRED", reason=why)
    return x


def evaluate(before, mask, results):
    original = []
    final = []
    aliases = before.get("owners", {})
    results = {aliases.get(k, k): v for k, v in results.items()}
    for row in before["scope"]:
        x = apply_mask(row, mask)
        original.append(x)
        r = results.get(logical(x))
        y = x.copy()
        if r and x["status"] != "POLICY_SKIPPED":
            reason = r["reason"]
            if reason == "CAPTURED":
                verified = r["proof"]["historical_universe_verified"] and r.get(
                    "independent_readback"
                )
                y.update(
                    status="VERIFIED_ORIGINAL" if verified else "UNKNOWN",
                    observed=True,
                    reason="CONTENT_VERIFIED"
                    if verified
                    else "CAPTURED_UNIVERSE_PENDING",
                    file=r["file"],
                    sha256=r["sha256"],
                    rows=r["proof"]["rows"],
                )
                if r.get("unit", {}).get("scope") in ("EW", "EW_EX_FIXED"):
                    y.update(status="UNKNOWN", reason="PARTITION_ONLY_PENDING_IDENTITY")
            elif reason.startswith("INVALID_") or reason == "FALSE_SUCCESS":
                y.update(status="INVALID", reason=reason)
            elif reason in ("DEFERRED_QUOTA", "BUDGET", "IP_BANNED"):
                y.update(status="DEFERRED", reason=reason)
            else:
                y.update(status="BLOCKED", reason=reason)
        final.append(y)
    return original, final


def table(rows):
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
    return b.getvalue().encode("utf-8-sig")


def render(before, mask, results, ledger, info, sub, execution):
    a, b = evaluate(before, mask, results)
    rows = []
    checks = collections.Counter()
    for phase, seq in [("BEFORE", a), ("AFTER", b)]:
        group = collections.defaultdict(list)
        for x in seq:
            group[x["source"], x["dataset"]].append(x)
        for (s, k), units in group.items():
            c = collections.Counter(v["status"] for v in units)
            hits = (
                [
                    r
                    for r in results.values()
                    if params(r["unit"])[:2] == [s, k]
                    and r["reason"] == "CAPTURED"
                    and not r.get("recheck_only")
                ]
                if phase == "AFTER"
                else []
            )
            http = (
                [
                    r
                    for r in ledger
                    if params(r["unit"])[:2] == [s, k] and r["sent"] is True
                ]
                if phase == "AFTER"
                else []
            )
            stats = {
                n.lower() + "_keys": c[n]
                for n in "VERIFIED_ORIGINAL MISSING INVALID CONFLICT UNKNOWN BLOCKED DEFERRED POLICY_SKIPPED NOT_APPLICABLE NOT_YET_PUBLISHED".split()
            }
            require(sum(stats.values()) == len(units), "STATUS_CONSERVATION")
            if phase == "AFTER":
                checks.update(c)
            rows.append(
                dict(
                    update_id=info["update_id"],
                    cutoff=info["cutoff"],
                    phase=phase,
                    source=s,
                    dataset=k,
                    frequency=units[0]["frequency"],
                    policy=units[0]["policy"],
                    acceptance_mask_hash=sha(encode(mask)),
                    snapshot_id=before["snapshot_id"],
                    registry_version=before["registry_version"],
                    rules_version=before["rules_version"],
                    counting_unit="dataset-period review slots; security universe unresolved",
                    expected_keys=None,
                    tracked_slots=len(units),
                    usable_alternative_keys=0,
                    **stats,
                    **watermarks(units),
                    new_verified_keys=0,
                    repaired_keys=0,
                    reused_keys=0,
                    observed_slots=sum(x["observed"] for x in units),
                    captured_files=len(hits),
                    request_count=len(http),
                    retry_count=sum(r["lifetime_attempt"] > 1 for r in http),
                    source_bytes=sum(r["bytes"] for r in http),
                    inventory_read_bytes=before.get("bytes_by_dataset", {}).get(
                        s + "/" + k
                    ),
                    commit=info["commit"],
                    run_urls=info["url"],
                    drive_receipts="https://drive.google.com/drive/folders/" + sub,
                )
            )
    from .gate import assess

    status, research = assess(
        before, mask, b, execution, sum(r["sent"] is True for r in ledger)
    )
    summary = dict(
        info,
        finished=stamp(),
        execution_status=execution,
        data_status=status,
        research_ready="unknown" if research["usable"] is None else research["usable"],
        research=research,
        raw_authorized=False,
        period_status=checks,
        denominator="dataset-period review slots; no inferred security coverage",
        requests=sum(r["sent"] is True for r in ledger),
        source_bytes=sum(r["bytes"] for r in ledger),
        planned=len(before["work"]),
        outcomes=collections.Counter(r["reason"] for r in results.values()),
        acceptance_mask_hash=sha(encode(mask)),
        captured=collections.Counter(
            r["unit"]["source"]
            for r in results.values()
            if r["reason"] == "CAPTURED" and not r.get("recheck_only")
        ),
        reviewed_downloads=sum(
            bool(r.get("independent_readback"))
            for r in results.values()
            if not r.get("recheck_only")
        ),
        rechecked_prior=sum(
            bool(r.get("independent_readback"))
            for r in results.values()
            if r.get("recheck_only")
        ),
        version_evidence=collections.Counter(
            r["revision_check"]
            for r in results.values()
            if r.get("independent_readback")
        ),
        pilot_reused=before.get("pilot_reused"),
        calendar_status="See CALENDARS.json",
        free=research["free"],
        unresolved="Native security, contract, publication, field and PIT applicability remain open.",
    )
    return (
        rows,
        [
            r
            for r in b
            if r["status"]
            not in ("NOT_APPLICABLE", "NOT_YET_PUBLISHED", "VERIFIED_ORIGINAL")
        ],
        summary,
    )
