"""Accounting for physical reads, logical decisions, and inherited work at separate grains."""

from collections import Counter, defaultdict
from .qa007_store import POLICY, digest, need
from .qa007_policy import schedule
from .qa007_gate import STATES
from fractions import Fraction


def carry_daily(rows):
    out = {}
    for row in rows:
        k = row["key"]
        a, b = row["attempts"], row["repairs"]
        need(
            type(a) == type(b) == int and min(a, b) >= 0 and k not in out,
            "ATTEMPT_LEDGER",
        )
        fixed = row["period"] == "1999-06-15" or (
            row["period"] == "2026-11-02" and row["dataset"] == "foreign_holdings"
        )
        reason = row["reason"]
        if fixed or "404" in reason or "UNCERTAIN" in reason:
            route = "HOLD_NO_RESEND"
        elif a >= POLICY["r4_downloads"] or b >= POLICY["r4_repairs"]:
            route = "HOLD_LIMIT"
        elif row["source"] == "FinMind_Backer" and "UNSUPPORTED" in reason:
            route = "NO_PAID_REQUEST"
        elif row["source"] == "TDCC" and "HISTORICAL" in reason:
            route = "OBTAIN_OFFICIAL_HISTORICAL_EDITION"
        elif row["source"] == "MOPS":
            route = "ISSUER_FILINGS_AND_VERSION"
        elif row["source"] == "NDC":
            route = "AS_PUBLISHED_VINTAGE"
        elif row["source"] == "TAIFEX":
            route = "LISTED_CONTRACT_AND_SESSION"
        else:
            route = schedule(reason, local=row["stage"] in ("FILE_VERIFIED", "REUSED"))
        out[k] = dict(
            task=k,
            request=row["request_key"],
            source=row["source"],
            dataset=row["dataset"],
            period=row["period"],
            reason=reason,
            prior_stage=row["stage"],
            route=route,
            downloads=a,
            repairs=b,
            remaining_downloads=max(0, POLICY["r4_downloads"] - a),
            remaining_repairs=max(0, POLICY["r4_repairs"] - b),
            confirmed_missing=False,
            external=False,
            raw_authorized=False,
        )
    return out


def date_evidence(work, found, calendar, changed):
    observed = defaultdict(set)
    for x in work:
        r = found.get(x["file_id"], {})
        if not r.get("sha256") or x["destination"] in changed:
            continue
        s = x["source"]
        ds = x["dataset"]
        if r.get("official", {}).get("day"):
            observed[s, ds].add(r["official"]["day"])
        if s in ("TWSE", "TPEx"):
            observed[s, "prices" if s == "TPEx" else "prices_indices"].update(
                r.get("quote_days", [])
            )
        for t in r.get("contract_days", []):
            observed[s, "opt" if t.endswith("/opt") else "fut"].add(t.split("/")[0])
    dates = []
    for spec in calendar["groups"]:
        s, k = spec["provider"], spec["dataset"]
        for t in spec["official_dates"]:
            dates.append(
                dict(
                    task=digest([s, k, t, "calendar_probe"]),
                    source=s,
                    dataset=k,
                    period=t,
                    status=(
                        "HAS_OBSERVATION"
                        if t in observed[s, k]
                        else "NO_IDENTIFIED_OBSERVATION"
                    ),
                    official_session_only=True,
                    confirmed_missing=False,
                    external=False,
                )
            )
    return dates


def rollup(parts, reconciled):
    # Only count non-overlapping logical dispositions. A provider is never part of the key.
    hold = dict(
        E=None,
        V=None,
        I=None,
        C=None,
        U=None,
        M=None,
        coverage=None,
        verified_rate=None,
        observed_accuracy=None,
        global_decision="HOLD",
        data="PARTIAL",
        universe_verified=False,
    )
    seen = set()
    out = Counter()
    qualified = True
    for p in parts:
        if p["decision"] == "NOT_APPLICABLE":
            continue
        if not p.get("expected") or not p.get("logical_keys"):
            return hold
        keys = p["logical_keys"]
        if (
            len(keys) != p["expected"]
            or len(set(keys)) != len(keys)
            or seen.intersection(keys)
        ):
            return hold
        if set(p["counts"]) - STATES or any(
            type(n) != int or n < 0 for n in p["counts"].values()
        ):
            return hold
        need(sum(p["counts"].values()) == len(keys), "KEY_TOTAL")
        seen.update(keys)
        out.update(p["counts"])
        qualified &= p["decision"] in ("PASS_WITH_EXCEPTIONS", "VERIFIED_SCOPE")
    if not seen:
        return hold
    n = len(seen)
    v = out["VERIFIED"]
    obs = n - out["MISSING"]
    ok = qualified and reconciled and 100 * v > 99 * n
    return dict(
        E=n,
        V=v,
        I=out["INVALID"],
        C=out["CONFLICT"],
        U=out["UNVERIFIED"],
        M=n - obs,
        coverage=str(Fraction(obs, n)),
        verified_rate=str(Fraction(v, n)),
        observed_accuracy=str(Fraction(v, obs)) if obs else None,
        global_decision=(
            ("VERIFIED_SCOPE" if n == v else "PASS_WITH_EXCEPTIONS") if ok else "HOLD"
        ),
        data="QUALIFIED" if ok else "PARTIAL",
        universe_verified=True,
    )


def backlog(issues, work, found):
    rows = {r["key"]: r for r in issues}
    for x in work:
        k = x["task_key"]
        if x["file_id"] not in found:
            rows[k] = dict(key=k, codes=["NOT_VISITED"])
    for r in rows.values():
        r["case"] = digest(["qa007", r["key"], "review"])
        r["action"] = (
            "RECONCILE_ONLY"
            if any("UNKNOWN" in c for c in r["codes"])
            else "VERIFY_ORIGIN_AND_CONTRACT"
        )
        r["market_attempts"] = 0
    need(len(rows) == len({v["case"] for v in rows.values()}), "REVIEW_FORK")
    return list(rows.values())
