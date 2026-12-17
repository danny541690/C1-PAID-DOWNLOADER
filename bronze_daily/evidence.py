"""Compile eligible units by joining independent release, inventory and pilot evidence."""

from .access import require, sha, readback, one, FREE, BACK
import json, datetime as dt


def index(rows):
    out = {}
    for x in rows:
        key = tuple(x[k] for k in ("source", "dataset", "period", "scope"))
        require(key not in out, "DUPLICATE_EVIDENCE")
        out[key] = x
    return out


def link(release, inventory, trial, asof):
    date = str(asof)
    require(release["as_of"] == inventory["as_of"] == date, "STALE_EVIDENCE")
    require(inventory["denominator"] >= 0, "PARTIAL_INDEX")
    require(trial["raw"] == "HOLD" and "units" in trial, "TEST_GATE")
    seen = index(inventory["units"])
    out = []
    review = []
    records = index(release["units"])
    pilot = index(trial["units"])
    for key, r in records.items():
        e = seen.get(key)
        if r["state"] != "PUBLISHED" or not r.get("published") or r["published"] > date:
            review.append([*key, "NOT_RELEASED"])
            continue
        if (
            not e
            or e.get("version_checked") is not True
            or e["state"] not in ("VERIFIED", "ABSENT")
        ):
            review.append([*key, "UNRESOLVED_HISTORY"])
            continue
        row = {
            k: r[k]
            for k in (
                "source",
                "dataset",
                "period",
                "scope",
                "target_period",
                "published",
                "publication_sha256",
            )
        }
        row.update(
            legacy_checked=True,
            version_checked=True,
            market_open=r.get("market_open") is True,
        )
        if key[0] == FREE:
            if not r.get("official_gap") or not 1 <= r.get("daily_gap_count", 0):
                review.append([*key, "UNVERIFIED_FREE_GAP"])
                continue
            row.update(official_gap=True, daily_gap_count=r["daily_gap_count"])
        if e["state"] == "VERIFIED" or key in pilot:
            match = e if e["state"] == "VERIFIED" else pilot[key]
            if (
                match["target_period"] != row["target_period"]
                or match.get("accepted") is not True
            ):
                review.append([*key, "VERSION_REVIEW"])
                continue
            row.update(
                state="VERIFIED" if e["state"] == "VERIFIED" else "REUSE_PILOT",
                file=match["file"],
                bytes=match["bytes"],
                sha256=match["sha256"],
            )
        else:
            row.update(state="PUBLISHED_GAP", repair=bool(e.get("repair")))
        out.append(row)
    require(len(out) + len(review) == len(records), "JOIN_TOTAL")
    return dict(
        trial["checks"],
        as_of=date,
        history_count=inventory["denominator"],
        gate=trial["gate"],
        sources=trial["sources"],
        raw="HOLD",
        units=out,
        review=review,
    )


from .plan import periods, registry, query_window, calendars, CONTROL, CONFIG, RULES
from .stock import PIN, PRIOR, SEED, pinned, rows, pack
from .state import record, load
from .access import encode, stamp
from .transfer import login, budget, logical, params
from .content import applicability
from .adapters import DAILY, SETS
import collections, zipfile, io


def schedule(c, observed, blocked):
    # A captured source period prevents a repeated fetch. It does not prove the full universe.
    units = []
    work = []
    for reg in registry():
        s, k, f, policy = map(reg.get, ["source", "dataset", "frequency", "policy"])
        seq = periods(s, k, f, c)
        if policy == "EXCLUDED_BY_SCOPE":
            seq = [""]
        for t in seq or [""]:
            refs = observed.get((s, k, t), [])
            state, why = "UNKNOWN", policy
            if policy == "EXCLUDED_BY_SCOPE":
                state = "NOT_APPLICABLE"
            elif not t:
                why = "NO_VERIFIED_CALENDAR"
            elif refs:
                why = "HISTORICAL_UNIVERSE_OR_FIELD_PROOF_REQUIRED"
            elif (
                s in blocked
                or (s, k) in blocked
                or (s, k, t) in blocked
                or (s, "*", t[:7]) in blocked
            ):
                why = "UNRESOLVED_INVENTORY"
            elif s == "NDC" and t not in c["NDC"]:
                why = "UNCONFIRMED_RELEASE"
            elif s == "MOPS" and (
                c["end"] < query_window(t, f)[1]
                or dt.date.fromisoformat(c["end"])
                - dt.date.fromisoformat(query_window(t, f)[1])
                < dt.timedelta(days=12)
            ):
                why = "RELEASE_NOT_CONFIRMED"
            elif policy in ("OFFICIAL", "CONDITIONAL"):
                state = "MISSING"
                why = "NO_MATCHING_NATIVE_FILE"
            unit = dict(
                source=s,
                dataset=k,
                frequency=f,
                mode=reg["mode"],
                period=t,
                scope="",
                status=state,
                reason=why,
                observed=bool(refs),
                refs=refs,
                policy=policy,
                published_at=None,
            )
            if t:
                unit["request_window"] = query_window(t, f)
            if state == "MISSING":
                work.append(
                    dict(
                        unit,
                        request_as_of=c["cutoff"][:10],
                        request_period=t,
                        data_period=t,
                        container_date=t[:7],
                        calendar_evidence=c["evidence"],
                    )
                )
            units.append(unit)
    require(len(set(logical(x) for x in work)) == len(work), "DUPLICATE_WORK")
    return units, work


def observations(setup, cache, prior):
    out = collections.defaultdict(list)
    blocked = set()
    issues = []
    for x in setup["errors"]:
        if x[0] in ("COLLISION",):
            m = setup["files"][x[1]]
            blocked.add((m["source"], "*", m["month"]))
        else:
            blocked.add((x[0], "*", x[1]) if len(x) > 2 and len(x[1]) == 7 else x[0])
    for i, m in setup["files"].items():
        s, n = m["source"], m["name"]
        if i in cache:
            row = cache[i]
            for a in row["observed"]:
                slot = (s, a["dataset"], a["period"])
                if a.get("scope"):
                    slot += (a["scope"],)
                out[slot].append([i, a["kind"], a["sha256"], a["member"]])
            if row["errors"]:
                issues.append([i, row["errors"]])
                critical = [
                    x
                    for x in row["errors"]
                    if x[1]
                    not in ("OTHER_RULE", "MANIFEST_ONLY", "CROSS_PERIOD_REVIEW")
                ]
                if critical:
                    if i in setup["pilots"]:
                        blocked.add(
                            (
                                s,
                                setup["pilots"][i]["dataset"],
                                setup["pilots"][i]["period"],
                            )
                        )
                    elif s == BACK:
                        blocked.add((s, n.split("__")[0]))
                    elif s in (*DAILY, "MOPS", "TAIFEX"):
                        blocked.add((s, "*", m["month"]))
        elif i in prior:
            r = prior[i]
            k = r["dataset"]
            if s == "TDCC" and n.startswith("distribution_"):
                k = "distribution"
            if not k:
                continue
            dates = r.get("market_days") or (
                [r["date_max"]]
                if r.get("date_max") and r["date_max"] == r["date_min"]
                else []
            )
            for t in dates:
                if t >= "2026-10-01":
                    out[s, k, t].append(
                        [i, "PRIOR_" + r["status"], r["observed_sha256"], ""]
                    )
        else:
            blocked.add(s)
    return out, blocked, issues


def freeze(d, p, sub, info, scan):
    setup, cache, prior = scan
    calendar = calendars(pinned(d, p, CONTROL), info["cutoff"], True)
    auth = login()
    c = collections.Counter(x["source"] for x in setup["files"].values())
    obs, blocked, issues = observations(setup, cache, prior)
    units, todo = schedule(calendar, obs, blocked)
    usage = d.about()
    space = (
        max(0, int(usage.get("limit", 0)) - int(usage.get("usage", 0)) - 500000000)
        if "limit" in usage
        else 2000000000
    )
    limits = budget(todo, auth, space)
    z = zipfile.ZipFile(
        io.BytesIO(pinned(d, p, "JARVIS_099_Update_Resume_Evidence_20261217.zip"))
    )
    exceptions = [
        dict(
            r,
            status=applicability(r),
            next_step="Historical issuer, trade volume, session and applicability evidence",
        )
        for r in rows(z.read("prior_checkpoint/output/exceptions.csv"))
    ]
    require(len(exceptions) == 1456, "EXCEPTION_COUNT")
    reg = registry()
    docs = {
        "REGISTRY.json.gz": reg,
        "CALENDARS.json": calendar,
        "OBSERVATIONS.json.gz": cache,
        "STOCK_ISSUES.json.gz": issues,
        "OFFICIAL_NO_VALUE.json.gz": exceptions,
        "PILOT_REUSE.json": {
            i: dict(original=r, readback=cache.get(i, {}))
            for i, r in setup["pilots"].items()
        },
    }
    attachments = [record(d, sub, name, value) for name, value in docs.items()]
    attachments.append(
        dict(
            name="CURRENT_STOCK.json.gz",
            id=one(d, sub, "CURRENT_STOCK.json.gz")["id"],
            sha256=one(d, sub, "CURRENT_STOCK.json.gz")["sha256Checksum"],
        )
    )
    sizes = collections.Counter()
    for r in cache.values():
        datasets = {x["dataset"] for x in r["observed"]}
        if len(datasets) == 1:
            sizes[r["source"] + "/" + next(iter(datasets))] += r.get("bytes", 0)
    before = dict(
        pilot_reused=sum(
            bool(cache.get(i, {}).get("observed")) for i in setup["pilots"]
        ),
        bytes_by_dataset=sizes,
        info=info,
        scope=units,
        work=todo,
        budget=limits,
        login=auth,
        attachments=attachments,
        snapshot_id=attachments[-1]["sha256"],
        rules_version=RULES,
        registry_version=sha(encode(reg)),
        universe=sha(encode(units)),
        universe_status="PARTIAL",
        inventory=c,
        prior_count=len(prior),
        cached_count=len(cache),
        blocked=sorted(map(str, blocked)),
        config=CONFIG,
        pins=PIN,
        drive_space=space,
        recorded=stamp(),
        raw_authorized=False,
    )
    record(d, sub, "BEFORE.json.gz", before)
    return load(d, sub, "BEFORE.json.gz")
