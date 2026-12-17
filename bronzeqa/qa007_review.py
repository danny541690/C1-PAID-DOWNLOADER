"""B09/B10. Pinned controls are evidence for an observation, not a census."""

from .qa007_scope import *
from .qa007_checks import analyse, field_coverage, finite, PRICE
from .qa007_gate import gate, Decision
from decimal import Decimal, InvalidOperation
from collections import defaultdict
from . import market


def pilot_check(d, pil):
    result = []
    samples = {}
    for fid, q in pil.items():
        try:
            m = d.get(fid)
            b = read(d, q["folder"], m, q["sha256"])
            need(len(b) == q["bytes"], "PILOT_LENGTH")
            s, k = q["source"], q["dataset"]
            name = m["name"]
            sample = dict(
                file_id=fid,
                relative_path=name,
                source=s,
                folder_period=q["period"][:7],
                dataset=k,
                stored_sha256=sha(b),
                stored_bytes=len(b),
            )
            report = six.assess_one(
                dict(sample, pre=[], destination=fid), b, "", False
            )[0]
            if s in ("TWSE", "TPEx", BACK):
                obj = five.strict(b)
                if s != BACK:
                    need(obj["date"] == "20261216", "PILOT_DATE")
                else:
                    need(
                        {i["date"] for i in obj["data"]} == {"2026-12-16"}, "PILOT_DATE"
                    )
                samples[s, k] = obj
            result.append(
                dict(
                    input=ref(m),
                    source=s,
                    dataset=k,
                    phase=report["status"],
                    reasons=report["issues"],
                    adopted=False,
                )
            )
        except Exception as e:
            result.append(dict(key=digest(fid), error=type(e).__name__, adopted=False))
    diff = []
    counts = Counter()

    def number(v):
        try:
            n = Decimal(str(v).replace(",", "").strip())
            return n if n.is_finite() else None
        except InvalidOperation:
            return None

    if (BACK, PRICE) in samples:
        fm = defaultdict(list)
        for row in samples[BACK, PRICE]["data"]:
            fm[row["stock_id"]].append(row)
        for s, k, cols in [
            ("TWSE", "prices_indices", [5, 6, 7, 8, 2, 4, 3]),
            ("TPEx", "prices", [4, 5, 6, 2, 8, 9, 10]),
        ]:
            if (s, k) not in samples or (s, "valuation") not in samples:
                continue
            o = samples[s, k]
            v = samples[s, "valuation"]
            table = next(
                t
                for t in o["tables"]
                if "成交股數" in t["fields"] and t["fields"][0] in ("證券代號", "代號")
            )
            by = defaultdict(list)
            for r in table["data"]:
                by[r[0].strip()].append(r)
            for a in v.get("tables", [v])[0]["data"]:
                code = a[0].strip()
                if (
                    len(by[code]) != 1
                    or len(fm[code]) != 1
                    or a[1].strip() != by[code][0][1].strip()
                ):
                    counts["identity_pending"] += 1
                    continue
                r = by[code][0]
                left = list(map(lambda i: number(r[i]), cols))
                right = [number(fm[code][0][c]) for c in market.FM_FIELDS]
                if left == right and None not in left and all(v > 0 for v in left[:4]):
                    counts["seven_equal"] += 1
                    continue
                positive = bool(left[4] and left[4] > 0)
                counts["positive_activity" if positive else "other_activity"] += 1
                diff.append(
                    dict(
                        market=s,
                        code=code,
                        day="2026-12-16",
                        positive=positive,
                        placeholder=all(
                            str(r[c]).strip() in ("--", "---") for c in cols[:4]
                        )
                        and all(v == 0 for v in right[:4]),
                        rule="VERIFY_ODD_LOT_FIXED_BLOCK_MARKET_SCOPE",
                        adopted=False,
                    )
                )
    return dict(
        samples=result,
        summary=dict(counts),
        review=sorted(diff, key=lambda q: not q["positive"]),
        raw_authorized=False,
    )


def isolate(d, tasks, items):
    p = descend(d, tasks, "FD-BRONZE-QA-004", "repairs-" + five.BASE)
    z = unzip(child(d, p, "HANDOVER-49713512418-1.zip", five.B))
    refs = unpack(z.read("index.json.gz"))["bundles"]
    out = []
    for n, a in refs.items():
        matches = [r for r in items if r["bundle"] == n]
        try:
            b = read(d, p, d.get(a["id"]), a["sha256"])
            need(len(b) == a["bytes"], "BUNDLE_BYTES")
            with unzip(b) as inner:
                for r in matches:
                    found = inner.read(r["member"])
                    need(sha(found) == r["replacement_sha256"], "MEMBER_SHA")
                    with unzip(found) as nested:
                        need(
                            sum(t.file_size for t in nested.infolist()) <= 536870912
                            and not nested.testzip(),
                            "ZIP_CRC",
                        )
            status = "READ_VERIFIED_SEMANTICS_PENDING"
        except Exception as exc:
            status = "QUARANTINE_" + type(exc).__name__
        out.extend(
            dict(
                ticket=r["ticket"],
                origin=r["sha256"],
                replacement=r["replacement_sha256"],
                activated=False,
                decision=status,
            )
            for r in matches
        )
    need(len(out) == 148, "ISOLATED_COUNT")
    return out


def replay_r4(d, tasks):
    path = descend(d, tasks, "FD-BRONZE-DAILY-001")
    z = unzip(
        child(
            d,
            path,
            "R4_Review_49972575963.zip",
            "addf5ba82f3d34cb6892667f8fef9128b51ba7da325bf99f6efb902aa1191bdb",
        )
    )
    for item in z.read("SHA256SUMS").decode().splitlines():
        need(sha(z.read(item[66:])) == item[:64], "R4_AUDIT_HASH")
    r = list(rows(z, "aggregate/comparison.csv"))
    t = list(rows(z, "aggregate/TAIFEX_DayAudit.csv"))
    a = [v for v in r if int(v["difference"])]
    ctrl = json.loads(z.read("R4_Verification_49972575963.json"))["checks"]
    need(
        len(a) == 23
        and all(i["source"] == "TPEx" for i in a)
        and sum(int(i["difference"]) for i in a) == 58986,
        "CROSS_DRIFT",
    )
    need(len(t) == 104 and ctrl["taifex"]["review"] == 1778, "DERIVATIVE_DRIFT")
    return dict(
        provenance="recomputed R4 summaries only",
        price_days=a,
        contracts=ctrl["taifex"],
        pending="SESSION_AND_SPREAD_SCOPE",
        Free="UNKNOWN",
        Backer="EXISTING_ONLY",
        R4_calls=0,
    )


def reconcile_wrong(wrong, days, outputs):
    cal = {r["day"]: r["calendar"] for r in days}
    corrections = []
    stats = Counter()
    for w in wrong:
        orig = outputs.get(w["file_id"], {})
        day = w["target"]
        mis = (
            orig.get("sha256") == w["bad_sha256"]
            and orig.get("inspection", {}).get("date_min") == w["observed"]
        )
        alternatives = {}
        for k in w["candidate_file_ids"].split("|"):
            x = outputs.get(k, {})
            hits = x.get("quote_days", {}).get(day)
            if (
                hits
                and x["source"] == "TPEx"
                and x.get("sha256") != w["bad_sha256"]
                and x["inspection"]["status"] != "ERROR"
            ):
                alternatives[k] = dict(date=day, digest=x["sha256"], evidence=hits)
        disposition = "EXCLUDE_WRONG_PERIOD" if mis else "VERIFY_CURRENT_VERSION"
        state = (
            "COMPARE_IDENTITY_AND_FIELDS"
            if alternatives
            else (
                "CALENDAR_NO_TRADE"
                if cal[day] == "SCHEDULED_NO_TRADE"
                else "CLOSURE_OR_COVERAGE_PENDING"
            )
        )
        if not mis:
            state = "RECHECK_CURRENT_ORIGIN"
        stats[disposition] += 1
        stats[state] += 1
        corrections.append(
            dict(
                file=w["file_id"],
                historical=w["bad_sha256"],
                current=orig.get("sha256"),
                day=day,
                method=disposition,
                status=state,
                alternatives=alternatives,
                verified_replacement=False,
                reversible=True,
                reroute=False,
                action="NO_RESEND",
                raw_authorized=False,
            )
        )
    return dict(
        total=len(corrections), dates=len(cal), actions=stats, corrections=corrections
    )


def partition(population, observed, exclusions, proof, controls):
    # No control hashes are accepted from dispatch parameters. Absent proof never yields an admission.
    if population is None:
        return gate(None, [], {}, population_proof=None)
    missing = set(population) - set(observed) - set(exclusions)
    log = list(observed.values()) + [
        Decision(k, "MISSING", digest([proof, k]), "UNOBSERVED")
        for k in sorted(missing)
    ]
    outcome = gate(
        population, log, controls, exclusions=exclusions, population_proof=proof
    )
    outcome["issues"] = {q.key: q.issue for q in log if q.state != "VERIFIED"}
    if outcome.get("expected"):
        outcome["logical_keys"] = sorted(set(population) - set(exclusions))
        need(sum(outcome["counts"].values()) == outcome["expected"], "BALANCE")
    return outcome


def independent(work, rows_in, registered):
    # Read back candidates, rebind each to the independently frozen storage inventory.
    need(len(work) == len(rows_in), "BATCH_SIZE")
    seen = set()
    for x, r in zip(work, rows_in):
        k = x["task_key"]
        need(
            k == r["task_key"]
            and k not in seen
            and x["file_id"] == r["file_id"]
            and x["source"] == r["source"],
            "TASK_DRIFT",
        )
        seen.add(k)
        if r.get("sha256"):
            m = x["live"]
            need(
                r["sha256"] == m["sha"]
                and r["bytes"] == int(m["size"])
                and r["version"] == m["version"]
                and r["destination"] == x["destination"],
                "SOURCE_DRIFT",
            )
            if r["destination"] in registered:
                g = registered[r["destination"]]
                need(
                    (g["sha256"], g["parent"], int(g["bytes"]))
                    == (r["sha256"], m["parent"], r["bytes"]),
                    "DAILY_DRIFT",
                )
        else:
            need(r.get("issues"), "NO_ISSUE")
        need(r["raw_authorized"] is False and not r.get("accepted"), "UNAUTHORIZED")
    return digest(sorted(seen))


def bucket(period):
    return (
        "pre1984"
        if period < "1984"
        else (
            "1984-1999"
            if period < "2000"
            else "2000-2026" if period <= "2026-12-16" else "incremental"
        )
    )


def evaluate_groups(work, results, expected, drift):
    groups = defaultdict(Counter)
    annual = defaultdict(Counter)
    observed = defaultdict(set)
    for x in work:
        r = results.get(x["file_id"], {})
        ds = x["dataset"]
        s = x["source"]
        mo = x["folder_period"] or "UNKNOWN"
        q = groups[s, ds, mo]
        q["tracked"] += 1
        if not r.get("sha256"):
            q["unread"] += 1
        else:
            q["read"] += 1
            if r.get("issues"):
                q["review"] += 1
            for day in r.get("fm", {}).get("observed", {}):
                observed[s, ds].add(day)
            for day in r.get("quote_days", {}):
                observed[s, ds].add(day)
            day = r.get("official", {}).get("day")
            if day:
                observed[s, ds].add(day)
        if x.get("destination") in drift:
            q["drift"] += 1
        annual[(x["folder_year"] or "UNKNOWN", s)]["files"] += 1
        annual[x["folder_year"] or "UNKNOWN", s]["read"] += int(bool(r.get("sha256")))
    missing = []
    for spec in expected["groups"]:
        s, k = spec["provider"], spec["dataset"]
        if not any(key[:2] == (s, k) for key in groups):
            groups[s, k, "UNOBSERVED"]["tracked"] = 0
        for t in spec["official_dates"]:
            if t not in observed[s, k]:
                missing.append(
                    dict(
                        provider=s,
                        dataset=k,
                        period=t,
                        action="CHECK_DATE_AND_APPLICABILITY",
                        download=False,
                    )
                )
    parts = []
    for (s, k, mo), q in sorted(groups.items()):
        # Neither an observed file nor a four digit code certifies a single permanent identity.
        g = partition(expected["population"], {}, {}, None, {})
        parts.append(
            dict(
                provider=s,
                dataset=k,
                period=mo,
                physical_counts=q,
                annual_scope="physical_locator_only",
                era=bucket(mo) if mo[:4].isdigit() else "UNCLASSIFIED",
                business_scope="HISTORICAL_IDENTITY_PUBLICATION_AND_DIMENSIONS_UNPROVEN",
                verified_strict=False,
                continuous_before=None,
                continuous_after=None,
                **g
            )
        )
    return (
        parts,
        missing,
        [dict(year=y, source=s, **v) for (y, s), v in sorted(annual.items())],
    )
