"""Incremental repair of *evidenced* gaps only, linked to the frozen initial cohort.
The first receipt, start-of-run capability mask and request identities are immutable.
"""

from collections import defaultdict, Counter
import io, json, zipfile, re
from .access import private, require, readback, one, encode, sha, stamp, safe
from .adapters import validate, route
from .stock import tree, unpack
from .state import load, record, unique
from .transfer import logical, budget, retry_safe
from .report import evaluate
from .plan import CONFIG

PARENT = "6ab2c9af339ea875bfd7509c4e988fab3465abba"


def linked(d, parent, ref):
    m = one(d, parent, ref["name"])
    require(
        m["id"] == ref["id"]
        and m["sha256Checksum"] == ref["sha256"]
        and int(m["size"]) == int(ref.get("size", m["size"])),
        "LINK_DRIFT",
    )
    raw = readback(d, m)
    return (
        unpack(raw)
        if ref["name"].endswith(".json.gz")
        else json.loads(raw)
        if ref["name"].endswith(".json")
        else None
    )


def editions(meta, body, pilot):
    if pilot:
        yield pilot["url"], body, "PILOT"
        return
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        require(
            len(set(z.namelist())) == len(z.namelist())
            and sum(m.file_size for m in z.infolist()) < 300000000,
            "MEMBERS",
        )
        units = json.loads(z.read("manifest.json"))["units"]
        for n in z.namelist():
            if n == "manifest.json":
                continue
            raw = z.read(n)
            if not n.startswith("revenue_"):
                require(
                    n.startswith("TWSE_director_latest_")
                    or "financial" in n.lower()
                    or "financial" in meta["name"].lower()
                    or "report" in n.lower(),
                    "UNKNOWN_MEMBER",
                )
                continue
            a = [
                v
                for v in units
                if v.get("sha256") == sha(raw) and int(v["bytes"]) == len(raw)
            ]
            require(len(a) == 1, "MEMBER_DIGEST")
            yield a[0]["url"], raw, n


def mops_index(d, metas, pilots):
    index = defaultdict(list)
    for i, m in metas.items():
        if m["source"] != "MOPS" or m["month"] < "2026-09":
            continue
        for url, body, member in editions(m, readback(d, m), pilots.get(i)):
            match = re.fullmatch(
                r"https://mopsov\.twse\.com\.tw/nas/t21/(sii|otc)/t21sc03_([0-9]{3})_([0-9]{1,2})_([01])\.html",
                url,
            )
            require(match, "MOPS_PROVENANCE")
            k, y, month, variant = match.groups()
            period = f"{int(y) + 1911:04}-{int(month):02}"
            part = "" if variant == "0" else "1"
            require(
                route("MOPS", k, period, part) == (url, None) and period == m["month"],
                "MOPS_PERIOD",
            )
            proof = validate("MOPS", k, period, body, part)
            index[k, period, part].append(
                dict(
                    file=i,
                    sha256=sha(body),
                    member=member,
                    url=url,
                    version=m["version"],
                    outer_sha=m["sha256Checksum"],
                    **proof,
                )
            )
    return index


def resolve(index, units, asof):
    history = []
    extra = []
    work = []
    for x in units:
        if x["source"] != "MOPS" or x["dataset"] not in ("sii", "otc"):
            continue
        k, t = x["dataset"], x["period"]
        require(not x["scope"] and t and t < asof[:7], "REVENUE_PERIOD")
        for part in ("", "1"):
            row = x if not part else dict(x, scope=part, refs=[], observed=False)
            if part:
                extra.append(row)
            entries = sorted(
                index.get((k, t, part), []), key=lambda r: (r["issued"], r["file"])
            )
            row.update(
                observed=bool(entries),
                refs=[],
                status="UNKNOWN",
                reason="ISSUER_HISTORY_PENDING",
                released=False,
            )
            prev = None
            for entry in entries:
                require(entry["issued"] <= asof[:10], "FUTURE_EDITION")
                new = dict(entry, market=k)
                if prev:
                    keys = set(prev["issuers"]) | set(entry["issuers"])
                    changed = sorted(
                        i
                        for i in keys
                        if prev["issuers"].get(i) != entry["issuers"].get(i)
                    )
                    if changed:
                        if prev["issued"] == entry["issued"]:
                            row.update(status="CONFLICT", reason="EDITION_CONFLICT")
                        else:
                            new.update(
                                supersedes=[prev["file"], prev["sha256"]],
                                changed=changed,
                                basis="REPORT_DATE_NOT_PIT",
                            )
                    else:
                        new["same_table_as"] = prev["file"]
                history.append(new)
                row["refs"].append(
                    [entry["file"], "REVENUE", entry["sha256"], entry["member"]]
                )
                row["released"] = True
                prev = entry
            if entries:
                continue
            # An adjacent monthly issue proves availability of the report series.
            # The missing page itself remains unverified until the issuer response.
            same = [
                e
                for (m, p, v), items in index.items()
                if m == k and p >= t and not v
                for e in items
            ]
            format_known = any(m == k and p < t and v == part for m, p, v in index)
            row.update(reason="RELEASE_NOT_CONFIRMED")
            if same and format_known:
                row.update(status="MISSING", reason="CONFIRMED_MISSING_PARTITION")
                work.append(
                    dict(
                        row,
                        request_as_of=asof[:10],
                        request_period=t,
                        data_period=t,
                        container_date=t,
                        calendar_evidence=[e["sha256"] for e in same],
                    )
                )
    return units + extra, history, work


def inventory_diff(old, current, after):
    expected = {i: r for i, r in old["files"].items() if r["month"] >= "2026-08"}
    for r in after.values():
        if r["reason"] != "CAPTURED":
            continue
        u = r["unit"]
        expected[r["file"]] = dict(
            parents=[r["folder"]],
            version=r["version"],
            sha256Checksum=r["sha256"],
            size=r["bytes"],
            source=u["source"],
            month=u["period"][:7],
        )
    changed = set()
    for i in set(expected) | set(current):
        a, b = expected.get(i), current.get(i)
        if (
            not a
            or not b
            or any(
                str(a[k]) != str(b[k])
                for k in (
                    "parents",
                    "source",
                    "month",
                    "version",
                    "size",
                    "sha256Checksum",
                )
            )
            or "name" in a
            and a["name"] != b["name"]
        ):
            changed.update((m["source"], m["month"]) for m in (a, b) if m)
    return changed


def snapshot_details(d, current, pilots, units, calendar, errors):
    from .ndc import parse_bundle
    from .quality import number

    result = []
    for i, r in pilots.items():
        s = r["source"]
        if s not in ("TDCC", "NDC"):
            continue
        try:
            m = current[i]
            require(
                m["parents"] == [r["folder"]] and m["sha256Checksum"] == r["sha256"],
                "SNAPSHOT_DRIFT",
            )
            raw = readback(d, m)
            proof = validate(s, r["dataset"], r["requested"], raw)
            require(proof["period"] == r["period"], "PILOT_PERIOD")
            ctx = dict(
                source=s,
                file=i,
                version=m["version"],
                sha256=r["sha256"],
                observation_date=r["requested"],
            )
            if s == "TDCC":
                result.append(dict(ctx, **proof, scope="CURRENT_SNAPSHOT_ONLY"))
            else:
                tables = parse_bundle(raw)
                for u in units:
                    if u["source"] != s or u["period"] not in calendar[s]:
                        continue
                    t = u["period"]
                    found = []
                    for table in tables:
                        for col, label in enumerate(table["header"][1:], 1):
                            if not label:
                                continue
                            values = table["rows"].get(t)
                            found.append(
                                dict(
                                    ctx,
                                    table=table["name"],
                                    series=label,
                                    period=t,
                                    column=col + 1,
                                    row=table["row_numbers"].get(t),
                                    observed=bool(
                                        values and number(values[col]) is not None
                                    ),
                                    initial_release=calendar[s][t],
                                    vintage="AS_CAPTURED_NOT_ORIGINAL_RELEASE",
                                )
                            )
                    if any(z["observed"] for z in found):
                        u.update(
                            observed=True,
                            released=True,
                            reason="SERIES_AND_VINTAGE_PENDING",
                        )
                        if not any(z[0] == i for z in u["refs"]):
                            u["refs"].append([i, "SNAPSHOT", r["sha256"], ""])
                    result.extend(found)
        except Exception as e:
            errors.append([s, safe(e)])
    return result


def plan_repair(d, root, base, sub, info, last):
    require(
        last["status"] in ("FINISHED", "BLOCKED") and last["report"],
        "PARENT_UNFINISHED",
    )
    stage = last["folder"]
    chk = linked(d, stage, last)
    receipt = linked(d, stage, last["report"])
    a = receipt["info"]
    require(
        a["commit"] == PARENT
        and a["run"] == last["run"]
        and chk["report"] == last["report"]
        and chk["active"]["phase"] == "DONE"
        and not receipt["raw_authorized"],
        "PARENT_VERSION",
    )
    src = one(d, base, "update-" + last["run"])["id"]
    require(
        a["sub"] == src
        and one(
            d, src, "job-" + a["run"] + "-" + str(a["attempt"]) + "-" + str(a["job"])
        )["id"]
        == stage,
        "PARENT_PATH",
    )
    parts = {ref["name"]: linked(d, stage, ref) for ref in receipt["attachments"]}
    before = load(d, src, "BEFORE.json.gz")
    mask = load(d, src, "ACCEPTANCE_MASK.json")
    summary = parts["SUMMARY.json"]
    require(
        receipt["summary"] == summary
        and summary["before_sha"] == one(d, src, "BEFORE.json.gz")["sha256Checksum"]
        and mask["universe"] == before["universe"] == sha(encode(before["scope"]))
        and sha(encode(mask)) == summary["acceptance_mask_hash"],
        "PARENT_MASK",
    )
    refs = {r["name"]: r for r in before["attachments"]}
    prior = linked(d, src, refs["CURRENT_STOCK.json.gz"])
    cal = linked(d, src, refs["CALENDARS.json"])
    after = parts["AFTER.json.gz"]
    require(
        chk["execution_status"] == last["status"] == summary["execution_status"]
        and all(logical(v["unit"]) == k for k, v in after.items())
        and all(
            v.get("independent_readback")
            for v in after.values()
            if v["reason"] == "CAPTURED"
        )
        and all(
            not v["reason"].startswith("AFTER_") or v["reason"] == "AFTER_AFTER_DRIFT"
            for v in after.values()
        ),
        "PARENT_TERMINAL_EVIDENCE",
    )
    if last["status"] == "BLOCKED":
        require(
            any(v["reason"].startswith("RECONCILE_") for v in after.values()),
            "PARENT_UNCLASSIFIED",
        )
    _, units = evaluate(before, mask, after)
    current, errors = tree(d, root, {}, info["cutoff"][:10])
    for i, p in prior["pilots"].items():
        current[i] = dict(private(d.get(i)), source=p["source"], month=p["period"][:7])
    # Compare the terminal failure to its original immutable stage-2 result.
    # Mismatched versions are never marked as verified here. Stage 3 must re-read all bytes.
    reread = {}
    if any(v["reason"] == "AFTER_AFTER_DRIFT" for v in after.values()):
        origin = one(
            d,
            src,
            "job-" + a["run"] + "-" + str(a["attempt"]) + "-" + str(a["job"] - 1),
        )["id"]
        prior_result = linked(d, origin, chk["active"]["result"])
        require(set(prior_result) == set(after), "MISSING_RECEIPTS")
        saved = {
            x["key"]: x for x in parts["REQUESTS.json.gz"] if x["reason"] == "CAPTURED"
        }
        for key, v in after.items():
            if v["reason"] != "AFTER_AFTER_DRIFT":
                continue
            r = prior_result[key]
            require(
                r == dict(v, reason="CAPTURED") and r == saved[key], "RECHECK_DRIFT"
            )
            reread[key] = dict(r, recheck_only=True)
    comparable = dict(after)
    for key, v in reread.items():
        m = current.get(v["file"])
        if (
            m
            and int(m["version"]) >= int(v["version"])
            and m["modifiedTime"] == v["stored_at"]
        ):
            comparable[key] = dict(v, version=m["version"])
    changes = inventory_diff(prior, current, comparable)
    blocked = {s for s, _ in changes}
    for r in errors:
        blocked.add(current[r[1]]["source"] if r[0] == "COLLISION" else r[0])
    snapshots = snapshot_details(d, current, prior["pilots"], units, cal, errors)
    todo = []
    history = []
    checks = []
    if "MOPS" not in blocked:
        try:
            index = mops_index(d, current, prior["pilots"])
            units, history, todo = resolve(
                index, [dict(u) for u in units], info["cutoff"]
            )
        except Exception as e:
            errors.append(["MOPS", safe(e)])
    attempts = Counter(r["key"] for r in parts["REQUESTS.json.gz"])
    # A missing write receipt is not a download timeout. Inspect only, never dispatch.
    journal = unique(d, one(d, base, "requests")["id"])
    for key, r in after.items():
        if not r["reason"].startswith("RECONCILE_"):
            continue
        entries = [m for n, m in journal.items() if n.startswith(key + "-")]
        stored = [v["id"] for v in current.values() if key[:16] in v["name"]]
        evidence = [
            dict(name=m["name"], id=m["id"], sha256=sha(readback(d, m)))
            for m in entries
        ]
        checks.append(
            dict(
                key=key,
                reason=r["reason"],
                at=stamp(),
                action="HOLD_NO_REPLAY",
                journal=evidence,
                matching_files=stored,
            )
        )
        errors.append([r["unit"]["source"], key, r["reason"]])
    for row in units:
        key = logical(row)
        r = after.get(key)
        if not r or r["reason"] != "TRANSPORT_UNCERTAIN":
            continue
        if r["unit"]["source"] in blocked or not 0 < attempts[key] < CONFIG["attempts"]:
            continue
        try:
            old = unique(d, r["parent"])
            require(not any(key[:16] in n for n in old), "POTENTIAL_MATCH")
            require(retry_safe(d, r, r["unit"]), "RECONCILE_ONLY")
            stem = key + "-" + str(r["lifetime_attempt"])
            require(
                attempts[key] == r["lifetime_attempt"]
                and load(d, one(d, base, "requests")["id"], stem + ".receipt") == r
                and load(d, one(d, base, "requests")["id"], stem + ".intent")[
                    "reserved_id"
                ]
                == r["reserved_id"],
                "ATTEMPT_DRIFT",
            )
            todo.append(r["unit"])
            checks.append(
                dict(
                    key=key,
                    attempts=attempts[key],
                    at=stamp(),
                    reason="READ_ONLY_NO_PAYLOAD_OR_DRIVE_WRITE",
                )
            )
        except Exception as e:
            errors.append([row["source"], key, safe(e)])
    require(
        len(todo) == len(set(map(logical, todo)))
        and not set(map(logical, todo))
        & {k for k, r in after.items() if r["reason"] == "CAPTURED"},
        "DUPLICATE",
    )
    usage = d.about()
    space = (
        max(0, int(usage["limit"]) - int(usage["usage"]) - 500000000)
        if "limit" in usage
        else 2000000000
    )
    cap = budget(todo, {}, space)
    cap["max_http_requests"] = sum(CONFIG["attempts"] - attempts[logical(x)] for x in todo)
    cap["max_download_bytes"] = min(
        cap["max_download_bytes"],
        cap["max_http_requests"] * CONFIG["max_response_bytes"],
    )
    info.update(repair_of=last["run"], original_cutoff=a["cutoff"])
    links = dict(
        checkpoint=last,
        parent_summary=summary,
        scope_hash=before["universe"],
        mask=mask,
        prior_attachments=before["attachments"],
        changed=sorted(changes),
        errors=errors,
        reconciliation=checks,
    )
    files = [
        record(d, sub, n, o)
        for n, o in [
            ("PARENT.json.gz", links),
            ("CALENDARS.json", cal),
            ("EDITIONS.json.gz", history),
            ("RECHECK.json.gz", reread),
            ("SERIES_LEVELS.json.gz", snapshots),
            ("CURRENT_STOCK.json.gz", current),
        ]
    ]
    snap = dict(
        info=info,
        config=CONFIG,
        scope=units,
        universe=sha(encode(units)),
        work=todo,
        budget=cap,
        login={},
        registry_version=before["registry_version"],
        snapshot_id=files[-1]["sha256"],
        attachments=files,
        rules_version="r3-evidenced-repair",
        recorded=stamp(),
        raw_authorized=False,
        drive_space=space,
        pilot_reused=before["pilot_reused"],
        inherited_mask=mask,
        parent=last,
        errors=errors,
    )
    record(d, sub, "BEFORE.json.gz", snap)
    return load(d, sub, "BEFORE.json.gz")
