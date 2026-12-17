"""Derive receipts from observed file keys. Never infer a census from the response."""

import os, json, io, zipfile, collections
from .access import private, require, sha, encode, stamp, readback, safe, BACK, FREE
from .transfer import logical, params, can_recover
from .adapters import validate
from .policy import REPAIRS, DOWNLOADS, PROFILE
from .plan import CONFIG, version_action
from .hub import LANES
from .followup import linked


def resources(budget, results, queues, backlog):
    mem = None
    try:
        with open("/proc/meminfo") as f:
            mem = next(int(r.split()[1]) for r in f if r.startswith("MemAvailable:"))
    except (OSError, StopIteration):
        pass
    cpu = os.getloadavg()[0] / max(1, os.cpu_count() or 1)
    recent = list(results.values())[-25:]
    failure = sum(r["reason"] != "CAPTURED" for r in recent) / max(1, len(recent))
    available = budget["max_download_bytes"] - budget["bytes"]
    services = sum(bool(q) for q in queues.values())
    limits = {
        "cpu": cpu > 1.25,
        "memory": mem is None or mem < 850000,
        "storage": available < 4 * CONFIG["max_response_bytes"],
        "backlog": backlog >= 20,
        "error": failure >= 0.10,
        "quota": budget["max_http_requests"] - budget["attempted"] < 5,
    }
    n = max(
        1,
        min(
            services,
            CONFIG["source_threads"],
            1 if any(limits.values()) else CONFIG["source_threads"],
        ),
    )
    return dict(
        at=stamp(),
        workers=n,
        throttles=[k for k, v in limits.items() if v],
        services=services,
        cpu=round(cpu, 3),
        memory_kb=mem,
        storage_budget=available,
        fail_rate=failure,
        backlog=backlog,
    )


def resumable(results, info, auth):
    now = stamp()
    for key, r in list(results.items()):
        if r["reason"] not in (
            "DEFERRED_QUOTA",
            "AUTH_INVALID",
            "ENTITLEMENT_INACTIVE",
            "IP_BANNED",
        ):
            continue
        if (r.get("next_retry_at") or "") > now:
            continue
        s = r["unit"]["source"]
        a = auth.get(s, {})
        if (
            s in (FREE, BACK)
            and r["reason"] in ("DEFERRED_QUOTA", "AUTH_INVALID")
            and a.get("state") == "PENDING_CAPABILITY_CHECK"
            and a.get("limit", 0) - a.get("used", 0) > 5
        ):
            info.setdefault("recovery", {})[key] = dict(
                type="QUOTA_RESTORED"
                if r["reason"] == "DEFERRED_QUOTA"
                else "AUTH_RESTORED",
                key=key,
                verified=True,
                previous=sha(encode(r)),
                proof_sha=sha(encode(a)),
                at=a["checked"],
            )
        if can_recover(r, now, info.get("recovery", {}).get(key)):
            del results[key]


def scoped_recheck(d, r, v):
    # Cross-reference only. Valuation and EW quote populations need not coincide.
    m = private(d.get(v["official"]))
    b = readback(d, m)
    require(sha(b) == v["official_sha"], "CROSS_REFERENCE_DRIFT")
    if v["member"]:
        with zipfile.ZipFile(io.BytesIO(b)) as z:
            require(
                z.namelist().count(v["member"]) == 1
                and z.getinfo(v["member"]).file_size < 30000000,
                "ZIP_MEMBER",
            )
            b = z.read(v["member"])
    x = r["unit"]

    def names(k, data):
        h = validate("TPEx", k, x["period"], data)["fields"]
        doc = json.loads(data)
        rows = next(
            y["data"] for y in doc.get("tables") or [doc] if y.get("fields") == h
        )
        a = 1 if h[0].strip() in ("排名", "排行") else 0
        items = {str(row[a]).strip(): str(row[a + 1]).strip() for row in rows}
        require(len(items) == len(rows), "SECURITY_DUPLICATE")
        return items

    candidate = names("valuation", b)
    raw = readback(d, private(d.get(r["file"])))
    require(sha(raw) == r["sha256"], "CROSS_FILE_DRIFT")
    actual = names(x["dataset"], raw)
    shared = candidate.keys() & actual.keys()
    return dict(
        comparison="VALUATION_ONLY",
        reference=v["official_sha"],
        actual=len(actual),
        reference_count=len(candidate),
        intersection=len(shared),
        name_match=sum(candidate[k] == actual[k] for k in shared),
        candidate_only=len(candidate.keys() - actual.keys()),
        actual_only=len(actual.keys() - candidate.keys()),
        complete_universe=False,
    )


def publication(d, sub, before, info, mask, results, ledger, summary, rows):
    byname = {m["name"]: m for m in before["attachments"]}
    prior = linked(d, sub, byname["PARENT.json.gz"])
    controls = linked(d, sub, byname["CONTROL.json.gz"])
    refs = {v["day"]: v for v in controls["valuation"] if v["source"] == "TPEx"}
    owner = before["owners"]
    detail = collections.defaultdict(list)
    journal = set()
    for r in prior["history"] + ledger:
        key = r["key"]
        n = r["lifetime_attempt"]
        require(
            (key, n) not in journal
            and key == logical(r["unit"])
            and 0 < r.get("incident_attempt", n) <= DOWNLOADS,
            "DUPLICATE_RESERVATION",
        )
        journal.add((key, n))
        detail[owner.get(key, key)].append(r)
    post = {owner.get(k, k): r for k, r in results.items()}
    require(len(post) == len(results), "OWNER_DUPLICATE")
    entries = []
    validation = {}
    repairs = {}
    register = {}
    source = collections.defaultdict(list)
    counts = collections.defaultdict(collections.Counter)
    for x in before["scope"]:
        k = logical(x)
        s, ds, t, part = params(x)
        r = post.get(k)
        trail = sorted(detail[k], key=lambda a: a["lifetime_attempt"])
        c = counts[s, ds]
        state = before["classification"][k]
        outcome = state
        reason = x["reason"]
        stage = "CARRY"
        request_key = k
        proof = dict(
            historical_universe=False,
            price_flags=x.get("price_flags", 0),
            field_review=x.get("field_reviews", 0),
            evidence=len(x["refs"]),
            prior_file=x.get("file"),
        )
        if r:
            request_key = r["key"]
            require(
                request_key == logical(r["unit"])
                and owner.get(request_key, request_key) == k,
                "TASK_MAPPING",
            )
            reason = r["reason"]
            if reason == "CAPTURED":
                require(
                    r["independent_readback"]
                    and any(
                        a.get("file") == r["file"]
                        and a["key"] == request_key
                        and a["sha256"] == r["sha256"]
                        and a["reason"] == "CAPTURED"
                        for a in trail
                    ),
                    "NO_RECEIPT",
                )
                require(r["file"] not in register, "FILE_DUPLICATE")
                proof.update(r["proof"], validated=True)
                action = version_action(
                    [x["sha256"]] if x.get("sha256") else [],
                    r["sha256"],
                    r["unit"].get("revision"),
                )
                stage = "REUSED" if r.get("recheck_only") else "FILE_VERIFIED"
                register[r["file"]] = dict(
                    task_key=k,
                    request_key=request_key,
                    scope=r["unit"]["scope"],
                    parent=r["folder"],
                    sha256=r["sha256"],
                    bytes=r["bytes"],
                    version=r["verified_version"],
                    stage=stage,
                    revision=action,
                )
                if request_key in owner:
                    try:
                        proof["cross"] = scoped_recheck(d, r, refs[t])
                    except Exception as exc:
                        proof["cross_error"] = safe(exc)
                if stage == "FILE_VERIFIED":
                    outcome = "INSUFFICIENT"
                    reason = (
                        "PARTITION_ONLY_PENDING_IDENTITY"
                        if request_key in owner
                        else "CAPTURED_UNIVERSE_PENDING"
                    )
                if action == "CONFLICT":
                    outcome = "QUALITY"
                    reason = "REVISION_UNPROVEN"
                if x.get("price_flags"):
                    outcome = "QUALITY"
                    reason = "INCOMPLETE_OHLC_POSITIVE_VOLUME"
            else:
                stage = "HOLD"
                outcome = (
                    "QUALITY"
                    if reason.startswith(("INVALID_", "AFTER_"))
                    else "BLOCKED"
                )
        if state == "EXCLUDED":
            continue
        if state == "QUALITY" and not r:
            reason = "INCOMPLETE_OHLC_POSITIVE_VOLUME"
        if state == "BLOCKED" and s == BACK:
            reason = mask["capabilities"].get(ds, "NO_MODE_EVIDENCE")
        if s == FREE:
            reason = "NO_PROVEN_FIELD_DIFFERENCE"
        next_action = (
            "VERIFY_HISTORICAL_IDENTITY_FIELDS_AND_SESSION"
            if stage == "FILE_VERIFIED"
            else x.get("next_action", "NEED_RULES_AND_PROVENANCE")
        )
        if outcome == "QUALITY":
            next_action = "VERIFY_SESSION_SPREAD_AND_SOURCE_VERSIONS_NO_IMPUTATION"
        if reason.startswith(("RECONCILE_", "UNKNOWN_RECONCILE")):
            next_action = "RECONCILE_ONLY"
        errors = [
            dict(
                key=a["key"],
                at=a["at"],
                run=a["run"],
                incident=a.get("generation", 1),
                attempt=a["lifetime_attempt"],
                code=a["reason"],
                http=a.get("http"),
                cause=a.get("detail", a.get("cause")),
                receipt_sha=sha(encode(a)),
            )
            for a in trail
            if a["reason"] != "CAPTURED"
        ]
        reads = (r or {}).get("validation_errors", [])
        actions = []
        if request_key in owner:
            actions.append("EXCHANGE_SCOPE_FILTER")
        if k in {a["key"] for a in prior["checks"]}:
            actions.append("RECONCILE_EXISTING_JOURNAL")
        read_retries = (
            len(reads)
            if stage in ("REUSED", "FILE_VERIFIED")
            else max(0, len(reads) - 1)
        )
        repairs_log = dict(validation=read_retries, source=len(actions))
        require(read_retries <= REPAIRS, "VALIDATION_BUDGET")
        require(len(actions) <= REPAIRS, "REPAIR_BUDGET")
        repairs[k] = dict(
            before=x["reason"],
            prior_errors=errors,
            read_errors=reads,
            methods=actions,
            by_incident=repairs_log,
            repair_count=len(actions) + read_retries,
            attempts=len(trail),
            validated=stage in ("REUSED", "FILE_VERIFIED"),
            next_action=next_action,
            final=reason,
        )
        validation[k] = proof
        entry = dict(
            key=k,
            request_key=request_key,
            source=s,
            dataset=ds,
            period=t,
            scope=part,
            before=state,
            after=outcome,
            reason=reason,
            stage=stage,
            attempts=len(trail),
            repairs=len(actions) + read_retries,
            next_action=next_action,
        )
        entries.append(entry)
        source[s].append(k)
        c[outcome] += 1
        c[stage] += 1
        c["retained"] += int(x["observed"])
    require(
        len(entries)
        == len(validation)
        == len(repairs)
        == len(set(e["key"] for e in entries))
        and len(entries) >= 3972,
        "LANE_COUNT",
    )
    by_ds = collections.defaultdict(set)
    for e in entries:
        by_ds[e["source"], e["dataset"]].add(e["key"])
    for row in rows:
        c = counts[row["source"], row["dataset"]]
        after = row["phase"] == "AFTER"
        row.update(
            reused_observations=c["retained"],
            reused_files=c["REUSED"] if after else 0,
            restored_files=c["FILE_VERIFIED"] if after else 0,
            failed_files=c["HOLD"] if after else 0,
        )
        for label in ("MISSING", "QUALITY", "INSUFFICIENT", "BLOCKED", "VERIFIED"):
            row["review_" + label.lower()] = (
                c[label]
                if after
                else sum(
                    1
                    for k in source[row["source"]]
                    if before["classification"][k] == label
                    and k in by_ds[row["source"], row["dataset"]]
                )
            )
    docs = {
        f"B{i:02d}_{s}.json.gz": [e for e in entries if e["source"] == s]
        for i, s in enumerate(LANES, 1)
    }
    docs.update(
        {
            "B09.json.gz": repairs,
            "B10.json.gz": validation,
            "REGISTER.json.gz": register,
        }
    )
    summary.update(
        classification_before=collections.Counter(e["before"] for e in entries),
        classification_after=collections.Counter(e["after"] for e in entries),
        stages=collections.Counter(e["stage"] for e in entries),
        carried=3972,
        added_slots=len(before["delta"]),
        lineage=before["parent"]["sha256"],
        unresolved_keys=len(entries),
        profile=PROFILE,
        free_difference=controls["free"],
        blocked=before["errors"],
    )
    return docs, entries
