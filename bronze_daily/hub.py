"""R4. Derive a frozen delta from both hash-pinned R3 reports; single publisher."""

import csv, io, json, zipfile, collections, time
from concurrent.futures import ThreadPoolExecutor
from .access import (
    private,
    require,
    readback,
    one,
    encode,
    sha,
    stamp,
    safe,
    FREE,
    BACK,
    DriveError,
)
from .state import record, load, unique
from .stock import tree, pinned
from .transfer import logical, budget, retry_safe, login, params
from .followup import linked, inventory_diff
from .report import evaluate
from .plan import CONFIG, CONTROL, calendars, gap_fields
from .policy import DOWNLOADS, REPAIRS, PROFILE

LANES = ("TWSE", "TPEx", "MOPS", "TAIFEX", "TDCC", "NDC", FREE, BACK)
PREVIOUS = "1616a2600635dad3b3779b84ce61fcd7be4a4006"
HEAD_HASH = "46694b42bfa8c849038130045c4fc25f79044d2ec85d3e5dd8de1053897d7375"
PINS = {
    "R3_Pending_49958132760.csv": "02c163e4cc13d594e08dbc3c05713a8ffff4a623f1e3e3d02b400952618fa778",
    "R3_Evidence_1616a2600635.zip": "1bb8c7e9d8571e333458854cf3d83c2a19409af6b3d3a14ab97b7ec46c454d3f",
}


def table(b):
    return list(csv.DictReader(io.StringIO(b.decode("utf-8-sig"))))


def terminal(d, base, last, commit):
    stage = last["folder"]
    cp = linked(d, stage, last)
    r = linked(d, stage, last["report"])
    a = r["info"]
    sub = one(d, base, "update-" + last["run"])["id"]
    require(
        a["commit"] == commit
        and a["run"] == last["run"]
        and a["sub"] == sub
        and cp["report"] == last["report"]
        and cp["active"]["phase"] == "DONE"
        and not r["raw_authorized"]
        and one(d, sub, f"job-{a['run']}-{a['attempt']}-{a['job']}")["id"] == stage,
        "PARENT_DRIFT",
    )
    files = {m["name"]: linked(d, stage, m) for m in r["attachments"]}
    before = load(d, sub, "BEFORE.json.gz")
    mask = load(d, sub, "ACCEPTANCE_MASK.json")
    summary = r["summary"]
    require(
        len(files) == len(r["attachments"])
        and summary == files["SUMMARY.json"]
        and summary["before_sha"] == one(d, sub, "BEFORE.json.gz")["sha256Checksum"]
        and sha(encode(before["scope"])) == before["universe"] == mask["universe"]
        and sha(encode(mask)) == summary["acceptance_mask_hash"],
        "PARENT_EVIDENCE",
    )
    return before, mask, files


def evidence(d, p):
    blobs = []
    for n, h in PINS.items():
        b = readback(d, one(d, p, n))
        require(sha(b) == h, "EVIDENCE_DRIFT")
        blobs.append(b)
    tickets = table(blobs[0])
    with zipfile.ZipFile(io.BytesIO(blobs[1])) as z:
        get = lambda name: table(z.read("audit/" + name + ".csv"))
        flags = get("TAIFEX_FLAGS")
        contracts = get("TAIFEX_CONTRACTS")
        quotes = get("PER_BY_DAY")
        weeks = get("TDCC_weeks")
        fields = table(z.read("monitor/official_1456.csv"))
    anomalies = collections.defaultdict(set)
    for row in flags:
        k = tuple(row[a] for a in ("contract", "expiry", "session", "strike", "cp"))
        anomalies[row["dataset"], row["day"]].add(k)
    require(
        len(tickets) == len(set(x["key"] for x in tickets)) == 3972
        and sum(map(len, anomalies.values())) == 1778,
        "TICKET_DRIFT",
    )
    review = collections.Counter((r["來源"], r["日期"]) for r in fields)
    return tickets, anomalies, contracts, quotes, weeks, review


def review_file(d, r):
    from .daily import independent

    if r["reason"] != "CAPTURED":
        return r
    log = []
    # Only read-only transient failures can be retried. Schema and hash conflicts are held.
    for n in range(REPAIRS + 1):
        try:
            return dict(independent(d, r), validation_errors=log)
        except Exception as exc:
            code = safe(exc)
            log.append(dict(at=stamp(), code=code, stage="B10", repair=n))
            if n == REPAIRS or not (
                isinstance(exc, (TimeoutError, ConnectionError))
                or isinstance(exc, DriveError)
                and exc.code in (408, 429, 500, 502, 503, 504)
            ):
                break
            time.sleep(2 ** min(n, 4))
    return dict(
        r, reason="AFTER_" + code, independent_readback=False, validation_errors=log
    )


def recheck(d, rows):
    with ThreadPoolExecutor(10) as pool:
        return {r["key"]: r for r in pool.map(lambda x: review_file(d, x), rows)}


def verify_prior(d, journal, files, key, r, ledger, current):
    matches = [i for i, m in current.items() if key[:16] in m["name"]]
    names = sorted(n for n in files if n.startswith(key + "-"))
    proof = dict(
        key=key,
        reason=r["reason"],
        at=stamp(),
        entries=len(names),
        matches=matches,
        decision="HOLD",
    )
    try:
        require(not matches, "POSSIBLE_COPY")
        require(
            r["reason"] in ("CONNECT_FAILED", "TRANSIENT", "TRANSPORT_UNCERTAIN"),
            "NO_REPLAY_UNCERTAIN_WRITE",
        )
        count = r["lifetime_attempt"]
        require(
            count < DOWNLOADS
            and len(names) == 2 * count
            and len(ledger) == count
            and (r.get("next_retry_at") or "") <= stamp(),
            "RETRY_GATE",
        )
        for i, item in enumerate(
            sorted(ledger, key=lambda x: x["lifetime_attempt"]), 1
        ):
            stem = key + "-" + str(i)
            intent = json.loads(readback(d, files[stem + ".intent"]))
            receipt = json.loads(readback(d, files[stem + ".receipt"]))
            require(
                item == receipt
                and receipt["lifetime_attempt"] == i
                and logical(item["unit"]) == key == intent["key"]
                and intent["reserved_id"] == item["reserved_id"]
                and receipt["reason"] != "CAPTURED",
                "JOURNAL_DRIFT",
            )
            if item.get("file"):
                meta = private(d.get(item["file"]))
                require(
                    item["reason"] == "TRANSIENT"
                    and item["file"] == item["reserved_id"]
                    and item["isolation"]
                    == item["folder"]
                    == meta["parents"][0]
                    != item["parent"]
                    and item["http"] == 525
                    and sha(readback(d, meta)) == item["sha256"]
                    and item["bytes"] == 16,
                    "NON_ERROR_PAYLOAD",
                )
            elif item["reason"] == "TRANSPORT_UNCERTAIN":
                require(retry_safe(d, item, item["unit"]), "TIMEOUT_UNPROVEN")
            else:
                try:
                    d.get(item["reserved_id"])
                except DriveError as exc:
                    require(exc.code == 404, "LOOKUP_UNCERTAIN")
                else:
                    raise ValueError("POSSIBLE_COPY")
        require(
            receipt == r and not any(key[:16] in n for n in unique(d, r["parent"])),
            "PREEXISTING",
        )
        proof.update(decision="RESUME_PUBLIC_GET", attempts=count, last=sha(encode(r)))
    except Exception as exc:
        proof.update(block=safe(exc))
    return proof


def classify(row, capability=None):
    if row["status"] == "VERIFIED_ORIGINAL":
        return "VERIFIED"
    if row["status"] == "NOT_APPLICABLE":
        return "EXCLUDED"
    if row["status"] in ("CONFLICT", "INVALID") or row.get("price_flags", 0):
        return "QUALITY"
    if (
        row["status"] in ("BLOCKED", "POLICY_SKIPPED", "DEFERRED")
        or row["reason"]
        in (
            "UNRESOLVED_INVENTORY",
            "HISTORICAL_SNAPSHOT_UNAVAILABLE",
            "MIXED_PRODUCT_REVIEW",
        )
        or row["source"] == BACK
        and capability != "ELIGIBLE"
        and not row["observed"]
    ):
        return "BLOCKED"
    if row["status"] == "MISSING":
        return "MISSING"
    return "INSUFFICIENT"


def preflight(d, p, base, last):
    require(last["sha256"] == HEAD_HASH and last["status"] == "FINISHED", "NEWER_HEAD")
    be, mask, files = terminal(d, base, last, PREVIOUS)
    refs = {r["name"]: r for r in be["attachments"]}
    src = be["info"]["sub"]
    prior = linked(d, src, refs["PARENT.json.gz"])["checkpoint"]
    from .followup import PARENT

    old, _, first = terminal(d, base, prior, PARENT)
    old_stock = linked(
        d,
        old["info"]["sub"],
        next(x for x in old["attachments"] if x["name"] == "CURRENT_STOCK.json.gz"),
    )
    stock = linked(d, src, refs["CURRENT_STOCK.json.gz"])
    after = {**first["AFTER.json.gz"], **files["AFTER.json.gz"]}
    history = first["REQUESTS.json.gz"] + files["REQUESTS.json.gz"]
    require(
        len(history) == 568
        and len(after) == 520
        and all(k == logical(r["unit"]) for k, r in after.items()),
        "CARRY_DRIFT",
    )
    units = evaluate(be, mask, after)[1]
    pending, flags, contracts, quotes, weeks, review = evidence(d, p)
    bykey = {logical(x): x for x in units}
    require(
        len(bykey) == len(units) == 4014
        and {r["key"] for r in pending}
        == {k for k, x in bykey.items() if x["status"] != "NOT_APPLICABLE"},
        "MISSING_TICKET",
    )
    for r in pending:
        x = bykey[r["key"]]
        if x["source"] == "MOPS" and r["分表或範圍"] == "0":
            r["分表或範圍"] = ""
        require(
            params(x) == [r[a] for a in ("來源", "資料集", "資料期", "分表或範圍")]
            and r["補正後"] == x["status"],
            "PENDING_MISMATCH",
        )
        x["next_action"] = r["後續條件"]
        if x["source"] == "TAIFEX":
            x["price_flags"] = len(flags.get((x["dataset"], x["period"]), ()))
        if x["dataset"] in ("prices", "prices_indices"):
            x["field_reviews"] = review[x["source"], x["period"]]
    return (
        be,
        mask,
        stock,
        old_stock["pilots"],
        after,
        history,
        units,
        contracts,
        quotes,
        weeks,
    )


def free_gate(required=None, official=(), backer=()):
    state, delta = gap_fields(required, official, backer)
    return dict(
        state=state,
        difference=delta,
        rule="same issuer, date, session, unit, field and published vintage",
        auto_purchase=False,
    )


def plan_repair(d, root, p, base, sub, info, last):
    be, mask, prior, pilots, after, history, units, contracts, quotes, weeks = (
        preflight(d, p, base, last)
    )
    current, errors = tree(d, root, {}, info["cutoff"][:10])
    for i, v in pilots.items():
        current[i] = dict(private(d.get(i)), source=v["source"], month=v["period"][:7])
    protected = {
        k: dict(r, recheck_only=True)
        for k, r in after.items()
        if r["reason"] == "CAPTURED"
    }
    require(
        len(protected) == 515
        and len(set(r["file"] for r in protected.values())) == 515
        and all(r["independent_readback"] for r in protected.values()),
        "PROTECTED_DRIFT",
    )
    changed = inventory_diff(
        dict(files=prior),
        current,
        {k: dict(r, version=r["verified_version"]) for k, r in protected.items()},
    )
    # A metadata-only revision can be accepted only after comparison of the same physical object.
    rechecked = recheck(d, protected.values())
    for k, r in rechecked.items():
        if not r["independent_readback"]:
            errors.append([k, r["reason"]])
    refreshed = {
        k: dict(r, version=r["verified_version"])
        for k, r in rechecked.items()
        if r["independent_readback"]
    }
    dirty = inventory_diff(dict(files=prior), current, refreshed)
    for k in protected.keys() - refreshed.keys():
        dirty.add((protected[k]["unit"]["source"], protected[k]["unit"]["period"][:7]))
    dirty.update((e[0], e[1]) for e in errors if len(e) > 2 and e[0] in LANES)
    for e in errors:
        if e[0] == "COLLISION":
            m = current[e[1]]
            dirty.add((m["source"], m["month"]))
    auth = login()
    calendar = calendars(pinned(d, p, CONTROL), info["cutoff"], True)
    from .evidence import schedule

    observed = {
        (x["source"], x["dataset"], x["period"]): x.get("refs") or [x.get("file")]
        for x in units
        if x["observed"]
    }
    rolling, new = schedule(calendar, observed, set())
    scope_keys = {logical(u) for u in units}
    delta = [x for x in rolling if logical(x) not in scope_keys]
    units.extend(delta)
    journal = one(d, base, "requests")["id"]
    files = unique(d, journal)
    todo = []
    checks = []
    process = {}
    owners = {}
    bykey = {logical(x): x for x in units}
    for k, r in after.items():
        if k in protected:
            continue
        x = bykey[k]
        c = verify_prior(
            d, journal, files, k, r, [a for a in history if a["key"] == k], current
        )
        checks.append(c)
        if (
            c["decision"] == "RESUME_PUBLIC_GET"
            and ("TPEx", x["period"][:7]) not in dirty
        ):
            todo.append(r["unit"])
            x.update(status="MISSING", reason="CONFIRMED_MISSING_PUBLIC_GET")
        else:
            errors.append([k, c.get("block", "INVENTORY_DRIFT")])
    for x in units:
        k = logical(x)
        s = x["source"]
        t = x["period"]
        ds = x["dataset"]
        if (s, t[:7]) in dirty:
            x.update(status="BLOCKED", reason="INVENTORY_DRIFT")
        elif (
            s == "TPEx"
            and ds in ("prices", "institutional")
            and t in calendar["TPEx"]
            and not x["observed"]
            and x["reason"] == "WARRANT_FILTER_REQUIRED"
        ):
            scoped = dict(
                x,
                scope="EW" if ds == "institutional" else "EW_EX_FIXED",
                request_as_of=info["cutoff"][:10],
                request_period=t,
                data_period=t,
                container_date=t[:7],
                calendar_evidence=calendar["evidence"],
            )
            key = logical(scoped)
            require(key not in owners, "ALIAS_DRIFT")
            if not any(key[:16] in m["name"] for m in current.values()) and not any(
                n.startswith(key + "-") for n in files
            ):
                owners[key] = k
                todo.append(scoped)
                x.update(status="MISSING", reason="OFFICIAL_EW_PARTITION_MISSING")
            else:
                x.update(status="BLOCKED", reason="PARTITION_RECONCILE")
        process[k] = classify(x, mask["capabilities"].get(ds))
    todo.extend(
        x
        for x in new
        if logical(x) not in scope_keys
        and x["source"] in ("TWSE", "TPEx", "TAIFEX")
        and (x["source"], x["period"][:7]) not in dirty
    )
    require(
        len(set(map(logical, todo))) == len(todo)
        and not set(map(logical, todo)) & set(protected),
        "REPEAT",
    )
    usage = d.about()
    space = (
        max(0, int(usage["limit"]) - int(usage["usage"]) - 500000000)
        if "limit" in usage
        else 2000000000
    )
    cap = budget(todo, auth, space)
    cap["max_http_requests"] -= sum(
        after[logical(x)]["lifetime_attempt"] for x in todo if logical(x) in after
    )
    info.update(repair_of=last["run"], original_cutoff=be["info"]["original_cutoff"])
    links = dict(
        checkpoint=last,
        pins=PINS,
        history=history,
        observed_stock_delta=sorted(changed),
        unresolved=sorted(dirty),
        checks=checks,
    )
    facts = dict(
        contracts=contracts,
        tdcc=weeks,
        valuation=quotes,
        free=free_gate(),
        scope="observations only",
    )
    files = [
        record(d, sub, n, v)
        for n, v in [
            ("PARENT.json.gz", links),
            ("CALENDARS.json", calendar),
            ("RECHECK.json.gz", rechecked),
            ("CONTROL.json.gz", facts),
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
        login=auth,
        registry_version=be["registry_version"],
        snapshot_id=files[-1]["sha256"],
        attachments=files,
        rules_version=PROFILE,
        recorded=stamp(),
        raw_authorized=False,
        drive_space=space,
        pilot_reused=be["pilot_reused"],
        inherited_mask=mask,
        parent=last,
        errors=errors,
        owners=owners,
        classification=process,
        delta=list(map(logical, delta)),
    )
    record(d, sub, "BEFORE.json.gz", snap)
    return load(d, sub, "BEFORE.json.gz")
