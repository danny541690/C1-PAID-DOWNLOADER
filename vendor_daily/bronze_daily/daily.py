"""Collector for approved, published gaps only. No legacy updates, no conversion methods."""

import datetime as dt, sys, os, json, collections, re, time
from .access import (
    BACK,
    FREE,
    Drive,
    DriveError,
    TZ,
    one,
    locate,
    sha,
    put,
    require,
    readback,
    private,
    account,
    identity,
    encode,
    stamp,
    safe,
)
from .report import summarize
from .pilot import Journal, folder
from .catalog import catalog
from .adapters import SETS, validate

SOURCES = tuple(dict.fromkeys(s for s, k, f in catalog()))
RULES = {(s, k): f for s, k, f in catalog()}


def check_unit(row, today):
    s, k, d, scope = [row[q] for q in ("source", "dataset", "period", "scope")]
    require(all(isinstance(x, str) for x in (s, k, d, scope)), "UNIT_TYPE")
    if s == FREE:
        require(
            re.fullmatch("price_[1-9][0-9]{3}", k) and row.get("official_gap") is True,
            "NOT_FREE_GAP",
        )
        require(0 < row.get("daily_gap_count", 0), "MASS_GAP")
        rule = "TRADING_DAY"
    else:
        rule = RULES.get((s, k))
    require(rule and rule not in ("CATALOG_ONLY", "FORM_ALIAS"), "NO_ROUTE")
    require(row["state"] in ("VERIFIED", "PUBLISHED_GAP", "REUSE_PILOT"), "UNCONFIRMED")
    require(
        row["legacy_checked"] is True and row["version_checked"] is True,
        "PENDING_INDEX",
    )
    require(dt.date.fromisoformat(row["published"]) <= today, "NOT_RELEASED")
    require(re.fullmatch(r"[a-f0-9]{64}", row["publication_sha256"]), "NO_PROOF")
    require(
        re.fullmatch(r"20\d\d(?:-\d\d(?:-\d\d(?:~20\d\d-\d\d-\d\d)?)?|[1-4])?", d),
        "PERIOD",
    )
    end = d.split("~")[-1]
    if len(end) == 10:
        require("2026-10-01" <= d[:10] <= end <= str(today), "DAY_RANGE")
    elif len(end) == 7:
        require("2026-09" <= end < str(today)[:7] and 1 <= int(end[-2:]) <= 12, "MONTH")
    elif len(end) == 5:
        require(
            rule == "FILING_BY_COMPANY"
            and "20263" <= end
            and end[:4] + "-" + str(int(end[4]) * 3).zfill(2) < str(today)[:7],
            "QUARTER",
        )
    else:
        require(rule == "ANNUAL_ARCHIVE" and 2026 <= int(end) < today.year, "YEAR")
    if rule == "OBSERVED_SNAPSHOT":
        require(d == str(today), "SNAPSHOT_IS_NOT_HISTORY")
    if rule in ("TRADING_DAY", "FUTURES_SESSION"):
        require(row["market_open"] is True, "CLOSED")
    return (s, k, d, scope)


def admission(record, day):
    require(record["raw"] == "HOLD" and record["as_of"] == str(day), "STALE_ADMISSION")
    require(record["history_count"] >= 0, "BAD_INDEX")
    for k in ("archive", "replay", "oauth", "isolation"):
        require(record.get(k) is True, "GATE_" + k.upper())
    allowed = set()
    seen = set()
    for row in record["units"]:
        t = (row["source"], row["dataset"], row["period"], row["scope"])
        require(t not in seen, "DUPLICATE_PLAN")
        seen.add(t)
        if t[0] == FREE:
            allowed.add(t[1])
        require(t[0] in SOURCES and isinstance(row.get("target_period"), str), "SCOPE")
    return record["units"]


def existing(d, row, task, root):
    f = private(d.get(row["file"]))
    require(
        f["sha256Checksum"] == row["sha256"] and int(f["size"]) == row["bytes"],
        "SOURCE_DRIFT",
    )
    m = f
    names = []
    for _ in range(7):
        require(len(m["parents"]) == 1, "ANCESTRY")
        if m["parents"][0] in (root, task):
            break
        m = private(d.get(m["parents"][0]))
        names.append(m["name"])
    else:
        raise ValueError("ANCESTRY")
    require(row["source"] in names, "TIER_MISMATCH")
    if row["state"] == "VERIFIED":
        require(
            m["parents"] == [root] and len(names) >= 3 and names[-2] == row["source"],
            "BAD_SOURCE_PATH",
        )
    else:
        require(
            m["parents"] == [task]
            and names == [row["source"], "PILOT-" + row["container_date"]]
            and row["folder"] == f["parents"][0],
            "PILOT_PATH",
        )
    return f


def collect_unit(d, journal, row, today, task, root, remaining):
    s, k, date, scope = check_unit(row, today)
    req = (s, k, date, scope)
    if row["state"] in ("VERIFIED", "REUSE_PILOT"):
        f = existing(d, row, task, root)
        if row["state"] == "VERIFIED":
            return dict(
                status="EXISTING",
                file=f["id"],
                sha256=f["sha256Checksum"],
                bytes=int(f["size"]),
                calls=0,
            )
        b = readback(d, f)
        evidence = dict(
            validate(
                s,
                k,
                row.get("request_as_of", date) if s in ("NDC", "TDCC") else date,
                b,
                scope,
            ),
            file=f["id"],
            calls=0,
            sha256=sha(b),
            bytes=len(b),
            state="STRUCTURE_OK",
        )
    else:
        require(remaining >= CONFIG["attempts"], "BUDGET")
        evidence = journal.work(req)
        if evidence["state"] != "STRUCTURE_OK":
            return dict(evidence, status="REVIEW")
        b = readback(d, d.get(evidence["file"]))
    period = evidence["period"]
    require(period == row["target_period"], "UNEXPECTED_PERIOD")
    ym = period[:7]
    if len(period) == 5:
        ym = period[:4] + "-" + str(int(period[-1]) * 3).zfill(2)
    if len(period) == 4:
        ym = period + "-12"
    check = dt.date.fromisoformat(ym + "-01")
    require("2026-09" <= ym <= str(today)[:7], "OUT_OF_RANGE")
    p = root
    for comp in (ym[:4], s, ym):
        p = folder(d, p, comp)
    ext = {"MOPS": "html", "NDC": "zip", "TAIFEX": "csv"}.get(s, "json")
    if b.startswith(b"PK"):
        ext = "zip"
    if b.lstrip().startswith((b"[", b"{")):
        ext = "json"
    prefix = (
        "D1_" + k + "_" + period + ("_" + sha(scope.encode()) if scope else "") + "_"
    )
    name = prefix + sha(b) + "." + ext
    files = [m for m in d.children(p) if m["name"].startswith(prefix)]
    require(
        not files or len(files) == 1 and files[0]["name"] == name, "PERIOD_CONFLICT"
    )
    fid = put(d, p, name, b, "application/octet-stream")
    return dict(
        evidence,
        status="EXISTING" if files else "NEW",
        file=fid,
        origin=evidence["file"],
        folder=p,
    )


from .stock import scan_after_seed, pack, unpack
from .state import Lease, unique, load, record
from .transfer import Transport, eligibility, logical, admissible
from .plan import CONFIG
from .evidence import freeze
from .report import render, table
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import gzip, io, zipfile, threading


def may_continue(seq, hours, idle):
    return (
        seq < CONFIG["max_jobs"]
        and hours < CONFIG["max_hours"]
        and idle < CONFIG["idle_rounds"]
    )


def independent(d, result):
    """A monotone Drive metadata revision triggers a fresh, fenced byte comparison.
    Never accept a different ID, name, path, modified time, content, or logical key.
    """
    fid = result["file"]
    u = result["unit"]
    m = private(d.get(fid))
    ext = {"TAIFEX": "csv", "MOPS": "html"}.get(u["source"], "json")
    expected = (
        f"R3_{u['dataset']}_{u['period']}_{logical(u)[:16]}_{result['sha256']}.{ext}"
    )
    props = m.get("appProperties") or {}
    require(
        m["id"] == fid == result["reserved_id"]
        and result["key"] == logical(u)
        and m["name"] == expected
        and m["parents"] == [result["folder"]] == [result["parent"]]
        and m["sha256Checksum"] == result["sha256"]
        and int(m["size"]) == result["bytes"]
        and int(m["version"]) >= int(result["version"])
        and m["modifiedTime"] == result.get("stored_at", m["modifiedTime"])
        and props.get("key") == result["key"]
        and props.get("sha") == result["sha256"]
        and props.get("reason") == "CAPTURED",
        "AFTER_DRIFT",
    )
    b = readback(d, m)
    proof = admissible(b, u)
    require(proof == result["proof"], "AFTER_SCHEMA")
    end = private(d.get(fid))
    require(
        all(
            end[f] == m[f]
            for f in (
                "id",
                "name",
                "parents",
                "size",
                "sha256Checksum",
                "version",
                "modifiedTime",
                "appProperties",
            )
        ),
        "UNSTABLE_REVISION",
    )
    return dict(
        result,
        independent_readback=True,
        post_read_at=stamp(),
        verified_version=m["version"],
        revision_check="REVALIDATED_IDENTICAL_CONTENT"
        if str(m["version"]) != str(result["version"])
        else "SAME_VERSION",
    )


def issue_all(lease, stage, info, before, transport, results, mask, deadline):
    d = lease.d
    tasks = before["work"]
    new = 0

    changes = []

    def attempt(x):
        if x.get("scope") in ("EW", "EW_EX_FIXED"):
            # Stop bad schemas at the first example; no blind bulk requests.
            bad = next(
                (
                    v
                    for v in results.copy().values()
                    if v["unit"].get("scope") == x["scope"]
                    and v["reason"].startswith(
                        ("INVALID_", "HTTP_403", "FALSE_SUCCESS", "PROBE_HOLD")
                    )
                ),
                None,
            )
            if bad:
                return dict(
                    reason="PROBE_HOLD", unit=x, key=logical(x), bytes=0, sent=False
                )

        # Unknown Drive writes are not HTTP retry authorization.
        try:
            return transport.issue(x)
        except Exception as e:
            return dict(
                reason="RECONCILE_" + safe(e),
                unit=x,
                key=logical(x),
                bytes=0,
                sent=None,
            )

    def checkpoint():
        lease.check()
        record(
            d,
            stage,
            f"cp-{new:06}.json.gz",
            dict(
                info=info,
                at=stamp(),
                results=results,
                hub=changes,
                budget=transport.b,
                halt={str(k): v for k, v in transport.halt.items()},
            ),
        )

    if not mask:
        capabilities = {}
        seen = set()
        for x in tasks:
            if x["source"] != BACK or x["dataset"] in seen:
                continue
            k = x["dataset"]
            seen.add(k)
            state = before["login"][BACK]["state"]
            if state == "PENDING_CAPABILITY_CHECK":
                r = results.get(logical(x)) or attempt(x)
                results[logical(x)] = r
                new += 1
                reason = r["reason"]
            else:
                reason = state
            capabilities[k] = eligibility(state, reason)
        for row in before["scope"]:
            if row["source"] == BACK:
                capabilities.setdefault(
                    row["dataset"],
                    "DATASET_UNSUPPORTED"
                    if row["policy"] != "CONDITIONAL"
                    else "CAPABILITY_NOT_TESTED_NO_REQUEST_NEEDED",
                )
        mask = dict(
            update_id=info["update_id"],
            universe=before["universe"],
            capabilities=capabilities,
            at=stamp(),
            primary=sorted(set(SOURCES) - {FREE, BACK}),
            free="ONLY_PROVEN_FIELD_GAPS",
            raw_authorized=False,
        )
        record(d, info["sub"], "ACCEPTANCE_MASK.json", mask)
        mask = load(d, info["sub"], "ACCEPTANCE_MASK.json")
        checkpoint()
    require(mask["universe"] == before["universe"], "MASK_DRIFT")
    from .lanes import resumable, resources

    resumable(results, info, transport.auth)
    queues = collections.defaultdict(collections.deque)
    for x in tasks:
        s = x["source"]
        if logical(x) in results:
            continue
        if s == BACK and mask["capabilities"].get(x["dataset"]) != "ELIGIBLE":
            continue
        queues["FinMind" if s in (FREE, BACK) else s].append(x)
    pending = {}
    last = new
    clock = time.monotonic()
    with ThreadPoolExecutor(CONFIG["source_threads"]) as pool:
        while pending or any(queues.values()):
            capacity = resources(transport.b, results, queues, new - last)
            if not changes or any(
                capacity[k] != changes[-1][k]
                for k in ("workers", "throttles", "services")
            ):
                changes.append(capacity)
            if time.monotonic() < deadline:
                for s, q in queues.items():
                    if (
                        q
                        and s not in pending.values()
                        and len(pending) < capacity["workers"]
                        and new - last + len(pending) < CONFIG["checkpoint_count"]
                    ):
                        pending[pool.submit(attempt, q.popleft())] = s
            if not pending:
                if time.monotonic() >= deadline:
                    break
                checkpoint()
                last = new
                clock = time.monotonic()
                continue
            done, _ = wait(pending, timeout=3, return_when=FIRST_COMPLETED)
            for f in done:
                pending.pop(f)
                r = f.result()
                results[r["key"]] = r
                new += 1
            if (
                new - last >= CONFIG["checkpoint_count"]
                or time.monotonic() - clock >= CONFIG["checkpoint_seconds"]
                and new > last
            ):
                checkpoint()
                last = new
                clock = time.monotonic()
    if last != new:
        checkpoint()
    if changes:
        record(d, stage, "B00.json.gz", changes)
    return sum(map(len, queues.values())), mask


def gather(d, base, info, keys=None):
    files = unique(d, one(d, base, "requests")["id"])

    def receipt(m):
        return json.loads(readback(d, m))

    with ThreadPoolExecutor(14) as pool:
        a = list(
            pool.map(
                receipt,
                [
                    m
                    for n, m in files.items()
                    if n.endswith(".receipt")
                    and (keys is None or n.partition("-")[0] in keys)
                ],
            )
        )
    return [r for r in a if r["update_id"] == info["update_id"]]


def deliver(d, sub, stage, info, before, mask, results, ledger):
    from .hub import review_file

    def verify(r):
        if before.get("classification"):
            if r.get("recheck_only"):
                return r
            return review_file(d, r)
        if r["reason"] != "CAPTURED":
            return r
        try:
            return independent(d, r)
        except Exception as e:
            return dict(r, reason="AFTER_" + safe(e))

    with ThreadPoolExecutor(12) as pool:
        checked = {r["key"]: r for r in pool.map(verify, results.values())}
    errors = [r for r in checked.values() if r["reason"] != "CAPTURED"]
    failed = any(r["reason"].startswith(("AFTER_", "RECONCILE_")) for r in errors)
    rows, gaps, summary = render(
        before, mask, checked, ledger, info, sub, "BLOCKED" if failed else "FINISHED"
    )
    summary.update(
        before_sha=one(d, sub, "BEFORE.json.gz")["sha256Checksum"], drive=d.metrics()
    )
    attachments = {}
    if before.get("classification"):
        from .lanes import publication

        lanes, master = publication(
            d, sub, before, info, mask, checked, ledger, summary, rows
        )
        attachments = {n: pack(v) for n, v in lanes.items()}
        attachments["MASTER.json.gz"] = pack(
            dict(
                info=info,
                summary=summary,
                entries=master,
                input_attachments=before["attachments"],
                register={n: sha(v) for n, v in attachments.items()},
                raw_authorized=False,
            )
        )
    docs = {
        **attachments,
        "BEFORE_AFTER.csv": table(rows),
        "GAPS.csv": table(
            [
                {
                    k: r[k]
                    for k in (
                        "source",
                        "dataset",
                        "frequency",
                        "period",
                        "scope",
                        "status",
                        "reason",
                        "observed",
                        "policy",
                    )
                }
                for r in gaps
            ]
        ),
        "ERRORS.jsonl": b"".join(encode(r) + b"\n" for r in errors) or b"\n",
        "AFTER.json.gz": pack(checked),
        "REQUESTS.json.gz": pack(ledger),
        "SUMMARY.json": encode(summary),
    }
    text = [
        "# FD-BRONZE-DAILY-001 R4",
        "",
        f"本輪資料狀態為 {summary['data_status']}，RAW 維持 HOLD。",
        "",
        "GitHub " + info["url"],
        "",
        "已保存更新前基準和驗收範圍。各期缺口見 GAPS.csv，未證明歷史母體的資料集不計整期通過率。",
        f"資料請求共 {summary['requests']} 次，下載回應 {summary['source_bytes']} bytes。重新從 Drive 查驗通過 {summary['reviewed_downloads']} 份本輪新原件的檔案、日期與結構。",
        "",
        f"另有 {summary['rechecked_prior']} 份前輪既存檔案由本輪重新讀回確認。不重計為新增。",
        "證券歷史身分、契約母體、未成交欄位適用性、公布與修訂時點尚待查證。Free 仍需先證明真缺口，未申請新增付費。",
    ]
    docs["SUMMARY.md"] = "\n".join(text).encode()
    files = []
    for name, b in docs.items():
        files.append(
            dict(
                name=name,
                id=put(d, stage, name, b, "application/octet-stream"),
                sha256=sha(b),
                size=len(b),
            )
        )
    manifest = record(
        d,
        stage,
        "RECEIPT.json",
        dict(info=info, attachments=files, summary=summary, raw_authorized=False),
    )
    return summary, manifest


def run():
    info = identity()
    ref = os.environ["GITHUB_REF"]
    require(
        ref == "refs/heads/codex/bronze-daily-001-r2"
        and os.getenv("R3_FIRST") == "true"
        or ref == "refs/heads/main"
        and os.getenv("ENABLED") == "YES",
        "INACTIVE",
    )
    info["job"] = int(os.environ["ROUND"])
    d = Drive()
    root, p = locate(d)
    repair = (
        os.getenv("R3_REPAIR") == "true"
        and ref == "refs/heads/codex/bronze-daily-001-r2"
    )
    if repair:
        from .hub import HEAD_HASH

        check = load(d, one(d, p, "R3_RUNS")["id"], "CURRENT.json")
        if not check.get("active"):
            require(
                check.get("latest", {}).get("sha256") == HEAD_HASH and info["job"] == 1,
                "ALREADY_STARTED_OR_NEWER_HEAD",
            )
    lease = Lease(d, p, info)
    base = lease.base
    a = lease.prev.get("active")
    if not a:
        require(
            info["job"] == 1
            and (
                not lease.prev.get("latest")
                or lease.prev["latest"]["run"] != info["run"]
            ),
            "NO_ACTIVE_UPDATE",
        )
        uid = "update-" + info["run"]
        a = dict(
            commit=info["commit"],
            update_id=uid,
            sub=folder(d, base, uid),
            cutoff=info["time"],
            seq=0,
            phase="SCAN",
            parent_run=None,
            idle=0,
            progress=None,
            used=None,
            result=None,
        )
        if repair:
            a["repair_parent"] = lease.prev["latest"]
        lease.publish(a, lease.prev.get("latest"))
    require(repair == ("repair_parent" in a), "REPAIR_SCOPE")
    sub = a["sub"]
    a["seq"] += 1
    info.update(
        update_id=a["update_id"],
        cutoff=a["cutoff"],
        sub=sub,
        seq=a["seq"],
        parent_run=a["parent_run"],
        raw_authorized=False,
    )
    elapsed = (
        lambda: (
            dt.datetime.now(TZ) - dt.datetime.fromisoformat(a["cutoff"])
        ).total_seconds()
        / 3600
    )
    deadline = time.monotonic() + min(
        CONFIG["max_job_seconds"], max(0, 86400 - elapsed() * 3600 - 180)
    )
    stage = folder(
        d,
        sub,
        "job-" + info["run"] + "-" + str(info["attempt"]) + "-" + str(info["job"]),
    )
    require(may_continue(a["seq"] - 1, elapsed(), a["idle"]), "UPDATE_BOUND")
    names = unique(d, sub)
    result = {}
    receipt = None
    summary = None
    if (
        repair
        and a["phase"] == "SCAN"
        and "BEFORE.json.gz" not in names
        and any(n.endswith((".gz", ".json")) for n in names)
    ):
        # Do not splice a partial inventory into a new snapshot.
        a["abandoned_snapshot"] = sub
        sub = folder(
            d,
            base,
            a["update_id"]
            + "-snapshot-"
            + str(info["attempt"])
            + "-"
            + str(info["job"]),
        )
        a["sub"] = info["sub"] = sub
        stage = folder(
            d,
            sub,
            "job-" + info["run"] + "-" + str(info["attempt"]) + "-" + str(info["job"]),
        )
        names = unique(d, sub)
        lease.publish(a, lease.prev.get("latest"))
    if "BEFORE.json.gz" not in names:
        if repair:
            from .hub import plan_repair

            scan = plan_repair(d, root, p, base, sub, info, a["repair_parent"])
            done = len(scan["scope"])
        else:
            scan, done = scan_after_seed(d, root, p, sub, info, deadline)
        progress = ["scan", done]
        remaining = "waiting for inventory"
        if scan:
            before = scan if repair else freeze(d, p, sub, info, scan)
            a["phase"] = "TRANSFER"
            a["before_sha"] = one(d, sub, "BEFORE.json.gz")["sha256Checksum"]
            progress = ["frozen", before["universe"]]
            a["used"] = before["budget"]
            remaining = len(before["work"])
            print("BEFORE_READBACK_OK", flush=True)
    else:
        before = load(d, sub, "BEFORE.json.gz")
        require(
            before["info"]["cutoff"] == a["cutoff"]
            and before["info"]["commit"] == info["commit"]
            and before["config"] == CONFIG
            and before["universe"] == sha(encode(before["scope"]))
            and (
                not a.get("before_sha")
                or a["before_sha"] == names["BEFORE.json.gz"]["sha256Checksum"]
            ),
            "BEFORE_DRIFT",
        )
        if a["result"]:
            m = private(d.get(a["result"]["id"]))
            require(m["sha256Checksum"] == a["result"]["sha256"], "RESULT_DRIFT")
            result = unpack(readback(d, m))
        mask = (
            load(d, sub, "ACCEPTANCE_MASK.json")
            if "ACCEPTANCE_MASK.json" in names
            else None
        )
        if a.get("mask_sha"):
            require(mask and sha(encode(mask)) == a["mask_sha"], "MASK_DRIFT")
        if repair:
            info.update(
                repair_of=before["info"]["repair_of"],
                original_cutoff=before["info"]["original_cutoff"],
            )
            info["reconciled_keys"] = [
                logical(x) for x in before["work"] if x["source"] != "MOPS"
            ]
            if not mask:
                mask = dict(
                    before["inherited_mask"],
                    at=stamp(),
                    update_id=info["update_id"],
                    universe=before["universe"],
                    inherited_from=info["repair_of"],
                )
                record(d, sub, "ACCEPTANCE_MASK.json", mask)
                mask = load(d, sub, "ACCEPTANCE_MASK.json")
            require(
                mask["capabilities"] == before["inherited_mask"]["capabilities"]
                and mask["universe"] == before["universe"],
                "MASK_DRIFT",
            )
        if a["phase"] == "AFTER":
            ledger = gather(d, base, info, {logical(x) for x in before["work"]})
            if repair:
                from .followup import linked

                ref = next(
                    t for t in before["attachments"] if t["name"] == "RECHECK.json.gz"
                )
                inherited = linked(d, sub, ref)
                require(not set(result) & set(inherited), "RECHECK_COLLISION")
                result.update(inherited)
            summary, receipt = deliver(
                d, sub, stage, info, before, mask, result, ledger
            )
            remaining = 0
            progress = ["delivered", receipt["sha256"]]
            a["phase"] = "DONE"
        else:
            if a["phase"] == "SCAN" and a["used"] is None:
                a["used"] = dict(before["budget"])
            require(a["used"] is not None, "CANNOT_RESTORE_BUDGET")
            auth = before["login"]
            if any(
                r["reason"] in ("DEFERRED_QUOTA", "AUTH_INVALID")
                and (r.get("next_retry_at") or "") <= stamp()
                for r in result.values()
            ):
                from .transfer import login

                auth = login()
            transfer = Transport(d, root, base, info, a["used"], auth, before["work"])
            transfer.restore(before["work"])
            if auth is not before["login"] and all(
                a["state"] == "PENDING_CAPABILITY_CHECK" for a in auth.values()
            ):
                transfer.halt.pop("FinMind", None)
            remaining, mask = issue_all(
                lease, stage, info, before, transfer, result, mask, deadline
            )
            a["mask_sha"] = sha(encode(mask))
            if (
                not remaining
                and any(
                    r["reason"] in ("AUTH_INVALID", "DEFERRED_QUOTA")
                    and (r.get("next_retry_at") or "") <= stamp()
                    for r in result.values()
                )
                and not a.get("checked_recovery")
            ):
                a["checked_recovery"] = True
                remaining = 1
            if (
                not remaining
                and any(r["reason"].startswith("RECONCILE_") for r in result.values())
                and not a.get("recovery_checked")
            ):
                a["recovery_checked"] = True
                unresolved = {
                    k: v
                    for k, v in result.items()
                    if v["reason"].startswith("RECONCILE_")
                }
                record(d, stage, "RECONCILE.json.gz", unresolved)
                result = {k: v for k, v in result.items() if k not in unresolved}
                remaining = len(unresolved)
            a["result"] = record(d, stage, "RESULTS.json.gz", result)
            progress = [
                "captured",
                sum(r["reason"] == "CAPTURED" for r in result.values()),
            ]
            a["phase"] = "TRANSFER" if remaining else "AFTER"
    a["idle"] = a["idle"] + 1 if a["progress"] == progress else 0
    a.update(progress=progress, parent_run=info["run"])
    more = (
        not summary
        and may_continue(a["seq"], elapsed(), a["idle"])
        and info["job"] < 12
    )
    state = (
        summary["execution_status"]
        if summary
        else "CONTINUATION_SCHEDULED"
        if more
        else "BLOCKED"
    )
    checkpoint = dict(
        info=info,
        active=a,
        remaining=remaining,
        deferred=[
            dict(key=k, reason=r["reason"], next_retry_at=r.get("next_retry_at"))
            for k, r in result.items()
            if r["reason"]
            in ("AUTH_INVALID", "IP_BANNED", "DEFERRED_QUOTA", "ENTITLEMENT_INACTIVE")
        ],
        report=receipt,
        at=stamp(),
        execution_status=state,
        data_status=summary["data_status"] if summary else "PARTIAL",
        raw_authorized=False,
    )
    lease.check()
    latest = record(d, stage, "CHECKPOINT.json", checkpoint)
    lease.publish(
        a if more else None,
        dict(latest, run=info["run"], report=receipt, status=state, folder=stage),
    )
    with open(os.environ["GITHUB_OUTPUT"], "a") as f:
        print("more=" + ("yes" if more else "no"), file=f)
    print("BRONZE", state, "RAW_HOLD")
    return 2 if state == "BLOCKED" else 0


if __name__ == "__main__":
    try:
        sys.exit(run())
    except Exception as e:
        import traceback

        tb = traceback.extract_tb(e.__traceback__)
        print(
            "BRONZE_BLOCKED",
            safe(e),
            [(os.path.basename(f.filename), f.lineno) for f in tb[-5:]],
        )
        if os.getenv("GITHUB_OUTPUT") and (
            isinstance(e, (TimeoutError, ConnectionError))
            or isinstance(e, DriveError)
            and e.code in (408, 429, 500, 502, 503, 504)
        ):
            with open(os.environ["GITHUB_OUTPUT"], "a") as f:
                print("more=yes", file=f)
        sys.exit(2)
