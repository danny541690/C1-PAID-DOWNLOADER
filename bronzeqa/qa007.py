"""S1..S6 on a private, append-only Drive journal. No market endpoint credentials."""

from .qa007_scope import *
from .qa007_review import (
    independent,
    reconcile_wrong,
    evaluate_groups,
    pilot_check,
    isolate,
    replay_r4,
)
from .qa007_checks import analyse
from .qa007_cross import (
    six_years,
    match_plan,
    compare_input,
    cross_result,
    replay_index,
)
import argparse, resource, subprocess, shutil, threading, random, gc
from journal import locate
from .qa007_balance import backlog, carry_daily, rollup, date_evidence

PREVIOUS_SHA = "da34e7486973132e43c4d595d293ee803989c26e"
PREVIOUS_RUN = "50029158054"
PREVIOUS_FILES = {
    "BLOCKED-1.json": "b0fdeb92161e9baec2fcc495215d252b654c1c79f2dca3c6f9c3a6e1ba33c3bc",
    "S1.json.gz": "6ea8a629aabb65487514a883be6bc4cf582c8d4259423288a9525efb04765aa2",
    "CHECKPOINT-000001.json": "f5819673d423945002a2692c46b5873eabb84840f3b47d7fc7507e9b524fbeb3",
    "B00-ROOT.json": "c42d2c2848d1a95432d34230f0422766e6a5d24e276794c1fffa347c4aa370bb",
}


def predecessor(d, project):
    # Do not modify the old lease, its next reserved ID or any candidate.
    old = digest([PREVIOUS_SHA, PREVIOUS_RUN, DOC, HISTORY, GATE])
    f = descend(d, project, old + "-" + PREVIOUS_RUN)
    names = d.children(f)
    need(
        len(names) == len(PREVIOUS_FILES)
        and {x["name"] for x in names} == set(PREVIOUS_FILES),
        "PRIOR_RUN_CHANGED",
    )
    by = {x["name"]: x for x in names}
    inputs = {n: child(d, f, n, h) for n, h in PREVIOUS_FILES.items()}
    root = json.loads(inputs["B00-ROOT.json"])
    stop = json.loads(inputs["BLOCKED-1.json"])
    cp = json.loads(inputs["CHECKPOINT-000001.json"])
    need(
        root["slot"] == by["CHECKPOINT-000001.json"]["id"] == stop["previous"]["id"]
        and cp["previous"]["id"] == by["B00-ROOT.json"]["id"]
        and root["snapshot"] == cp["snapshot"] == old,
        "PRIOR_LINK",
    )
    need(
        cp["state"] == "LEASE"
        and stop["reason"] == "STALE_HEAD"
        and cp["processed"] == stop["processed"] == 0
        and root["env"]["run"] == PREVIOUS_RUN
        and stop["run"] == PREVIOUS_RUN
        and stop["commit"] == PREVIOUS_SHA
        and stop["raw_authorized"] is False,
        "PRIOR_PROGRESS",
    )
    need(unpack(inputs["S1.json.gz"])["previous_tickets"] == 149351, "PRIOR_QUEUE")
    try:
        d.get(cp["slot"])
    except DriveError as e:
        need(e.code == 404, "PRIOR_SLOT_UNCERTAIN")
    else:
        raise Stop("PRIOR_SLOT_OCCUPIED")
    return dict(
        run=PREVIOUS_RUN,
        commit=PREVIOUS_SHA,
        snapshot=old,
        committed=0,
        files=PREVIOUS_FILES,
        slot_reuse=False,
    )


def admission(env):
    commit = env["GITHUB_SHA"]
    need(
        env["GITHUB_REPOSITORY"] == REPO
        and env["GITHUB_REF"] == "refs/heads/" + BRANCH
        and env["GITHUB_EVENT_NAME"] == "workflow_dispatch"
        and env["QA_MODE"] == MODE
        and env["WORKFLOW_SHA"] == commit == env["IMPLEMENTATION_SHA"]
        and env["GITHUB_WORKFLOW_REF"] == REPO + "/" + WF + "@refs/heads/" + BRANCH
        and env["GITHUB_RUN_ATTEMPT"] == "1",
        "REF_GUARD",
    )

    def git(*a):
        return subprocess.check_output(["git", *a]).decode().strip()

    need(
        git("rev-parse", "HEAD") == commit
        and git("show", "-s", "--format=%P", "HEAD") == PREVIOUS_SHA
        and git("show", "-s", "--format=%P", "HEAD^") == BASE,
        "VERSION_GUARD",
    )
    need(not git("status", "--porcelain", "--untracked-files=no"), "TREE_DRIFT")
    delta = git("diff", "--no-renames", "--name-status", BASE, "HEAD").splitlines()
    for change in delta:
        op, name = change.split("\t")
        need(
            (op == "M" and name == WF)
            or (
                op == "A"
                and re.fullmatch(
                    r"bronzeqa/AGENTS.md|bronzeqa/qa007(?:_[a-z]+)?\.py|bronzeqa_tests/test_qa007(?:_[a-z]+)?\.py",
                    name,
                )
            ),
            "SCOPE_DRIFT",
        )
    run = env["GITHUB_RUN_ID"]
    need(run.isdecimal(), "BAD_RUN")
    return dict(
        commit=commit,
        branch=BRANCH,
        repo=REPO,
        run=run,
        attempt=1,
        policy=POLICY,
        url="https://github.com/" + REPO + "/actions/runs/" + run,
        raw_authorized=False,
    )


def lanes(work):
    return Counter(x["source"] for x in work)


def registration(d, env, n, *, tick=None, recover=False):
    cp, state, _, _, _, gh = locate(d)
    inv.pinned(encode(cp), "checkpoint")
    inv.pinned(encode(state), "state")
    tasks = descend(d, cp["shared_folder_id"], "Tasks")
    p = descend(d, tasks, PROJECT)
    need(
        sha(p.encode()) == SCOPE and not d.children(p, "QA007_CURRENT.json"),
        "PROJECT_CLOSED",
    )
    env["predecessor"] = predecessor(d, p)
    snap = digest(["R3", env["commit"], DOC, HISTORY, GATE])
    j = Journal(d, p, snap, env, n)
    j.start(tick=tick, recover=recover)
    return cp, state, gh["id"], tasks, p, j


def freeze(d, j, cp, state, gh, tasks, p, history):
    z, g, w, days, isolated, q6 = history
    now = datetime.now(timezone(timedelta(hours=8))).isoformat()
    verified = daily(d, tasks)
    need(
        verified["run"] == "49972575963" and verified["revision"] == 9,
        "NEW_DAILY_REBASE_REQUIRED",
    )
    pilot = pilot_check(d, verified["pilot"])
    prior = isolate(d, tasks, isolated)
    r4 = replay_r4(d, tasks)
    try:
        newyears = six_years(d, tasks)
    except Exception as exc:
        newyears = {"status": "HOLD", "issue": safe(exc)}
    carry = dict(
        migration_revision=cp["revision"],
        qa6=SIX,
        previous=HISTORY,
        gate=GATE,
        daily=verified["master"],
        daily_revision=verified["revision"],
        daily_run=verified["run"],
        previous_tickets=149351,
        market_batches=338,
        market_rows=2660123,
        isolated=prior,
        pilot=pilot,
        R4=r4,
        six_year_replay=newyears,
        six_year_benchmark=list(rows(q6, "six_years.csv")),
        history_hold=len(list(rows(q6, "history_4060.csv"))),
        dec16_origin="pilot only",
        raw_authorized=False,
    )
    j.advance("PRECHECK", [j.put("S1.json.gz", packed(carry))], 0)
    idx, mapping = source_scope(d, cp, state)

    def scan():
        return inv.live_tree(d, cp["target_root_id"], cp["shared_folder_id"], gh)

    live, outside = scan()
    h = inv.fingerprint(live, outside)
    second, more = scan()
    need(h == inv.fingerprint(second, more), "SNAPSHOT_UNSTABLE")
    del second
    work = scope(idx, mapping, live, verified["register"], w)
    verified["recovery"] = carry_daily(verified["units"])
    match_plan(work, verified)
    del idx, mapping, live
    exp = expected(verified, work, now)
    seed = dict(
        cutoff=now,
        sign=h,
        count=len(work),
        lanes=lanes(work),
        outside=outside,
        prior=verified["head"],
        expected=digest(exp),
        work=digest([x["task_key"] for x in work]),
        raw_authorized=False,
    )
    files = [
        j.put("SNAPSHOT.json", encode(seed)),
        j.put("EXPECTED.json.gz", packed(exp)),
        j.put("DAILY.json.gz", packed(verified)),
        j.put("REGISTER.json.gz", packed(work)),
    ]
    j.advance("FROZEN", files, 0)
    return seed, work, verified, exp


def restore(j):
    refs = {v["name"]: v for link in j.links for v in link["artifacts"]}

    def load(n):
        return j.load(n, refs[n]["sha256"])

    seed = json.loads(load("SNAPSHOT.json"))
    work = unpack(load("REGISTER.json.gz"))
    daily_data = unpack(load("DAILY.json.gz"))
    exp = unpack(load("EXPECTED.json.gz"))
    need(
        seed["expected"] == digest(exp)
        and seed["work"] == digest([x["task_key"] for x in work])
        and seed["prior"] == daily_data["head"],
        "RESUME_DRIFT",
    )
    return seed, work, daily_data, exp


def read_candidate(d, x, wrong, pause):
    r = {
        k: x[k]
        for k in (
            "task_key",
            "file_id",
            "destination",
            "source",
            "dataset",
            "scope",
            "folder_period",
        )
    }
    r.update(
        version=(x["live"] or {}).get("version"),
        raw_authorized=False,
        accepted=False,
        request_key=digest(["drive-read", x["file_id"], x["stored_sha256"]]),
        issues=[],
    )
    try:
        if x["destination"] is None:
            r["issues"] = ["COPY_RESULT_UNKNOWN_NO_RESEND"]
        elif not x["live"]:
            r["issues"] = ["ABSENT_FROM_SNAPSHOT"]
        elif not x["live"]["accessible"] or not x["live"]["sha"]:
            r["issues"] = ["NO_ACCESS_OR_SHA"]
        elif int(x["live"]["size"]) > 128 * 1024 * 1024:
            r["issues"] = ["RESOURCE_LIMIT_REVIEW"]
        elif pause.is_set():
            r["issues"] = ["SHARED_SERVICE_PAUSED"]
        else:
            b = d.read(x["destination"])
            r.update(analyse(x, b, wrong))
            r["issues"] = sorted(set(r["issues"]).union(r.get("quote_issues", [])))
            if x.get("comparison"):
                r["comparison"] = x["comparison"]
                try:
                    r["cells"] = compare_input(r["comparison"], b)
                except Exception as exc:
                    r["issues"].append("MATCH_" + safe(exc))
    except DriveError as e:
        if e.code in (401, 403, 429) or e.limited:
            pause.set()
        r["issues"] = ["DRIVE_" + str(e.code) + "_" + e.reason]
    except Exception as e:
        r["issues"] = ["CONTENT_" + type(e).__name__]
        if isinstance(e, Stop) and re.fullmatch("[A-Z_]+", str(e)):
            r["issues"].append(str(e))
    return r


def scale(d, metrics, backlog):
    available = shutil.disk_usage(".").free
    memory = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    cpu = os.getloadavg()[0] / max(1, os.cpu_count() or 1)
    n = POLICY["workers"]
    if (
        metrics.get("limited")
        or metrics.get("errors", 0) > max(1, metrics.get("requests", 0) * 0.03)
        or backlog > 10
        or memory > 7000000
        or cpu > 1.4
    ):
        n = 2
    if available < 1024**3 or memory > 11000000:
        n = 1
    return dict(
        workers=n,
        memory_kb=memory,
        disk_bytes=available,
        cpu=cpu,
        backlog=backlog,
        drive=metrics,
    )


def groups(work):
    start = 0
    volume = 0
    for i, x in enumerate(work):
        size = int((x["live"] or {}).get("size") or 0)
        if i > start and (
            i - start >= (8 if work[start].get("comparison") else POLICY["batch"])
            or bool(x.get("comparison")) != bool(work[start].get("comparison"))
            or volume + size > 128 * 1024 * 1024
            or i == 492
        ):
            yield start, work[start:i]
            start = i
            volume = 0
        volume += size
    if start < len(work):
        yield start, work[start:]


def read_group(d, part, control, wrong, registered, pause):
    with ThreadPoolExecutor(control["workers"]) as pool:
        rs = list(pool.map(lambda x: read_candidate(d, x, wrong, pause), part))
    for x, row in zip(part, rs):
        reg = registered.get(x["destination"])
        if (
            reg
            and row.get("sha256")
            and (reg["sha256"], reg["parent"], int(reg["bytes"]))
            != (row["sha256"], x["live"]["parent"], row["bytes"])
        ):
            row["issues"].append("DAILY_DRIFT")
            row["observed_sha"] = row.pop("sha256")
    return rs


def batch(d, j, index, part, control, wrong, registered, pause):
    stem = "batch-%06d" % index
    intent = stem + ".intent"
    payload = encode(
        dict(
            snapshot=j.snapshot,
            tasks=[
                (
                    x["task_key"],
                    digest(["drive-read", x["file_id"], x["stored_sha256"]]),
                )
                for x in part
            ],
            calls="Drive GET only",
            market_requests=0,
            raw_authorized=False,
        )
    )
    need(intent not in j.cache, "UNRECONCILED_INTENT")
    reservation = j.put(intent, payload)
    rs = read_group(d, part, control, wrong, registered, pause)
    archive = packed(rs)
    ref1 = j.put(stem + ".json.gz", archive)
    # B10 operates on the freshly read artifact. Source bytes were hashed against the double census.
    verified = unpack(j.load(ref1["name"], ref1["sha256"]))
    keyset = independent(part, verified, registered)
    need(encode(rs) == encode(verified), "ROUNDTRIP_DRIFT")
    nread = sum("sha256" in r for r in rs)
    b10 = dict(
        at=utc(),
        keyset=keyset,
        observed=nread,
        rows=len(part),
        held=len(part) - nread,
        issue_counts=Counter(issue for r in rs for issue in r["issues"]),
        roundtrip=ref1,
        resources=control,
        lane_counts=lanes(part),
        raw_authorized=False,
    )
    v = j.put(stem + ".B10.json", encode(b10))
    j.advance(
        "BATCH", [reservation, ref1, v], index + len(part), start=index, validated=nread
    )
    return nread


def collect(j, work, reg, wrong):
    subset = {a["file_id"] for a in wrong} | {
        k for a in wrong for k in a["candidate_file_ids"].split("|")
    }
    found = {}
    archive = {}
    controls = []
    issues = []
    refs = {}
    proofs = []
    for pos,c in enumerate(j.links):
        if c["state"] != "BATCH":
            continue
        start, end = c["start"], c["processed"]
        need(len(found) == start, "COMMIT_GAP")
        r, body, quality = c["artifacts"]
        intent = json.loads(j.load(r["name"],r["sha256"]))
        need(0 <= start < end <= len(work) and intent["snapshot"] == j.snapshot and
             intent["raw_authorized"] is False and intent["market_requests"] == 0 and
             intent["tasks"] == [[x["task_key"],digest(["drive-read",x["file_id"],x["stored_sha256"]])]
                                  for x in work[start:end]],"INTENT_DRIFT")
        from .qa007_recovery import read_rows
        rows_in = read_rows(j, body, c.get("shards", []))
        ctl = json.loads(j.load(quality["name"], quality["sha256"]))
        need(
            independent(work[start:end], rows_in, reg) == ctl["keyset"]
            and ctl["roundtrip"] == body and ctl["rows"] == end - start
            and ctl["raw_authorized"] is False
            and ctl["held"] + ctl["observed"] == end - start
            and ctl["issue_counts"] == Counter(i for row in rows_in for i in row["issues"])
            and all(row["request_key"] == task[1] for row,task in zip(rows_in,intent["tasks"]))
            and ctl["observed"] == c["validated"] == sum("sha256" in row for row in rows_in)
            and ctl["lane_counts"] == lanes(work[start:end]),
            "REPLAY_FAILED",
        )
        controls.append(ctl)
        # The next record authenticates this batch, not the one before it.
        checkpoint = j.links[pos+1]["previous"] if pos+1 < len(j.links) else j.last
        proofs.append(
            dict(checkpoint=checkpoint, previous=c["previous"], batch=body, readback=quality, intent=r, shards=c.get("shards", []))
        )
        for row in rows_in:
            k = row["file_id"]
            need(k not in found, "DUPLICATE_COMMIT")
            if k in subset:
                archive[k] = row
            if row["issues"]:
                issues.append(
                    dict(
                        key=row["task_key"],
                        codes=row["issues"],
                        evidence=body["sha256"],
                    )
                )
            found[k] = {
                s: row[s]
                for s in [
                    "sha256",
                    "bytes",
                    "issues",
                    "task_key",
                    "cells",
                    "comparison",
                ]
                if s in row
            }
            if row.get("quote_days"):
                found[k]["quote_days"] = list(row["quote_days"])
            if row.get("fm", {}).get("observed"):
                found[k]["fm"] = {"observed": list(row["fm"]["observed"])}
            if row.get("official", {}).get("contract_days"):
                found[k]["contract_days"] = row["official"]["contract_days"]
            if row.get("official", {}).get("day"):
                found[k]["official"] = {"day": row["official"]["day"]}
    return found, archive, issues, controls, proofs


def complete(j, d, a, history, cp, gh, tasks, reason):
    seed, work, prior, exp = a
    z, g, w, days, items, q6 = history
    found, archive, issues, controls, proofs = collect(j, work, prior["register"], w)
    live, outside = inv.live_tree(d, cp["target_root_id"], cp["shared_folder_id"], gh)
    changed = {
        x["destination"]
        for x in work
        if x["destination"] and x["live"] != live.get(x["destination"])
    }
    new = set(live) - {x["destination"] for x in work}
    after = inv.fingerprint(live, outside)
    repairs = reconcile_wrong(
        w, days, {k: v for k, v in archive.items() if v["destination"] not in changed}
    )
    s1 = unpack(j.load("S1.json.gz"))
    comparison = cross_result(replay_index(found), s1["R4"]["price_days"])
    parts, _, years = evaluate_groups(work, found, exp, changed)
    calendar = date_evidence(work, found, exp, changed)
    missing = [r for r in calendar if r["status"] == "NO_IDENTIFIED_OBSERVATION"]
    from .qa007_recovery import official_gaps, save_report
    published_gaps = official_gaps(prior,live,found,calendar)
    extra = backlog(issues, work, found)
    business = rollup(
        parts,
        seed["sign"] == after and len(found) == len(work) and not extra and not outside and not published_gaps,
    )
    r = digest(
        json.loads(
            child(
                d, descend(d, tasks, "FD-BRONZE-DAILY-001", "R3_RUNS"), "CURRENT.json"
            )
        )
    )
    drift = dict(
        initial=seed["sign"],
        final=after,
        changes=sorted(changed),
        additions=sorted(new),
        outside=outside,
        daily_changed=r != prior["head"],
    )
    from .qa007_fix import repair, verified_attempts
    # A clean file-level correction can never authorize a business key or RAW.
    stable=(reason=="SCAN_ENDED" and len(found)==len(work) and not changed and
            not new and not outside and seed["sign"]==after and not drift["daily_changed"])
    fix=repair(j, d, w, days, archive, found, stable, counts=verified_attempts(j) if stable else {})
    files = list(fix.pop("receipts"))
    stats = {}

    def put(n, v):
        raw = v if isinstance(v,bytes) else packed(v) if n.endswith(".gz") else encode(v)
        files.append(save_report(j,n,raw))

    put("OFFICIAL_GAPS.json.gz", published_gaps)
    put("RECOVERY_LOG.json.gz", [
        dict(state=c["state"], processed=c["processed"], tick=c.get("tick"),
             at=c.get("at"), attempt=c.get("attempt"), repair=c.get("repair"),
             task_key=c.get("task_key"), events=c.get("write_events",[]),
             checkpoint=j.links[i+1]["previous"] if i+1 < len(j.links) else j.last)
        for i,c in enumerate(j.links)
        if c["state"] in ("BLOCKED","PREPARE","LEASE") or c.get("write_events")])

    for i, s in enumerate((*LANES, "OTHER"), 1):
        tickets = [x for x in work if x["source"] == s]
        ledger = [
            dict(
                key=x["task_key"],
                ref=x["file_id"],
                dataset=x["dataset"],
                month=x["folder_period"],
                scope=x["scope"],
                before=x["pre"],
                state=(
                    "UNPROVEN"
                    if found.get(x["file_id"], {}).get("sha256")
                    else "UNREAD"
                ),
            )
            for x in tickets
        ]
        stats[s] = dict(
            files=len(ledger),
            read=sum(row["state"] == "UNPROVEN" for row in ledger),
            status="HOLD",
            raw_authorized=False,
        )
        put(("B%02d" % i if i <= 8 else "OTHER") + "_" + s + ".json.gz", ledger)
    need(sum(t["files"] for t in stats.values()) == len(work), "LANE_IMBALANCE")
    need(len(found)==max(c["processed"] for c in j.links), "BATCH_TOTAL")
    put("B00.json.gz", proofs)
    put("DATE_PROBES.json.gz", calendar)
    put("NEXT_FILE_REVIEWS.json.gz", extra)
    put("R4_CONTINUITY.json.gz", prior["recovery"])
    put(
        "B09.json.gz",
        dict(
            market_requests=fix["calls"],
            retries=fix["retries"],
            paid=0,
            rule="FILE_CORRECTION_ONLY",
            repair_evidence=fix,
            issues=issues,
        ),
    )
    put("B10.json.gz", controls)
    put("FIELD_REPLAY.json.gz", comparison)
    put(
        "ISSUES.json.gz",
        dict(
            file_issues=issues,
            unresolved_business_partitions=parts,
            unprocessed=[x["task_key"] for x in work if x["file_id"] not in found],
            snapshot=drift,
        ),
    )
    repairs["r3"]=fix
    put("CORRECTION_INDEX.json.gz",fix["overlay"])
    put("REPAIRS.json.gz", repairs)
    put("ACCEPTED_KEYS.json.gz", [k for p in parts for k in p["admit"]])
    put("PARTITIONS.json.gz", parts)
    put("YEARS.json.gz", years)
    put("MISSING_DATES.json.gz", missing)
    put("next_round.jsonl.gz", z.read("linked_queue.jsonl.gz"))
    put("CHANGESET.json.gz", drift)
    # File audit exceptions and prior business tickets have different grains.
    balance = dict(
        open_before=149351,
        new_business_tickets=0,
        reopened=0,
        closed=0,
        open_after=149351,
        isolated=148,
        file_review_records=len(issues),
        separate_daily_units=len(prior["units"]),
        new_file_or_unread_review=len(extra),
        file_review_open=len(extra),
        file_review_closed=0,
    )
    status = dict(
        j.env,
        snapshot=j.snapshot,
        executor=getattr(j,"executor",j.env["commit"]),
        last_tick=getattr(j,"tick",j.env["run"]),
        official_restore_candidates=len(published_gaps),
        cutoff=seed["cutoff"],
        finished=utc(),
        execution=reason,
        scanned=len(work),
        processed=len(found),
        hash_verified_files=sum(s["read"] for s in stats.values()),
        bytes_checked=sum(r.get("bytes", 0) for r in found.values()),
        replayed_price_days=comparison["replayed"],
        unprocessed=len(work) - len(found),
        historical_balance=balance,
        **business,
        admitted=sum(len(t["admit"]) for t in parts),
        status_by_source=stats,
        raw_authorized=False,
        research="UNPROVEN",
        repairs=repairs["actions"],
        file_links_corrected=len(fix["overlay"]),
        market_requests=fix["calls"],
        replacements_accepted=0,
        partitions=len(parts),
        change_counts=[len(changed), len(new)],
        daily_changed=drift["daily_changed"],
    )
    put(
        "MASTER.json.gz",
        dict(
            status,
            register=ref(j.cache["REGISTER.json.gz"]),
            expected=ref(j.cache["EXPECTED.json.gz"]),
            lanes=files,
        ),
    )
    put("SUMMARY.json", status)
    text = f"""# FD-BRONZE-QA-007 R3.2 終態
全庫 {status['data']} / {status['global_decision']}。RAW 不放行。
應有 {status['E']}，正確 {status['V']}，錯誤 {status['I']}，衝突 {status['C']}，未驗 {status['U']}，缺件 {status['M']}。完整率、已到正確率、驗證正確覆蓋率依序為 {status['coverage']}、{status['observed_accuracy']}、{status['verified_rate']}。None 表示母體或必要證據未齊。整期連續完整日未證。
日程探查 {len(calendar)} 個，未識別到對應觀察 {len(missing)} 個，不能直接推論缺件。新檔案複核項 {len(extra)} 件，日更另帳 {len(prior['units'])} 單元。
本次 {reason}，登錄 {len(work)}，處理 {len(found)}，實體雜湊相符 {status['hash_verified_files']}。修正檔案索引 {len(fix['overlay'])} 筆，市場補抓 {fix['calls']} 次，業務採用仍為 0。未派 {len(work)-len(found)}。23 個待核對日中，重新比對且與舊統計一致 {comparison['replayed']} 日，詳 FIELD_REPLAY，未核准替換。舊工單 149351 張全留，隔離 148 份未採認。錯期排除 {repairs['actions']['EXCLUDE_WRONG_PERIOD']} 筆，採認替代 0 筆。
根任務 {j.env['url']} · {j.env['commit']}。終驗版本 {status['executor']}，執行 {status['last_tick']}。
以 CHECKPOINT 及 B00 的不可變批次讀回為準。分區、年度、來源、未決、修復與覆核分見 PARTITIONS、YEARS、MASTER、ISSUES、REPAIRS、B10。新快照另核變更，不直接重送。
"""
    put("RESULT.md", text.encode())
    card = dict(
        stages=[
            "S1 pins and scope",
            "S2 inventory and expected",
            "S3 bounded reads",
            "S4 independent verification",
            "S5 fenced publication",
            "S6 retained issues",
        ],
        retry="Do not replay unknown copies, 1999-06-15 or 2026-11-02. Verify evidence before any later read.",
        rollback="Reject candidate overlay by digest. All originals remain immutable.",
        next="Authenticate historical issuer lifetimes, trading sessions, publication vintages, official closures and source units. Reconcile missing roster before acquisition.",
        links=[
            "https://www.tpex.org.tw/storage/eb_data/11211/112007460511-1.pdf",
            "https://www.taifex.com.tw/cht/3/futDailyMarketReport",
            "https://www.tdcc.com.tw/portal/zh/smWeb/qryStock",
        ],
        calendar_applies="2024 TPEx published no-trade days only",
        reproduce="python -B -m unittest discover -s bronzeqa_tests",
        raw_authorized=False,
    )
    put("KNOWLEDGE.json", card)
    receipt = j.put(
        "RECEIPT.json",
        encode(
            dict(
                status,
                files=files,
                initial=[
                    r
                    for c in j.links
                    if c["state"] in ("FROZEN", "PRECHECK")
                    for r in c["artifacts"]
                ],
            )
        ),
    )
    j.advance("TERMINAL", [receipt], len(found), data=status["data"], reason=reason)
    if (
        seed["sign"] == after
        and not drift["daily_changed"]
        and reason == "SCAN_ENDED"
        and not outside
        and len(found) == len(work)
    ):
        # Never promote an evidence-only run to the admission pointer.
        if status["global_decision"] in ("VERIFIED_SCOPE","PASS_WITH_EXCEPTIONS"):
            j.publish(receipt)
        else:
            j.put("CANDIDATE_ONLY.json",encode(dict(receipt=receipt,checkpoint=j.last,
                  reason="UNPROVEN_BUSINESS_KEYS",raw_authorized=False)))
    else:
        j.put(
            "CANDIDATE_ONLY.json",
            encode(
                dict(
                    receipt=receipt,
                    checkpoint=j.last,
                    reason=reason,
                    raw_authorized=False,
                )
            ),
        )
    return False


def execute(d, env, n, *, tick=None, recover=False):
    need(tick and 1<=n<=POLICY["max_jobs"],"PULSE_REQUIRED")
    cp, state, gh, tasks, project, j = registration(d, env, n,tick=tick,recover=recover)
    try:
        usage = d.about()
        if usage.get("limit"):
            need(
                int(usage["limit"]) - int(usage["usage"]) > 2_000_000_000,
                "DRIVE_RESERVE",
            )
        history = immutable(d, tasks, project)
        a = (
            freeze(d, j, cp, state, gh, tasks, project, history)
            if n == 1
            else restore(j)
        )
        seed, work, prior, exp = a
        wrong = {w["file_id"] for w in history[2]}
        cursor = max(c["processed"] for c in j.links)
        initial = cursor
        pause = threading.Event()
        backlog = 0
        reason = "SCAN_ENDED"
        for start, part in groups(work):
            if start < cursor:
                continue
            need(cursor == start, "OFFSET")
            if time.time() + 3600 > j.until or (n == 1 and cursor >= 1440):
                if cursor > initial and n < POLICY["max_jobs"]:
                    j.advance("CONTINUE", [], cursor, next_job=n + 1)
                    return True
                reason = "TIME_OR_NO_PROGRESS"
                break
            control = scale(d, d.metrics(), backlog)
            clock = time.monotonic()
            read_n = batch(d, j, start, part, control, wrong, prior["register"], pause)
            backlog = time.monotonic() - clock if not read_n else 0
            cursor += len(part)
            if pause.is_set():
                reason = "DRIVE_PAUSED"
                break
            if cursor >= 1440 and "EARLY_REVIEW.json.gz" not in j.cache:
                results, archive, *_ = collect(
                    j, work, prior["register"], wrong_rows := history[2]
                )
                early = reconcile_wrong(wrong_rows, history[3], archive)
                early["comparison"] = cross_result(
                    replay_index(results),
                    unpack(j.load("S1.json.gz"))["R4"]["price_days"],
                )
                j.advance(
                    "PRIORITY", [j.put("EARLY_REVIEW.json.gz", packed(early))], cursor
                )
                del results, archive
        return complete(j, d, a, history, cp, gh, tasks, reason)
    except Exception as exc:
        reason = safe(exc)
        try:
            if not any(c["state"] == "TERMINAL" for c in j.links):
                done = max(c["processed"] for c in j.links)
                error = dict(
                    j.env,
                    at=utc(),
                    reason=reason,
                    previous=j.last,
                    snapshot=j.snapshot,
                    pending_slot=j.slot,
                    pending_name=j.next_name(),
                    revalidations=j.changes,
                    processed=done,
                    raw_authorized=False,
                    status="BLOCKED",
                    recovery="resolve failing dependency and read the last committed checkpoint and outstanding intentions before resuming",
                )
                j.advance(
                    "BLOCKED",
                    [j.put("BLOCKED-%d.json" % n, encode(error))],
                    done,
                    reason=reason,
                )
        except Exception:
            pass
        raise


def safe(e):
    if isinstance(e, Stop) and re.fullmatch("[A-Z0-9_]{1,50}", str(e)):
        return str(e)
    if isinstance(e, DriveError):
        return (
            "DRIVE_"
            + str(e.code)
            + "_"
            + (e.reason if re.fullmatch("[a-zA-Z_]{1,40}", e.reason) else "UNKNOWN")
        )
    return type(e).__name__


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["run"])
    parser.add_argument("--resume-auto", action="store_true", required=True)
    parser.parse_args()
    try:
        n = int(os.environ["QA_JOB"])
        need(1 <= n <= POLICY["max_jobs"], "JOB_BOUND")
        env = admission(os.environ)
        more = execute(Drive(), env, n)
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("more=" + ("yes" if more else "no") + "\n")
        print("QA007_HANDOFF" if more else "QA007_RECEIPT_WRITTEN_RAW_HOLD")
    except Exception as e:
        print("QA007_BLOCKED", safe(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
