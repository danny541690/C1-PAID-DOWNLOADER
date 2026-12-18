"""R3.2 continuation of one frozen campaign. Never bootstrap or change a source."""
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor

from . import qa007 as hub
from .qa007_store import (POLICY, DriveError, Journal, Stop, child, descend, digest,
                          encode, need, packed, private, ref, sha, unpack, utc,
                          diagnostic, reconcile, SCOPE, PROJECT)
from .qa007_scope import DOC, HISTORY, GATE, inv

ORIGINAL = "f2c81c735b7e2589c64af1511ff2f205331d38bb"
ROOT_RUN = "50078980005"
FAILED_RUN = "50112099925"
ROOT_SHA = "f1404d183db73070e76345be1daeab7cb52bb5aeb06df430d44208781e60ad91"
BLOCK_SHA = "dfc0e419bef51536c6a6e4d47078787ae278baf9ede7d0867c0604fd87dd2bd4"
INTENT_SHA = "d39ae5d8bcf2590f5d1de9cfb1fa45e4706a5e1c86ba5469952456ebeccdc970"
REGISTER_SHA = "e8a8dd9c2badf484b81930a0f793a7e27b1604bcf5473ea03a2cb050d8af70ef"
OFFSET = 52328
ANCHOR = 148
TOTAL = 205668
LIMIT = POLICY["new_attempts"]
CHUNK = 3 * 1024 * 1024
NAME = "batch-%06d"
SNAP = digest(["R3", ORIGINAL, DOC, HISTORY, GATE])


def same(r, m):
    cur = ref(m)
    need(private(m) and len(m["parents"]) == 1 and
         all(cur[k] == r[k] for k in ("id", "parent", "name", "modified",
             "revision", "size", "sha256")) and cur["revision"] and
         int(cur["version"]) >= int(r["version"]), "EVIDENCE_DRIFT")


def unoccupied(d, fid):
    try:
        d.get(fid)
    except DriveError as e:
        need(e.code == 404 and e.reason == "notFound", "SLOT_UNCERTAIN")
        return
    raise Stop("SLOT_OCCUPIED")


def check_anchor(j, cp):
    need(cp["state"] == "BLOCKED" and cp["tick"] == FAILED_RUN and
         cp["job"] == 2 and cp["processed"] == OFFSET and
         cp["reason"] == "DRIVE_404_notFound" and len(cp["artifacts"]) == 1,
         "FOREIGN_BLOCK")
    r = cp["artifacts"][0]
    need(r["name"] == "BLOCKED-2.json", "FOREIGN_FAILURE")
    blocked = json.loads(j.load(r["name"], r["sha256"]))
    need(blocked["previous"] == cp["previous"] and blocked["reason"] == cp["reason"]
         and blocked["processed"] == OFFSET and blocked["snapshot"] == SNAP
         and blocked["pending_slot"] == j.cache["CHECKPOINT-000148.json"]["id"]
         and blocked["commit"] == ORIGINAL and blocked["run"] == ROOT_RUN
         and blocked["raw_authorized"] is False, "BLOCK_LINK")


def prefix(j):
    # One complete paginated listing plus bounded parallel checkpoint GETs.
    # A changed Drive version needs proof of the same content revision.
    def hydrate(n):
        m = j.cache[n]
        full = j.d.get(m["id"])
        need(private(full) and full["parents"] == [j.folder] and
             all(m[k] == full[k] for k in ("id","name","sha256Checksum","size","modifiedTime"))
             and int(full["version"]) >= int(m["version"]), "LIST_DRIFT")
        j.cache[n] = full
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(hydrate, [n for n,m in j.cache.items() if not m.get("headRevisionId")]))
    cps = sorted(n for n in j.cache if re.fullmatch(r"CHECKPOINT-\d{6}\.json", n))
    need(len(cps) >= ANCHOR, "SHORT_CHAIN")
    root = json.loads(j.load("B00-ROOT.json", ROOT_SHA))
    need(root["env"] == j.env and root["snapshot"] == SNAP, "ROOT_CHANGED")
    j.slot = root["slot"]
    j.last = ref(j.cache["B00-ROOT.json"])
    j.seq, j.links = 0, []
    done = 0
    linked = {"B00-ROOT.json"}
    refs, proofs = {}, {}
    def read_checkpoint(n):
        m = j.cache[n]
        raw = j.d.read(m["id"])
        need(len(raw) == int(m["size"]) and sha(raw) == m["sha256Checksum"], "LINK_DIGEST")
        if n == "CHECKPOINT-000148.json":
            need(sha(raw) == BLOCK_SHA, "UNAPPROVED_BLOCK")
        return json.loads(raw)
    with ThreadPoolExecutor(max_workers=4) as pool:
        for n, cp in zip(cps, pool.map(read_checkpoint, cps)):
            m = j.cache[n]
            need(n == j.next_name() and m["id"] == j.slot and cp["previous"]["id"] ==
                 j.last["id"] and cp["previous"]["name"] == j.last["name"]
                 and cp["snapshot"] == SNAP and cp["raw_authorized"] is False, "BAD_LINK")
            if j.seq >= ANCHOR:
                need(cp.get("executor") == j.executor and cp.get("release") == "R3.2",
                     "NEWER_EXECUTOR")
                prev = j.links[-1]
                if cp["state"] == "LEASE":
                    need(cp["job"] == prev["job"]+1 and cp["tick"] != prev["tick"], "FORK")
                else:
                    need((cp["tick"], cp["job"], cp["owner"]) ==
                         (prev["tick"], prev["job"], prev["owner"]), "WRITER_CHANGED")
            if cp["state"] == "BATCH":
                need(cp["start"] == done and done < cp["processed"] <= min(TOTAL, done+480)
                     and 0 <= cp["validated"] <= cp["processed"]-done
                     and len(cp["artifacts"]) == 3, "COMMIT_GAP")
                done = cp["processed"]
            need(cp["processed"] == done, "OFFSET_DRIFT")
            refs[cp["previous"]["name"]] = cp["previous"]
            for f in cp["artifacts"] + cp.get("shards", []):
                need(f["name"] not in linked, "EVIDENCE_REUSE")
                refs[f["name"]] = f
                linked.add(f["name"])
            for proof in cp.get("metadata_revalidations", []):
                a = proof["after"]
                if proof["proof"] == a["sha256"]:
                    proofs[a["name"]] = a
            linked.add(n)
            j.seq += 1
            j.links.append(cp)
            j.slot, j.last = cp["slot"], ref(m)
    check_anchor(j, j.links[ANCHOR-1])
    pending = []
    for n,r in refs.items():
        m = j.cache[n]
        same(r, m)
        prior = proofs.get(n)
        if prior:
            same(prior, m)
        if (prior or r)["version"] != m["version"]:
            pending.append((n, prior or r))
    def reread(item):
        n, r = item
        m, _ = reconcile(j.d, j.folder, r, j.changes)
        j.cache[n] = m
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(reread, pending))
    need(j.cache["REGISTER.json.gz"]["sha256Checksum"] == REGISTER_SHA, "BAD_FREEZE")
    need(j.load(cps[-1], j.last["sha256"]) == encode(j.links[-1]), "TAIL_CHANGED")
    unoccupied(j.d, j.slot)
    return done, set(j.cache)-linked


def decision(tail, ended, now):
    state = tail["state"]
    if state == "TERMINAL":
        return "TERMINAL"
    if state == "BLOCKED":
        if tail["job"] == 2:
            need(digest(tail) == BLOCK_SHA, "UNAPPROVED_BLOCK")
        elif not tail.get("retryable") or tail.get("attempt", LIMIT) >= LIMIT:
            return "BLOCKED"
    elif state == "CONTINUE":
        need(tail["next_job"] == tail["job"]+1, "BAD_HANDOFF")
    elif state not in ("LEASE", "BATCH", "PREPARE", "STAGE"):
        return "RECONCILE_ONLY"
    elif now <= tail["lease_until"]+900:
        return "WAIT_LEASE"
    if not ended(tail["tick"]):
        return "WAIT_WORKER"
    return "TAKEOVER"


def recover_plan(j, cursor, extra):
    """Only the current offset may have uncommitted evidence."""
    pending = None
    for c in j.links[ANCHOR:]:
        if c["state"] in ("PREPARE", "STAGE"):
            pending = c["plan"]
        if c["state"] == "BATCH":
            pending = None
    stem = NAME % cursor
    if not pending and cursor == OFFSET:
        pending = dict(start=cursor, end=cursor+480, attempt=1, legacy=True,
                       intent=stem+".intent", result=stem+".json.gz", control=stem+".B10.json",
                       ids={}, parts=[])
    if not pending:
        need(not extra, "UNLINKED_WRITE")
        return None
    need(pending["start"] == cursor and cursor < pending["end"] <= min(TOTAL,cursor+480)
         and 1 <= pending["attempt"] <= LIMIT, "BAD_RESERVATION")
    allowed = {pending[k] for k in ("intent","result","control")} | {
        r["name"] for r in pending["parts"]}
    need(extra <= allowed, "UNLINKED_WRITE")
    for n in extra:
        if n in pending["ids"]:
            need(j.cache[n]["id"] == pending["ids"][n], "WRONG_RESERVED_ID")
    if pending["legacy"]:
        need(pending["intent"] in extra, "LEGACY_INTENT_MISSING")
        j.load(pending["intent"], INTENT_SHA)
    need(pending["control"] not in extra or pending["result"] in extra, "ORPHAN_CONTROL")
    return pending



def audit_absence(j, plan):
    # The R3.1 POST id was not journaled. No repeat of that POST. Check exact
    # names, including removed objects, from the original owner and parent.
    names = {plan["result"], plan["control"], plan["intent"]}
    names.update(r["name"] for r in plan["parts"])
    if plan["legacy"]:
        names.update([NAME % OFFSET+".json.gz", NAME % OFFSET+".B10.json"])
    for i in range(2):
        if i:
            time.sleep(2)
        own = j.d.get(j.folder)
        need(private(own) and own["parents"] == [j.project] and
             own.get("capabilities", {}).get("canListChildren"), "READ_AUTHORITY")
        listing = j.d.children(j.folder)
        need(len(listing) == len(j.cache) and all(
            m["name"] in j.cache and m["id"] == j.cache[m["name"]]["id"]
            and private(m) for m in listing), "LATE_WRITE")
        for n in sorted(names):
            if n in j.cache:
                continue
            need(re.fullmatch(r"[a-zA-Z0-9_.-]+",n), "BAD_NAME")
            rows, token = j.d.page(f"'{j.folder}' in parents and name = '{n}'")
            need(not rows and not token, "LATE_OR_TRASHED")
            if n in plan["ids"]:
                unoccupied(j.d, plan["ids"][n])
    return dict(checks=2, names=sorted(names), found=sorted(names & j.cache.keys()),
                at=utc(), previous_post="UNKNOWN" if plan["legacy"] else "RECONCILED")


def decision_size(work, cursor, control, free, seconds, rate):
    metrics = control["drive"]
    pressure = bool(metrics.get("limited") or metrics.get("errors") or
                    metrics.get("rps",12) < 8 or control["workers"] < 4)
    cap = min(POLICY["batch"], 120 if pressure else 480,
              max(1,int((seconds-900)*rate*0.6)))
    volume = min((32 if pressure else 112)*1024**2, max(1, free//16))
    total = 0
    for i, item in enumerate(work[cursor:cursor+cap]):
        size = int((item["live"] or {}).get("size") or 0)
        if i and total+size > volume:
            return i
        total += size
    return min(cap, len(work)-cursor)


def intent_for(part):
    return dict(snapshot=SNAP, calls="Drive GET only", market_requests=0,
                raw_authorized=False, tasks=[[x["task_key"], digest(
                    ["drive-read",x["file_id"],x["stored_sha256"]])] for x in part])


def reserve(j, cursor, part, previous):
    stem = NAME % cursor
    plan = json.loads(encode(previous)) if previous else dict(start=cursor,
        end=cursor+len(part), attempt=0, legacy=False, intent=stem+".intent",
        result=stem+".json.gz", control=stem+".B10.json", ids={}, parts=[])
    expected = intent_for(part)
    need(plan["end"] == cursor+len(part), "PLAN_SIZE")
    if plan["intent"] in j.cache:
        need(j.load(plan["intent"]) == encode(expected), "INTENT_DRIFT")
    evidence = audit_absence(j,plan) if previous else None
    saved = plan["result"] in j.cache
    verified = plan["control"] in j.cache
    need(not verified or saved, "ORPHAN_CONTROL")
    if not saved and plan["legacy"] and plan["attempt"] == 1:
        # A new namespace for the read-only reconstruction, never a replay
        # of the old ambiguous upload or a second market request.
        plan.update(result=stem+".r32.json.gz",control=stem+".r32.B10.json")
    complete_parts = bool(plan["parts"]) and all(r["name"] in j.cache for r in plan["parts"])
    if saved or complete_parts:
        # A fully staged result spends no further original read attempt.
        # Bound the unfinished publication too, even across lost leases.
        plan["finish_attempt"] = plan.get("finish_attempt",0)+1
        need(plan["finish_attempt"] <= LIMIT, "FINISH_LIMIT")
    else:
        need(plan["attempt"] < LIMIT, "ATTEMPT_LIMIT")
        plan["attempt"] += 1
    for key in ("intent","result","control"):
        n = plan[key]
        if n not in plan["ids"]:
            plan["ids"][n] = j.cache[n]["id"] if n in j.cache else j.alloc()
        if n in j.cache:
            need(plan["ids"][n] == j.cache[n]["id"], "WRONG_RESERVED_ID")
    mode = "COMMIT_ONLY" if verified else "VERIFY_ONLY" if saved else (
        "RESTORE_PARTS" if plan["parts"] else "RECHECK" if previous else "READ")
    j.d.write_context = dict(task_key=digest(expected["tasks"]), attempt=plan["attempt"],
                             task_keys=[t[0] for t in expected["tasks"]],
                             finish_attempt=plan.get("finish_attempt",0),
                             start=cursor, run=j.tick, executor=j.executor)
    j.active_plan = plan
    j.advance("PREPARE", [], cursor, plan=plan, repair=mode,
              reconciliation=evidence, task_key=digest(expected["tasks"]))
    if plan["intent"] not in j.cache:
        j.put(plan["intent"],encode(expected),plan["ids"][plan["intent"]])
    need(j.load(plan["intent"]) == encode(expected), "INTENT_DRIFT")
    return plan, mode


def split_rows(rows, cap):
    data = packed(rows)
    if len(data) <= cap:
        yield rows, data
    else:
        need(len(rows)>1, "ROW_TOO_LARGE")
        mid = len(rows)//2
        yield from split_rows(rows[:mid],cap)
        yield from split_rows(rows[mid:],cap)


def read_rows(j, body, shards):
    raw = j.load(body["name"],body["sha256"])
    if not shards:
        return unpack(raw)
    manifest = unpack(raw)
    need(manifest["parts"] == shards and manifest["schema"] == "R32_ROWS",
         "SHARD_INDEX")
    rows = []
    for shard in shards:
        rows.extend(unpack(j.load(shard["name"],shard["sha256"])))
    need(len(rows)==manifest["count"] and digest(rows)==manifest["digest"], "SHARD_HASH")
    return rows


def stage(j, plan, part, reader):
    """Produce only missing ranges. Previously stored shards have an immutable hash."""
    name = plan["result"]
    shards = []
    if name not in j.cache:
        if not plan["parts"]:
            rows = reader(part)
            segments = list(split_rows(rows,CHUNK))
            if len(segments)==1:
                j.put(name,segments[0][1],plan["ids"][name])
            else:
                low = 0
                for i,(group,blob) in enumerate(segments):
                    n = name+".part-%05d" % i
                    plan["ids"][n] = j.alloc()
                    plan["parts"].append(dict(name=n,sha256=sha(blob),start=low,
                                               end=low+len(group)))
                    low += len(group)
                j.advance("STAGE",[],plan["start"],plan=plan)
        else:
            segments = None
        if plan["parts"]:
            complete = []
            for i,r in enumerate(plan["parts"]):
                n = r["name"]
                need(len(complete)==r["start"]<r["end"]<=len(part),"SHARD_RANGE")
                if n not in j.cache:
                    body = segments[i][1] if segments else packed(
                        reader(part[r["start"]:r["end"]]))
                    need(sha(body)==r["sha256"],"SHARD_DRIFT")
                    j.put(n,body,plan["ids"][n])
                segment = unpack(j.load(n,r["sha256"]))
                need(len(segment)==r["end"]-r["start"],"SHARD_COUNT")
                complete.extend(segment)
            need(len(complete)==len(part),"SHARD_COUNT")
            parts = [ref(j.cache[r["name"]]) for r in plan["parts"]]
            j.put(name,packed(dict(schema="R32_ROWS",parts=parts,count=len(part),
                                   digest=digest(complete))),plan["ids"][name])
    if plan["parts"]:
        shards = unpack(j.load(name))["parts"]
        need(len(shards)==len(plan["parts"]),"SHARD_INDEX")
        for r,m in zip(plan["parts"],shards):
            need(r["name"]==m["name"] and r["sha256"]==m["sha256"] and
                 m["id"]==plan["ids"][r["name"]],"SHARD_ID")
            same(m,j.cache[r["name"]])
    return ref(j.cache[name]), shards


def handle(j, cursor, part, pending, control, reader, register):
    plan, mode = reserve(j,cursor,part,pending)
    body, shards = stage(j,plan,part,reader)
    name = plan["control"]
    if name in j.cache:
        existing = json.loads(j.load(name))
        same(existing["roundtrip"],j.cache[body["name"]])
        body = existing["roundtrip"]
    rows = read_rows(j,body,shards)
    keyset = hub.independent(part,rows,register)
    for x,y,task in zip(part,rows,intent_for(part)["tasks"]):
        need(task[1] == y["request_key"] and all(x[k]==y[k] for k in (
            "scope","dataset","folder_period","destination")), "ROW_IDENTITY")
    observed = sum(bool(x.get("sha256")) for x in rows)
    checks = dict(keyset=keyset,observed=observed,rows=len(rows),held=len(rows)-observed,
                  issue_counts=hub.Counter(k for r in rows for k in r["issues"]),
                  roundtrip=body,lane_counts=hub.lanes(part),raw_authorized=False)
    if name not in j.cache:
        j.put(name,encode(dict(checks,at=utc(),resources=control)),plan["ids"][name])
    b10 = json.loads(j.load(name))
    need(all(b10[k]==v for k,v in checks.items()),"CONTROL_DRIFT")
    intent = ref(j.cache[plan["intent"]])
    if plan["legacy"]:
        need(intent["sha256"] == INTENT_SHA, "LEGACY_INTENT_CHANGED")
    j.advance("BATCH",[intent,body,ref(j.cache[name])],cursor+len(part),start=cursor,
              validated=observed,shards=shards,attempt=plan["attempt"],repair=mode,
              task_key=j.d.write_context["task_key"], issue_counts=checks["issue_counts"],
              lanes=checks["lane_counts"])
    j.active_plan = None
    j.d.write_context = dict(run=j.tick,executor=j.executor)
    return observed



def capacity(d):
    quota = d.about()
    free = int(quota["limit"])-int(quota["usage"]) if quota.get("limit") else 2**62
    need(free > 2_000_000_000, "DRIVE_RESERVE")
    return free


def roll_forward(j, cursor, initial, cause):
    need(cursor >= initial and cursor <= TOTAL, "BAD_PROGRESS")
    # A window bounds how many worker sessions belong to a budget period.
    # The campaign, cursor and per-key attempts never restart at its boundary.
    if cursor == initial and cursor != TOTAL:
        raise Stop("NO_PROGRESS")
    j.advance("CONTINUE", [], cursor, next_job=j.job+1, reason=cause,
              next_window=j.job//POLICY["max_jobs"]+1, remaining=TOTAL-cursor)
    return "CONTINUE"


def run_batches(j, snapshot, history, cursor, pending, cp, gh, tasks):
    seed, work, prior, exp = snapshot
    initial = cursor
    wrong = {x["file_id"] for x in history[2]}
    rate = 1.
    free = capacity(j.d)
    pause = hub.threading.Event()
    step = 0
    while cursor < TOTAL:
        seconds = j.until-time.time()
        if seconds < 1500:
            return roll_forward(j,cursor,initial,"TIME_BOUNDARY")
        if step and not step%10:
            free = capacity(j.d)
        control = hub.scale(j.d,j.d.metrics(),0)
        count = (pending["end"]-cursor if pending else
                 decision_size(work,cursor,control,free,seconds,rate))
        control.update(count=count, remaining_seconds=int(seconds),
                       drive_reserve_ok=True, capacity_enforced=True)
        part = work[cursor:cursor+count]
        start = time.monotonic()

        def reader(rows):
            return hub.read_group(j.d,rows,control,wrong,prior["register"],pause)

        handle(j,cursor,part,pending,control,reader,prior["register"])
        cursor += count
        elapsed = max(1.,time.monotonic()-start)
        rate = 0.5*rate+0.5*count/elapsed
        step += 1
        pending = None
        if pause.is_set():
            return roll_forward(j,cursor,initial,"PAUSE_SERVICE")
        if time.time()+max(1600,elapsed*2)>j.until:
            return roll_forward(j,cursor,initial,"TIME_BOUNDARY")
    need(cursor==len(work)==TOTAL,"SHORT_SCAN")
    # Give the final rollup its own full budget when the session is already old.
    if j.until-time.time() < 10800 and initial < TOTAL:
        return roll_forward(j,cursor,initial,"FINAL_AUDIT_DUE")
    hub.complete(j,j.d,snapshot,history,cp,gh,tasks,"SCAN_ENDED")
    return "TERMINAL"


def block(j,exc):
    # A failed checkpoint POST must never be replaced with an error in the same slot.
    plan = getattr(j,"active_plan",None) or {}
    attempt = plan.get("finish_attempt",plan.get("attempt",1))
    reason = hub.safe(exc)
    if j.links[-1]["state"]=="TERMINAL":
        return
    retry = (bool(plan) and attempt < LIMIT and isinstance(exc,DriveError)
             and (exc.transient or exc.code==404) and not exc.hard)
    for event in j.d.write_events:
        post = event.get("first_post_error")
        if post and event.get("outcome")=="UNCONFIRMED" and not post.get("transient"):
            retry = False
    body = dict(snapshot=SNAP,executor=j.executor,root=ROOT_RUN,tick=j.tick,
                job=j.job,previous=j.last,pending_slot=j.slot,processed=j.links[-1]["processed"],
                at=utc(),reason=reason,error=diagnostic(exc),attempt=attempt,
                open_batch=plan,writes=list(j.d.write_events),raw_authorized=False,
                instruction="Inspect reserved ids and private listing first; keep successful reads.")
    if getattr(j,"checkpoint_pending",False):
        # Quarantine an ambiguous slot outside the campaign journal for reconciliation.
        from .qa007_store import fixed
        name = "QA007-R32-RECONCILE-"+j.tick+".json"
        if not j.d.children(j.project,name):
            fixed(j.d,j.alloc(),j.project,name,encode(body))
        return
    receipt = j.put("BLOCKED-%d.json"%j.job,encode(body))
    j.advance("BLOCKED",[receipt],body["processed"],reason=reason,
              retryable=retry,attempt=attempt)


def resume(e,d,revision,ended):
    # This endpoint has no create-campaign mode, even for the reviewed push.
    tick = e["GITHUB_RUN_ID"]
    started = time.time()
    cp,state,_,_,_,gh = hub.locate(d)
    inv.pinned(encode(cp),"checkpoint")
    inv.pinned(encode(state),"state")
    tasks = descend(d,cp["shared_folder_id"],"Tasks")
    p = descend(d,tasks,PROJECT)
    need(sha(p.encode())==SCOPE, "PULSE_PROJECT")
    names = [x["name"] for x in d.children(p)]
    if "QA007_CURRENT.json" in names:
        return "CLOSED"
    if any(s.startswith("QA007-R32-RECONCILE-") for s in names):
        return "RECONCILE_ONLY"
    marker = "R3-CAMPAIGN-"+ORIGINAL+".json"
    need([s for s in names if s.startswith("R3-CAMPAIGN-")]==[marker] and
         json.loads(child(d,p,marker))==dict(commit=ORIGINAL,snapshot=SNAP,
             root=ROOT_RUN,raw_authorized=False),"FOREIGN_CAMPAIGN")
    folder = descend(d,p,SNAP+"-"+ROOT_RUN)
    keys = sorted(x["name"] for x in d.children(folder)
                  if re.fullmatch(r"CHECKPOINT-\d{6}\.json",x["name"]))
    need(keys and keys[-1] == "CHECKPOINT-%06d.json"%len(keys)
         and len(keys)>=ANCHOR,"MISSING_CHAIN")
    tail = json.loads(child(d,folder,keys[-1]))
    need(tail["snapshot"]==SNAP and tail["raw_authorized"] is False and
         (len(keys)==ANCHOR or tail.get("executor")==revision),"FOREIGN_TAIL")
    choice = decision(tail,ended,time.time())
    if choice=="TERMINAL":
        return hub_terminal(d,p)
    if choice!="TAKEOVER":
        return choice
    need(tail["tick"]!=tick and not e.get("QA_REQUESTS_SHA"), "REPLAY_OR_MARKET_DRIFT")
    root = json.loads(child(d,folder,"B00-ROOT.json",ROOT_SHA))
    env = root["env"]
    need(env["commit"]==ORIGINAL and env["policy"]==POLICY and
         env["predecessor"]==hub.predecessor(d,p), "HISTORY_DRIFT")
    current = json.loads(child(d,descend(d,tasks,"FD-BRONZE-DAILY-001","R3_RUNS"),"CURRENT.json"))
    need(current["active"] is None and current["revision"]==9 and
         current["latest"]["run"]=="49972575963" and not current["raw_authorized"],
         "DAILY_DRIFT")
    d.write_events = []
    d.write_context = dict(run=tick,executor=revision)
    j = Journal(d,p,SNAP,env,tail["job"]+1)
    j.executor, j.tick = revision,tick
    j.owner = ROOT_RUN+"-"+str(j.job)+"-"+revision
    j.until = started+POLICY["minutes"]*60
    cursor, extras = prefix(j)
    need(j.links[-1]==tail, "TAIL_CHANGED")
    pending = recover_plan(j,cursor,extras)
    snapshot = hub.restore(j)
    seed, work, prior, exp = snapshot
    need(seed["count"]==len(work)==TOTAL and
         digest(current)==prior["head"] and len(prior["units"])==3972 and
         len({x["task_key"] for x in work})==TOTAL and
         len({x["file_id"] for x in work})==TOTAL,"INPUT_DRIFT")
    if pending:
        part = work[cursor:pending["end"]]
        if pending["intent"] in j.cache:
            need(j.load(pending["intent"])==encode(intent_for(part)), "INTENT_DRIFT")
        audit_absence(j,pending)
    history = hub.immutable(d,tasks,p)
    need(time.time()+1800 < j.until, "PREFLIGHT_BUDGET")
    need(ended(tail["tick"]) and not d.children(p,"QA007_CURRENT.json"),"FENCE_CHANGED")
    unoccupied(d,j.slot)
    j.recovering = tail["state"]!="CONTINUE"
    try:
        j.advance("LEASE", [], cursor, resume_from=tail["state"],anchor=BLOCK_SHA,
                  original_commit=ORIGINAL,previous_tick=tail["tick"],remaining=TOTAL-cursor)
        return run_batches(j,snapshot,history,cursor,pending,cp,gh["id"],tasks)
    except Exception as exc:
        if getattr(j,"checkpoint_pending",False) or j.links[-1]["owner"] == j.owner:
            block(j,exc)
        raise


def hub_terminal(d,p):
    from .qa007_pulse import plan
    action,_ = plan(d,p,ORIGINAL,"",False)
    return action if action in ("TERMINAL","CLOSED","PARTIAL_STOP") else "RECONCILE_ONLY"



def save_report(j, name, body):
    if len(body)<=CHUNK or not hasattr(j,"executor"):
        return j.put(name,body)
    parts = []
    checked = hub.hashlib.sha256()
    for i in range(0,len(body),CHUNK):
        segment = body[i:i+CHUNK]
        n = name+".part-%05d"%(i//CHUNK)
        m = j.put(n,segment)
        checked.update(j.load(n,m["sha256"]))
        parts.append(m)
    need(checked.hexdigest()==sha(body),"REPORT_SHARD_HASH")
    return j.put(name+".parts.json",encode(dict(schema="R32_BYTES",name=name,
                 sha256=sha(body),size=len(body),parts=parts)))


def official_gaps(prior, live, found, calendar):
    # A calendar alone is no proof of a published file. Require an actual
    # authenticated official delivery in the frozen Daily ledger. Missing
    # observation and missing exact published bytes are distinct questions.
    from .qa007_policy import OFFICIAL
    bykey = {x["key"]:x for x in prior["units"] if x["source"] in OFFICIAL}
    present = {m.get("sha") for m in live.values()}
    lost = []
    for fid,r in prior["register"].items():
        unit = bykey.get(r["task_key"])
        if (not unit or unit.get("stage")!="FILE_VERIFIED" or
                r["stage"]!="FILE_VERIFIED" or not r.get("sha256")
                or unit.get("request_key")!=r["request_key"]):
            continue
        if fid not in live and r["sha256"] not in present:
            lost.append(dict(source=unit["source"],dataset=unit["dataset"],
                       period=unit["period"],key=unit["key"],original=fid,
                       sha256=r["sha256"],daily=prior["head"],
                       action="RESTORE_CONFIRMED_OFFICIAL_FILE",
                       current_web_availability="UNKNOWN",market_requests=0))
    for item in calendar:
        item["availability"] = ("OBSERVED" if item["status"]=="HAS_OBSERVATION"
                                else "UNKNOWN_REQUIRES_OFFICIAL_CONTENT")
    return lost
