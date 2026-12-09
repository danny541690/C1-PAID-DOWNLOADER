"""Reserved-ID campaign state. The only network dispatches are committed attempts."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import gzip
import json
from time import time
from urllib.parse import urlsplit

from . import r125_controller as io, r125_p4_public as public, r125_p5_rules as rules
from .cross_run_ledger import DriveJournal
from .drive_retry import map_context
from .integration_pilot import digest, encode
from .quota import retry_deadline
from .r122_intake import require
from .test_archive import GitHub

LEASE = 25 * 60
BATCH = 25
BATCH_SECONDS = 20 * 60
RETRY_SECONDS = 60


def initial(release):
    return {"release": release, "fence": 0, "lease": None, "tasks": {}, "attempts": {},
            "batches": {}, "published": None}


def passing_lease(state, run, fence, now):
    lease = state["lease"]
    return lease and lease["worker"] == run and lease["fence"] == fence and lease["expires"] > now


def acquire(state, worker, now, previous_terminal=False):
    lease = state["lease"]
    if lease and lease["worker"] != worker:
        require(previous_terminal, "P5_PREVIOUS_RUN_HAS_NOT_TERMINATED")
    state["fence"] += 1
    state["lease"] = {"worker": worker, "fence": state["fence"], "heartbeat": now, "expires": now + LEASE}
    return state["fence"]


def used(state):
    attempts = state["attempts"].values()
    paid = [a for a in attempts if a["channel"] == "backer"]
    return {"distinct_backer": len({a["query_hash"] for a in paid}),
            "backer_http": sum(a.get("actual_charged", a["reserved"]) for a in paid),
            "public_http": sum(a["channel"] in {"official", "nonofficial"} for a in attempts),
            "nonofficial_http": sum(a["channel"] == "nonofficial" for a in attempts)}


def capacity(state, task):
    counts = used(state)
    channel = task["channel"]
    if channel == "backer":
        known = any(a.get("query_hash") == task["query_hash"] for a in state["attempts"].values())
        return (known or counts["distinct_backer"] < rules.LIMITS["distinct_backer"]) and (
            counts["backer_http"] + rules.LIMITS["attempts"] <= rules.LIMITS["backer_http"])
    return (counts["public_http"] < rules.LIMITS["public_http"] and
            (channel == "official" or counts["nonofficial_http"] < rules.LIMITS["nonofficial_http"]))


def register(state, tasks):
    for task in tasks:
        native = json.loads(encode(task))
        new = {"task": native, "state": "READY", "attempt_ids": [], "due": 0}
        saved = state["tasks"].setdefault(native["id"], new)["task"]
        require({k:v for k,v in saved.items() if k!="case_ids"} ==
                {k:v for k,v in native.items() if k!="case_ids"}, "P5_TASK_ID_SAME_DIFFERENT_INTENT")
        if "case_ids" in saved or "case_ids" in native:
            saved["case_ids"] = sorted(set(saved.get("case_ids", ())) | set(native.get("case_ids", ())))


def eligible(state, now, *, due_only=True, allow_backer=True):
    return [r["task"] for r in state["tasks"].values() if
            (allow_backer or r["task"]["channel"]!="backer") and
            ((r["state"] in {"READY", "RETRY"} and capacity(state, r["task"])) or r["state"] == "BACKER_RECONCILE") and
            (not due_only or r["due"] <= now)]


def claim(state, task_id, worker, fence, now):
    require(passing_lease(state, worker, fence, now), "P5_DISPATCH_FENCE")
    entry = state["tasks"][task_id]
    task = entry["task"]
    if entry["state"] == "BACKER_RECONCILE":
        attempt = state["attempts"][entry["attempt_ids"][-1]]
        attempt["worker"] = worker
        attempt["fence"] = fence
        attempt["state"] = "STARTED"
        entry["state"] = "STARTED"
        return attempt
    require(entry["state"] in {"READY", "RETRY"} and entry["due"] <= now and capacity(state, task),
            "P5_TASK_DISPATCH_OR_BUDGET")
    number = len(entry["attempt_ids"]) + 1
    require(number <= rules.LIMITS["attempts"], "P5_ATTEMPT_LIMIT")
    ident = rules.canonical([state["release"], task_id, number])
    attempt = {"id": ident, "ordinal": number, "task_id": task_id, "worker": worker, "fence": fence,
               "started_at": now, "channel": task["channel"], "state": "STARTED",
               "query_hash": task.get("query_hash"), "reserved": rules.LIMITS["attempts"] if task["channel"] == "backer" else 1}
    entry["attempt_ids"].append(ident)
    entry["state"] = "STARTED"
    state["attempts"][ident] = attempt
    return attempt


def settle(state, ident, worker, fence, result, now):
    require(passing_lease(state, worker, fence, now), "P5_RESULT_FENCE")
    attempt = state["attempts"][ident]
    entry = state["tasks"][attempt["task_id"]]
    require(attempt["state"] == "STARTED" and attempt["fence"] == fence and entry["state"] == "STARTED",
            "P5_RESULT_WITHOUT_ACTIVE_INTENT")
    if attempt["channel"] == "backer":
        actual = result.get("actual_http", 0) + result.get("uncertain_attempts", 0)
        require(0 <= actual <= attempt["reserved"], "P5_B00_TOTAL_ATTEMPT_FENCE")
        if not result.get("wait"):
            # Preserve the full reservation when B09 could not reconcile an uncertain send.
            attempt["actual_charged"] = attempt["reserved"] if result.get("unknown") else actual
        entry["state"] = "BACKER_RECONCILE" if result.get("wait") else "DONE"
        if result.get("wait") == "STOP_AUTH":
            entry["state"] = "STOP_AUTH"
    elif result["state"] in {"UNKNOWN_TRANSPORT_OUTCOME", "INCOMPLETE_TRANSPORT"} or result.get("http") in {429, 500, 502, 503, 504}:
        entry["state"] = "RETRY" if attempt["ordinal"] < rules.LIMITS["attempts"] else "TECHNICAL_BLOCKED"
    else:
        entry["state"] = "DONE"
    entry["due"] = max(now + RETRY_SECONDS, result.get("next_retry_epoch") or 0) if entry["state"] in {"RETRY", "BACKER_RECONCILE"} else 0
    attempt.update(state="RECOVERABLE" if entry["state"] == "BACKER_RECONCILE" else "RECONCILED",
                   outcome=result, settled_at=now)
    for key, count in used(state).items():
        require(count <= rules.LIMITS[key], "P5_CAMPAIGN_LIMIT_EXCEEDED")


def recover(state, finished_runs, preserved):
    """Each disappeared worker is reconciled before a retry. Lost public sends remain counted."""
    for ident, attempt in state["attempts"].items():
        if attempt["state"] != "STARTED" or tuple(attempt["worker"]) not in finished_runs:
            continue
        entry = state["tasks"][attempt["task_id"]]
        if ident in preserved:
            result = preserved[ident]
            attempt.update(state="RECONCILED_FROM_SAVED_RESPONSE", outcome=result)
            entry["state"] = "DONE"
        elif attempt["channel"] == "backer":
            attempt["state"] = "B09_B10_RECONCILE_REQUIRED"
            entry.update(state="BACKER_RECONCILE", due=0)
        else:
            attempt["state"] = "UNCERTAIN_HTTP_CHARGED"
            entry["state"] = "RETRY" if attempt["ordinal"] < rules.LIMITS["attempts"] else "TECHNICAL_BLOCKED"
            entry["due"] = attempt["started_at"] + RETRY_SECONDS


def official_task(name, url, cases, question, *, channel="official", allowed_nonofficial=()):
    target = urlsplit(url)
    authority = public.HOSTS[public.host(url)] if channel == "official" else None
    if channel != "official":
        require(channel == "nonofficial" and target.scheme == "https" and target.hostname in allowed_nonofficial and
                not target.username and not target.password and target.port in {None, 443} and not target.fragment,
                "P5_PUBLIC_SCOPE")
    require(question and cases, "P5_UNATTRIBUTED_PUBLIC_LOOKUP")
    return {"id": rules.canonical([rules.RULES, name, url, question]), "name": name, "url": url,
            "host": target.hostname, "question": question, "case_ids": sorted(set(cases)), "channel": channel,
            "authority": authority}


def wave(tasks, available):
    """Keep one request per host per wave, and no public traffic alongside B09."""
    waiting = [t for t in tasks if t["channel"] == "backer"]
    if waiting:
        return waiting[:1]
    hosts, result = set(), []
    for task in tasks:
        if task["host"] not in hosts:
            hosts.add(task["host"])
            result.append(task)
        if len(result) == min(4, available):
            break
    return result


def fetch(task):
    info, raw = public.fetch(task["url"], include_retry=True)
    if info.get("retry_after"):
        info["next_retry_epoch"] = retry_deadline(info["retry_after"], int(time()), fallback_seconds=RETRY_SECONDS)
    # A successful HTTP status is transport evidence only, even for a claimed no-data page.
    if raw is not None and info.get("http") == 200 and not raw.strip():
        info["state"] = "EMPTY_TRANSPORT_BODY_UNINTERPRETED"
    return info, raw


def remote_finished(run, attempt):
    if run is None:
        return True
    status = GitHub().json(f"/actions/runs/{run}/attempts/{attempt}")
    return status.get("status") == "completed"


class Campaign:
    def __init__(self, drive, folder, release, worker, deadline=None):
        self.drive, self.folder, self.worker = drive, folder, worker
        self.deadline = deadline if deadline is not None else time() + BATCH_SECONDS
        self.journal = DriveJournal(folder, drive.access)
        if self.journal.head() is None:
            self.journal.initialize(initial(release))
        self.record = self.journal.head()
        require(self.record["state"]["release"] == release, "P5_CAMPAIGN_RELEASE")
        self.fence = None

    @property
    def state(self):
        return self.record["state"]

    def write(self, update, *args):
        edited = deepcopy(self.state)
        result = update(edited, *args)
        edited = json.loads(encode(edited))
        if edited != self.state:
            winner = self.journal.append_and_load(self.record, edited)
            require(winner["state"] == edited, "P5_CAMPAIGN_LOST_CAS")
            self.record = winner
        return result

    def saved_result(self, attempt):
        return io.child_if_present(self.drive, self.folder, f"{attempt['id']}.json")

    def recover_public_body(self, folder, attempt):
        stem = attempt["id"]
        packed = io.child_if_present(self.drive, folder, f"{stem}.raw.gz")
        if packed:
            intent = io.child_if_present(self.drive,self.folder,f"{stem}.http-intent.json")
            if intent is None:
                return None
            recorded = io.read(self.drive,intent)
            raw_bytes = gzip.decompress(io.exact_bytes(self.drive,packed))
            require(digest(raw_bytes) == recorded["sha256"] and len(raw_bytes) == recorded["size"],
                    "P5_RECOVERED_PUBLIC_BODY_MISMATCH")
            return recorded | {"body":packed,"body_encoding":"gzip"}
        original = io.child_if_present(self.drive,folder,f"{stem}.raw")
        if original:
            # An old Drive server normalized this extension. Match the exact dispatch ID
            # and preserve the bytes without fabricating the missing transport status.
            meta = self.drive.meta(original["id"])
            require(meta["name"] == f"{stem}.raw" and meta["parents"] == [folder] and meta["shared"] is False,
                    "P5_LEGACY_PUBLIC_BODY_PARENT")
            return {"state":"ARCHIVED_RESPONSE_WITHOUT_TRANSPORT_METADATA","body":original,
                    "sha256":original["sha256"],"size":original["size"]}
        return None

    def take(self, body_folder):
        now = int(time())
        lease = self.state["lease"]
        old = tuple(lease["worker"]) if lease else None
        terminal = old is None or old == tuple(self.worker) or remote_finished(*old)
        require(terminal, "P5_LIVE_PREDECESSOR_WORKER")
        unknown = [a for a in self.state["attempts"].values() if a["state"] == "STARTED"]
        known = {}
        finished = {old} if old else set()
        for attempt in unknown:
            worker = tuple(attempt["worker"])
            if worker not in finished and worker != tuple(self.worker) and remote_finished(*worker):
                finished.add(worker)
            if worker not in finished:
                continue
            if ref := self.saved_result(attempt):
                known[attempt["id"]] = io.read(self.drive, ref)
            elif attempt["channel"] != "backer":
                if result := self.recover_public_body(body_folder,attempt):
                    known[attempt["id"]] = result
        def start(state):
            recover(state, finished, known)
            return acquire(state, self.worker, now, previous_terminal=terminal)
        self.fence = self.write(start)

    def process(self, body_folder, backer, *, allow_backer=True):
        seen = set()
        while len(seen) < BATCH and time() + 30 < self.deadline:
            now = int(time())
            pending = [t for t in eligible(self.state, now, allow_backer=allow_backer) if t["id"] not in seen]
            batch = wave(pending, BATCH - len(seen))
            if not batch:
                break
            def reserve(state):
                require(passing_lease(state, self.worker, self.fence, now), "P5_HEARTBEAT_FENCE")
                state["lease"].update(heartbeat=now, expires=now + LEASE)
                return [claim(state, t["id"], self.worker, self.fence, now) for t in batch
                        if state["tasks"][t["id"]]["state"] == "BACKER_RECONCILE" or capacity(state, t)]
            intents = self.write(reserve)
            dispatch = [(self.state["tasks"][a["task_id"]]["task"], a) for a in intents]
            if not dispatch:
                break
            if dispatch[0][0]["channel"] == "backer":
                task, intent = dispatch[0]
                results = [(task, intent, backer(task, intent), None)]
            else:
                with ThreadPoolExecutor(max_workers=len(dispatch)) as pool:
                    results = [(task, intent, meta, raw) for (task, intent), (meta, raw) in
                               zip(dispatch, map_context(pool, fetch, (x[0] for x in dispatch)), strict=True)]
            for task, attempt, outcome, body in results:
                if body is not None:
                    stem = attempt["id"]
                    require(outcome["sha256"] == digest(body) and outcome["size"] == len(body), "P5_PUBLIC_BODY_BEFORE_ARCHIVE")
                    io.object_file(self.drive,self.folder,f"{stem}.http-intent.json",outcome)
                    packed = gzip.compress(body,mtime=0)
                    outcome["body"] = io.immutable(self.drive,body_folder,f"{stem}.raw.gz",packed,"application/gzip")
                    outcome["body_encoding"] = "gzip"
                if not outcome.get("wait"):
                    io.object_file(self.drive, self.folder, f"{attempt['id']}.json", outcome)
                self.write(settle, attempt["id"], self.worker, self.fence, outcome, int(time()))
                seen.add(task["id"])
        return sorted(seen)

    def ref(self):
        # Follow the validated head; named lookup is only used to find the readback ID.
        file = self.drive.child(self.folder, self.journal.name(self.record["sequence"]))["id"]
        return io.ref(self.drive, file)
