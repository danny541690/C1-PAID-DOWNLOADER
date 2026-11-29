"""Run bounded FinMind workers with one durable batch writer and one B00 broker."""

from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from http.client import IncompleteRead
from time import monotonic, time
from urllib.error import HTTPError

from . import autonomous_quota as quota, bulk_batch
from .archive import compress_original
from .bronze_capture import POLICY, page_response
from .bulk_manifest import packed_limit
from .drive_retry import error_class, operation_scope, transient
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .quota import REBALANCE_MS
from .release_rehearsal import require
from .v26_capacity import flight_bytes, keep_readback

WORKERS = 8
MAX_ATTEMPTS = 4
TRANSIENT_SOURCE = {"BRONZE_INVALID_JSON", "BRONZE_TRUNCATED_BODY", "TRUNCATED_CONTENT_LENGTH",
                    "PARTIAL_HTTP_RESPONSE", "IncompleteRead", "EOFError"}


def pending_request(batch, item, task, stage_id, now, run, *, attempt_limit=MAX_ATTEMPTS):
    position, attempt = len(task["pages"]), task["attempts"] + 1
    require(attempt <= attempt_limit, "BRONZE_ATTEMPT_BUDGET")
    params = bulk_batch.page_params(item, task["pages"])
    identity = [POLICY, batch["index_sha256"], item["request_id"], position, attempt]
    if item.get("rc_prior_repair"):
        identity.append(item["rc_prior_repair"]["error_id"])
    grant = digest(encode(identity))
    return {"id": stage_id, "params": params, "position": position, "attempt": attempt, "grant_id": grant,
            "run": run, "at": now, "lane": "B09" if attempt > 1 or item.get("legacy_repair") else item["lane"], "lease_until": now + 180}


def page_metadata(item, pending, raw, packed, encoding):
    cursor, _, _ = page_response(item, pending["params"], raw)
    return {"position": pending["position"], "attempt": pending["attempt"], "params": pending["params"],
            "staging_id": pending["id"], "next": cursor, "raw_sha": digest(raw), "packed_sha": digest(packed),
            "raw_bytes": len(raw), "bytes": len(packed), "transport_content_encoding": encoding}


def capture_body(item, pending, transport, *, ticket=None):
    from . import rd_large

    key = item["request_id"]
    large = rd_large.enabled(item)
    with operation_scope(pending["lane"], key):
        try:
            outcome, response = transport.fetch(pending["params"], item["raw_limit"], identifier=pending["grant_id"], lane=pending["lane"],
                                                **({"ticket": ticket} if ticket else {}), **({"large_item": item} if large else {}))
        except quota.Deferred as error:
            reason = str(error)
            if reason in {"B00_NEXT_PACED_SLOT", "B00_PROVIDER_AUTHORIZATION_HOLD"}:
                return {"event": "NOT_CHARGED", "message": reason, "retry_at": ((error.due or 0) + 999) // 1000}, None
            if reason == "RD_PERMIT_NOT_DUE":
                return {"event": "PERMIT_NOT_DUE", "message": reason}, None
            if reason == "RD_RESERVED_NOT_SENT":
                return {"event": "RESERVED_NOT_SENT", "message": reason, "retry_at": ((error.due or 0) + 999) // 1000}, None
            return {"event": "UNCERTAIN", "message": reason}, None
        if response is None:
            code = outcome.get("provider_code")
            message = outcome.get("message", outcome["status"])
            retry = code in {402, 429} or outcome["retryable"] or message in TRANSIENT_SOURCE
            return {"event": "HTTP_ATTEMPT", "message": str(message), "provider_code": code, "retryable": retry,
                    "elapsed_seconds": outcome["elapsed_seconds"], "retry_after_header": outcome.get("retry_after"),
                    "source_error_message": outcome.get("source_error_message")}, None
        if large:
            packed, layout = response
            try:
                page = rd_large.page(item, pending, packed, layout)
            except ValueError:
                packed.close()
                raise
            return {"event": "HTTP_ATTEMPT", "message": "NATIVE_RESPONSE_STAGED", "page": page,
                    "elapsed_seconds": outcome["elapsed_seconds"], "compression_seconds": round(packed.compression, 5)}, packed
        raw, encoding, *compressed_body = response
        raw_sha = digest(raw)
        started = monotonic()
        packed = compressed_body[0] if compressed_body else compress_original(raw)[0]
        compressed = compressed_body[1] if compressed_body else monotonic() - started
        try:
            require(outcome.get("raw_sha256") == raw_sha, "BRONZE_TRANSPORT_RAW_SHA")
            page = page_metadata(item, pending, raw, packed, encoding)
        except ValueError as error:
            reason = str(error) if str(error).startswith("BRONZE_") else "BRONZE_QUERY_OR_NATIVE_CONTRACT_INVALID"
            return {"event": "HTTP_ATTEMPT", "message": reason, "raw_sha": raw_sha,
                    "packed_sha": digest(packed), "retryable": reason in TRANSIENT_SOURCE}, None
        return {"event": "HTTP_ATTEMPT", "message": "NATIVE_RESPONSE_STAGED", "page": page,
                "elapsed_seconds": outcome["elapsed_seconds"], "compression_seconds": round(compressed, 5)}, packed


def capture(batch, item, pending, access, transport, interrupt):
    outcome, packed = capture_body(item, pending, transport)
    if packed is None:
        return outcome
    with operation_scope(pending["lane"], item["request_id"]):
        try:
            bulk_batch.stage_blob(batch, item, pending, packed, access)
            if interrupt:
                raise OSError("isolated interruption after durable upload")
        except (OSError, IncompleteRead, RuntimeError, ValueError):
            return outcome | {"message": "STAGING_RESULT_UNCERTAIN"}
        return outcome


def add_history(task, pending, outcome, now):
    finding = {"at": now, "run": pending["run"], "grant_id": pending["grant_id"], "page": pending["position"],
               "attempt": pending["attempt"], "lane": pending["lane"], "staging_id": pending["id"]}
    finding.update({key: value for key, value in outcome.items() if key != "page"})
    if page := outcome.get("page"):
        finding.update({key: page[key] for key in ("raw_sha", "packed_sha")})
    if pending.get("permit"):
        finding["permit"] = pending["permit"]
    return task | {"history": task.get("history", []) + [finding]}


def apply_result(item, task, outcome, now):
    pending = task["pending"]
    if outcome["event"] == "NOT_CHARGED":
        result = {key: value for key, value in task.items() if key != "pending"}
        if outcome["message"] == "B00_PROVIDER_AUTHORIZATION_HOLD":
            return add_history(result, pending, outcome, now) | {"status": "BLOCKED", "reason": outcome["message"]}
        return result | {"status": "READY", "attempts": pending["attempt"] - 1,
                         "retry_after": max(now + 1, outcome["retry_at"]), "reason": outcome["message"]}
    result = add_history(task, pending, outcome, now)
    if outcome["message"] == "NATIVE_RESPONSE_STAGED":
        return bulk_batch.staged_task(item, result, outcome["page"])
    if outcome["event"] == "UNCERTAIN" or outcome["message"] == "STAGING_RESULT_UNCERTAIN":
        return result | {"reason": outcome["message"], "pending": pending | {"expected_page": outcome.get("page")}}
    if outcome.get("retryable"):
        return bulk_batch.retry_task(result, outcome["message"], now)
    return {k: v for k, v in result.items() if k != "pending"} | {"status": "REPAIR", "reason": outcome["message"]}


def note_event(events, key, pending, outcome):
    grant = pending["grant_id"]
    if not any(row["request_id"] == grant for row in events):
        entry = {"kind": "download", "run": pending["run"], "at": pending["at"], "task_id": key,
                 "request_id": grant, "lane": pending["lane"], "unconfirmed": outcome["event"] == "UNCERTAIN"}
        if pending.get("permit"):
            entry |= {"permit": pending["permit"], "source_disposition": outcome["event"]}
        events.append(entry)


def recover(batch, record, journal, access, now):
    tasks, events = dict(record["state"]["tasks"]), list(record["state"]["events"])
    for item in batch["items"]:
        key = item["task_id"]
        task = tasks[key]
        if task["status"] != "REQUESTING" or task["pending"]["lease_until"] > now:
            continue
        pending = task["pending"]
        try:
            raw, packed = bulk_batch.read_stage(batch, item, pending, access)
            witness = pending.get("expected_page")
            page = page_metadata(item, pending, raw, packed, witness["transport_content_encoding"] if witness else "UNKNOWN_AFTER_INTERRUPTION")
            require(witness is None or witness == page, "BRONZE_STAGE_RECOVERY_SHA")
        except HTTPError as error:
            if error.code != 404:
                if transient(error):
                    continue
                raise
            outcome = {"event": "UNCERTAIN", "message": "UNKNOWN_REQUEST_OR_STAGE", "retryable": True}
        except (ValueError, RuntimeError, EOFError, IncompleteRead) as error:
            outcome = {"event": "UNCERTAIN", "message": error_class(error), "retryable": False}
        else:
            outcome = {"event": "RECOVERED", "message": "NATIVE_RESPONSE_STAGED", "page": page}
        if outcome["event"] == "UNCERTAIN":
            tasks[key] = apply_result(item, task, outcome | {"event": "RECOVERY_FAILED"}, now)
        else:
            tasks[key] = apply_result(item, task, outcome, now) | {"recovered": True}
        note_event(events, key, pending, outcome)
    if tasks != record["state"]["tasks"]:
        return advance(journal, record, tasks=tasks, events=events)
    return record


def lane_plan(batch, tasks, now):
    pending = defaultdict(lambda: {"count": 0, "priority": 1, "wait_ms": 0, "recent_completed": 0})
    for item in batch["items"]:
        task = tasks[item["task_id"]]
        lane = "B09" if task["attempts"] or item.get("legacy_repair") else item["lane"]
        row = pending[lane]
        if task["status"] == "READY":
            row["count"] += 1
            row["priority"] = 2 if lane == "B09" else 1
            row["wait_ms"] = max(row["wait_ms"], max(0, now - task.get("ready_at", now)) * 1000)
        elif task["status"] in {"STAGED", "BRONZE_CAPTURE_VERIFIED"}:
            row["recent_completed"] += 1
    return dict(pending)


def ready_wave(batch, tasks, allocation, limit, now):
    lanes = defaultdict(deque)
    for item in batch["items"]:
        task = tasks[item["task_id"]]
        if task["status"] == "READY" and task.get("retry_after", 0) <= now:
            lanes["B09" if task["attempts"] or item.get("legacy_repair") else item["lane"]].append(item)
    ordered = sorted(lanes, key=lambda lane: (-allocation.get(lane, 0), lane))
    chosen = []
    while ordered and len(chosen) < limit:
        for lane in ordered:
            chosen.append(lanes[lane].popleft())
            if len(chosen) == limit:
                break
        ordered = [lane for lane in ordered if lanes[lane]]
    return chosen


def dispatch(batch, record, journal, access, run, transport, capacity, *, workers=WORKERS, ceiling=96, interrupt=False,
             recovery_now=None, budget_seconds=620):
    bulk_batch.check_batch(batch, record)
    require(batch["capture_policy"] == POLICY and 0 < workers <= WORKERS, "BRONZE_DISPATCH_POLICY")
    initial = int(time())
    record = recover(batch, record, journal, access, recovery_now or initial)
    status = capacity.check(flight_bytes(batch, record, native=True), new_batch=True)
    record = keep_readback(status, record, journal)
    if not status["can_admit"]:
        return record
    broker = transport.broker
    sent = sum(event["run"] == run for event in record["state"]["events"])
    stop = monotonic() + budget_seconds
    plan = None
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while sent < ceiling and monotonic() < stop:
            now = int(time())
            if broker.book["auth_hold"] or broker.book["paused"] > broker.clock():
                break
            tasks, events = dict(record["state"]["tasks"]), list(record["state"]["events"])
            if not plan or broker.clock() - plan["as_of_ms"] >= REBALANCE_MS:
                plan = broker.plan(lane_plan(batch, tasks, now))
            wave = ready_wave(batch, tasks, plan["lane_allocations"], min(workers, ceiling - sent), now)
            admitted = []
            for item in wave:
                status = capacity.check(flight_bytes(batch, record, native=True), 2 * packed_limit(item), reserve=True)
                if status["can_admit"]:
                    admitted.append(item)
            record = keep_readback(status, record, journal)
            if not admitted:
                break
            work = []
            for item, file_id in zip(admitted, journal.new_ids(len(admitted)), strict=True):
                key = item["task_id"]
                task = tasks[key]
                pending = pending_request(batch, item, task, file_id, now, run)
                tasks[key] = task | {"status": "REQUESTING", "attempts": pending["attempt"], "pending": pending}
                work.append((item, pending))
            record = advance(journal, record, tasks=tasks)
            completed = list(pool.map(lambda args: capture(batch, *args, access, transport, interrupt), work))
            revised = dict(tasks)
            for (item, pending), outcome in zip(work, completed, strict=True):
                key = item["task_id"]
                revised[key] = apply_result(item, tasks[key], outcome, int(time()))
                if outcome["event"] != "NOT_CHARGED":
                    note_event(events, key, pending, outcome)
                    sent += 1
            record = advance(journal, record, tasks=revised, events=events)
            if interrupt or all(outcome["event"] == "NOT_CHARGED" for outcome in completed):
                break
    return record
