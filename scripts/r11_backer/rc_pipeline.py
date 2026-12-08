"""Resume B00 work and overlap provider reads, Drive staging, and B10 acceptance."""

from collections import Counter, deque
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from http.client import IncompleteRead
from time import monotonic, sleep, time
from urllib.error import HTTPError

from . import autonomous_quota as quota, bronze_dispatch as rb, bronze_ledgers, bulk_batch, rd_contracts, rd_lanes, rd_quota
from . import rd_large, rd_upload
from .bronze_capture import VERIFIED
from .bulk_manifest import packed_limit
from .drive_retry import RC_ATTEMPTS, RC_DELAY_SECONDS, RetryDue, deadline, error_class, error_message, map_context, operation_scope, recovery_policy, submit, transient
from .live_bronze_admission import advance
from .quota import REBALANCE_MS, HOUR_MS, retry_deadline
from .release_rehearsal import require
from .v26_capacity import flight_bytes, keep_readback

DOWNLOAD_WORKERS = 8
UPLOAD_WORKERS = 4
ACCEPT_WORKERS = 4
REPAIR_WORKERS = 2
MEMORY_LIMIT = 384 * 1024 * 1024


def retry_record(item, task, operation, error, run, now, file_id):
    category = error_class(error)
    key = error.operation if isinstance(error, RetryDue) else operation
    due = error.next_retry_at if isinstance(error, RetryDue) else deadline(error, now)
    history = task.get("rc_errors", [])
    attempt = 1 + sum(row["stage"] == operation for row in history)
    return {"attempt": attempt, "operation": key, "stage": operation, "error_class": category,
            "error_message": error_message(error), "next_retry_at": max(now + RC_DELAY_SECONDS, due), "at": now,
            "task_id": item["task_id"], "request_id": item["request_id"],
            "reservation_id": (task.get("pending") or {}).get("grant_id"), "file_id": file_id, "run_id": run}


def drive_failure(item, task, operation, error, run, now, file_id):
    entry = retry_record(item, task, operation, error, run, now, file_id)
    updated = task | {"rc_errors": task.get("rc_errors", []) + [entry], "reason": entry["error_class"]}
    if transient(error) and entry["attempt"] < RC_ATTEMPTS:
        return updated | {"rc_retry_at": entry["next_retry_at"]}
    return updated | {"status": "REPAIR"}


def after_failure(item, task, outcome, now, cooldown=0, *, attempt_limit=RC_ATTEMPTS):
    if not outcome.get("retryable") or outcome["event"] != "HTTP_ATTEMPT":
        return rb.apply_result(item, task, outcome, now)
    pending = task["pending"]
    changed = rb.add_history(task, pending, outcome, now)
    due = max(now + RC_DELAY_SECONDS, cooldown, retry_deadline(outcome.get("retry_after_header"), now))
    message = outcome["message"]
    entry = {"attempt": pending["attempt"], "operation": "FINMIND_HTTP", "stage": "SOURCE", "error_class": message,
             "error_message": outcome.get("source_error_message") or message, "at": now, "next_retry_at": due, "task_id": item["task_id"],
             "request_id": item["request_id"], "reservation_id": pending["grant_id"], "file_id": pending["id"], "run_id": pending["run"]}
    changed = {k: value for k, value in changed.items() if k != "pending"}
    return changed | {"status": "READY" if pending["attempt"] < attempt_limit else "REPAIR", "reason": message, "retry_after": due,
                      "rc_errors": changed.get("rc_errors", []) + [entry]}


def recover_pending(batch, record, journal, access, now, book, run, *, except_keys=(), attempt_limit=RC_ATTEMPTS,
                    reconcile_uncertain=False):
    """Verify the reserved Drive file and recover an interrupted upload before any source retry."""
    events = list(record["state"]["events"])
    tasks = dict(record["state"]["tasks"])
    charges = {row["id"]: row for row in book["events"]}
    original = {item["task_id"]: item for item in batch["items"]}
    eligible = [(key, task) for key, task in tasks.items() if key not in except_keys and task["status"] == "REQUESTING" and
                task["pending"]["lease_until"] <= now and task.get("rc_retry_at", 0) <= now]

    def inspect(entry):
        key, task = entry
        pending, item = task["pending"], original[key]
        with recovery_policy(deferred=True), operation_scope("B09", key):
            try:
                witness = pending.get("expected_page")
                encoding = witness["transport_content_encoding"] if witness else "UNKNOWN_AFTER_INTERRUPTION"
                if rd_large.enabled(item):
                    capture, shape = rd_large.readback(batch["stage"], bulk_batch.stage_name(item, pending), pending["id"], item, access)
                    try:
                        capture.encoding = encoding
                        page = rd_large.page(item, pending, capture, shape)
                    finally:
                        capture.close()
                else:
                    raw, packed = bulk_batch.read_stage(batch, item, pending, access)
                    page = rb.page_metadata(item, pending, raw, packed, encoding)
                require(not witness or witness == page, "BRONZE_STAGE_RECOVERY_SHA")
            except HTTPError as error:
                if error.code == 404:
                    return key, None, None
                return key, None, error
            except (OSError, ValueError, RuntimeError, EOFError, IncompleteRead) as error:
                return key, None, error
        return key, page, None

    with ThreadPoolExecutor(max_workers=REPAIR_WORKERS) as pool:
        for key, page, error in map_context(pool, inspect, eligible):
            task, item = tasks[key], original[key]
            pending = task["pending"]
            if error:
                tasks[key] = drive_failure(item, task, "STAGING_RECOVERY", error, run, now, pending["id"])
                continue
            if page:
                outcome = {"event": "RECOVERED", "message": "NATIVE_RESPONSE_STAGED", "page": page}
                tasks[key] = rb.apply_result(item, task, outcome, now) | {"recovered": True, "rc_recovered_by_run": run}
                rb.note_event(events, key, pending, outcome)
                events = [row | {"unconfirmed": False} if row["request_id"] == pending["grant_id"] else row for row in events]
                continue
            grant = pending["grant_id"]
            # Absence is conclusive only where the historical active quota snapshot covered the entire attempt.
            covered = book["time_ms"] - HOUR_MS < pending["at"] * 1000 <= book["time_ms"] and not pending.get("rc_quota_unknown")
            if grant not in charges and (covered or task.get("reason") == "B00_NEXT_PACED_SLOT") and not pending.get("expected_page"):
                outcome = {"event": "NOT_CHARGED", "message": "B00_NO_RESERVATION_OR_STAGED_OBJECT", "retry_at": now}
                tasks[key] = rb.apply_result(item, task, outcome, now) | {"rc_never_reserved": grant}
                events = [row for row in events if row["request_id"] != grant or not row.get("unconfirmed")]
            else:
                outcome = {"event": "HTTP_ATTEMPT", "message": "STAGED_OBJECT_CONFIRMED_ABSENT", "retryable": True}
                tasks[key] = after_failure(item, task, outcome, now, attempt_limit=attempt_limit)
                if reconcile_uncertain:
                    tasks[key] |= {"status":"REPAIR","reason":"P2_SOURCE_OUTCOME_UNCERTAIN_RECONCILE_FIRST",
                                   "uncertain_reservation":grant}
                rb.note_event(events, key, pending, {"event": "UNCERTAIN"})
    if tasks != record["state"]["tasks"]:
        return advance(journal, record, tasks=tasks, events=events)
    return record


def due(task):
    pending = task.get("pending") or {}
    return max(task.get("retry_after", 0), task.get("rc_retry_at", 0), task.get("accept_retry_at", 0), pending.get("lease_until", 0))


def summarize_timings(samples):
    def percentile(values, n):
        ordered = sorted(values)
        return round(ordered[min((len(ordered) * n + 99) // 100 - 1, len(ordered) - 1)], 5)

    return {stage: {"n": len(values), "p50_seconds": percentile(values, 50), "p95_seconds": percentile(values, 95)}
            for stage, values in samples.items() if values}


def dispatch(batch, record, journal, access, run, transport, capacity, destination, *, reference=None,
             prior_book=None, seconds=35 * 60, max_workers=DOWNLOAD_WORKERS, repair_only=False,
             attempt_limit=RC_ATTEMPTS, yield_on_retry=False):
    bulk_batch.check_batch(batch, record)
    broker = transport.broker
    started = monotonic()
    started_epoch = int(time())
    stop = started + seconds
    plan, packed_due, pending_jobs, folders = None, {}, {}, {}
    source_sent = Counter()
    assigned = Counter()
    measurements = {stage: [] for stage in ("quota_and_api", "http", "compression", "drive_upload_readback", "acceptance", "checkpoint")}
    durable = isinstance(broker, rd_quota.AccountBroker)
    coalesce = durable and broker.coalesce
    unused_stage_ids = deque()
    if coalesce:
        measurements["drive_id_reservation"] = []
    deferrals = 0
    reserve_after = 0
    items = {item["task_id"]: item for item in batch["items"]}
    record = recover_pending(batch, record, journal, access, int(time()), prior_book or broker.book, run,
                             attempt_limit=attempt_limit,reconcile_uncertain=yield_on_retry)
    record = keep_readback(capacity.check(flight_bytes(batch, record, native=True), new_batch=True), record, journal)
    circuit = dict(record["state"].get("rd_circuit", {}))

    def worker(stage, item, task, data=None):
        now = monotonic()
        scope = task.get("pending", {}).get("lane", item["lane"])
        with recovery_policy(deferred=stage != "quota_and_api"), operation_scope(
                scope if stage != "acceptance" else "B10", item["task_id"]):
            try:
                if stage == "quota_and_api":
                    outcome, packed = rb.capture_body(item, task["pending"], transport, ticket=data)
                    return (outcome, packed), None, monotonic() - now
                if stage == "drive_upload_readback":
                    bulk_batch.stage_blob(batch, item, task["pending"], data, access)
                    return None, None, monotonic() - now
                receipt = bronze_ledgers.accept_original(batch, item, task, access, bronze_ledgers.audit_reference(item, reference))
                return receipt, None, monotonic() - now
            except (OSError, ValueError, RuntimeError, EOFError, IncompleteRead) as error:
                return None, error, monotonic() - now

    def counts():
        return Counter(stage for stage, _, _ in pending_jobs.values())

    def release_buffer(key):
        entry = packed_due.pop(key, None)
        if entry and rd_large.enabled(items[key]):
            entry[0].close()

    def paced_worker(item, task, ticket):
        while True:
            result = worker("quota_and_api", item, task, ticket)
            if result[1] or result[0][0]["event"] != "PERMIT_NOT_DUE":
                return result
            sleep(.025)

    def complete(source_future, published):
        try:
            published.set_result(source_future.result())
        except Exception as error:
            published.set_exception(error)

    def schedule_window(executor, slots):
        for item, task, ticket, published in slots:
            try:
                while True:
                    now_ms = broker.clock()
                    due_ms = min(ticket.grant.deadline, broker.window_ready(ticket))
                    earlier = any(other.grant.planned < ticket.grant.planned for other in tuple(broker.tickets.values()))
                    if now_ms >= due_ms and (not earlier or now_ms > ticket.grant.deadline):
                        break
                    sleep(min(.05, max(.01, (due_ms - now_ms) / 1000)))
                future = submit(executor, paced_worker, item, task, ticket)
                future.add_done_callback(lambda finished, target=published: complete(finished, target))
            except Exception as error:
                published.set_exception(error)

    def persist(tasks, events, **extra):
        nonlocal record
        t0 = monotonic()
        record = advance(journal, record, tasks=tasks, events=events, **({"rd_circuit": circuit} if durable else {}), **extra)
        measurements["checkpoint"].append(monotonic() - t0)

    with ThreadPoolExecutor(max_workers=max_workers) as source, ThreadPoolExecutor(max_workers=UPLOAD_WORKERS) as uploads, \
            ThreadPoolExecutor(max_workers=ACCEPT_WORKERS) as acceptance, ThreadPoolExecutor(max_workers=1) as pacer:
        while True:
            now = int(time())
            if hasattr(broker, "renew_if_needed"):
                broker.renew_if_needed()
            if durable and not coalesce:
                broker.flush_due()
            tasks, events = dict(record["state"]["tasks"]), list(record["state"]["events"])
            if durable and (closures := rd_contracts.closed_tasks(items, tasks, circuit)):
                tasks.update(closures)
                persist(tasks, events)
            running = counts()
            busy = {key for _, key, _ in pending_jobs.values()}
            stopping = monotonic() >= stop
            for key, (data, source_info) in list(packed_due.items()):
                task = tasks[key]
                if key not in busy and task["status"] == "REQUESTING" and task.get("rc_retry_at", 0) <= now and running["drive_upload_readback"] < UPLOAD_WORKERS:
                    job = submit(uploads, worker, "drive_upload_readback", items[key], task, data)
                    pending_jobs[job] = ("drive_upload_readback", key, source_info)
                    running["drive_upload_readback"] += 1
                    busy.add(key)
            large_accept = any(stage == "acceptance" and rd_large.enabled(items[key]) for stage, key, _ in pending_jobs.values())
            for key, task in tasks.items():
                if running["acceptance"] >= ACCEPT_WORKERS:
                    break
                if key in busy or task["status"] != "STAGED" or due(task) > now or stopping:
                    continue
                item = items[key]
                if rd_large.enabled(item) and large_accept:
                    continue
                if not capacity.check(0, sum(page["bytes"] for page in task["pages"]), reserve=True)["can_admit"]:
                    break
                anchor = item["anchor_month"]
                if anchor not in folders:
                    folders[anchor] = destination(item, access, create=False)
                require(item["destination"] == folders[anchor], "RC_BRONZE_DESTINATION_CHANGED")
                job = submit(acceptance, worker, "acceptance", item, task)
                pending_jobs[job] = ("acceptance", key, None)
                running["acceptance"] += 1
                large_accept |= rd_large.enabled(item)
                busy.add(key)
            if (not stopping and not broker.book["auth_hold"] and broker.book["paused"] <= broker.clock() and
                    (not durable or not broker.tickets and broker.clock() >= reserve_after)):
                if plan is None or broker.clock() - plan["as_of_ms"] >= REBALANCE_MS:
                    plan = broker.plan(rb.lane_plan(batch, tasks, now))
                active_repair = sum(stage == "quota_and_api" and task["pending"]["lane"] == "B09"
                                    for stage, key, _ in pending_jobs.values() for task in (tasks[key],))
                slots = max_workers - running["quota_and_api"]
                if durable:
                    slots = min(slots, rd_quota.WINDOW_SIZE)
                choice = rb.ready_wave(batch, tasks, plan["lane_allocations"], len(items), now)
                normal_pending = any(not tasks[item["task_id"]]["attempts"] and item["lane"] != "B09" and
                                     not item.get("legacy_repair") for item in choice)
                size = sum(len(value[0]) for value in packed_due.values()) + sum(
                    items[key]["raw_limit"] for stage, key, _ in pending_jobs.values() if stage == "quota_and_api")
                chosen = []
                large_open = any(rd_large.enabled(items[key]) for key in set(packed_due) | busy)
                for item in choice:
                    if slots == 0:
                        break
                    key = item["task_id"]
                    if key in busy or due(tasks[key]) > now:
                        continue
                    if rd_large.enabled(item) and large_open:
                        continue
                    repair = bool(tasks[key]["attempts"] or item.get("legacy_repair") or item["lane"] == "B09")
                    if repair_only and not item.get("legacy_repair") and not tasks[key].get("attempts"):
                        continue
                    normal_sent = sum(count for lane, count in source_sent.items() if lane != "B09")
                    if repair and (active_repair >= REPAIR_WORKERS or normal_pending and source_sent["B09"] * 19 > normal_sent):
                        continue
                    check = capacity.check(flight_bytes(batch, record, native=True), 2 * packed_limit(item), reserve=True)
                    record = keep_readback(check, record, journal)
                    if size + item["raw_limit"] > MEMORY_LIMIT or not check["can_admit"]:
                        continue
                    chosen.append(item)
                    large_open |= rd_large.enabled(item)
                    active_repair += int(repair)
                    size += item["raw_limit"]
                    slots -= 1
                if chosen:
                    occupied = {v.execution_lane for stage, _, v in pending_jobs.values()
                                if durable and stage == "quota_and_api" and v.execution_lane != "B09"}
                    before_claims = {}
                    if coalesce:
                        if len(unused_stage_ids) < len(chosen):
                            began = monotonic()
                            unused_stage_ids.extend(journal.new_ids(max(len(chosen), min(96, len(items)))))
                            measurements["drive_id_reservation"].append(monotonic() - began)
                        files = [unused_stage_ids.popleft() for _ in chosen]
                    else:
                        files = journal.new_ids(len(chosen))
                    for item, file_id in zip(chosen, files, strict=True):
                        key = item["task_id"]
                        pending = rb.pending_request(batch, item, tasks[key], file_id, now, run, attempt_limit=attempt_limit)
                        before_claims[key] = tasks[key]
                        if durable:
                            lane = "B09" if pending["lane"] == "B09" else rd_lanes.execution_lane(item["lane"], occupied, assigned)
                            if lane != "B09":
                                occupied.add(lane)
                            worker_id = f"{run}:{lane}" if lane != "B09" else f"{run}:B09:{key[:12]}"
                            pending |= {"logical_lane": item["lane"], "execution_lane": lane,
                                        "worker_id": worker_id, "request_id": item["request_id"]}
                        tasks[key] = tasks[key] | {"status": "REQUESTING", "attempts": pending["attempt"],
                                                  "pending": pending, "rc_retry_at": 0}
                    persist(tasks, events)
                    permissions = {}
                    reserved = []
                    if durable:
                        try:
                            permissions = broker.reserve_window([tasks[item["task_id"]]["pending"] for item in chosen])
                        except quota.Deferred as error:
                            if str(error) != "B00_NEXT_PACED_SLOT":
                                raise
                            reserve_after = max(broker.clock() + 1000, error.due or 0)
                            deferrals += 1
                    changed = False
                    for item in chosen:
                        key = item["task_id"]
                        if durable:
                            pending = tasks[key]["pending"]
                            ticket = permissions.get(pending["grant_id"])
                            if ticket:
                                published = Future()
                                pending_jobs[published] = ("quota_and_api", key, ticket)
                                reserved.append((item, tasks[key] | {"pending": pending | {"permit": ticket.evidence()}}, ticket, published))
                                assigned[ticket.execution_lane] += 1
                            elif item["dataset"] in broker.book["denied"]:
                                tasks[key] = before_claims[key] | {"status": "BLOCKED", "reason": "B00_PROVIDER_AUTHORIZATION_HOLD"}
                                changed = True
                            else:
                                tasks[key] = before_claims[key] | {"retry_after": max(int(time()) + 1, (reserve_after + 999) // 1000)}
                                changed = True
                        else:
                            job = submit(source, worker, "quota_and_api", item, tasks[key])
                            pending_jobs[job] = ("quota_and_api", key, None)
                    if durable and changed:
                        persist(tasks, events)
                    if reserved:
                        submit(pacer, schedule_window, source, reserved)
            if coalesce:
                broker.flush_due()
            if not pending_jobs:
                if stopping or all(task["status"] in bronze_ledgers.TERMINAL for task in tasks.values()):
                    break
                scheduled = [due(task) for task in tasks.values() if task["status"] not in bronze_ledgers.TERMINAL and due(task) > now]
                if not scheduled or capacity.hold_observation or broker.book["auth_hold"] or broker.book["paused"] > broker.clock():
                    break
                if yield_on_retry and min(scheduled)-now >= 5:
                    break
                sleep(min(2, max(0.1, min(scheduled) - time())))
                if min(scheduled) <= int(time()):
                    record = recover_pending(batch, record, journal, access, int(time()), broker.book, run, except_keys=packed_due,
                                             attempt_limit=attempt_limit,reconcile_uncertain=yield_on_retry)
                continue
            completed, _ = wait(pending_jobs, timeout=1, return_when=FIRST_COMPLETED)
            if not completed:
                continue
            while len(completed) < 8:
                additional = {job for job in pending_jobs if job not in completed and job.done()}
                if not additional:
                    break
                completed |= additional
            for job in completed:
                stage, key, source_info = pending_jobs.pop(job)
                response, error, took = job.result()
                measurements[stage].append(took)
                item, task = items[key], tasks[key]
                if error:
                    fid = item["destination_ids"][0] if stage == "acceptance" else (task.get("pending") or {}).get("id")
                    if stage == "quota_and_api":
                        # A quota journal write is an account-wide safety boundary.
                        raise error
                    tasks[key] = drive_failure(item, task, stage, error, run, int(time()), fid)
                    if tasks[key]["status"] == "REPAIR":
                        release_buffer(key)
                    continue
                if stage == "quota_and_api":
                    outcome, data = response
                    if durable:
                        permit = source_info.evidence()
                        task = task | {"pending": task["pending"] | {"permit": permit}, "rd_execution": permit}
                    if outcome["event"] == "RESERVED_NOT_SENT":
                        rb.note_event(events, key, task["pending"], outcome)
                        tasks[key] = after_failure(item, task, outcome | {"event": "HTTP_ATTEMPT", "retryable": True}, int(time()),
                                                   outcome.get("retry_at", 0), attempt_limit=attempt_limit)
                        continue
                    if outcome["event"] != "NOT_CHARGED":
                        rb.note_event(events, key, task["pending"], outcome)
                        source_sent[task["pending"]["lane"]] += 1
                    for name, value in (("http", outcome.get("elapsed_seconds")), ("compression", outcome.get("compression_seconds"))):
                        if value is not None:
                            measurements[name].append(value)
                    if data is None:
                        tasks[key] = after_failure(item, task, outcome, int(time()), (broker.book["paused"] + 999) // 1000,
                                                   attempt_limit=attempt_limit)
                        if yield_on_retry and outcome["event"]=="HTTP_ATTEMPT" and outcome.get("retryable") and outcome.get("provider_code") is None:
                            tasks[key] |= {"status":"REPAIR","reason":"P2_SOURCE_OUTCOME_UNCERTAIN_RECONCILE_FIRST",
                                           "uncertain_reservation":task["pending"]["grant_id"]}
                        if durable and outcome["message"] in rd_contracts.DETERMINISTIC:
                            rd_contracts.mark_failure(circuit, item, outcome["message"])
                    else:
                        pending = task["pending"] | {"expected_page": outcome["page"]}
                        if coalesce and (rd_large.enabled(item) or len(data) > rd_upload.THRESHOLD):
                            pending["upload_control_ids"] = journal.new_ids(rd_upload.CONTROL_IDS)
                        tasks[key] = task | {"pending": pending}
                        packed_due[key] = (data, outcome)
                elif stage == "drive_upload_readback":
                    release_buffer(key)
                    tasks[key] = rb.apply_result(item, task, source_info, int(time())) | {"rc_retry_at": 0}
                else:
                    tasks[key] = {k: v for k, v in task.items() if k not in {"reason", "accept_retry_at", "rc_retry_at"}} | {
                        "status": VERIFIED, "receipt": response | ({"rd_execution": task["rd_execution"]} if task.get("rd_execution") else {})}
            persist(tasks, events)
    for key in tuple(packed_due):
        release_buffer(key)
    if durable:
        broker.flush_due(force=True)
        measurements.update(broker.latencies)
    timing = summarize_timings(measurements)
    result = {"run_id": run, "started_at": started_epoch, "elapsed_seconds": round(monotonic() - started, 3),
              "source_attempts_by_lane": dict(source_sent), "timings": timing,
              "worker_limits": {"normal": max_workers, "uploads": UPLOAD_WORKERS, "acceptance": ACCEPT_WORKERS, "repair": REPAIR_WORKERS},
              "lane_allocations": plan["lane_allocations"] if plan else {}, "b09_reserved_pct": 5,
              "execution_source_attempts": dict(Counter(e["permit"]["execution_lane"] for e in record["state"]["events"]
                  if e["run"] == run and e.get("source_disposition") == "HTTP_ATTEMPT")),
              "rolling_reservations": len(broker.book["events"]) if durable else None,
              "rolling_confirmed_source": sum(e.get("known", False) for e in broker.book["events"]) if durable else None,
              "window_deferrals": deferrals}
    return advance(journal, record, rc_run_metrics=record["state"].get("rc_run_metrics", {}) | {str(run): result})
