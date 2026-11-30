"""Recover B10 from one terminal execution record and immutable reserved writes."""

from time import time

from . import bronze_ledgers, rc_ledgers
from .drive_pilot import find
from .drive_retry import RC_ATTEMPTS, RC_DELAY_SECONDS, RetryDue, deadline, error_class, error_message, operation_scope, recovery_policy, reserved_writes, transient
from .integration_pilot import digest, encode
from .live_bronze_admission import advance
from .release_rehearsal import require

KEY = "re_b10"
READY = "BATCH_READY_FOR_MASTER"
WAIT = "WAIT_B10_RETRY"
HOLD = "HOLD_B10_RECONCILIATION"


def setup(runtime, master, active, batch, journal, record):
    """Persist both the exact terminal source record and the identity of every B10 write."""
    index = runtime.request_index()
    folder = active["folder_id"]
    binding = {"master_sha256": digest(encode(master)), "manifest_sha256": active["sha256"], "batch": active["ordinal"]}
    state = record["state"]
    if recovery := state.get(KEY):
        require(recovery["binding"] == binding and set(recovery["ids"]) == {folder, index}, "RE_B10_BINDING")
        ref = recovery["terminal"]
        frozen = journal.load(ref["file_id"], ref["sequence"])
        require(frozen and digest(encode(frozen)) == ref["sha256"], "RE_B10_TERMINAL_SHA")
        return record, frozen, recovery
    identity = find(journal.parent, journal.name(record["sequence"]), runtime.access)
    require(identity is not None and journal.load(identity["id"], record["sequence"]) == record, "RE_B10_TERMINAL_ID")
    requests = [f"REQUEST_{bronze_ledgers.query_key(item)}.json" for item in batch["items"]
                if state["tasks"][item["task_id"]]["status"] == bronze_ledgers.VERIFIED]
    require(len(requests) == len(set(requests)), "RE_B10_DUPLICATE_QUERY")
    names = (*bronze_ledgers.REPORTS, *rc_ledgers.REPORTS, "B09_REPAIR_RECONCILIATION.json", "B10_MASTER_RECEIPTS.json")
    count = len(requests) + len(names)
    ids = iter(value for start in range(0, count, 1000) for value in journal.new_ids(min(1000, count - start)))
    recovery = {"binding": binding, "terminal": {"file_id": identity["id"], "sequence": record["sequence"],
                 "sha256": digest(encode(record))}, "ids": {folder: {name: next(ids) for name in names},
                 index: {name: next(ids) for name in requests}},
                 "quota": rc_ledgers.quota_snapshot(runtime.account(), parallel=True), "attempts": []}
    persisted = advance(journal, record, **{KEY: recovery})
    return persisted, record, persisted["state"][KEY]


def disposition(execution, active, now):
    recover = execution["state"].get(KEY, {})
    attempts = recover.get("attempts", [])
    base = {"recovery_batch": active["ordinal"]}
    if not attempts:
        return base | {"state": READY, "continue_now": True, "recovery_eligible": True}
    latest = attempts[-1]
    if latest["status"] == "FAILED_PERMANENT" or len(attempts) >= RC_ATTEMPTS:
        return base | {"state": HOLD, "continue_now": False, "recovery_eligible": False,
                       "attempts": len(attempts), "last_failure": latest}
    if now < latest["retry_at"]:
        return base | {"state": WAIT, "continue_now": False, "retry_at": latest["retry_at"],
                       "recovery_eligible": latest["retry_at"] - now <= RC_DELAY_SECONDS}
    return base | {"state": READY, "continue_now": True, "recovery_eligible": True}


def finalize(runtime, master, control, batch, journal, execution):
    active = control["active"]
    ready = disposition(execution, active, int(time()))
    if ready["state"] != READY:
        return ready
    latest, frozen, recovery = setup(runtime, master, active, batch, journal, execution)
    attempts = recovery["attempts"]
    now = int(time())
    attempt = {"sequence": len(attempts) + 1, "run_id": runtime.run, "job_attempt": runtime.attempt,
               "started_at": now, "status": "IN_FLIGHT", "retry_at": now + RC_DELAY_SECONDS}
    claimed = advance(journal, latest, **{KEY: recovery | {"attempts": [*attempts, attempt]}})
    try:
        with reserved_writes(recovery["ids"]), recovery_policy(deferred=True), operation_scope("B10_REPORT"):
            summary = runtime.commit_capture_receipts(master, control, batch, frozen, frozen_quota=recovery["quota"])
        with operation_scope("B10_MASTER"):
            return runtime.commit_master(master, control, batch, summary)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        if (current := runtime.master.head()) and current["sequence"] == master["sequence"] + 1:
            state = current["state"]["full_history_v26"]
            prior = state.get("last_batch") or {}
            require(not state["active"] and prior.get("sha256") == active["sha256"], "RE_B10_UNCERTAIN_MASTER_IDENTITY")
            return {"state": "MASTER_COMMITTED_READBACK_RECOVERED", "master_sequence": current["sequence"]}
        again = transient(error)
        finished = int(time())
        attempt |= {"status": "FAILED_TRANSIENT" if again else "FAILED_PERMANENT", "category": error_class(error),
                    "operation": error.operation if isinstance(error, RetryDue) else "B10_RECONCILIATION",
                    "message": error_message(error), "failed_at": finished,
                    "retry_at": max(finished + RC_DELAY_SECONDS, error.next_retry_at) if isinstance(error, RetryDue)
                                else deadline(error, finished)}
        advance(journal, claimed, **{KEY: recovery | {"attempts": [*attempts, attempt]}})
        raise
