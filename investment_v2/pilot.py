"""One explicit, read-only Backer capability pilot against the CP13443 hold.

The caller owns durable, one-shot admission across processes. Persist the intent
before entering run() and carry the reserved second attempt into the Hub. The
caller supplies a decoded, mutable state copy. No real CP, Bronze object or
ledger is written by this module. A pass is *only* a local verification.
"""
import datetime as dt
from tempfile import TemporaryFile

from bronze_auto.controller import task_identity
from bronze_auto.policy import can_attempt, reserve_attempt
from bronze_auto.sources import HttpClient

if __package__:
    from . import finmind as fm
else:
    import finmind as fm


DAY = "2026-12-23"
KEY = "ba32aa99286e747bc12eb02e99467866f66ea24632c4a5623496e108fe609bd9"


def _hold(reason):
    return {"status": "HOLD", "reason": reason}


def run(cp):
    """At most one user_info and one known market-day GET. No retry or upload."""
    stage = "PILOT_CHECKPOINT_UNPROVEN"
    try:
        tasks, _ = fm.plan(DAY, dt.datetime(2026, 12, 23, 22))
        task, = [t for t in tasks if t["dataset"] == fm.PRICE and t["provider"] == fm.BACK]
        row = cp["tasks"][KEY]
        if not (task_identity(task) == task_identity(row["task"]) == KEY
                and row["status"] == "CAPTURED_HOLD" and row["phase"] == "download"
                and row["response"]["status"] == 400 and row["response"]["complete"] is True
                and len(row["captures"][-1]["sha256"]) == 64
                and task["request"] == row["task"]["request"]
                and task["request_url"] == row["response"]["request_url"]):
            return _hold(stage)
        stage = "PILOT_ATTEMPT_UNAVAILABLE"
        attempts = cp["attempts"][KEY]
        if not (attempts["contract"] == "GOV1_NEW_TOTAL_3" and can_attempt(attempts, "download")
                and attempts["incident_download"] == attempts["lifetime_download"] == 1
                and attempts["incident_repair"] == attempts["lifetime_repair"] == 0):
            return _hold(stage)
        stage = "PILOT_SHARED_BUDGET_UNAVAILABLE"
        hour = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H")
        quota = cp["quotas"]["FinMind_shared"]
        used = quota["used"] if quota["hour"] == hour else 0
        if type(used) is not int or not 0 <= used <= 118:  # v1 cap 120 includes account checks
            return _hold(stage)
        quota.update(hour=hour, used=used+1)
        stage = "PILOT_USAGE_UNPROVEN"
        usage = fm.account(fm.BACK)
        if usage["state"] == "AUTH":
            return _hold("PILOT_AUTH_REQUIRED")
        if usage["state"] == "QUOTA":
            return _hold("PILOT_SHARED_QUOTA")
        if usage["state"] != "OK" or type(usage["remaining"]) is not int or usage["remaining"] < 1:
            return _hold(stage)
        stage = "PILOT_REQUEST_UNRESOLVED"
        reserve_attempt(attempts, "download")
        quota.update(used=used+2)
        result = fm.prepare(task, HttpClient().request(task))
        preview = fm.inspect(task, result)
        if preview["status"] != "ACCEPTED":
            return _hold({"AUTH": "PILOT_DATASET_DENIED", "QUOTA": "PILOT_SHARED_QUOTA",
                          "EMPTY": "PILOT_DATA_EMPTY", "RETRY": "PILOT_REQUEST_UNRESOLVED"
                          }.get(preview["status"], "PILOT_NATIVE_CHECK_FAILED"))
        stage = "PILOT_LOCAL_READBACK_FAILED"
        # TemporaryFile is private and anonymous on Linux. No response or
        # filename is printed, returned, or retained beyond this context.
        with TemporaryFile(mode="w+b") as local:
            local.write(result["body"])
            local.flush()
            local.seek(0)
            receipt = fm.verify(task, result, local.read())
        if receipt["status"] != "ACCEPTED" or receipt["period"] != DAY or receipt["row_count"] <= 0:
            return _hold(stage)
        return {"status": "ACCEPTED", "reason": "PILOT_MARKET_DAY_LOCAL_VERIFIED"}
    except Exception:
        return _hold(stage)
