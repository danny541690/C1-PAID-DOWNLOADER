"""Offline regression tests for the RD recovery candidate (no paid API)."""

import unittest
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError

from scripts.r11_backer import autonomous_quota as quota, bronze_ledgers, drive_retry, live_recovery_canary as ledger
from scripts.r11_backer import production_full_history, rd_quota, re_accept, re_governance
from scripts.r11_backer.integration_pilot import digest, encode
from tests.test_r12_v26rd import claims, journal as quota_journal
from tests.test_r12_v26r_release import Memory


class ImmutableLedgerRecoveryTests(unittest.TestCase):
    def test_transient_create_reuses_reserved_id(self):
        value = {"test": 1}
        attempted = []

        def create(*args, **kwargs):
            attempted.append(kwargs["file_id"])
            self.assertEqual(drive_retry.rc_policy(), "deferred")
            self.assertFalse(kwargs["lookup"])
            if len(attempted) == 1:
                raise HTTPError("https://example.invalid", 500, "temporary", {}, None)
            return "reserved"

        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value=None), \
                patch.object(ledger, "read_json", return_value={"ids": ["reserved"]}) as ids, \
                patch.object(ledger, "ensure", side_effect=create), \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 1}'), \
                patch.object(drive_retry, "sleep") as pause:
            self.assertEqual(ledger.write_json("parent", "x.json", value, "access"), "reserved")
            self.assertEqual(attempted, ["reserved", "reserved"])
            ids.assert_called_once()
            pause.assert_called_once_with(60)

    def test_existing_ledger_is_read_not_recreated(self):
        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value={"id": "existing"}), \
                patch.object(ledger, "read_json") as reserve, \
                patch.object(ledger, "ensure", return_value="existing") as ensure, \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 1}'):
            self.assertEqual(ledger.write_json("parent", "x.json", {"test": 1}, "access"), "existing")
            reserve.assert_not_called()
            self.assertFalse(ensure.call_args.kwargs["create"])

    def test_mismatched_existing_ledger_fails_closed(self):
        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value={"id": "existing"}), \
                patch.object(ledger, "ensure", return_value="existing"), \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 2}'):
            with self.assertRaisesRegex(ValueError, "LEDGER_READBACK"):
                ledger.write_json("parent", "x.json", {"test": 1}, "access")

    def test_context_is_copied_to_independent_threads(self):
        with drive_retry.recovery_policy(), ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(copy_context().run, drive_retry.rc_policy) for _ in range(2)]
            self.assertEqual([future.result() for future in futures], ["shared", "shared"])

    def test_worker_context_keeps_parent_reservations_and_isolation(self):
        def operation(key):
            before = drive_retry.reserved_id("p", "record")
            with drive_retry.reserved_writes({"p": {"record": key}}), drive_retry.recovery_policy(deferred=True):
                scoped = drive_retry.reserved_id("p", "record"), drive_retry.rc_policy()
            return before, scoped, drive_retry.reserved_id("p", "record")

        with drive_retry.recovery_policy(), drive_retry.reserved_writes({"p": {"record": "owner"}}), \
                ThreadPoolExecutor(max_workers=4) as pool:
            result = list(drive_retry.map_context(pool, operation, ("a", "b", "c", "d")))
            self.assertEqual(result, [("owner", (key, "deferred"), "owner") for key in "abcd"])
            self.assertEqual(drive_retry.reserved_id("p", "record"), "owner")

    def test_permanent_permission_error_is_not_retried_even_with_header(self):
        error = HTTPError("fixture", 403, "forbidden", {"Retry-After": "120"}, BytesIO(b'{"reason":"insufficientFilePermissions"}'))
        with drive_retry.recovery_policy(), patch.object(drive_retry, "sleep") as pause:
            with self.assertRaises(HTTPError):
                drive_retry.retry_read(lambda: (_ for _ in ()).throw(error), "DRIVE_METADATA")
            pause.assert_not_called()
        self.assertFalse(drive_retry.transient(error))


class TerminalBatchRecoveryTests(unittest.TestCase):
    def prepared(self):
        execution = Memory(state={"tasks": {"task": {"status": bronze_ledgers.VERIFIED}}, "events": [], "manifest_sha": "plan"})
        execution.parent = "execution"
        execution.name = lambda seq: str(seq)
        execution.new_ids = lambda count: [f"reserved-{i}" for i in range(count)]
        active = {"folder_id": "batch", "ordinal": 19, "sha256": "plan"}
        master = Memory(state={"full_history_v26": {"active": active}})
        batch = {"items": [{"task_id": "task", "request_id": "request", "mode": "SNAPSHOT"}]}
        messages = []

        def summarize(before, control, plan, record, *, frozen_quota):
            messages.append((record, drive_retry.reserved_id("request-registry", "REQUEST_request.json"), frozen_quota))
            if len(messages) == 1:
                raise drive_retry.RetryDue("LEDGER_CREATE", HTTPError("fixture", 500, "fail", {}, None), 100)
            return {"rows": 1}

        def finish(before, control, _batch, summary):
            self.assertTrue(master.append(before, {"full_history_v26": {"active": None, "last_batch": active, "count": summary["rows"]}}))
            return {"state": "MASTER_COMMITTED"}

        runtime = SimpleNamespace(master=master, run=100, attempt=1, access="fixture", request_index=lambda: "request-registry",
                                  account=lambda: None, commit_capture_receipts=summarize, commit_master=finish)
        return runtime, execution, batch, master.head()["state"]["full_history_v26"], messages

    def test_finalization_replays_same_ids_quota_and_terminal_across_runs(self):
        runtime, execution, batch, control, calls = self.prepared()
        before = runtime.master.head()
        with patch.object(re_accept, "find", return_value={"id": "0"}), \
                patch.object(re_accept.rc_ledgers, "quota_snapshot", return_value={"confirmed_source_calls": 23}) as quota_capture:
            with patch.object(re_accept, "time", return_value=100):
                with self.assertRaises(drive_retry.RetryDue):
                    re_accept.finalize(runtime, before, control, batch, execution, execution.head())
            self.assertEqual(re_accept.disposition(execution.head(), control["active"], 150)["state"], re_accept.WAIT)
            first = execution.head()["state"][re_accept.KEY]
            self.assertEqual(first["attempts"][0]["retry_at"], 160)
            runtime.run = 200
            with patch.object(re_accept, "time", return_value=160):
                self.assertEqual(re_accept.finalize(runtime, before, control, batch, execution, execution.head())["state"], "MASTER_COMMITTED")
            quota_capture.assert_called_once()
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(runtime.master.head()["state"]["full_history_v26"]["count"], 1)
        self.assertEqual([a["run_id"] for a in execution.head()["state"][re_accept.KEY]["attempts"]], [100, 200])

    def test_watchdog_respects_deadline_budget_and_permanent_hold(self):
        def decision(attempts, now):
            return re_accept.disposition({"state": {re_accept.KEY: {"attempts": attempts}}}, {"ordinal": 4}, now)

        attempt = {"status": "FAILED_TRANSIENT", "retry_at": 500}
        self.assertFalse(decision([attempt], 100)["recovery_eligible"])
        self.assertFalse(decision([attempt], 480)["continue_now"])
        self.assertTrue(decision([attempt], 480)["recovery_eligible"])
        self.assertTrue(decision([attempt], 500)["continue_now"])
        self.assertEqual(decision([attempt] * 6, 700)["state"], re_accept.HOLD)
        self.assertEqual(decision([{"status": "FAILED_PERMANENT"}], 700)["state"], re_accept.HOLD)
        self.assertEqual(decision([{ "status": "IN_FLIGHT", "retry_at": 500}], 495)["state"], re_accept.WAIT)

    def test_recovery_does_not_touch_a_newer_batch(self):
        runtime = SimpleNamespace(state=lambda: ({}, {"active": {"ordinal": 44}}))
        self.assertEqual(production_full_history.Runtime.accept(runtime, expected_batch=43),
                         {"state": "RECOVERY_BATCH_NO_LONGER_ACTIVE"})

    def test_release_accepts_only_exact_idle_p2_master(self):
        control = {"active": None, "rd_series_sha256": "p2"}
        record = {"sequence": 84, "state": control}
        approval = {"master": {"sequence": 84, "sha256": digest(encode(record))}, "parent": {"sha256": "p2"}, "sha256": "re"}
        re_governance.verify_control(record, control, approval)
        with self.assertRaisesRegex(ValueError, "RE_REQUIRES_COMMITTED_P2_BOUNDARY"):
            re_governance.verify_control(record, control | {"active": {"ordinal": 5}}, approval)
        with self.assertRaisesRegex(ValueError, "RE_ACTIVE_RELEASE_CHANGED"):
            re_governance.verify_control(record, control | {"re_release_sha256": "wrong"}, approval)

    def test_publication_declines_an_account_writer_even_with_an_idle_master(self):
        args = SimpleNamespace(profile="live", interrupt_after_stage=False, release_file="fixture", phase="publish-release")
        runtime = SimpleNamespace(re=True, isolation=False, state=lambda: ({"sequence": 12}, {"active": None}), account=lambda: None)
        with patch.object(production_full_history, "token"), patch.object(production_full_history, "Sealed"), \
                patch.object(production_full_history, "live_runtime", return_value=runtime), \
                patch.object(quota, "open_book", return_value=({"sequence": 18}, {"lease": {"owner": "prior"}}, None)):
            with self.assertRaisesRegex(ValueError, "RE_TAG_REQUIRES_IDLE_MASTER_AND_ACCOUNT"):
                production_full_history.run_controller(args)


class CoalescedQuotaTests(unittest.TestCase):
    def test_commits_old_results_and_new_permits_in_one_replayable_revision(self):
        moment = 40_000
        store = quota_journal(moment)
        broker = rd_quota.AccountBroker(store, "writer", clock=lambda: moment, coalesce=True)
        broker.acquire()
        first = next(iter(broker.reserve_window(claims(1)).values()))
        moment = first.grant.planned
        grant, started = broker.consume(first)
        broker.result(grant, started, status="SENT", code=200)
        old_sequence = broker.record["sequence"]
        second = broker.reserve_window(claims(3)[1:])
        self.assertEqual(broker.record["sequence"], old_sequence + 1)
        record, book, _ = quota.open_book(store)
        self.assertEqual([s["action"] for s in record["state"]["change"]["steps"]], ["result", "reserve", "reserve"])
        self.assertTrue(book["events"][0]["known"])
        self.assertEqual(len(book["events"]), 3)
        allowed = [ticket.grant.planned for ticket in second.values()]
        self.assertGreaterEqual(allowed[0] - started, 2250)
        self.assertEqual(allowed[1] - allowed[0], 2250)
        self.assertEqual({t.commit_sha256 for t in second.values()}, {digest(encode(record))})


if __name__ == "__main__":
    unittest.main()
