"""Regressions for the production download interruption and ledger recovery."""

from email.message import Message
import json
from itertools import count
from time import time
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from scripts.r11_backer import autonomous_quota as quota, bronze_dispatch, bulk_batch, rc_governance, rc_ledgers, rc_pipeline, rc_schedule
from scripts.r11_backer.bronze_capture import POLICY, VERIFIED
from scripts.r11_backer.bulk_manifest import compile_window
from scripts.r11_backer.drive_retry import RetryDue, recovery_policy, retry_read, transient
from scripts.r11_backer.integration_pilot import digest, encode
from scripts.r11_backer.v2_registry import NativeContract
from scripts.r11_backer.v26_capacity import CapacityGuard
from tests.test_r12_v26r_release import Memory
from tests.test_r12_v26rb_bronze import ROW, make_page, window


class RetryTests(TestCase):
    def test_drive_timeout_is_deferred_and_honors_service_wait(self):
        headers = Message()
        headers["Retry-After"] = "105"
        error = HTTPError("https://example.invalid", 429, "limited", headers, None)
        with (recovery_policy(deferred=True), patch("scripts.r11_backer.drive_retry.time", return_value=1000),
              patch("scripts.r11_backer.drive_retry.sleep") as sleep):
            with self.assertRaises(RetryDue) as captured:
                retry_read(lambda: (_ for _ in ()).throw(error), "GET")
            self.assertEqual(captured.exception.next_retry_at, 1105)
        sleep.assert_not_called()

    def test_six_attempts_across_serialized_checkpoints(self):
        item = window()
        task = {"status": "REQUESTING", "pending": {"id": "file", "grant_id": "permit"}}
        for n in range(1, 7):
            task = rc_pipeline.drive_failure(item, task, "drive_upload_readback",
                URLError(ConnectionResetError("temporary link loss")), n, n * 61, "file")
            self.assertEqual(task["rc_errors"][-1]["next_retry_at"], n * 61 + 60)
            self.assertEqual(task["rc_errors"][-1]["attempt"], n)
            self.assertEqual(task["status"], "REPAIR" if n == 6 else "REQUESTING")
            task = json.loads(encode(task))
        self.assertEqual({e["run_id"] for e in task["rc_errors"]}, set(range(1, 7)))

    def test_drive_auth_does_not_consume_retry_budget(self):
        error = HTTPError("https://example.invalid", 403, "denied", None, None)
        self.assertFalse(transient(error))
        self.assertEqual(rc_pipeline.drive_failure(window(), {"status": "STAGED"}, "acceptance",
                                                   error, 1, 10, "example")["status"], "REPAIR")

    def test_b09_uses_a_new_attempt_identity_and_longer_provider_pause(self):
        item = window()
        batch = {"index_sha256": "f" * 64}
        prior = {"attempts": 0, "pages": []}
        previous = bronze_dispatch.pending_request(batch, item, prior, "stage", 20, 1)
        retry = bronze_dispatch.pending_request(batch, item | {"legacy_repair": True, "rc_prior_repair": {"error_id": "prior"}},
                                               prior, "stage", 30, 2, attempt_limit=6)
        self.assertNotEqual(previous["grant_id"], retry["grant_id"])
        self.assertEqual(retry["lane"], "B09")
        result = rc_pipeline.after_failure(item, prior | {"pending": retry, "attempts": 1},
            {"event": "HTTP_ATTEMPT", "message": "HTTP_429", "retryable": True, "retry_after_header": "125"}, 30, 300)
        self.assertEqual(result["retry_after"], 300)

    def test_cached_account_read_cannot_replace_a_later_writer(self):
        state = quota.checkpoint(quota.initial(1000, policy_evidence="policy"))
        journal = Memory({"sequence": 0, "previous": None, "next_id": "1", "state": state})
        before = quota.open_book(journal)
        current = quota.AccountBroker(journal, "writer", clock=lambda: 1001)
        current.acquire()
        stale = quota.AccountBroker(journal, "other", clock=lambda: 1002, current_view=before)
        with self.assertRaisesRegex(quota.Deferred, "B00_LOST_CAS"):
            stale.acquire()
        self.assertEqual(quota.open_book(journal)[1]["lease"]["owner"], "writer")


class RecoveryTests(TestCase):
    def test_readback_adopts_exact_id_and_keeps_only_charged_events(self):
        item = window()
        batch = {"items": [item], "index_sha256": "f" * 64, "capture_policy": POLICY}
        state = bulk_batch.initial(batch)
        task = state["tasks"][item["task_id"]]
        pending = bronze_dispatch.pending_request(batch, item, task, "fixed-stage", 20, 1)
        task.update({"status": "REQUESTING", "attempts": 1, "pending": pending})
        journal = Memory({"sequence": 0, "previous": None, "next_id": "1", "state": state})
        _, pair = make_page(item, [ROW])
        with patch("scripts.r11_backer.bulk_batch.read_stage", return_value=pair) as read:
            record = rc_pipeline.recover_pending(batch, journal.record, journal, "access", 300, {"time_ms": 300_000, "events": []}, 2)
        self.assertEqual(read.call_args.args[2]["id"], "fixed-stage")
        adopted = record["state"]["tasks"][item["task_id"]]
        self.assertEqual(adopted["pages"][0]["raw_sha"], digest(pair[0]))
        self.assertEqual(adopted["status"], "STAGED")
        self.assertEqual(len(record["state"]["events"]), 1)

    def test_absent_paced_requests_requeue_without_phantom_charge(self):
        item = window()
        batch = {"items": [item], "index_sha256": "f" * 64, "capture_policy": POLICY}
        state = bulk_batch.initial(batch)
        task = state["tasks"][item["task_id"]]
        pending = bronze_dispatch.pending_request(batch, item, task, "absent", 20, 1)
        task.update({"status": "REQUESTING", "attempts": 1, "pending": pending, "reason": "B00_NEXT_PACED_SLOT"})
        journal = Memory({"sequence": 0, "previous": None, "next_id": "1", "state": state})
        failure = HTTPError("https://example.invalid", 404, "missing", None, None)
        with patch("scripts.r11_backer.bulk_batch.read_stage", side_effect=failure):
            result = rc_pipeline.recover_pending(batch, journal.record, journal, "access", 300,
                                                 {"time_ms": 300_000, "events": []}, 2)
        self.assertEqual(result["state"]["events"], [])
        self.assertEqual(result["state"]["tasks"][item["task_id"]]["attempts"], 0)

    def test_campaign_refuses_launch_or_unapproved_master(self):
        with self.assertRaisesRegex(ValueError, "RC_RESUME_ONLY"):
            rc_governance.verify_deployment(None, "test-release", "test-release", "launch")
        with self.assertRaisesRegex(ValueError, "RC_CONTROL_AUTHORIZATION_CHANGED"):
            rc_governance.verify_master(SimpleNamespace(parent="private-master"), {"sequence": 41},
                                        {"rc_amendment_sha256": "old"}, {"sha256": "new",
                                            "master": {"folder_id": "private-master", "sequence": 40}})

    def test_lane_receipt_identity_mismatch_blocks_master(self):
        item = window()
        state = {"tasks": {item["task_id"]: {"status": VERIFIED}}, "events": []}
        with self.assertRaisesRegex(ValueError, "RC_B10_MASTER_TASK_SET"):
            rc_ledgers.rows_for({"items": [item]}, {"state": state}, {"receipts": {}})

    def test_lane_and_b09_cover_identical_repair_request_but_not_as_receipt(self):
        item = window()
        batch = {"items": [item], "created_at": 10}
        execution = {"sequence": 1, "state": {"tasks": {item["task_id"]: {"status": "REPAIR", "reason": "TIMEOUT"}}, "events": []}}
        ledgers, identities = rc_ledgers.rows_for(batch, execution, {"receipts": {}})
        self.assertEqual(set(identities["task_ids"]), set(ledgers["B01_LEDGER.json"]["tasks"]))
        self.assertEqual(ledgers["B10_ACCEPTANCE_LEDGER.json"]["receipts"], {})
        self.assertEqual(len(ledgers["B09_ERROR_LEDGER.json"]["errors"]), 1)
        self.assertEqual(set(identities["lanes"]), set(rc_schedule.LANES))

    def test_capacity_guard_does_not_request_again_while_cooling(self):
        self.assertEqual(rc_pipeline.due({"retry_after": 40, "rc_retry_at": 60, "pending": {"lease_until": 55}}), 60)
        self.assertEqual(rc_schedule.batch_target(512, warnings=True), 256)
        self.assertEqual(rc_schedule.batch_target(1024, saturated=True), 1024)

    def test_real_pipeline_reconciles_all_eight_fixture_lanes_and_repair(self):
        base = window()
        rule = NativeContract(**base["native_contract"])
        items = []
        for number, lane in enumerate(rc_schedule.LANES + ("B01",), 1):
            params = base["parameters"] | {"data_id": str(3000 + number)}
            item = compile_window(rule=rule, mode=base["mode"], params=params, lane=lane, venue=base["market"],
                                  version=base["source_version"], completeness=base["completeness"],
                                  evidence=base["evidence"], coverage=[], raw_limit=base["raw_limit"], max_pages=1)
            if number == 9:
                item |= {"rc_prior_repair": {"error_id": "old-failure"}, "legacy_repair": True}
            items.append(item | {"destination": "isolated-destination", "destination_ids": [f"destination-{number}"]})
        batch = {"items": items, "index_sha256": "f" * 64, "capture_policy": POLICY, "created_at": int(time()),
                 "stage": "isolated-stage", "schema_version": items[0]["schema_version"]}
        state = bulk_batch.initial(batch)
        journal = Memory({"sequence": 0, "previous": None, "next_id": "1", "state": state})
        ids = count()
        journal.new_ids = lambda amount: [f"staging-{next(ids)}" for _ in range(amount)]
        book = {"time_ms": int(time() * 1000), "paused": 0, "auth_hold": False, "events": []}
        broker = SimpleNamespace(book=book, clock=lambda: int(time() * 1000),
            plan=lambda eligible: {"lane_allocations": {key: 1 for key in eligible}, "as_of_ms": int(time() * 1000)})
        submitted = {}
        stored = {}

        def payload(params, _limit, *, identifier, lane):
            self.assertNotIn(identifier, submitted)
            submitted[identifier] = lane
            raw = encode({"status": 200, "data": [ROW | {"stock_id": params["data_id"]}]})
            return {"raw_sha256": digest(raw), "elapsed_seconds": .01}, (raw, "identity")

        def store(_parent, _name, _mime, _access, packed, *, create, file_id):
            self.assertTrue(create)
            if file_id in stored:
                self.assertEqual(stored[file_id], packed)
            stored[file_id] = packed
            return file_id

        def blob(file_id, _item, _access):
            import gzip

            packed = stored[file_id]
            return gzip.decompress(packed), packed

        transport = SimpleNamespace(broker=broker, fetch=payload)
        with (patch("scripts.r11_backer.bulk_batch.ensure", side_effect=store),
              patch("scripts.r11_backer.bulk_batch.read_blob", side_effect=blob),
              patch("scripts.r11_backer.bulk_batch.read_stage", side_effect=lambda _batch, item, pending, access: blob(
                  pending["id"], item, access)),
              patch("scripts.r11_backer.bronze_ledgers.ensure", side_effect=store)):
            done = rc_pipeline.dispatch(batch, journal.record, journal, "isolated", 15, transport,
                                        CapacityGuard(lambda: {"available_bytes": 100 * 1024**3}),
                                        lambda item, _access, **_: item["destination"], seconds=2)
        verified = {key: row["receipt"] for key, row in done["state"]["tasks"].items() if row["status"] == VERIFIED}
        self.assertEqual(len(verified), 9)
        self.assertEqual(set(submitted.values()), set(rc_schedule.LANES) | {"B09"})
        self.assertEqual(len(stored), 18)
        artifacts, ids = rc_ledgers.rows_for(batch, done, {"receipts": verified})
        self.assertEqual(len(ids["receipt_ids"]), len(ids["reservation_ids"]))
        self.assertEqual(len(artifacts["B09_ERROR_LEDGER.json"]["errors"]), 1)
