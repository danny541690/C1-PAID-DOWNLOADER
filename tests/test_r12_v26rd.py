"""Contract, quota, archive and cutover tests for RD changes."""

from collections import Counter
from datetime import date, timedelta
import gzip
from io import BytesIO
from itertools import count
from time import monotonic, time
from unittest import TestCase
from unittest.mock import patch
from urllib.error import HTTPError

from scripts.r11_backer import autonomous_quota as old, bronze_capture, bulk_batch, bulk_manifest, rc_pipeline, rd_contracts, rd_governance, rd_lanes, rd_quota, rd_stream, rd_upload
from scripts.r11_backer.integration_pilot import digest, encode
from scripts.r11_backer.v25_account import FinMindTransport
from scripts.r11_backer.v2_registry import NativeContract
from scripts.r11_backer.v26_capacity import CapacityGuard
from tests.test_r12_v26r_release import Memory


def journal(now, events=()):
    book = old.initial(now, policy_evidence="fixture")
    book["events"] = list(events)
    return Memory({"sequence": 0, "previous": None, "next_id": "1", "state": old.checkpoint(book)})


def claims(count=6):
    return [{"grant_id": f"attempt-{i}", "request_id": f"request-{i}", "lane": "B08", "logical_lane": "B08",
             "execution_lane": f"B{i+1:02d}", "worker_id": f"test-{i}", "params": {"dataset": rd_contracts.FIXED}}
            for i in range(count)]


def item(dataset=rd_contracts.FIXED, *, mode="MARKET_DAY", start="2020-01-02", end=None):
    params = {"dataset": dataset, "start_date": start}
    if end:
        params["end_date"] = end
    if mode == "ENTITY_RANGE":
        params["data_id"] = "TXO"
    rule = NativeContract(dataset, "daily_observation", "entity_range" if mode == "ENTITY_RANGE" else "single_day",
                          ("date", "value"), (), key_policy="content_multiset",
                          allowed_parameters=tuple(params), required_parameters=("dataset", "start_date"))
    return bulk_manifest.compile_window(rule=rule, mode=mode, params=params, lane="B08", venue="BACKER",
        version="FinMind_v4_native_history_v26", completeness={"method": "deferred_source_reconciliation", "verifier": "OFFICIAL_ROW_MULTISET"},
        coverage=[], evidence={"fixture": True}, raw_limit=4096)


def witness(dataset, revision="MARKET_DAY_EXPLICIT"):
    return {dataset: {"dataset": dataset, "revision": revision, "file_id": "isolated-fixture", "sha256": "a" * 64}}


class QuotaTests(TestCase):
    def setUp(self):
        self.now = 40_000
        self.journal = journal(self.now)
        self.broker = rd_quota.AccountBroker(self.journal, "one-writer", lambda: self.now)
        self.broker.acquire()

    def test_single_cas_persists_six_unique_spaced_permits(self):
        previous = self.broker.record["sequence"]
        allowed = self.broker.reserve_window(claims())
        self.assertEqual(self.broker.record["sequence"], previous + 1)
        reopened, book, _ = old.open_book(self.journal)
        self.assertEqual(len(book["events"]), 6)
        self.assertEqual({t.commit_sha256 for t in allowed.values()}, {digest(encode(reopened))})
        ordered = [t.grant.planned for t in allowed.values()]
        self.assertEqual([b-a for a,b in zip(ordered, ordered[1:])], [2250] * 5)
        self.assertEqual(len({t.evidence()["attempt_id"] for t in allowed.values()}), 6)

    def test_early_expired_and_repeat_permits_cannot_send(self):
        one, two = self.broker.reserve_window(claims(2)).values()
        with self.assertRaisesRegex(old.Deferred, "RD_PERMIT_NOT_DUE"):
            self.broker.consume(one)
        self.now = one.grant.planned
        grant, started = self.broker.consume(one)
        self.broker.result(grant, started, status="SENT", code=200)
        with self.assertRaisesRegex(ValueError, "RD_PERMIT_USED_OR_UNFENCED"):
            self.broker.consume(one)
        self.now = two.grant.deadline + 1
        with self.assertRaisesRegex(old.Deferred, "RD_RESERVED_NOT_SENT"):
            self.broker.consume(two)
        self.broker.flush_due(force=True)
        self.assertEqual([(x.get("started"), x["status"]) for x in self.broker.book["events"]],
                         [(one.grant.planned, "SENT"), (None, "NOT_SENT")])

    def test_restart_rejects_old_worker_and_preserves_its_charge(self):
        ticket = next(iter(self.broker.reserve_window(claims(1)).values()))
        self.broker.close()
        other = rd_quota.AccountBroker(self.journal, "next-writer", lambda: self.now)
        other.acquire()
        self.now = ticket.grant.planned
        with self.assertRaisesRegex(ValueError, "RD_PERMIT_USED_OR_UNFENCED"):
            other.consume(ticket)
        with self.assertRaises(old.Deferred):
            self.broker.consume(ticket)
        self.assertEqual(other.book["events"][0]["charge"], ticket.grant.deadline)

    def test_rolling_limit_denies_overbooked_window(self):
        events = [{"id": f"past-{i}", "kind": "data", "lane": "B08", "charge": self.now - 6000, "known": False}
                  for i in range(1600)]
        self.journal = journal(self.now, events)
        broker = rd_quota.AccountBroker(self.journal, "full", lambda: self.now)
        broker.acquire()
        with self.assertRaisesRegex(old.Deferred, "B00_NEXT_PACED_SLOT"):
            broker.reserve_window(claims(1))
        self.assertEqual(len(broker.book["events"]), 1600)

    def test_429_is_durable_before_the_next_ticket_can_send(self):
        one, two = self.broker.reserve_window(claims(2)).values()
        self.now = one.grant.planned
        grant, started = self.broker.consume(one)
        self.broker.result(grant, started, status="HTTP_429", code=429, retry_after="120")
        self.now = two.grant.planned
        with self.assertRaisesRegex(old.Deferred, "RD_RESERVED_NOT_SENT"):
            self.broker.consume(two)
        _, persisted, _ = old.open_book(self.journal)
        self.assertEqual(persisted["paused"], ((started + 999) // 1000) * 1000 + 120_000)


class ContractTests(TestCase):
    def test_explicit_date_is_versioned_only_for_witnessed_dataset(self):
        original = item()
        self.assertEqual(rd_contracts.adjust(original, {}), [original])
        bounded, = rd_contracts.adjust(original, witness(original["dataset"]))
        self.assertNotEqual(bounded["request_id"], original["request_id"])
        self.assertEqual(bounded["parameters"]["end_date"], original["parameters"]["start_date"])
        response = encode({"status": 200, "data": [{"date": "2020-01-02", "value": 1}, {"date": "2020-01-03", "value": 2}]})
        self.assertEqual(rd_contracts.inspect_page(original, response)["requested_day_rows"], 1)
        with self.assertRaisesRegex(ValueError, "RD_RESPONSE_OUTSIDE_REVISED_WINDOW"):
            rd_contracts.inspect_page(bounded, response)

    def test_oversized_range_can_be_covered_by_all_children(self):
        original = item(rd_contracts.OPTIONS, mode="ENTITY_RANGE", start="2001-12-01", end="2004-11-30")
        parts = rd_contracts.adjust(original, witness(rd_contracts.OPTIONS, "ENTITY_RANGE_180_DAYS"),
                                    repair={"request_id": original["request_id"]})
        self.assertEqual(len(parts), 7)
        self.assertEqual(parts[0]["start"], original["start"])
        self.assertEqual(parts[-1]["end"], original["end"])
        for a,b in zip(parts, parts[1:]):
            self.assertEqual(date.fromisoformat(b["start"]) - date.fromisoformat(a["end"]), timedelta(days=1))
        statuses = {p["task_id"]: {"status": bronze_capture.VERIFIED} for p in parts}
        self.assertEqual(rd_contracts.completed_repairs({"items": parts}, statuses)[1], [original["request_id"]])
        statuses[parts[-1]["task_id"]]["status"] = "REPAIR"
        self.assertEqual(rd_contracts.completed_repairs({"items": parts}, statuses)[1], [])

    def test_circuit_only_blocks_the_same_native_shape(self):
        affected, other = item(), item(rd_contracts.ASSET_OPTION)
        again = item(start="2020-01-03")
        circuit = {}
        for x in (affected, again):
            rd_contracts.mark_failure(circuit, x, "NATIVE_RESPONSE_LIMIT")
        self.assertEqual(set(rd_contracts.closed_tasks({"a": affected, "b": other},
            {"a": {"status": "READY"}, "b": {"status": "READY"}}, circuit)), {"a"})

    def test_eight_actual_execution_slots_keep_one_logical_origin(self):
        seen = Counter()
        for _ in range(16):
            actual = rd_lanes.execution_lane("B08", set(), seen)
            seen[actual] += 1
        self.assertEqual(seen, {f"B{i:02d}": 2 for i in range(1,9)})

    def test_cutover_requires_same_completed_master(self):
        state = {"active": None}
        record = {"sequence": 123, "state": state}
        approval = {"master": {"sequence": 123, "sha256": digest(encode(record))}, "sha256": "release"}
        rd_governance.verify_control(record, state, approval)
        with self.assertRaisesRegex(ValueError, "RD_REQUIRES_COMMITTED_RC_BOUNDARY"):
            rd_governance.verify_control(record, {"active": {"batch": 5}}, approval)


class MediaTests(TestCase):
    def test_streams_a_legal_large_fixture_and_enforces_a_hard_bound(self):
        data = b"x" * (26 * 1024 * 1024)
        raw, packed, count, sha, _ = rd_stream.compact(BytesIO(data), 30 * 1024 * 1024)
        self.assertEqual((raw, gzip.decompress(packed), count, sha), (data, data, len(data), digest(data)))
        with self.assertRaisesRegex(ValueError, "NATIVE_RESPONSE_LIMIT"):
            rd_stream.compact(BytesIO(data), 24 * 1024 * 1024)

    def test_resumable_status_checks_exact_progress_and_rejects_other_hosts(self):
        uri = "https://www.googleapis.com/upload/drive/v3/files?upload_id=synthetic"
        headers = {"Range": "bytes=0-262143"}
        with patch.object(rd_upload, "opener", side_effect=HTTPError(uri, 308, "resume", headers, None)):
            self.assertEqual(rd_upload.status(uri, "dummy", 1048576), 262144)
        with self.assertRaisesRegex(ValueError, "RD_DRIVE_SESSION_HOST"):
            rd_upload.check_uri("https://example.invalid/upload/drive/v3/files?upload_id=synthetic")

    def test_same_dispatch_and_accept_path_uses_all_execution_lanes(self):
        start = monotonic()
        epoch = int(time() * 1000)

        def clock():
            return epoch + int((monotonic() - start) * 10_000)

        account = journal(clock())
        broker = rd_quota.AccountBroker(account, "isolated", clock)
        broker.acquire()
        items = [item(start=str(date(2020, 1, 2) + timedelta(days=n))) |
                 {"destination": "isolated", "destination_ids": [f"dest-{n}"]} for n in range(12)]
        batch = {"items": items, "capture_policy": bronze_capture.POLICY, "index_sha256": "a" * 64, "schema_version": 24,
                 "created_at": int(time()), "rd_policy": {}, "stage": "stage"}
        execution = Memory({"sequence": 0, "previous": None, "next_id": "1", "state": bulk_batch.initial(batch)})
        sequence = count()
        execution.new_ids = lambda n: [f"stage-{next(sequence)}" for _ in range(n)]
        stored = {}
        transport = FinMindTransport(broker, "isolation-only", preflight=False, payload=lambda _auth, params, _limit:
            (encode({"status": 200, "data": [{"date": params["start_date"], "value": 10}]}), "identity"))

        def write(_parent, _name, _mime, _access, data, *, create, file_id):
            self.assertEqual(stored.setdefault(file_id, data), data)
            return file_id

        def read(file_id, _item, _access):
            packed = stored[file_id]
            return gzip.decompress(packed), packed

        with (patch.object(bulk_batch, "ensure", side_effect=write), patch.object(bulk_batch, "read_blob", side_effect=read),
              patch.object(bulk_batch, "read_stage", side_effect=lambda _batch, i, pending, a: read(pending["id"], i, a)),
              patch("scripts.r11_backer.bronze_ledgers.ensure", side_effect=write)):
            completed = rc_pipeline.dispatch(batch, execution.record, execution, "isolated", 500, transport,
                CapacityGuard(lambda: {"available_bytes": 100 * 1024**3}), lambda i, _access, **_kw: i["destination"], seconds=10)
        state = completed["state"]
        counts = Counter(row["status"] for row in state["tasks"].values())
        self.assertEqual(counts, {bronze_capture.VERIFIED: 12})
        self.assertEqual(set(state["rc_run_metrics"]["500"]["execution_source_attempts"]), set(rd_lanes.LANES))
        self.assertTrue(all(x["receipt"]["rd_execution"]["logical_lane"] == "B08" for x in state["tasks"].values()))
        broker.close()
