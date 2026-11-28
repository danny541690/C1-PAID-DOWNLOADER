"""Affected production capture, quota, and repair regressions."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from time import time
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from scripts.r11_backer import autonomous_quota as quota, bronze_dispatch, bronze_ledgers, bulk_batch
from scripts.r11_backer.archive import compress_original
from scripts.r11_backer.bronze_capture import POLICY, VERIFIED, capture_proof, logical_keys, page_response
from scripts.r11_backer.bulk_manifest import compile_window
from scripts.r11_backer.full_release_evidence import INDEX_SHA
from scripts.r11_backer.integration_pilot import digest, encode
from scripts.r11_backer.v25_account import FinMindTransport
from scripts.r11_backer.v2_registry import NativeContract
from tests.test_r12_v26r_release import Memory


def window(*, paged=False, mode="ENTITY_RANGE", contract_version="FinMind_v4_native_history_v26"):
    rule = NativeContract("TaiwanStockPrice", "daily", "entity_range", ("date", "stock_id", "close"), ("date", "stock_id"),
                          identity_field="stock_id", page_field="next_page" if paged else None,
                          allowed_parameters=("dataset", "data_id", "start_date", "end_date"))
    params = {"dataset": rule.dataset, "start_date": "2020-01-02", "end_date": "2020-01-02"}
    if mode == "ENTITY_RANGE":
        params["data_id"] = "2330"
    return compile_window(rule=rule, mode=mode, params=params, lane="B01", venue="TWSE", version=contract_version,
                          completeness={"method": "deferred_source_reconciliation", "verifier": "OFFICIAL_ROW_MULTISET",
                                        "native_universe": "FULL_RESPONSE_SCOPE"}, evidence={"source": "fixture"}, coverage=[],
                          raw_limit=1_000_000, max_pages=2 if paged else 1)


def make_page(item, rows, *, position=0, next_page=None, cursor=None, extras=None):
    envelope = {"status": 200, "data": rows} | (extras or {})
    if item["native_contract"]["page_field"]:
        envelope["next_page"] = next_page
    params = item["parameters"] | ({"page": cursor} if cursor is not None else {})
    raw = encode(envelope)
    packed, raw_sha, zip_sha = compress_original(raw)
    return {"params": params, "position": position, "next": next_page, "raw_sha": raw_sha, "packed_sha": zip_sha,
            "raw_bytes": len(raw), "bytes": len(packed)}, (raw, packed)


def reference(item, rows):
    kind = "OFFICIAL_ROW_MULTISET"
    raw = encode({"kind": kind, "dataset": item["dataset"], "parameters": item["parameters"],
                  "source_references": ["fixture-source"], "row_hashes": [digest(encode(row)) for row in rows]})
    return {"request_id": item["request_id"], "contract_version": item["contract_version"], "kind": kind,
            "source_scope": "FULL_RESPONSE_SCOPE", "official_original": raw.decode(), "evidence_sha256": digest(raw)}


ROW = {"date": "2020-01-02", "stock_id": "2330", "close": 601}


class CaptureTests(TestCase):
    def test_source_capture_passes_without_independent_evidence(self):
        item = window()
        page, original = make_page(item, [ROW])
        result, rows = capture_proof(item, [page], [original])
        self.assertEqual(rows, [ROW])
        self.assertEqual((result["status"], result["comparison_state"], result["quality_state"]), (VERIFIED, "NOT_CHECKED", "QUALITY_PENDING"))
        self.assertEqual(result["actual_start"], ROW["date"])

    def test_reference_value_difference_stays_in_quality(self):
        item = window()
        page, original = make_page(item, [ROW])
        result, _ = capture_proof(item, [page], [original], reference(item, [ROW | {"close": 600}]))
        self.assertEqual(result["status"], VERIFIED)
        self.assertIn("SOURCE_VALUE_OR_ROW_DIFFERENCE", result["issues"])

    def test_reference_count_difference_and_format_error_stay_in_quality(self):
        item = window()
        page, original = make_page(item, [ROW, {"stock_id": "2330", "date": "old-format"}])
        result, _ = capture_proof(item, [page], [original], reference(item, [ROW]))
        self.assertEqual(result["status"], VERIFIED)
        self.assertEqual(result["issues"]["OFFICIAL_ROW_COUNT_DIFFERS"], {"expected": 1, "observed": 2})
        self.assertIn("MISSING_SOURCE_COLUMNS", result["issues"])

    def test_unknown_empty_is_saved_with_zero_verified_coverage(self):
        item = window()
        page, original = make_page(item, [])
        result, _ = capture_proof(item, [page], [original])
        self.assertEqual((result["status"], result["historical_coverage"], result["rows"]), (VERIFIED, "EMPTY_UNCLASSIFIED", 0))

    def test_query_digest_truncation_and_pages_have_explicit_failures(self):
        item = window()
        page, original = make_page(item, [ROW])
        with self.assertRaisesRegex(ValueError, "WRONG_RESPONSE_ENTITY"):
            other = make_page(item, [ROW | {"stock_id": "1234"}])[1][0]
            page_response(item, page["params"], other)
        with self.assertRaisesRegex(ValueError, "SHA_OR_SIZE_MISMATCH"):
            capture_proof(item, [page | {"raw_sha": "corrupted"}], [original])
        with self.assertRaisesRegex(ValueError, "TRUNCATED_BODY"):
            trunc = make_page(item, [ROW], extras={"truncated": True})[1][0]
            page_response(item, page["params"], trunc)
        item = window(paged=True)
        first, a = make_page(item, [ROW], next_page="next")
        second, b = make_page(item, [ROW], position=1, cursor="next")
        self.assertEqual(capture_proof(item, [first, second], [a, b])[0]["rows"], 2)
        with self.assertRaisesRegex(ValueError, "INCOMPLETE_PAGINATION"):
            capture_proof(item, [first], [a])

    def test_coverage_identity_is_query_mode_independent(self):
        self.assertEqual(logical_keys(window(), [ROW]), logical_keys(window(mode="MARKET_DAY"), [ROW, ROW]))

    def test_download_completion_excludes_quality_findings_and_includes_real_gaps(self):
        base = {"first_receipt_verified": True, "totals": {VERIFIED: 2}, "quality_pending": 100}
        self.assertEqual(bronze_ledgers.close_state(base), "COMPLETE_BRONZE")
        self.assertEqual(bronze_ledgers.close_state(base | {"totals": {VERIFIED: 2, "REPAIR": 1}}), "COMPLETE_WITH_DOWNLOAD_GAPS")
        self.assertEqual(bronze_ledgers.close_state(base | {"first_receipt_verified": False}), "HOLD_ENGINE")

    def test_retry_exhaustion_enters_b09_without_resetting_attempt_budget(self):
        current = int(time())
        item = window()
        batch = {"index_sha256": INDEX_SHA}
        base = {"status": "READY", "pages": [], "attempts": 0}
        response = {"event": "HTTP_ATTEMPT", "message": "TRUNCATED_CONTENT_LENGTH", "retryable": True}
        for attempt in range(1, 5):
            pending = bronze_dispatch.pending_request(batch, item, base, f"id{attempt}", current, 11)
            self.assertEqual(pending["lane"], "B09" if attempt > 1 else "B01")
            base = bronze_dispatch.apply_result(item, base | {"attempts": attempt, "pending": pending}, response, current)
        self.assertEqual(base["status"], "REPAIR")
        self.assertEqual(len(base["history"]), 4)

    def test_workers_share_one_persisted_b00_even_with_a_full_test_cap(self):
        book = quota.initial(1000, policy_evidence=INDEX_SHA, prior={"reserved_data_requests": 48, "actual_data_requests": 48,
                 "reserved_account_requests": 4, "actual_account_requests": 4})
        clock_guard, meetup = Lock(), Barrier(2)
        stamp = 2000

        def clock():
            nonlocal stamp
            with clock_guard:
                stamp += 3000
                return stamp

        def fixture(*_):
            meetup.wait(timeout=4)
            return encode({"status": 200, "data": [ROW]}), "identity"

        broker = quota.AccountBroker(Memory(state=quota.checkpoint(book)), "shared-writer", clock=clock)
        broker.acquire()
        api = FinMindTransport(broker, "fixture", preflight=False, payload=fixture)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda identity: api.fetch({"dataset": "TaiwanStockPrice"}, 100000, identifier=identity, lane="B01"), ("one", "two")))
        self.assertTrue(all(reply for _, reply in results))
        self.assertEqual(broker.book["preflight"]["reserved"], {"data": 48, "account": 4})
        self.assertEqual({event["id"] for event in broker.book["events"]}, {"one", "two"})
        broker.close()
