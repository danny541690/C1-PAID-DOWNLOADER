"""Regression coverage for incomplete inputs, stale receipts and interrupted repairs.

Synthetic fixtures only. A fake official request must never touch the network.
"""
from unittest import TestCase
from unittest.mock import patch
import time

from . import correction, engine, native_check, publish
from . import test_hub, test_native_check, test_publish
from .test_reference import sample


class Verification21(TestCase):
    def fixture(self, cls):
        case = cls()
        self.addCleanup(case.doCleanups)
        case.setUp()
        return case

    def test_native_gap_stays_in_denominator_and_never_fetches(self):
        f = self.fixture(test_native_check.NativeTest)
        gap = f.keys["TAIFEX"]
        job = f.b.state["jobs"][gap]
        for field in ("bronze", "raw_ref", "period"):
            del job[field]
        job.update(status="DEFERRED", error={"reason": "HTTP_403"})
        result = f.run_check([gap, f.keys["TWSE"]], release=True)
        self.assertEqual(result["status"], "HOLD")
        self.assertEqual((result["required"], result["verified"], result["unknown_files"]), (2, 1, 1))
        self.assertIsNone(result["financial_coverage"])
        failure = f.b.state["publish_errors"][gap]
        self.assertEqual((failure["reason"], failure["upstream_status"], failure["upstream_reason"]),
                         ("BRONZE_NOT_ACCEPTED", "DEFERRED", "HTTP_403"))
        self.assertEqual(f.http.call_count, 1)
        self.assertNotIn(gap, f.b.state["publish_attempts"])
        self.assertFalse(f.b.state["releases"])

    def test_classify_key_value_snapshot_and_non_primary_drift(self):
        f = self.fixture(test_native_check.NativeTest)
        key = f.keys["TWSE"]
        original = f.replies[key]["body"]
        for body, expected in (
                (original + b" ", "NATIVE_FILE_DRIFT"),
                (original.replace(b'"0001"', b'"0003"'), "NATIVE_KEY_DIFFERENCE"),
                (original.replace(b'"10"', b'"11"'), "NATIVE_VALUE_DIFFERENCE")):
            f.b.state.setdefault("publish_references", {}).pop(key, None)
            f.replies[key]["body"] = body
            result = f.run_check([key], release=True)
            self.assertEqual(result["status"], "HOLD")
            self.assertEqual(f.b.state["publish_errors"][key]["reason"], expected)
            unit = result["by_unit"]["NATIVE_ROWS"]
            self.assertEqual(unit["expected"], unit["verified"] + unit["missing"] + unit["changed"])
        key = f.keys["TDCC"]
        f.replies[key]["body"] = f.replies[key]["body"].replace(b"20261218", b"20261224")
        self.assertEqual(f.run_check([key])["status"], "HOLD")
        self.assertEqual(f.b.state["publish_errors"][key]["reason"], "NATIVE_PERIOD_CHANGED")

    def test_receipt_cannot_close_new_partition_or_run(self):
        f = self.fixture(test_publish.PublicationTest)
        key = f.keys[0]
        self.assertEqual(f.call([key], False)["status"], "VERIFIED")
        self.assertTrue(publish.currently_verified(f.b, key))
        f.b.run = "subsequent"
        self.assertFalse(publish.currently_verified(f.b, key))
        self.assertEqual(f.call([key], False)["status"], "VERIFIED")
        self.assertTrue(publish.currently_verified(f.b, key))
        f.b.state["jobs"][key]["partition"]["sha256"] = "a" * 64
        self.assertFalse(publish.currently_verified(f.b, key))
        self.assertEqual(f.request.call_count, 1)

    def test_denial_cools_only_provider_and_keeps_cached_reference(self):
        f = self.fixture(test_publish.PublicationTest)
        key, other = f.keys
        f.responses[key]["status"] = 403
        self.assertEqual(f.call(release=False)["verified"], 1)
        self.assertTrue(publish._paused(f.b, "TWSE"))
        self.assertFalse(publish._paused(f.b, "TPEx"))
        publish._cooldown(f.b, "TPEx")
        self.assertEqual(f.call([other], False)["verified"], 1)
        self.assertFalse(publish._fetch(f.b, "other-date", f.b.state["jobs"][key]["task"], time.monotonic()+60))
        self.assertNotIn("other-date", f.b.state["publish_attempts"])
        self.assertEqual(f.b.state["publish_attempts"][key]["count"], 1)
        self.assertEqual(f.request.call_count, 2)

    def price_gap(self):
        f = self.fixture(test_hub.Flow)
        task, reply, _ = sample("TWSE")
        key, = engine.freeze(f.ctx, f.b, [task], [])
        body = reply["body"].replace(b"1,230", b"1,240")
        http = patch.object(engine.HttpClient, "request", return_value=reply)
        request = http.start()
        self.addCleanup(http.stop)
        engine.daily(f.ctx, f.b, [key], 1, f.end)
        request.return_value = dict(reply, body=body)
        self.assertEqual(publish.run(f.ctx, f.b, [key], f.end)["status"], "HOLD")
        state = f.b.state
        evidence = state["publish_references"][key]["ref"]["sha256"]
        state["revisions"] = {key: {evidence: dict(status="INTENT", previous=state["jobs"][key]["raw_ref"])}}
        state["attempts"][key].update(lifetime_repair=1, incident_repair=1)
        request.reset_mock()
        return f, key, request

    def test_resume_one_interrupted_read_then_revalidate(self):
        f, key, request = self.price_gap()
        state = f.b.state
        state["native_pending"] = {key: {}}
        self.assertEqual(correction.reconcile(f.ctx, f.b, [key], f.end), [])
        del state["native_pending"][key]
        publish._cooldown(f.b, "TWSE")
        self.assertEqual(correction.reconcile(f.ctx, f.b, [key], f.end), [])
        self.assertEqual(request.call_count, 0)
        state["source_cooldown"]["TWSE"] = 0
        self.assertEqual(correction.reconcile(f.ctx, f.b, [key], f.end), [key])
        self.assertEqual(request.call_count, 1)
        self.assertFalse(publish.currently_verified(f.b, key))
        self.assertEqual(publish.run(f.ctx, f.b, [key], f.end)["status"], "VERIFIED")
        self.assertTrue(publish.currently_verified(f.b, key))
        self.assertEqual(state["attempts"][key]["lifetime_repair"], 2)
        self.assertEqual(state["attempts"][key]["generation"], 0)

    def test_exhausted_read_never_reopens_on_old_reference(self):
        f, key, request = self.price_gap()
        attempts = f.b.state["attempts"][key]
        attempts.update(lifetime_download=2, incident_download=2)
        self.assertEqual(correction.reconcile(f.ctx, f.b, [key], f.end), [])
        self.assertEqual(request.call_count, 0)
        self.assertEqual((attempts["lifetime_repair"], attempts["generation"]), (1, 0))
        self.assertEqual(f.b.state["publish_errors"][key]["reason"], "REPAIR_BUDGET_REACHED")

    def test_price_hold_counts_only_and_stale_proof_cannot_replace_input(self):
        f, key, request = self.price_gap()
        s = f.b.state
        self.assertEqual(s["publish_errors"][key]["comparison"], dict(
            reference_rows=2, partition_rows=2, missing_keys=0, extra_keys=0, changed_rows=1))
        s["jobs"][key]["observed_at"] = "2026-12-20T12:01:00+00:00"
        s["publish_references"][key]["info"]["observed_at"] = "2026-12-20T12:00:00+00:00"
        self.assertFalse(correction.reconcile(f.ctx, f.b, [key], f.end))
        self.assertEqual(request.call_count, 0)
        self.assertEqual(s["publish_errors"][key]["reason"], "STALE_CORRECTION_EVIDENCE")
