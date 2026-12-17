"""Scoped R4 incident, claim and data safety regressions with local fixtures."""

import unittest
from unittest.mock import patch
from . import test_r3 as fixtures
from .state import Lease
from .transfer import can_recover, logical, admissible
from .access import stamp, encode, sha, BACK
from .hub import classify, verify_prior, free_gate, review_file
from .lanes import resumable, resources
from .adapters import route
from .policy import DOWNLOADS, REPAIRS


class Risks(unittest.TestCase):
    def setUp(self):
        self.t = fixtures.TestR3()
        self.t.setUp()

    def test_unknown_claim_stays_closed(self):
        t = self.t
        with patch.object(Lease, "rotate", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                Lease(t.d, "p", t.info)
        with self.assertRaisesRegex(ValueError, "OWNER_NOT_FENCED"):
            Lease(t.d, "p", t.info)
        with patch("bronze_daily.state.finished_owner", return_value=True):
            new = Lease(t.d, "p", dict(t.info, run="next"))
            self.assertIn("replaces", new.owner)
            new.publish(None, dict(status="FINISHED"))

    def test_denied_then_new_proof(self):
        t = self.t
        with patch(
            "bronze_daily.transfer.request",
            return_value=(dict(t.mock, reason="AUTH_INVALID"), b""),
        ) as req:
            first = t.client().issue(t.x)
            self.assertEqual(t.client().issue(t.x), first)
            self.assertEqual(req.call_count, 1)
        first["fetched_at"] = "2026-01-01"
        key = logical(t.x)
        a = dict(
            verified=True,
            at="2026-01-02",
            key=key,
            previous=sha(encode(first)),
            proof_sha="abc",
            type="AUTH_RESTORED",
        )
        self.assertTrue(can_recover(first, "2026-01-03", a))
        self.assertFalse(
            can_recover(first, "2026-01-03", dict(a, type="QUOTA_RESTORED"))
        )
        self.assertFalse(can_recover(first, "2026-01-03", dict(a, previous="other")))

    def test_deferred_requeue(self):
        k = "slot"
        before = dict(
            unit=dict(source=BACK),
            key=k,
            generation=1,
            fetched_at="2000-01-01",
            next_retry_at="2000-01-02",
            reason="DEFERRED_QUOTA",
        )
        results = {k: before}
        auth = {
            BACK: dict(
                state="PENDING_CAPABILITY_CHECK", checked=stamp(), limit=30, used=2
            )
        }
        resumable(results, {}, {})
        self.assertIn(k, results)
        resumable(results, {}, auth)
        self.assertNotIn(k, results)
        results = {k: dict(before, next_retry_at="2999-01-01")}
        resumable(results, {}, auth)
        self.assertIn(k, results)

    def test_restore_cross_run_does_not_refund(self):
        t = self.t
        with (
            patch("time.sleep"),
            patch(
                "bronze_daily.transfer.request",
                return_value=(dict(t.mock, reason="TRANSIENT", http=503), b""),
            ) as req,
        ):
            initial = t.client()
            initial.b["max_http_requests"] = 3
            initial.issue(t.x)
            self.assertEqual(req.call_count, 3)
            t.info.update(run="new", update_id="new")
            result = t.client().issue(t.x)
            self.assertEqual(result["lifetime_attempt"], DOWNLOADS)
            t.client().issue(t.x)
            self.assertEqual(req.call_count, 5)

    def test_404_is_not_authority(self):
        p = verify_prior(
            self.t.d, "j", {}, "K", dict(reason="RECONCILE_DRIVE_404_notFound"), [], {}
        )
        self.assertEqual(p["decision"], "HOLD")

    def test_repair_attempt_budget(self):
        with (
            patch("bronze_daily.daily.independent", side_effect=TimeoutError) as op,
            patch("time.sleep"),
        ):
            result = review_file(self.t.d, dict(reason="CAPTURED"))
            self.assertFalse(result["independent_readback"])
            self.assertEqual(op.call_count - 1, REPAIRS)

    def test_filtered_scope_and_key(self):
        t = self.t
        x = dict(t.x, source="TPEx", dataset="prices", scope="EW_EX_FIXED")
        self.assertNotEqual(logical(x), logical(dict(x, scope="")))
        self.assertIn("type=EW", route("TPEx", "prices", x["period"], x["scope"])[0])
        self.assertIn("sect=EW", route("TPEx", "institutional", x["period"], "EW")[0])
        b = encode(
            dict(
                date="20261216",
                fields=[
                    "代號",
                    "名稱",
                    "開盤價",
                    "最高價",
                    "最低價",
                    "收盤價",
                    "成交股數",
                ],
                data=[[str(n), "A", "20", "20", "10", "18", "100"] for n in range(100)],
            )
        )
        self.assertFalse(admissible(b, x)["historical_universe_verified"])
        with self.assertRaises(ValueError):
            admissible(b.replace(b"20261216", b"20261215"), x)

    def test_shared_budget_and_backlog(self):
        b = dict(
            max_http_requests=100, attempted=10, max_download_bytes=1000000000, bytes=0
        )
        self.assertEqual(resources(b, {}, dict(a=[1], b=[2]), 20)["workers"], 1)

    def test_partial_denominator(self):
        self.assertEqual(free_gate()["state"], "UNKNOWN")
        self.assertEqual(free_gate(["x", "y"], ["x"], ["y"])["state"], "NOT_NEEDED")
        self.assertEqual(free_gate(["x", "z"], ["x"])["difference"], ["z"])
        self.assertEqual(
            classify(dict(source="TAIFEX", status="UNKNOWN", price_flags=2)), "QUALITY"
        )
