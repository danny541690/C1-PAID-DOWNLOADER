"""Deterministic offline tests. No remote connection, key, or data file required."""
import datetime as dt
import hashlib
import json
import unittest
from unittest.mock import patch

if __package__:
    from . import finmind as fm
else:
    import finmind as fm


DAY = "2026-12-23"


def encoded(item):
    return json.dumps(item).encode()


def payload(rows, **kwargs):
    return dict(status=200, body=encoded(dict(status=200, msg="success", data=rows, **kwargs)))


def row(t):
    return dict(date=t["period"], stock_id="2330", **{k: 15 for k in fm.FIELDS[t["dataset"]]})


class FinMindTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tasks, _ = fm.plan(DAY, dt.datetime(2026, 12, 23, 22))
        cls.t = cls.tasks[0]

    def test_registry(self):
        self.assertEqual(len(self.tasks), 7)
        tasks, _ = fm.plan("2026-12-17", dt.datetime(2026, 12, 31, 22))
        self.assertEqual(len(tasks), 77)  # prior to official calendar filter
        self.assertFalse(fm.plan(DAY, dt.datetime(2026, 12, 23, 20))[0])
        for task in self.tasks:
            self.assertEqual(task["api_mode"], "MARKET_DAY")
            source = payload([row(task)])
            safe = fm.prepare(task, source)
            check = fm.verify(task, safe, source["body"])
            self.assertEqual(check["status"], "ACCEPTED")
            self.assertEqual(check["row_count"], 1)
            self.assertFalse(check["meta"]["pit_verified"])
            self.assertTrue(check["meta"]["raw_preserved"])
            self.assertEqual(fm.verify(task, safe, source["body"]+b" ")["status"], "HOLD")

    def test_account_is_usage_only(self):
        with patch.object(fm.os, "environ", {"FINMIND_BACKER_TOKEN": "LOCAL_TEST"}), \
                patch.object(fm.http.client, "HTTPSConnection") as client:
            self.assertEqual(fm.account(fm.FREE)["state"], "AUTH")
            client.assert_not_called()
            r = client.return_value.getresponse.return_value
            r.status = 200
            r.read.return_value = encoded(dict(user_count=301, api_request_limit=600))
            self.assertEqual(fm.account(fm.BACK)["remaining"], 299)
            self.assertEqual(fm.account(fm.BACK)["reason"], "USAGE_ONLY")
            r.read.return_value = encoded(dict(user_count=600, api_request_limit=600))
            self.assertEqual(fm.account(fm.BACK)["state"], "QUOTA")
            r.read.return_value = encoded({"status": 400, "msg": "TokenIllegal"})
            self.assertEqual(fm.account(fm.BACK)["state"], "AUTH")
            r.read.side_effect = OSError("LOCAL_TEST")
            self.assertNotIn("LOCAL_TEST", str(fm.account(fm.BACK)))

    def test_error_classification(self):
        for http, code, message, expected in [
            (400, 400, "Your level is register. Please update your user level.", "AUTH"),
            (200, 400, "TokenLevelTooLow", "AUTH"), (400, 400, "Bad Request", "HOLD"),
            (402, 402, "quota", "QUOTA"), (429, 429, "slow down", "QUOTA"),
            (403, 403, "IP banned", "QUOTA"), (500, 500, "bad gateway", "RETRY")]:
            source = dict(status=http, body=encoded(dict(status=code, msg=message, token_tail="LOCAL_TEST")))
            safe = fm.prepare(self.t, source)
            self.assertEqual(safe["body"], b"")
            self.assertEqual(fm.inspect(self.t, safe)["status"], expected)
            self.assertNotIn("LOCAL_TEST", repr(safe))
        self.assertEqual(fm.inspect(self.t, dict(status=403, body=b"IP banned"))["status"], "QUOTA")
        self.assertEqual(fm.inspect(self.t, dict(status=400, body=b"TokenIllegal"))["status"], "AUTH")

    def test_preserve_native_bytes_during_redaction(self):
        source = payload([row(self.t)], token_tail="LOCAL_TEST")
        source["body"] = source["body"].replace(b'"close": 15', b'"close": 1.5000e+01')
        safe = fm.prepare(self.t, source)
        self.assertNotIn("LOCAL_TEST", repr(safe))
        self.assertNotIn(b"token_tail", safe["body"])
        self.assertIn(b"1.5000e+01", safe["body"])
        meta = safe["finmind_evidence"]
        self.assertFalse(meta["raw_preserved"])
        self.assertEqual(meta["original_sha256"], hashlib.sha256(source["body"]).hexdigest())
        self.assertEqual(fm.verify(self.t, safe, safe["body"])["status"], "ACCEPTED")
        self.assertEqual(fm.verify(self.t, safe, source["body"])["status"], "HOLD")

    def test_reject_invalid(self):
        r = row(self.t)
        for source in [payload([r, r]), payload([dict(r, date="2026-12-24")]),
                       payload([dict(r, close=float("nan"))]), payload([dict(r, token_tail="LOCAL_TEST")]),
                       dict(status=200, body=b'{"status":200,"data":[],"data":[]}'),
                       payload([r], has_more=True), payload([dict(r, close="--")])]:
            self.assertEqual(fm.inspect(self.t, source)["status"], "HOLD")
            self.assertEqual(fm.prepare(self.t, source)["body"], b"")
        self.assertEqual(fm.inspect(self.t, payload([]))["status"], "EMPTY")
        self.assertEqual(fm.inspect(self.t, dict(payload([r]), complete=False))["status"], "RETRY")

    def test_free_scoped_gap_only(self):
        storage = {}

        def put(key, obj):
            raw = storage[key] = encoded(obj)
            return dict(id=key, size=len(raw), sha256=hashlib.sha256(raw).hexdigest(), parent="offline")

        def read(ref):
            return storage[ref["id"]]

        self.assertEqual(fm.free_tasks({}, read), ([], []))
        scope = dict(provider="TWSE", dataset="prices_indices", market="TWSE", period=DAY, session="ALL_REPORTED")
        receipt, pop = put("accept", {"status": "MISSING"}), put("population", {"keys": ["K"]})
        proof = dict(kind="OFFICIAL_GAP", official_provider="TWSE", population_known=True,
                     availability="AVAILABLE", status="MISSING", missing_native_keys=["K"],
                     entity="2330", target_dataset=fm.PRICE, period_start=DAY, period_end=DAY,
                     basis_evidence=[receipt, pop], market="TWSE", session="ALL_REPORTED",
                     original=scope, source_task="test")
        src = dict(status="HOLD", acceptance=receipt, task=scope)
        state = dict(tasks=dict(test=src), gap_receipts={"K": put("gap", proof)})
        tasks, _ = fm.free_tasks(state, read)
        self.assertEqual(len(tasks), 1)
        t = tasks[0]
        self.assertEqual(t["entity"], "2330")
        self.assertEqual(t["provider"], fm.FREE)
        source = payload([row(t)])
        self.assertEqual(fm.verify(t, source, source["body"])["status"], "ACCEPTED")
        self.assertEqual(fm.inspect(t, payload([dict(row(t), stock_id="1234")]))["status"], "HOLD")
        src["status"] = "SOURCE_VERIFIED"
        self.assertEqual(fm.free_tasks(state, read), ([], []))
        src["status"] = "HOLD"
        storage["population"] += b" "
        tasks, notes = fm.free_tasks(state, read)
        self.assertFalse(tasks)
        self.assertEqual(notes[0]["code"], "FREE_GAP_EVIDENCE_UNPROVEN")


if __name__ == "__main__":
    unittest.main()
