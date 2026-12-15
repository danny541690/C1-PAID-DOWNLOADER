"""Synthetic responses. No live requests or actual credentials."""
import hashlib
import json
import os
import unittest
from unittest.mock import patch

from bronzeqa import finmind as fm

DAY = "2025-06-03"
FAKE = "synthetic-unit-test"
ROW = {"stock_id": "0050", "date": DAY, "Trading_Volume": 2, "Trading_money": 10,
       "Trading_turnover": 1, "open": 5, "max": 6, "min": 4, "close": 5, "spread": -1}


def payload(*rows):
    return json.dumps({"msg": "success", "status": 200, "data": rows}).encode()


def metadata(day):
    desc = {"endpoint": "https://api.finmindtrade.com/api/v4/data", "mode": "MARKET_DAY",
            "capture": None, "parameters": {"start_date": day, "dataset": "TaiwanStockPrice"},
            "source_version": "FinMind_v4_native_history_v26"}
    req = hashlib.sha256(json.dumps(desc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"source": "FinMind_Backer", "archive_kind": "gzip", "scope": "frozen",
            "stored_sha256": "f" * 64, "stored_bytes": "271", "folder_period": day[:7],
            "dataset": "TaiwanStockPrice", "file_id": "synthetic-" + day,
            "relative_path": f"{day[:4]}/FinMind_Backer/{day[:7]}/TaiwanStockPrice__"
                             f"MARKET_DAY__{day}__{day}__{req}__r12_1.json.gz"}


class FinMindTests(unittest.TestCase):
    def setUp(self):
        self.meta = metadata(DAY)
        self.other = metadata("2025-06-04")
        for p in (patch.dict(os.environ, {"FINMIND_BACKER_TOKEN": FAKE}),
                  patch.object(fm, "_bound", frozenset(map(fm._key, [self.meta, self.other]))),
                  patch.object(fm, "_attempted", set()), patch.object(fm, "_paused", False)):
            p.start()
            self.addCleanup(p.stop)
        mocked = patch.object(fm.http.client, "HTTPSConnection")
        self.https = mocked.start()
        self.addCleanup(mocked.stop)
        self.conn = self.https.return_value
        self.res = self.conn.getresponse.return_value
        self.headers = {"Content-Type": "application/json; charset=utf-8"}
        self.res.getheader.side_effect = self.headers.get
        self.res.status = 200
        self.res.read.return_value = payload(ROW)

    def test_one_request_candidate_only(self):
        result, raw = fm.refetch_fm(self.meta)
        self.assertEqual(result["status"], "CANDIDATE")
        self.assertEqual(result["counts"], {"requests": 1, "records": 1, "range_review": 0})
        self.assertEqual(raw, payload(ROW))
        self.assertNotIn(FAKE, repr(result))
        self.https.assert_called_once_with("api.finmindtrade.com", timeout=45)
        call = self.conn.request.call_args
        self.assertEqual(call.args, ("GET", "/api/v4/data?dataset=TaiwanStockPrice&start_date=" + DAY))
        self.assertEqual(call.kwargs["headers"]["Authorization"], "Bearer " + FAKE)
        self.assertEqual(fm.refetch_fm(self.meta)[0]["status"], "REVIEW")
        self.conn.request.assert_called_once()
        self.conn.close.assert_called_once()

    def test_index_drift_clears_binding(self):
        with self.assertRaisesRegex(ValueError, "FM_INDEX_DRIFT"):
            fm.bind_fm_index({self.meta["file_id"]: self.meta})
        self.assertEqual(fm.refetch_fm(self.meta)[0]["status"], "REVIEW")
        self.https.assert_not_called()

    def test_bad_input_cannot_consume_quota(self):
        for changes in [dict(dataset="TaiwanStockPriceAdj"), dict(scope="delta"),
                        dict(file_id="different"), dict(stored_bytes=270),
                        dict(stored_sha256="a" * 64), dict(archive_kind="plain"),
                        dict(pre=["COPY_RESULT_UNKNOWN"]), dict(pre=["NOT_PRIVATE_OR_READABLE"]),
                        dict(folder_period="2025-07"), dict(source="TWSE"),
                        dict(relative_path=self.meta["relative_path"].replace("06-03", "06-04"))]:
            result, raw = fm.refetch_fm(dict(self.meta, **changes))
            self.assertEqual((result["status"], raw), ("REVIEW", b""))
        self.https.assert_not_called()

    def test_tampered_request_even_if_bound(self):
        bad = dict(self.meta, relative_path=self.meta["relative_path"].replace("MARKET_DAY", "ID_DAY"))
        with patch.object(fm, "_bound", frozenset([fm._key(bad)])):
            self.assertEqual(fm.refetch_fm(bad)[0]["status"], "REVIEW")
        self.https.assert_not_called()

    def test_auth_absent_or_invalid(self):
        for token in ("", "bad\r\nX: header", "bad value"):
            os.environ["FINMIND_BACKER_TOKEN"] = token
            result, raw = fm.refetch_fm(self.meta)
            self.assertEqual((result["status"], raw), ("REVIEW", b""))
        self.https.assert_not_called()

    def test_redirect_or_quota_pauses_lane(self):
        for status in (302, 401, 402, 403, 429, 503):
            with patch.object(fm, "_attempted", set()), patch.object(fm, "_paused", False):
                self.conn.reset_mock()
                self.res.status = status
                self.assertEqual(fm.refetch_fm(self.meta)[0]["status"], "REVIEW")
                self.assertEqual(fm.refetch_fm(self.other)[0]["status"], "REVIEW")
                self.conn.request.assert_called_once()
                self.res.read.assert_not_called()

    def test_error_never_reflects_credentials(self):
        self.conn.request.side_effect = TimeoutError(FAKE)
        result, raw = fm.refetch_fm(self.meta)
        self.assertEqual((result["status"], raw), ("ERROR", b""))
        self.assertNotIn(FAKE, str(result))
        self.assertEqual(fm.refetch_fm(self.meta)[0]["status"], "REVIEW")
        self.conn.request.assert_called_once()

    def test_untrusted_bodies_never_saved(self):
        for raw in [b"<html>error</html>", b'{"status":402}', payload(), payload(ROW, ROW),
                    payload(dict(ROW, extra=FAKE)), payload(dict(ROW, date="2025-06-04")),
                    payload(dict(ROW, Trading_money=False)), payload(dict(ROW, close=float("nan"))),
                    payload(dict(ROW, Trading_Volume=-10)),
                    payload(ROW).replace(b'"status":', b'"status": 400, "status":')]:
            with patch.object(fm, "_attempted", set()), patch.object(fm, "_paused", False):
                self.res.read.return_value = raw
                result, body = fm.refetch_fm(self.meta)
                self.assertIn(result["status"], ("REVIEW", "ERROR"))
                self.assertNotIn(FAKE, str(result))
                self.assertFalse(body)

    def test_wrong_mime_size_or_retry_after(self):
        for key, value in [("Content-Type", "text/html"), ("Content-Encoding", "gzip"),
                           ("Content-Length", "25"), ("Content-Length", str(fm._MAX + 3)),
                           ("Retry-After", "10")]:
            with (patch.object(fm, "_attempted", set()), patch.object(fm, "_paused", False),
                  patch.dict(self.headers, {key: value})):
                result, body = fm.refetch_fm(self.meta)
                self.assertEqual((result["status"], body), ("REVIEW", b""))

    def test_nonstandard_open_preserved_for_manual_review(self):
        self.res.read.return_value = payload(dict(ROW, open=12))
        result, raw = fm.refetch_fm(self.meta)
        self.assertEqual((result["status"], raw), ("CANDIDATE", self.res.read.return_value))
        self.assertIn("OHLC_RANGE_REVIEW", result["issues"])
