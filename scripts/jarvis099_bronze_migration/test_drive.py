import hashlib
import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

from drive import Drive, DriveError, _reason, _retry_after


def response(data, status=200, retry=None):
    reply = MagicMock()
    reply.__enter__.return_value = reply
    reply.status = status
    reply.getheader.return_value = retry
    reply.read.return_value = json.dumps(data).encode()
    return reply


class DriveTests(unittest.TestCase):
    def setUp(self):
        transport = patch("drive.HTTPSConnection")
        self.addCleanup(transport.stop)
        self.conn = transport.start().return_value
        self.d = Drive()
        self.d._access = "test"
        self.d._expiry = float("inf")

    def test_empty_first_page_and_exact_name(self):
        self.conn.getresponse.side_effect = [
            response({"files": [], "nextPageToken": "two"}),
            response({"files": [{"id": "item"}]}),
        ]
        self.assertEqual(self.d.children("p", "owner's"), [{"id": "item"}])
        params = parse_qs(urlsplit(self.conn.request.call_args.args[1]).query)
        self.assertEqual(params["pageToken"], ["two"])
        self.assertEqual(params["pageSize"], ["1000"])
        self.assertIn("owner\\'s", params["q"][0])

    def test_incomplete_page_rejected(self):
        self.conn.getresponse.return_value = response({"files": [], "incompleteSearch": True})
        with self.assertRaisesRegex(DriveError, "incompleteSearch"):
            self.d.children("parent")

    def test_failed_copy_never_replayed(self):
        self.conn.getresponse.side_effect = BrokenPipeError("sensitive")
        with self.assertRaisesRegex(DriveError, "transport") as raised:
            self.d.copy("src", "dst", "object", "op")
        self.assertNotIn("sensitive", str(raised.exception))
        self.assertEqual(self.conn.request.call_count, 1)
        call = self.conn.request.call_args
        self.assertEqual(call.args[0], "POST")
        self.assertEqual(json.loads(call.kwargs["body"])["appProperties"], {"r3op": "op"})

    def test_reason_specific_403_and_quota(self):
        for reason in ("rateLimitExceeded", "userRateLimitExceeded", "RATE_LIMIT_EXCEEDED"):
            body = json.dumps({"error": {"errors": [{"reason": reason}]}})
            self.assertTrue(DriveError(403, _reason(body)).limited)
        self.assertFalse(DriveError(403, "insufficientFilePermissions").transient)
        self.assertTrue(DriveError(403, "storageQuotaExceeded").hard)
        self.assertTrue(DriveError(401, "httpError").hard)
        self.assertEqual(_reason(b'{"error":"private"}'), "httpError")
        self.assertEqual(_retry_after("42"), 42)
        self.assertEqual(_retry_after("bad"), 0)

    def test_throttle_and_recover_broken_pipe_in_three_attempts(self):
        clock = [0.0]

        def advance(delay):
            clock[0] += delay

        self.conn.getresponse.side_effect = [
            response({}, 429, "5"), BrokenPipeError(), response({"id": "ok"})]
        with patch("drive.time.monotonic", lambda: clock[0]), patch("drive.time.sleep", advance):
            self.assertEqual(self.d.get("item")["id"], "ok")
        self.assertGreaterEqual(clock[0], 7)
        stats = self.d.metrics()
        self.assertEqual(stats["rps"], 6)
        self.assertEqual(stats["limited"], 1)
        self.assertEqual(stats["retries"], 2)
        self.assertEqual(stats["requests"], 3)
        self.assertEqual(self.d.metrics()["requests"], 0)
        self.assertEqual(self.conn.close.call_count, 2)

    def test_no_fourth_attempt(self):
        self.conn.getresponse.side_effect = TimeoutError()
        with patch("drive.time.sleep"), patch.object(self.d, "_slot", return_value=0):
            with self.assertRaises(DriveError):
                self.d.get("missing")
        self.assertEqual(self.conn.request.call_count, 3)

    def test_streaming_sha256(self):
        reply = response({})
        reply.read.side_effect = [b"hello", b" world", b""]
        reply.length = 0
        self.conn.getresponse.return_value = reply
        self.assertEqual(self.d.sha256("item"), hashlib.sha256(b"hello world").hexdigest())

    def test_shared_refresh(self):
        self.d._expiry = 0
        self.conn.getresponse.return_value = response({"access_token": "synthetic"})
        with patch.dict(os.environ, {"GOOGLE_CLIENT_ID": "id", "GOOGLE_CLIENT_SECRET": "dummy",
                                     "GOOGLE_REFRESH_TOKEN": "dummy"}):
            with ThreadPoolExecutor(max_workers=4) as pool:
                got = list(pool.map(lambda _: self.d._token(), range(8)))
        self.assertEqual(got, ["synthetic"] * 8)
        self.assertEqual(self.conn.request.call_count, 1)


if __name__ == "__main__":
    unittest.main()
