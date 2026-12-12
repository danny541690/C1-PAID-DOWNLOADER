"""Anonymous in-memory fixtures. No HTTP or real account identifiers."""

import hashlib
import json
import unittest
from unittest.mock import patch

from drive import DriveError
from transfer import execute, make_intent, matches, pilot, same_source


class Disk:
    def __init__(self):
        self.source = dict(id="src", parents=["A"], name="demo.zip", size="4",
                           version="2", modifiedTime="t1",
                           sha256Checksum=hashlib.sha256(b"demo").hexdigest(),
                           md5Checksum=hashlib.md5(b"demo").hexdigest())
        self.dest = []
        self.calls = self.streams = self.delay = 0
        self.reply = None
        self.reject = None

    def get(self, key):
        return dict(self.source if key == "src" else self.dest[0])

    def children(self, parent, name):
        if self.dest and self.delay:
            self.delay -= 1
            return []
        return list(self.dest)

    def sha256(self, key):
        self.streams += 1
        return hashlib.sha256(b"demo").hexdigest()

    def copy(self, source_id, parent, name, op):
        self.calls += 1
        if self.reject:
            raise self.reject
        target = dict(self.source, id="dst", parents=[parent], appProperties={"r3op": op})
        self.dest.append(target)
        if self.reply:
            raise self.reply
        return target


@patch("transfer.sleep", lambda _: None)
class TestTransfers(unittest.TestCase):
    def setUp(self):
        self.d = Disk()
        self.reset()

    def reset(self):
        self.row = dict(self.d.source, path="1981/demo/demo.zip", lane="demo", quality="HOLD")
        self.intent = make_intent(self.row, "B")

    def test_unknown_after_success_and_replay(self):
        self.d.reply = DriveError(503, "backendError")
        self.d.delay = 1
        done = execute(self.d, self.row, self.intent)
        self.assertEqual(done["state"], "VERIFIED")
        self.assertEqual(done["quality"], "HOLD")
        self.assertEqual(done["target_id"], "dst")
        self.assertFalse(done["reused"])
        self.assertEqual(self.d.streams, 0)
        replay = execute(self.d, self.row, json.loads(json.dumps(self.intent)), recover=True)
        self.assertTrue(replay["reused"])
        self.assertEqual(replay["state"], "VERIFIED")
        self.assertEqual(self.d.calls, 1)

    def test_unknown_when_no_observation(self):
        self.d.reject = DriveError(503, "backendError")
        state = execute(self.d, self.row, self.intent)
        self.assertEqual(state["state"], "COPY_RESULT_UNKNOWN")
        again = execute(self.d, self.row, state, recover=True)
        self.assertEqual(again["state"], "COPY_RESULT_UNKNOWN")
        with self.assertRaises(ValueError):
            make_intent(self.row, "B", again)
        self.assertEqual(self.d.calls, 1)

    def test_attempts_across_runs(self):
        self.d.reject = DriveError(429, "rateLimitExceeded")
        previous = None
        for expected in ("RETRY", "RETRY", "FAILED"):
            record = make_intent(self.row, "B", previous)
            previous = json.loads(json.dumps(execute(self.d, self.row, record)))
            self.assertEqual(previous["state"], expected)
        with self.assertRaises(ValueError):
            make_intent(self.row, "B", previous)
        self.assertEqual(self.d.calls, 3)

    def test_pilot_validates_both_ids_and_hashes(self):
        self.d.dest.append(dict(self.d.source, id="dst", parents=["B"]))
        old = dict(source_id="src", source_parent="A", destination_id="dst",
                   destination_parent="B", bytes=4, attempts=1,
                   path=self.row["path"], sha256=self.row["sha256Checksum"],
                   md5=self.row["md5Checksum"])
        checked = pilot(self.d, self.row, "B", old)
        self.assertEqual(checked["state"], "VERIFIED")
        self.assertTrue(checked["reused"])
        self.d.dest[0]["md5Checksum"] = "other"
        self.assertEqual(pilot(self.d, self.row, "B", old)["state"], "HOLD")
        self.assertEqual(self.d.calls, 0)

    def test_provenance_and_duplicates(self):
        self.d.dest.append(dict(self.d.source, id="dst", parents=["B"]))
        self.assertEqual(execute(self.d, self.row, self.intent)["state"], "HOLD")
        self.d.dest[0]["appProperties"] = {"r3op": self.intent["op"]}
        self.d.dest[0]["sha256Checksum"] = "different"
        self.assertEqual(execute(self.d, self.row, self.intent)["reason"], "hash_conflict")
        self.d.dest.append(dict(self.d.dest[0], id="another"))
        self.assertEqual(execute(self.d, self.row, self.intent)["reason"], "duplicate_target")
        self.assertEqual(self.d.calls, 0)

    def test_cross_client_evidence(self):
        done = execute(self.d, self.row, self.intent)
        self.d.dest[0].pop("appProperties")
        self.assertEqual(execute(self.d, self.row, done, recover=True)["state"], "VERIFIED")
        self.assertEqual(execute(self.d, self.row, self.intent, recover=True)["state"], "HOLD")
        self.assertEqual(self.d.calls, 1)

    def test_metadata_and_stream_fallback(self):
        del self.d.source["sha256Checksum"]
        self.reset()
        self.assertEqual(execute(self.d, self.row, self.intent)["grade"], "MD5_SIZE")
        self.assertEqual(self.d.streams, 0)
        self.d.dest.clear()
        del self.d.source["md5Checksum"]
        self.reset()
        done = execute(self.d, self.row, self.intent)
        self.assertEqual(done["grade"], "STREAM_SHA256_SIZE")
        self.assertFalse(matches(self.row, self.d.dest[0]))
        self.assertEqual(self.d.streams, 2)

    def test_source_changed(self):
        self.d.source["version"] = "3"
        self.assertFalse(same_source(self.row, self.d.source))
        self.assertEqual(execute(self.d, self.row, self.intent)["reason"], "source_changed")
        self.assertEqual(self.d.calls, 0)
        self.reset()
        original = self.d.copy

        def mutate(*args):
            target = original(*args)
            self.d.source["version"] = "4"
            return target

        self.d.copy = mutate
        self.assertEqual(execute(self.d, self.row, self.intent)["reason"], "source_changed")
        self.assertEqual(self.d.calls, 1)

    def test_binding(self):
        for key in ("path", "id", "md5Checksum", "version", "modifiedTime"):
            altered = {**self.row, key: "different"}
            self.assertEqual(execute(self.d, altered, self.intent)["state"], "HOLD")
        self.assertEqual(self.d.calls, 0)

    def test_read_budget_does_not_multiply(self):
        with patch.object(self.d, "get", side_effect=DriveError(503, "backendError")) as read:
            receipt = execute(self.d, self.row, self.intent)
        self.assertEqual(receipt["state"], "HOLD")
        self.assertEqual(read.call_count, 1)
        self.assertEqual(self.d.calls, 0)

    def test_permanent_rejection(self):
        self.d.reject = DriveError(403, "storageQuotaExceeded")
        receipt = execute(self.d, self.row, self.intent)
        self.assertEqual(receipt["state"], "HOLD")
        self.assertTrue(receipt["global_stop"])
        self.assertEqual(self.d.calls, 1)
