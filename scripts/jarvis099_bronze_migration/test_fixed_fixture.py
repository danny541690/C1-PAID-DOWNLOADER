"""Anonymous wire-level fixtures, including the intentional second POST."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from drive import Drive, DriveError, FILES, FOLDER
from fixed_fixture import run_fixture
from journal import encode, sha
from test_drive import response


class FixedCopyTests(unittest.TestCase):
    def setUp(self):
        self.d = Drive()
        self.d._access = "synthetic"
        self.d._expiry = float("inf")
        self.d._slot = lambda: 0
        transport = patch("drive.HTTPSConnection")
        self.conn = transport.start().return_value
        self.addCleanup(transport.stop)
        self.j = SimpleNamespace(guard=Mock(), folder="private", task="task", info={"run_id": 1}, d=self.d)
        self.raw = encode({"fixture": "fixed-copy", "nonce": "unit"})
        self.source = dict(id="src", parents=["private"], ownedByMe=True, shared=False, trashed=False,
                           name="fixed-source-unit.json", mimeType="application/json",
                           size=str(len(self.raw)), sha256Checksum=sha(self.raw))
        self.target = dict(self.source, id="dst", name="fixed-copy-unit.json",
                           appProperties={"r3op": sha(self.raw)})

    def exercise(self, first=None, second=None, data=None, shared=False):
        folder = dict(id="private", name="R3_Evidence", parents=["task"], mimeType=FOLDER,
                      ownedByMe=True, shared=shared, trashed=False, capabilities={"canAddChildren": True})
        media = response({})
        media.read.return_value = self.raw
        target_media = response({})
        target_media.read.return_value = data if data is not None else self.raw
        self.conn.getresponse.side_effect = [
            response(folder), response(self.source), response(self.source), media,
            response({"ids": ["dst"]}), first or response({"id": "dst"}),
            second or response({"error": {"errors": [{"reason": "alreadyExists"}]}}, 409),
            response(self.target), target_media, response(self.source), media]
        with patch("fixed_fixture.uuid4", return_value=SimpleNamespace(hex="unit")):
            proof = run_fixture(self.j)
        self.j.guard.assert_called_once()
        json.dumps(proof)
        return proof

    def test_fixed_wire_and_direct_get_after_409(self):
        result = self.exercise()
        self.assertTrue(result["passed"])
        self.assertEqual(result["target_id"], result["reserved_target_id"])
        calls = self.conn.request.call_args_list
        paths = [(c.args[0], urlsplit(c.args[1]).path) for c in calls]
        self.assertEqual(paths[4:8], [("GET", FILES + "/generateIds"),
                                       ("POST", FILES + "/src/copy"),
                                       ("POST", FILES + "/src/copy"),
                                       ("GET", FILES + "/dst")])
        self.assertEqual(parse_qs(urlsplit(calls[4].args[1]).query)["count"], ["1"])
        for call in calls[5:7]:
            self.assertEqual(json.loads(call.kwargs["body"]), {
                "parents": ["private"], "id": "dst", "appProperties": {"r3op": sha(self.raw)},
                "name": self.target["name"]})
        event = result["observations"][6]
        self.assertEqual((event["http"], event["reason"]), (409, "alreadyExists"))

    def test_different_returned_id_stops_before_second_post(self):
        result = self.exercise(first=response({"id": "another"}))
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "fixture_copy_id")
        self.assertEqual(self.conn.request.call_count, 6)

    def test_409_is_required(self):
        result = self.exercise(second=response({"id": "dst"}))
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "fixture_expected_409")

    def test_409_without_marker_is_not_success(self):
        del self.target["appProperties"]
        result = self.exercise()
        self.assertFalse(result["passed"])
        self.assertEqual(result["reason"], "fixture_marker")

    def test_409_with_wrong_parent_is_not_success(self):
        self.target["parents"] = ["other"]
        self.assertEqual(self.exercise()["reason"], "fixture_identity")

    def test_409_with_different_bytes_is_not_success(self):
        self.assertEqual(self.exercise(data=b"changed")["reason"], "fixture_bytes")

    def test_refuse_nonprivate_parent_before_writes(self):
        self.assertEqual(self.exercise(shared=True)["reason"], "fixture_folder")
        self.assertEqual(self.conn.request.call_count, 1)

    def test_no_hidden_post_retry_or_reason_loss(self):
        failure = response({"error": {"errors": [{"reason": "internalError"}]}}, 500)
        result = self.exercise(first=failure)
        self.assertFalse(result["passed"])
        self.assertEqual((result["phase"], result["http"], result["reason"]),
                         ("copy", 500, "internalError"))
        self.assertEqual(self.conn.request.call_count, 6)

    def test_lost_post_response_has_no_assumed_http_status(self):
        result = self.exercise(first=TimeoutError())
        self.assertFalse(result["passed"])
        self.assertEqual((result["phase"], result["http"], result["reason"]),
                         ("copy", None, "transport"))
        self.assertEqual(self.conn.request.call_count, 6)

    def test_malformed_or_ambiguous_reservations(self):
        for ids in (None, ["same", "same"], ["one"], ["ok", ""], ["ok", 1]):
            self.conn.getresponse.return_value = response({"ids": ids})
            with self.assertRaises(ValueError):
                self.d.generate_ids(2)
        with self.assertRaises(ValueError):
            self.d.copy_fixed("source", "parent", "name", "op", "source")
        self.assertEqual(self.conn.request.call_count, 5)

    def test_lost_allocation_response_is_not_automatically_replayed(self):
        self.conn.getresponse.side_effect = TimeoutError()
        with self.assertRaises(DriveError):
            self.d.generate_ids(40)
        self.assertEqual(self.conn.request.call_count, 1)
        self.assertIsNone(self.d.last_status)


if __name__ == "__main__":
    unittest.main()
