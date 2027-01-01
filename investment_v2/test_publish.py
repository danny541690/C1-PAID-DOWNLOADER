"""Offline publication tests with synthetic prices and interrupted local writes."""
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bronze_auto.controller import task_identity
from bronze_auto.journal import LocalStore, digest
from . import pipeline, publish
from .ledger import Book, checked, put, reserve, pack, unpack
from .test_reference import sample


class PublicationTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.store = LocalStore(root / "ledger", "ledger")
        self.rel = LocalStore(root / "releases", "releases")
        self.ctx = SimpleNamespace(release=self.rel, read=lambda ref: checked(self.store, ref))
        self.b = Book(self.store, "offline", 1, "rev1", "release")
        self.keys, self.responses = [], {}
        for provider in ("TWSE", "TPEx"):
            task, fixture, _ = sample(provider)
            src = json.loads(fixture["body"])
            raw = fixture["body"]
            src["tables"][0]["data"].reverse()
            reply = dict(fixture, body=json.dumps(src).encode())
            reply.pop("independent_fetch")
            ref = put(self.store, reserve(self.store, provider + ".json", raw), raw)
            group = [dict(id=ref["id"], provider=provider, revision=digest(raw),
                          size=len(raw), dataset_hint=task["dataset"], expected_day=task["period"])]
            data = pack(dict(group=group, saved=pipeline.convert(group, [raw])))
            layer = put(self.store, reserve(self.store, provider + ".gz", data), data)
            key = task_identity(task)
            self.keys.append(key)
            self.responses[key] = reply
            self.b.state["jobs"][key] = dict(task=task, raw_ref=ref, partition=layer, bronze={"status":"ACCEPTED"})
        self.b.state["frozen"] = self.keys[:]
        self.b.state["pending"] = {"ordinary": "not touched"}
        self.b.commit("FIXTURE")
        mock = patch.object(publish.sources.HttpClient, "request",
                            side_effect=lambda task: self.responses[task_identity(task)])
        self.request = mock.start()
        self.addCleanup(mock.stop)

    def call(self, keys=None, release=True):
        return publish.run(self.ctx, self.b, self.keys if keys is None else keys,
                           time.monotonic() + 60, release=release)

    def reopen(self):
        self.b = Book(self.store, "offline", 1, "rev1", "release")

    def test_verify_then_release_then_replay(self):
        first = self.call(release=False)
        self.assertEqual(first["status"], "VERIFIED")
        self.assertFalse(self.rel.children())
        self.reopen()
        r = self.call()
        self.assertEqual(r["status"], "COMMITTED")
        manifest = unpack(checked(self.rel, r["manifest"]))
        self.assertEqual(set(manifest["keys"]), set(self.keys))
        self.assertEqual(manifest["rows"], 4)
        self.assertEqual(self.call(self.keys[::-1])["manifest"], r["manifest"])
        self.assertEqual(self.request.call_count, 2)
        self.assertEqual(len(self.rel.children()), 1)
        self.assertEqual(self.b.state["pending"], {"ordinary": "not touched"})

    def test_missing_evidence_holds_whole_scope(self):
        self.b.state["jobs"][self.keys[0]]["bronze"]["status"] = "HOLD"
        r = self.call()
        self.assertEqual((r["status"], r["verified"]), ("HOLD", 1))
        self.assertFalse(self.rel.children())
        self.assertFalse(self.call([])["manifest"])
        self.assertEqual(self.call(self.keys * 2)["reason"], "SCOPE_INVALID")

    def test_changed_value_in_separate_get(self):
        key = self.keys[0]
        self.responses[key]["body"] = self.responses[key]["body"].replace(b'"12"', b'"11"')
        self.assertEqual(self.call()["status"], "HOLD")
        self.assertEqual(self.b.state["publish_errors"][key]["reason"], "REFERENCE_VALUE_OR_UNIT_DIFFERENCE")
        self.assertEqual(self.call()["status"], "HOLD")
        self.assertEqual(self.request.call_count, 2)
        self.assertFalse(self.rel.children())

    def test_no_scope_expansion_or_quota_overrun(self):
        key = self.keys[0]
        self.b.state["frozen"] = [key]
        self.assertEqual(self.call()["reason"], "OUTSIDE_FROZEN_SCOPE")
        self.b.state["quota"] = [["TWSE", time.time(), 120]]
        self.assertEqual(self.call([key])["status"], "HOLD")
        self.assertEqual(self.request.call_count, 0)
        self.assertEqual(self.b.state["publish_attempts"][key]["count"], 0)

    def test_retry_budget_survives_runs(self):
        key = self.keys[0]
        self.responses[key]["status"] = 503
        for _ in range(4):
            self.assertEqual(self.call([key])["status"], "HOLD")
            self.reopen()
            self.b.state["publish_attempts"][key]["after"] = 0
        self.assertEqual(self.request.call_count, 3)

    def test_staged_manifest_after_lost_response(self):
        original = self.rel.write_once

        def disconnect(*args):
            original(*args)
            raise TimeoutError()

        with patch.object(self.rel, "write_once", side_effect=disconnect):
            self.assertEqual(self.call()["status"], "HOLD")
        self.reopen()
        self.assertFalse(self.b.state["releases"])
        self.assertTrue(self.b.state["publish_pending"])
        self.assertEqual(self.call()["status"], "COMMITTED")
        self.assertFalse(self.b.state["publish_pending"])
        self.assertEqual(len(self.rel.children()), 1)
        self.assertEqual(self.request.call_count, 2)

    def test_reference_after_lost_response(self):
        original = self.store.write_once

        def disconnect(oid, name, data):
            ref = original(oid, name, data)
            if name.startswith("IV2-REF-"):
                raise TimeoutError()
            return ref

        with patch.object(self.store, "write_once", side_effect=disconnect):
            self.assertEqual(self.call()["status"], "HOLD")
        self.reopen()
        self.assertEqual(self.call()["status"], "COMMITTED")
        self.assertFalse(self.b.state["publish_pending"])
        self.assertEqual(self.request.call_count, 2)


if __name__ == "__main__":
    unittest.main()
