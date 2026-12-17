"""Synthetic fault and fenced-writer regression suite. No network credentials."""

from unittest.mock import patch
from unittest import TestCase
from concurrent.futures import ThreadPoolExecutor
import threading
from bronzeqa import (
    qa007 as hub,
    qa007_store as store,
    qa007_review as review,
    qa007_checks as checks,
    qa007_cross as cross,
)
from bronzeqa.qa007_gate import CHECKS, Decision


class Memory:
    def __init__(self):
        self.entries = {}
        self.contents = {}
        self.count = 0
        self.attempts = 0
        self.fault = None
        self.project = self.mkdir("task", "project")

    def mkdir(self, p, n, body=None, key=None):
        k = key or str(len(self.entries) + 500)
        if k in self.entries:
            raise store.DriveError(409, "conflict")
        self.entries[k] = dict(
            id=k,
            parents=[p],
            name=n,
            ownedByMe=True,
            shared=False,
            trashed=False,
            version="1",
            headRevisionId="content1",
            modifiedTime="2026-01-01",
            size=len(body or b""),
            sha256Checksum=store.sha(body or b""),
            mimeType=store.FOLDER if body is None else "application/octet-stream",
        )
        self.contents[k] = body
        return k

    def get(self, k):
        return self.entries[k].copy()

    def children(self, p, n=None):
        return [
            x.copy()
            for x in self.entries.values()
            if x["parents"] == [p] and (n is None or n == x["name"])
        ]

    def generate_ids(self, n):
        self.count += n
        return ["k" + str(i) for i in range(self.count - n, self.count)]

    def read(self, k):
        return self.contents[k]

    def _send(self, m, url, opt, b, typ):
        assert m == "POST" and url == store.UPLOAD
        self.attempts += 1
        if self.fault == "before":
            raise store.DriveError(0, "transport")
        meta = store.json.loads(b.split(b"\r\n")[3])
        raw = b.split(b"\r\n\r\n", 2)[2].rsplit(b"\r\n--", 1)[0]
        self.mkdir(meta["parents"][0], meta["name"], raw, meta["id"])
        if self.fault == "after":
            raise store.DriveError(0, "transport")


class JournalCase(TestCase):
    def setUp(self):
        self.d = Memory()
        self.env = dict(run="8", commit="C")
        a = patch.object(store, "SCOPE", store.sha(self.d.project.encode()))
        a.start()
        self.addCleanup(a.stop)
        self.j = self.job(1)

    def job(self, k):
        j = store.Journal(self.d, self.d.project, "snapshot", self.env, k)
        j.start()
        return j

    def test_timeout_after_accept(self):
        self.d.fault = "after"
        a = self.d.attempts
        r = self.j.put("R", b"x")
        self.assertEqual(self.j.put("R", b"x"), r)
        self.assertEqual(self.d.attempts, a + 1)
        self.assertRaises(store.Stop, self.j.put, "R", b"y")

    def test_unknown(self):
        self.d.fault = "before"
        a = self.d.attempts
        self.assertRaises(KeyError, self.j.put, "R", b"abc")
        self.assertEqual(self.d.attempts, a + 1)

    def test_slot(self):
        r = self.j.put("X", b"xx")
        self.assertEqual(r, store.fixed(self.d, r["id"], self.j.folder, "X", b"xx"))
        self.assertRaises(
            store.Stop, store.fixed, self.d, r["id"], self.j.folder, "X", b"xx2"
        )

    def test_lease(self):
        self.j.advance("CONTINUE", [], 8, next_job=2)
        self.assertRaises(store.Stop, self.j.advance, "BATCH", [], 9)
        self.assertRaises(store.Stop, self.job, 3)
        j2 = self.job(2)
        self.assertEqual(j2.links[-1]["processed"], 8)
        self.assertRaises(store.Stop, self.job, 2)
        j2.until = 0
        self.assertRaises(store.Stop, j2.advance, "BATCH", [], 9)

    def test_mutation(self):
        r = self.j.put("X", b"xx")
        self.j.advance("CONTINUE", [r], 1, next_job=2)
        self.d.entries[r["id"]]["version"] = "2"
        self.d.entries[r["id"]]["headRevisionId"] = "different"
        self.assertRaises(store.Stop, self.job, 2)

    def test_terminal(self):
        self.assertRaises(store.Stop, self.j.publish, {})
        r = self.j.put("R", b"x")
        self.j.advance("TERMINAL", [r], 1)
        self.j.publish(r)
        self.assertRaises(store.Stop, self.j.publish, r)

    def test_ambiguous_batch(self):
        self.j.put("batch-000000.intent", b"payload")
        self.assertRaises(
            store.Stop,
            hub.batch,
            self.d,
            self.j,
            0,
            [],
            {},
            set(),
            {},
            threading.Event(),
        )

    def test_private(self):
        r = self.j.put("body", b"123")
        self.d.entries[r["id"]]["shared"] = True
        self.assertRaises(store.Stop, self.j.load, "body")

    def test_files(self):
        foo = store.encode(dict(date="20260104", tables=[]))
        x = dict(
            file_id="a",
            destination="a",
            scope="frozen",
            folder_year="2026",
            folder_period="2026-01",
            source="TWSE",
            relative_path="2026/TWSE/2026-01/test.json",
            pre=[],
            live=dict(sha=store.sha(foo), size=len(foo), version="1", accessible=True),
            dataset="prices_indices",
            stored_bytes=len(foo),
            stored_sha256=store.sha(foo),
            expected_date="2026-01-03",
            archive_kind="plain",
        )
        checks.identify(x, {})
        self.assertIn("WRONG_DAY", checks.official(x, foo)["issues"])
        self.d.contents["a"] = foo
        y = dict(x, file_id="b", task_key="q", destination=None)
        rows = [x, y]
        hub.batch(self.d, self.j, 0, rows, {"workers": 2}, set(), {}, threading.Event())
        result = hub.collect(self.j, rows, {}, [])[0]
        self.assertIn("COPY_RESULT_UNKNOWN_NO_RESEND", result["b"]["issues"])
        self.assertNotIn("sha256", result["b"])
        self.assertEqual(result["a"]["sha256"], x["stored_sha256"])
        self.assertRaises(
            store.Stop,
            hub.batch,
            self.d,
            self.j,
            0,
            rows,
            {},
            set(),
            {},
            threading.Event(),
        )
        for code in (401, 403, 429):
            with patch.object(
                self.d, "read", side_effect=store.DriveError(code, "transport")
            ):
                event = threading.Event()
                hub.read_candidate(self.d, x, set(), event)
                self.assertTrue(event.is_set())
                self.assertEqual(
                    hub.read_candidate(self.d, x, set(), event)["issues"],
                    ["SHARED_SERVICE_PAUSED"],
                )

    def test_pages(self):
        with patch.object(self.d, "page", create=True, return_value=([], "loop")):
            self.assertRaises(store.Stop, hub.inv._fetch_parents, self.d, ["a"])

    def test_guard(self):
        self.assertRaises(
            store.Stop, hub.admission, {"GITHUB_SHA": "a", "GITHUB_REPOSITORY": "bad"}
        )

    def test_exact_threshold(self):
        pop = list(map(str, range(101)))
        proof = store.sha(b"test")
        obs = {k: Decision(k, "VERIFIED", proof) for k in pop[:99]}
        controls = {name: proof for name in CHECKS}
        self.assertEqual(
            review.partition(pop[:100], obs, {}, proof, controls)["decision"], "HOLD"
        )
        obs["99"] = Decision("99", "VERIFIED", proof)
        self.assertEqual(
            review.partition(pop, obs, {}, proof, controls)["decision"],
            "PASS_WITH_EXCEPTIONS",
        )
        self.assertEqual(review.partition(pop, obs, {}, proof, {})["decision"], "HOLD")

    def test_cross(self):
        a = cross.fingerprint
        self.assertIsNone(a("0", 0, "d", "s"))
        self.assertIsNotNone(a("0", 6, "d", "s"))
        self.assertEqual(a("1.50", 1, "d", "s"), a("1.5", 1, "d", "s"))
        self.assertNotEqual(a("1", 1, "d", "s"), a("1", 1, "x", "s"))

    def test_budget(self):
        self.assertEqual(
            (
                store.POLICY["new_attempts"],
                store.POLICY["r4_downloads"],
                store.POLICY["r4_repairs"],
            ),
            (3, 5, 5),
        )
        self.assertEqual(hub.scale(None, {"limited": 1}, 0)["workers"] <= 2, True)

    def test_universe(self):
        f = dict(
            decision="PASS_WITH_EXCEPTIONS",
            expected=101,
            counts={"VERIFIED": 100, "MISSING": 1},
            logical_keys=list(range(101)),
        )
        self.assertEqual(
            hub.rollup([f], True)["global_decision"], "PASS_WITH_EXCEPTIONS"
        )
        self.assertEqual(hub.rollup([f, f], True)["global_decision"], "HOLD")
        self.assertEqual(hub.rollup([f], False)["global_decision"], "HOLD")
        self.assertEqual(
            hub.rollup([f, {"decision": "HOLD"}], True)["global_decision"], "HOLD"
        )

    def test_no_replay(self):
        item = dict(
            period="2026-11-02",
            source="TPEx",
            dataset="foreign_holdings",
            attempts=2,
            repairs=1,
            key="k",
            request_key="r",
            stage="CARRY",
            reason="unknown",
        )
        self.assertEqual(hub.carry_daily([item])["k"]["route"], "HOLD_NO_RESEND")
        item.update(period="2026-11-01", attempts=5)
        self.assertEqual(hub.carry_daily([item])["k"]["route"], "HOLD_LIMIT")
        self.assertEqual(hub.carry_daily([item])["k"]["remaining_repairs"], 4)

    def test_misdate(self):
        wrong = dict(
            target="2024-01-01",
            observed="2026-10-16",
            bad_sha256="z",
            file_id="1",
            candidate_file_ids="2",
        )
        items = {
            "1": dict(sha256="z", inspection={"date_min": wrong["observed"]}),
            "2": dict(
                sha256="y",
                source="TPEx",
                quote_days={wrong["target"]: [1, "h"]},
                inspection={"status": "REVIEW"},
            ),
        }
        q = review.reconcile_wrong(
            [wrong], [dict(day=wrong["target"], calendar="CHECK")], items
        )
        self.assertEqual(q["actions"]["EXCLUDE_WRONG_PERIOD"], 1)
        self.assertFalse(q["corrections"][0]["verified_replacement"])

    def test_metadata_advance_after_lease(self):
        r = self.j.last
        self.d.entries[r["id"]]["version"] = "2"
        self.j.advance("CONTINUE", [], 0, next_job=2)
        self.assertEqual(
            self.j.links[-1]["metadata_revalidations"][0]["proof"], r["sha256"]
        )
        j2 = self.job(2)
        self.assertEqual(j2.links[-1]["state"], "LEASE")

    def test_receipt_bytes_tamper_even_with_same_reported_sha(self):
        r = self.j.last
        self.d.entries[r["id"]]["version"] = "2"
        self.d.contents[r["id"]] = b"other"
        self.assertRaisesRegex(store.Stop, "READBACK", self.j.advance, "BATCH", [], 1)

    def test_metadata_time_drift(self):
        self.d.entries[self.j.last["id"]]["modifiedTime"] = "changed"
        self.assertRaisesRegex(
            store.Stop,
            "HEAD_CONTENT_OR_METADATA_CHANGED",
            self.j.advance,
            "BATCH",
            [],
            1,
        )

    def test_duplicate_next(self):
        self.d.mkdir(self.j.folder, self.j.next_name(), b"fake")
        self.assertRaisesRegex(
            store.Stop, "NEXT_SLOT_OCCUPIED", self.j.advance, "BATCH", [], 1
        )

    def test_revision_missing(self):
        m = self.d.entries[self.j.last["id"]]
        m["version"] = "2"
        m["headRevisionId"] = None
        self.assertRaises(store.Stop, self.j.advance, "BATCH", [], 1)
