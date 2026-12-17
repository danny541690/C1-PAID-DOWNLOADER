"""Risk-driven tests. No real HTTP or remote writes."""

import json, datetime as dt, unittest, os, tempfile, collections
from unittest.mock import patch
from .access import encode, sha, FREE, BACK, FOLDER, DriveError, stamp
from .plan import (
    registry,
    version_action,
    gap_fields,
    query_window,
    periods,
    disposition,
)
from .stock import parse
from .evidence import schedule
from .report import watermarks, apply_mask
from .transfer import (
    classify,
    eligibility,
    budget,
    Transport,
    logical,
    resume_capture,
    admissible,
)
from .daily import may_continue, independent
from .state import Lease
from .adapters import validate

DAY = "2026-12-16"


class Store:
    def __init__(self):
        self.files = {}
        self.data = {}
        self.count = 0

    def generate_ids(self, n):
        self.count += n
        return [str(i) for i in range(self.count - n, self.count)]

    def children(self, par, name=None):
        return [
            m
            for m in self.files.values()
            if m["parents"] == [par] and name in (None, m["name"])
        ]

    def get(self, i):
        if i not in self.files:
            raise DriveError(404, "notFound")
        return self.files[i]

    def read(self, i):
        return self.data[i]

    def mkdir(self, par, n):
        return self.create(par, n, b"", FOLDER)

    def create(self, par, n, b, mime):
        i = self.generate_ids(1)[0]
        return self.insert(i, par, n, b, mime, {})

    def insert(self, i, par, n, b, mime, props):
        if i in self.files:
            raise DriveError(409, "conflict")
        self.files[i] = dict(
            id=i,
            parents=[par],
            name=n,
            ownedByMe=True,
            shared=False,
            trashed=False,
            mimeType=mime,
            appProperties=props,
        )
        return self.update(i, b)

    def update(self, i, b):
        self.data[i] = b
        m = self.files[i]
        m.update(
            version=str(int(m.get("version", 0)) + 1),
            size=len(b),
            modifiedTime=stamp(),
            sha256Checksum=sha(b),
        )
        return m

    def _send(self, method, path, params, wire, mime):
        marker = b"--" + mime.split("boundary=")[1].encode()
        parts = wire.split(marker)
        m = json.loads(parts[1].split(b"\r\n\r\n")[1])
        b = parts[2].split(b"\r\n\r\n", 1)[1][:-2]
        return self.insert(
            m["id"], m["parents"][0], m["name"], b, m["mimeType"], m["appProperties"]
        )


class TestR3(unittest.TestCase):
    def setUp(self):
        self.d = Store()
        self.info = dict(run="r", update_id="test", job=1, commit="test", attempt=1)
        self.x = dict(
            source="TWSE",
            dataset="margin",
            period=DAY,
            scope="",
            frequency="TRADING_DAY",
            mode="daily",
        )
        self.b = encode(
            dict(fields=["代號", "融資餘額"], date="20261216", data=[["2330", 12]])
        )
        self.mock = dict(
            sent=True,
            http=200,
            reason="RECEIVED",
            sha256=sha(self.b),
            bytes=len(self.b),
        )

    def client(self):
        return Transport(
            self.d,
            "root",
            "project",
            self.info,
            budget([self.x], {}, 1000000000),
            {},
            [self.x],
        )

    def test_A01_reuse(self):
        with patch(
            "bronze_daily.transfer.request", return_value=(self.mock, self.b)
        ) as req:
            a = self.client().issue(self.x)
            b = self.client().issue(self.x)
            self.assertEqual(
                (req.call_count, a["file"], b["reused"]), (1, b["file"], True)
            )

    def test_A02_hole(self):
        a = [
            dict(
                period=t,
                observed=True,
                status="VERIFIED_ORIGINAL" if t != "P3" else "MISSING",
            )
            for t in ("P1", "P2", "P3", "P4")
        ]
        r = watermarks(a)
        self.assertEqual(
            [
                r["latest_observed_period"],
                r["latest_verified_period"],
                r["latest_contiguous_complete_period"],
                r["holes"],
            ],
            ["P4", "P4", "P2", "P3"],
        )
        self.assertEqual(len(gap_fields(set(range(61)), set(), set())[1]), 61)

    def test_A03_versions(self):
        self.assertEqual(version_action(["h"], "z", None), "CONFLICT")
        self.assertEqual(
            version_action(
                ["h"],
                "z",
                dict(
                    source_version="v2",
                    supersedes="h",
                    published_at=DAY,
                    evidence_sha="proof",
                ),
            ),
            "REPAIRED",
        )
        self.assertEqual(admissible(b"\xef\xbb\xbf" + self.b, self.x)["period"], DAY)
        with self.assertRaises(ValueError):
            admissible(self.b.replace(b"20261216", b"20261217"), self.x)

    def test_A04_alternatives(self):
        self.assertEqual(gap_fields({"x", "y"}, ["x"], ["y"]), ("NOT_NEEDED", []))
        self.assertEqual(gap_fields({"x", "y"}, ["x"], []), ("NEEDED", ["y"]))

    def test_A05_mask(self):
        self.assertEqual(
            eligibility("TOKEN_MISSING", "TOKEN_MISSING"), "SKIPPED_TOKEN_MISSING"
        )
        self.assertEqual(eligibility("READY", "AUTH_INVALID", True), "ELIGIBLE")
        self.assertEqual(
            eligibility("READY", "ENTITLEMENT_INACTIVE"), "SKIPPED_ENTITLEMENT_INACTIVE"
        )
        self.assertEqual(eligibility("READY", "CAPTURED"), "ELIGIBLE")
        self.assertEqual(
            eligibility("READY", "INVALID_EMPTY"), "SKIPPED_ENTITLEMENT_UNKNOWN"
        )
        m = dict(capabilities={"d": "ELIGIBLE"})
        x = dict(source=BACK, dataset="d", status="BLOCKED", observed=False)
        self.assertEqual(apply_mask(x, m)["status"], "BLOCKED")

    def test_A06_no_free(self):
        self.assertEqual(gap_fields(None, [], []), ("UNKNOWN", []))
        self.assertEqual(gap_fields(set(), [], []), ("NOT_NEEDED", []))
        self.assertEqual(budget([dict(source=FREE)], {}, 1000)["max_http_requests"], 0)

    def test_A07_calendars(self):
        c = dict(
            TWSE=["2026-10-22"],
            TPEx=["2026-10-22"],
            TAIFEX=["2026-10-22"],
            end=DAY,
            cutoff=DAY,
            evidence="e",
        )
        for f in ("WEEKLY", "EVENT", "SERIES", "FILING", "MONTHLY"):
            self.assertTrue(periods(BACK, "k", f, c))
        self.assertEqual(
            query_window("2026-09", "FILING"), ("2026-07-01", "2026-09-30")
        )
        _, work = schedule(dict(c, NDC={}), {}, set())
        self.assertFalse(
            any(
                t["period"] == "2026-10-23" or t["dataset"].startswith("tick_")
                for t in work
            )
        )
        self.assertEqual(classify(200, b"access denied"), "FALSE_SUCCESS")

    def test_A08_crash(self):
        t = self.client()
        write = t.write

        def fail(n, x):
            if n.endswith(".receipt"):
                raise KeyboardInterrupt()
            write(n, x)

        t.write = fail
        with patch(
            "bronze_daily.transfer.request", return_value=(self.mock, self.b)
        ) as req:
            with self.assertRaises(KeyboardInterrupt):
                t.issue(self.x)
            a = self.client().issue(self.x)
            self.assertTrue(a["recovered"])
            self.assertEqual(req.call_count, 1)
            self.assertTrue(independent(self.d, a)["independent_readback"])

    def test_A08_fencing(self):
        a = Lease(self.d, "project", self.info)
        b = Lease(self.d, "project", self.info)
        with self.assertRaises(ValueError):
            a.check()
        b.check()

    def test_A09_retry(self):
        with (
            patch(
                "bronze_daily.transfer.request",
                return_value=(dict(self.mock, reason="TRANSIENT", http=503), b""),
            ) as req,
            patch("time.sleep"),
        ):
            t = self.client()
            r = t.issue(self.x)
            self.client().issue(self.x)
            self.assertEqual(
                (req.call_count, t.b["sent"], r["lifetime_attempt"]), (5, 5, 5)
            )
        for status, body, want in [
            (402, b"", "DEFERRED_QUOTA"),
            (403, b"IP banned", "IP_BANNED"),
            (400, b"TokenIllegal", "AUTH_INVALID"),
            (400, b"TokenLevelTooLow", "ENTITLEMENT_INACTIVE"),
            (429, b"", "DEFERRED_QUOTA"),
            (500, b"", "TRANSIENT"),
        ]:
            self.assertEqual(classify(status, body), want)
        for limits in [(12, 0, 0), (1, 24, 0), (2, 1, 2)]:
            self.assertFalse(may_continue(*limits))

    def test_A10_readback_gate(self):
        with patch("bronze_daily.transfer.request", return_value=(self.mock, self.b)):
            r = self.client().issue(self.x)
            self.assertFalse(
                independent(self.d, r)["proof"]["historical_universe_verified"]
            )
            self.d.update(r["file"], b"!")
            with self.assertRaises(ValueError):
                independent(self.d, r)
