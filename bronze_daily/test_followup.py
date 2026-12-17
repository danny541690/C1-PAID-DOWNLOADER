"""Isolated regression tests. No vendor or Drive traffic."""

import unittest
from unittest.mock import patch
from .access import sha, DriveError
from .adapters import validate, route
from .revenue import HEAD
from .followup import inventory_diff, resolve
from .transfer import retry_safe, Transport, budget, logical
from .test_r3 import Store


def page(n="12", duplicate=False):
    cells = ["1234", "示例", n, "1", "2", "0", "1", "12", "14", "-", ""]
    body = "<tr>" + "".join("<td>" + x + "</td>" for x in cells) + "</tr>"
    return (
        "<html>上櫃公司115年9月份(累計與當月)營業收入統計表出表日期：115/10/19單位：千元"
        + "".join(HEAD[:-1])
        + body * (1 + duplicate)
        + "</html>"
    ).encode()


class Tests(unittest.TestCase):
    def test_small_partition_and_control(self):
        self.assertTrue(route("MOPS", "otc", "2026-09", "1")[0].endswith("_9_1.html"))
        self.assertEqual(validate("MOPS", "otc", "2026-09", page(), "1")["rows"], 1)
        for k, t, b, part in [
            ("sii", "2026-09", page(), ""),
            ("otc", "2026-10", page(), "1"),
            ("otc", "2026-09", page(duplicate=True), ""),
            ("otc", "2026-09", page(""), ""),
            ("otc", "2026-09", page()[:-8], ""),
            ("otc", "2026-09", page(), "2"),
        ]:
            with self.assertRaises(ValueError):
                validate("MOPS", k, t, b, part)

    def test_revision_retains_both_editions_and_no_refetch(self):
        a = dict(
            validate("MOPS", "otc", "2026-09", page(), "1"),
            file="old",
            member="sample",
            sha256=sha(page()),
        )
        b = dict(
            a,
            issued="2026-10-20",
            file="new",
            issuers={"1234": "changed"},
            sha256="other",
        )
        row = dict(
            dataset="otc",
            source="MOPS",
            period="2026-09",
            scope="",
            mode="MONTHLY_REPORT",
            frequency="MONTHLY_REPORT",
        )
        scope, hist, todo = resolve(
            {("otc", "2026-09", "1"): [b, a]}, [row], "2026-10-22"
        )
        self.assertEqual(hist[1]["changed"], ["1234"])
        self.assertEqual(hist[1]["supersedes"][0], "old")
        self.assertEqual(len(scope[1]["refs"]), 2)
        self.assertFalse(todo)
        self.assertNotEqual(logical(row), logical(scope[1]))

    def test_inventory_changes_hold_issuer(self):
        a = dict(
            source="MOPS",
            month="2026-10",
            parents=["x"],
            version="1",
            size=1,
            sha256Checksum="A",
            name="old",
        )
        self.assertEqual(
            inventory_diff({"files": {"a": a}}, {"a": dict(a, version="2")}, {}),
            {("MOPS", "2026-10")},
        )

    def test_public_read_recovery_budget(self):
        d = Store()
        x = dict(
            dataset="fut",
            source="TAIFEX",
            mode="FUTURES_SESSION",
            period="2026-10-29",
            frequency="FUTURES_SESSION",
            scope="",
        )
        url, post = route("TAIFEX", "fut", x["period"])
        response = dict(
            reason="TRANSPORT_UNCERTAIN",
            cause="TimeoutError",
            http=None,
            bytes=0,
            sent=True,
            url=url,
            body_sha=sha(post),
        )
        info = dict(run="first", update_id="first", job=1)

        def client():
            return Transport(d, "root", "task", info, budget([x], {}, 10**10), {}, [x])

        with (
            patch(
                "bronze_daily.transfer.request", return_value=(response, b"")
            ) as http,
            patch("time.sleep"),
        ):
            first = client().issue(x)
            self.assertTrue(retry_safe(d, first, x))
            for bad in [
                dict(file="unknown"),
                dict(bytes=42),
                dict(sent=None),
                dict(lifetime_attempt=3),
                dict(url="changed"),
                dict(reserved_id=first["parent"]),
            ]:
                self.assertFalse(retry_safe(d, dict(first, **bad), x))
            self.assertEqual(client().issue(x), first)
            self.assertEqual(http.call_count, 1)
            info.update(run="linked", update_id="linked", reconciled_keys=[logical(x)])
            self.assertEqual(client().issue(x)["lifetime_attempt"], 3)
            client().issue(x)
            self.assertEqual(http.call_count, 3)

    def test_upload_interrupt_rebuild(self):
        from .test_r3 import TestR3
        from .stock import parse
        from .state import load

        t = TestR3()
        t.setUp()
        t.x["mode"] = "TRADING_DAY"
        first = t.client()
        writer = first.write

        def stop(name, value):
            if name.endswith(".receipt"):
                raise KeyboardInterrupt
            return writer(name, value)

        with (
            patch.object(first, "write", side_effect=stop),
            patch("bronze_daily.transfer.request", return_value=(t.mock, t.b)) as post,
        ):
            with self.assertRaises(KeyboardInterrupt):
                first.issue(t.x)
            second = t.client()
            second.restore([t.x])
            second.restore([t.x])
            self.assertEqual(second.b["attempted"], 1)
            self.assertEqual(second.b["sent"], 1)
            self.assertEqual(second.b["bytes"], len(t.b))
            receipt = second.issue(t.x)
            self.assertTrue(receipt["recovered"])
            self.assertEqual(post.call_count, 1)
            m = dict(t.d.get(receipt["file"]), month="2026-12", source="TWSE")
            rows, errors = parse(m, t.b)
            self.assertFalse(errors)
            self.assertEqual(rows[0]["kind"], "R3_READBACK")
            with self.assertRaises(ValueError):
                parse(m, t.b + b" ")

    def test_field_gap_does_not_infer_alignment(self):
        from .gate import field_evidence
        from .access import FREE, BACK

        x = dict(
            issuance="historical",
            key="2026-10-22/issuer/value/NTD",
            identity=True,
            applicable=True,
            same_basis=True,
            same_unit=True,
            asof_ok=True,
            readback=True,
            value=0,
            source="TWSE",
        )
        required = [x["key"]]
        self.assertEqual(field_evidence(None, [x], None)["free"], "UNKNOWN")
        self.assertEqual(field_evidence(required, [x], None)["free"], "NOT_NEEDED")
        self.assertEqual(
            field_evidence(required, [dict(x, source=BACK)], None)["free"], "NOT_NEEDED"
        )
        self.assertEqual(
            field_evidence(required, [dict(x, value=None)], None)["free"], "BLOCKED"
        )
        self.assertEqual(
            field_evidence(required, [dict(x, same_basis=False)], "ELIGIBLE")["free"],
            "NEEDED",
        )
        self.assertEqual(
            field_evidence(required, [dict(x, source=FREE)], None)["alternatives"], 1
        )
        self.assertFalse(
            field_evidence(required, [dict(x, conflict=True)], "ELIGIBLE")["usable"]
        )

    def test_revision_after_upload_stable_bytes(self):
        from .test_r3 import TestR3
        from .daily import independent

        t = TestR3()
        t.setUp()
        with patch("bronze_daily.transfer.request", return_value=(t.mock, t.b)):
            r = t.client().issue(t.x)
        m = t.d.get(r["file"])
        m["version"] = "3"
        self.assertEqual(
            independent(t.d, r)["revision_check"], "REVALIDATED_IDENTICAL_CONTENT"
        )
        for field, value in [
            ("name", "other"),
            ("version", "0"),
            ("modifiedTime", "changed"),
            ("parents", ["other"]),
            ("sha256Checksum", "bad"),
            ("appProperties", {}),
        ]:
            with patch.dict(m, {field: value}):
                with self.assertRaises(ValueError):
                    independent(t.d, r)
        t.d.data[r["file"]] = t.b + b"x"
        with self.assertRaises(ValueError):
            independent(t.d, r)
