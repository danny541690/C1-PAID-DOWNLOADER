"""Synthetic Bronze-only pairs. No acquisition, legacy partitions or writes."""
import datetime as dt
import json
import unittest
from types import SimpleNamespace

from . import bronze_compare as audit
from . import official


def _twse(rows, note=audit._EXCLUDE):
    return json.dumps(dict(stat="ok", date="20261217", title="三大法人買賣超日報",
                           fields=["證券代號", "證券名稱", "三大法人買賣超股數"],
                           data=rows, notes=[note])).encode()


def _margin(title, extra="100"):
    return json.dumps(dict(stat="ok", date="20261217", tables=[
        dict(title=title, fields=["代號", "名稱", "資餘額"], data=[["0001", "甲", "1"]]),
        dict(title="補充", fields=["統計"], data=[[extra]])])).encode()


def _price(extra):
    return json.dumps(dict(stat="ok", date="20261217", tables=[
        dict(title="上櫃股票行情", fields=["代號", "開盤", "最高", "最低", "收盤", "成交股數", "參考價"],
             data=[["0001", "1", "2", "1", "2", "10", extra], ["0002", "--", "--", "--", "--", "0", "1"]])
    ])).encode()


def _mops(stamp, value="1", count=2):
    labels = "公司代號公司名稱當月營收上月營收去年當月營收上月比較增減(%)去年同月增減(%)當月累計營收去年累計營收前期比較增減(%)"
    lines = []
    for n in range(count):
        cells = "".join("<td>" + v + "</td>" for v in [f"{n+1:04}", "測試", value] + ["1"]*7 + [""])
        lines.append("<tr>" + cells + "</tr>")
    return ("<html>上市公司115年11月份(累計與當月)營業收入統計表單位：千元出表日期：" + stamp + labels +
            "<table>" + "".join(lines) + "</table>全部國內上市公司合計</html>").encode()


class BronzePairTests(unittest.TestCase):
    def setUp(self):
        self.tasks, _ = official.plan("2026-12-17", dt.datetime(2027, 1, 1, 21))
        self.rows = [["0001", "甲", "1"], ["0002", "乙", "2"]]
        self.early, self.late = "115/12/11<!--01:10:20-->", "115/12/12<!--12:13:14-->"
        self.bodies = {}

    def save(self, label, data):
        self.bodies[label] = data
        return dict(id=label, parent="test", name=label, size=len(data), sha256=audit.digest(data))

    def fixture(self, provider, dataset, a, b):
        task = next(t for t in self.tasks if (t["provider"], t["dataset"]) == (provider, dataset))
        k = audit.task_identity(task)
        evidence = official.verify(task, dict(status=200, complete=True, body=a), a)
        self.assertEqual(evidence["status"], "ACCEPTED", evidence)
        job = dict(provider=provider, dataset=dataset, bronze=evidence, period=evidence["period"],
                   revision=1, requested=task["period"], observed_at="2027-01-01T01:00:00+00:00",
                   task=task, raw_ref=self.save("a", a))
        info = dict(status=200, complete=True, independent_fetch=True,
                    observed_at="2027-01-01T04:00:00+00:00", request_url=task["request_url"])
        population = (audit._price_reference(task, b, info) if (provider, dataset) in audit._PRICE
                      else audit._native(task, b)[0])
        ref = dict(ref=self.save("b", b), info=info, population=population)
        self.ctx = SimpleNamespace(read=lambda obj: self.bodies[obj["id"]])
        self.k = k
        self.s = dict(frozen=[k], jobs={k: job}, publish_references={k: ref})
        return job, ref

    def check(self, status, reason=None):
        before = audit._hash(self.s)
        self.assertEqual(audit.eligible(self.s), [self.k])
        r = audit.compare_existing(self.ctx, self.s, self.k)
        self.assertEqual(audit._hash(self.s), before)
        self.assertEqual(json.loads(json.dumps(r)), r)
        self.assertEqual(r["status"], status, r)
        self.assertIsNone(r["evidence"]["financial_coverage"])
        if reason:
            self.assertEqual(r["reason"], reason, r)
        return r["evidence"]

    def test_identical(self):
        a = _twse(self.rows)
        self.fixture("TWSE", "institutional", a, a)
        self.check("VERIFIED", "SAME_NATIVE_EDITION")

    def test_missing_pair_and_origin(self):
        a = _twse(self.rows)
        job, ref = self.fixture("TWSE", "institutional", a, a)
        ref["ref"]["id"] = job["raw_ref"]["id"]
        self.check("HOLD", "REFERENCE_NOT_INDEPENDENT")
        self.s["publish_references"].clear()
        self.check("HOLD", "MISSING_INDEPENDENT_REFERENCE")
        del job["raw_ref"]
        self.check("HOLD", "MISSING_ACCEPTED_INPUT")

    def test_timestamp_only(self):
        self.fixture("MOPS", "sii", _mops(self.early), _mops(self.late))
        note = self.check("L1", "MOPS_REPORT_TIMESTAMP_ONLY")["edition"]
        self.assertTrue(note["equal_without_stamp"])
        self.fixture("MOPS", "sii", _mops(self.early), _mops(self.late, value="100"))
        self.check("REVIEW", "FULL_FILE_OR_TABLE_DIFFERENCE")

    def test_historical_timestamp(self):
        a = _mops(self.late)
        job, ref = self.fixture("MOPS", "sii", a, a)
        previous = self.save("c", _mops(self.early))
        prev = official.verify(job["task"], dict(status=200, complete=True, body=self.bodies["c"]), self.bodies["c"])
        rev = dict(previous=previous, replacement=job["raw_ref"], prior_acceptance=prev, status="VERIFIED")
        self.s["revisions"] = {self.k: {ref["ref"]["sha256"]: rev}}
        self.assertTrue(self.check("VERIFIED")["historical_edition"]["equal_without_stamp"])
        self.bodies["c"] += b"."
        self.check("HOLD", "OBJECT_DRIFT")

    def test_single_record_provisional(self):
        self.fixture("MOPS", "sii", _mops(self.early, count=1), _mops(self.late, count=1))
        self.assertTrue(self.check("REVIEW", "MOPS_PROVISIONAL")["provisional"])

    def test_scope_and_open_intent(self):
        job, ref = self.fixture("TWSE", "institutional", _twse(self.rows), _twse(self.rows, audit._INCLUDE))
        h = ref["ref"]["sha256"]
        self.s["revisions"] = {self.k: {h: {"status": "INTENT", "previous": job["raw_ref"]}}}
        ev = self.check("REVIEW", "T86_BLOCK_SCOPE_CHANGE")
        self.assertEqual(ev["open_revisions"], [[h, "INTENT"]])
        self.assertEqual(ev["source_scope"], "EXCLUDING_BLOCK")
        self.assertEqual(ev["reference_scope"], "INCLUDING_BLOCK")

    def test_order_and_identity(self):
        self.fixture("TWSE", "institutional", _twse(self.rows), _twse(self.rows[::-1]))
        self.check("L1", "T86_ROW_ORDER_ONLY")
        self.fixture("TWSE", "institutional", _twse(self.rows), _twse([["0001", "丙", "1"], self.rows[1]]))
        self.assertEqual(self.check("REVIEW", "T86_NAME_HISTORY_REQUIRED")["name_keys"], ["0001"])
        self.fixture("TWSE", "institutional", _twse(self.rows), _twse([["0001", "丙", "2"], self.rows[1]]))
        self.check("REVIEW", "FULL_FILE_OR_TABLE_DIFFERENCE")

    def test_margin_requires_all_tables(self):
        a, b = "上櫃股票融資融券餘額", "融資融券餘額"
        self.fixture("TPEx", "margin", _margin(a), _margin(b))
        self.check("L1", "TPEX_MARGIN_TITLE_ALIAS")
        for extra in ("90", 100):
            self.fixture("TPEx", "margin", _margin(a), _margin(b, extra))
            self.check("REVIEW")

    def test_price_requires_all_fields(self):
        self.fixture("TPEx", "prices", _price("1"), _price("2"))
        self.check("REVIEW", "FULL_FILE_OR_TABLE_DIFFERENCE")
        self.fixture("TPEx", "prices", _price("1"), _price("1"))
        self.assertEqual(self.check("VERIFIED")["no_price_rows"], 1)

    def test_receipt_drift(self):
        a = _twse(self.rows)
        job, ref = self.fixture("TWSE", "institutional", a, a)
        ref["population"]["primary_rows"] += 1
        self.check("HOLD", "REFERENCE_RECEIPT_DRIFT")
        job["task"]["request_url"] += "&bad=1"
        self.check("HOLD")

    def test_pending_and_read_fault(self):
        a = _twse(self.rows)
        self.fixture("TWSE", "institutional", a, a)
        self.s["native_pending"] = {self.k: {}}
        self.check("HOLD", "PENDING_WRITE")
        self.s["native_pending"].clear()
        self.bodies["b"] += b"x"
        self.check("HOLD", "OBJECT_DRIFT")
        def bad_read(_):
            raise OSError("private identifier")
        self.ctx.read = bad_read
        self.check("HOLD", "OSERROR")
