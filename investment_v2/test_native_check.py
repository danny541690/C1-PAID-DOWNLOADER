"""Synthetic primary-source fixture coverage, no live I/O."""
import datetime as dt
import io
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import zipfile

from bronze_auto.controller import task_identity
from bronze_auto.journal import LocalStore
from . import native_check, official
from .ledger import Book, checked, put, reserve, unpack


def _response(task, raw):
    return dict(status=200, complete=True, observed_at="2027-01-01T11:00:00Z",
                request_url=task["request_url"], body=raw)


def fixtures():
    tasks, _ = official.plan("2026-12-17", dt.datetime(2027, 1, 1, 21))

    def task(dataset):
        return next(t for t in tasks if t["dataset"] == dataset)

    for dataset, fields in (("valuation", ["證券代號", "本益比"]), ("marketcap", ["股票代號", "市值"])):
        yield task(dataset), json.dumps(dict(stat="ok", date="20261217", fields=fields,
                                            data=[["0001", "10"], ["0002", "20"]])).encode()
    row = ["2026/12/17", "TEST", "202701", "123", "買權"] + ["1"] * 12 + ["一般"] + ["1"] * 3
    yield task("opt"), (",".join(official._OPT_HEADER) + ",\r\n" + ",".join(row) + "\r\n").encode()
    yield task("distribution"), json.dumps([
        {"資料日期": "20261218", "證券代號": "0001", "持股分級": str(level), "人數": "1", "股數": "2"}
        for level in range(1, 18)]).encode()
    labels = "公司代號公司名稱當月營收上月營收去年當月營收上月比較增減(%)去年同月增減(%)當月累計營收去年累計營收前期比較增減(%)"
    cells = "".join("<td>" + v + "</td>" for v in ["0001", "測試"] + ["1"]*8 + [""])
    yield task("sii"), ("<html>上市公司115年11月份(累計與當月)營業收入統計表單位：千元出表日期：115/12/11" +
                       labels + "<table><tr>" + cells + "</tr></table>全部國內上市公司合計</html>").encode()
    index = task("publication_catalog")
    html = '<a href="https://ws.ndc.gov.tw/test.zip">景氣指標及燈號</a>'.encode()
    child, = official.inspect(index, _response(index, html))["children"]
    bundle = io.BytesIO()
    with zipfile.ZipFile(bundle, "w") as archive:
        archive.writestr("series.csv", "年月,領先指標\n2026-10,100\n2026-11,101\n2026-12,-\n")
    yield child, bundle.getvalue()


class NativeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        store = LocalStore(root / "ledger", "ledger")
        self.ctx = SimpleNamespace(release=LocalStore(root / "releases", "release"),
                                   read=lambda ref: checked(store, ref))
        self.b = Book(store, "test", 1, "revision", "native")
        self.replies, self.keys = {}, {}
        for task, raw in fixtures():
            key = task_identity(task)
            self.keys[task["provider"]] = key
            reply = _response(task, raw)
            result = official.verify(task, reply, raw)
            self.assertEqual(result["status"], "ACCEPTED", result)
            ref = put(store, reserve(store, key + ".bin", raw), raw)
            self.b.state["jobs"][key] = dict(task=task, period=result["period"], raw_ref=ref, bronze=result)
            self.replies[key] = reply
        self.b.state["frozen"] = list(self.keys.values())
        fake = patch.object(official.src.HttpClient, "request",
                            side_effect=lambda t: self.replies[task_identity(t)])
        self.http = fake.start()
        self.addCleanup(fake.stop)

    def run_check(self, keys=None, release=False):
        return native_check.run(self.ctx, self.b, keys or self.keys.values(), time.monotonic()+60, release)

    def test_all_six(self):
        self.assertEqual(len(self.keys), 6)
        first = self.run_check()
        self.assertEqual(first["status"], "VERIFIED", self.b.state.get("publish_errors"))
        self.assertEqual(first["expected"], first["verified"])
        self.assertEqual(first["by_unit"]["NATIVE_ROWS"]["verified"], 23)
        self.assertEqual(first["by_unit"]["BUNDLE_CELLS_AND_MEMBERS"]["expected"], 8)
        self.assertFalse(self.ctx.release.children())
        result = self.run_check(release=True)
        self.assertEqual(result["status"], "COMMITTED")
        manifest = unpack(checked(self.ctx.release, result["manifest"]))
        self.assertEqual(manifest["scope_type"], "EXACT_BRONZE_FILES_ONLY")
        self.assertEqual(manifest["research"], "HOLD")
        self.assertEqual(self.http.call_count, 6)

    def test_altered_primary_row(self):
        key = self.keys["TWSE"]
        self.replies[key]["body"] = self.replies[key]["body"].replace(b'"10"', b'"11"')
        result = self.run_check([key], True)
        self.assertEqual(result["status"], "HOLD")
        self.assertEqual(result["by_unit"]["NATIVE_ROWS"]["verified"], 1)
        self.assertEqual(result["by_unit"]["NATIVE_ROWS"]["expected"], 2)
        self.assertFalse(self.ctx.release.children())

    def test_snapshot_has_moved(self):
        key = self.keys["TDCC"]
        self.replies[key]["body"] = self.replies[key]["body"].replace(b"20261218", b"20261224")
        result = self.run_check([key, self.keys["TPEx"]], True)
        self.assertEqual((result["status"], result["verified"]), ("HOLD", 1))
        self.assertEqual(result["by_unit"]["NATIVE_ROWS"]["verified"], 2)

    def test_outside_scope(self):
        key = self.keys["TWSE"]
        self.b.state["jobs"][key]["task"]["provider"] = "FinMind_Backer"
        result = self.run_check([key], True)
        self.assertEqual(result["status"], "HOLD")
        self.assertEqual(result["unknown_files"], 1)
        self.assertEqual(self.http.call_count, 0)
