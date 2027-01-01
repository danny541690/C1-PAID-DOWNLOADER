"""Offline, synthetic fixtures only. Never needs an account or network."""
import datetime as dt
import json
import io
import zipfile
import unittest

if __package__:
    from . import official as api
else:
    import official as api


def response(raw, **kwargs):
    return dict({"body": raw, "status": 200, "complete": True}, **kwargs)


def tpex(extra=None):
    main = dict(title="上櫃股票行情", fields=["代號", "收盤"], data=[["0001", "12"]], totalCount=1)
    other = dict(main, title="管理股票", data=extra or [], totalCount=len(extra or []))
    return json.dumps(dict(stat="ok", date="20261217", tables=[main, other]),
                      ensure_ascii=False).encode()


class OfficialTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tasks, cls.unknown = api.plan("2026-12-17", dt.datetime(2027, 1, 1, 21))

    def task(self, dataset):
        return next(t for t in self.tasks if t["dataset"] == dataset)

    def test_scope(self):
        self.assertFalse(self.unknown)
        self.assertEqual({t["provider"] for t in self.tasks},
                         {"TWSE", "TPEx", "TAIFEX", "MOPS", "TDCC", "NDC"})
        days = [t["period"] for t in self.tasks if t["provider"] == "TAIFEX"]
        self.assertNotIn("2026-12-25", days)
        self.assertEqual(max(days), "2026-12-31")
        urls = {t["request_url"] for t in self.tasks if t["provider"] == "MOPS"}
        self.assertEqual(len(urls), 8)
        for month in ("115_11_", "115_12_"):
            self.assertEqual(sum(month in url for url in urls), 4)

    def test_tpex_empty_extra(self):
        b = tpex()
        t = self.task("prices")
        self.assertEqual(api.verify(t, response(b), b)["row_count"], 1)
        self.assertEqual(api.verify(t, response(b), b + b" ")["status"], "HOLD")
        self.assertEqual(api.inspect(t, response(tpex([["0002", "1"]])))["status"], "HOLD")
        self.assertEqual(api.inspect(t, response(b.replace(b"20261217", b"20261218")))["status"], "HOLD")

    def test_option(self):
        t = self.task("opt")
        vals = ["2026/12/17", "TEST", "202701", "123", "買權"] + ["1"] * 12 + ["一般"] + ["1"] * 3
        head = (",".join(api._OPT_HEADER) + ",\r\n").encode()
        row = (",".join(vals) + "\r\n").encode()
        b = head + row
        self.assertEqual(api.verify(t, response(b), b)["row_count"], 1)
        self.assertEqual(api.inspect(t, response(b + row))["status"], "HOLD")
        self.assertEqual(api.inspect(t, response(b.rstrip() + b",x"))["status"], "HOLD")

    def test_http(self):
        t = self.task("prices")
        for code, status in [(429, "RETRY"), (500, "RETRY"), (403, "HOLD"), (404, "EMPTY")]:
            self.assertEqual(api.inspect(t, response(b"", status=code))["status"], status)
        self.assertEqual(api.inspect(t, response(tpex(), complete=False))["status"], "RETRY")

    def test_bundle_uses_latest_nonempty_period(self):
        t = self.task("publication_catalog")
        html = '<a href="https://ws.ndc.gov.tw/test.zip">景氣指標及燈號</a>'
        child, = api.inspect(t, response(html.encode()))["children"]
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as archive:
            archive.writestr("series.csv", "年月,領先指標\n2026-10,100\n2026-11,101\n2026-12,-\n")
        raw = out.getvalue()
        result = api.verify(child, response(raw), raw)
        self.assertEqual((result["period"], result["row_count"]), ("2026-11", 2))
        self.assertEqual(api.verify(dict(child, published_period_hint="2026-12"),
                                    response(raw), raw)["status"], "HOLD")

    def test_discovery_does_not_count_as_data(self):
        t = self.task("publication_catalog")
        html = '<a href="https://ws.ndc.gov.tw/test.zip">景氣指標及燈號</a>'
        r = api.inspect(t, response(html.encode()))
        self.assertEqual((r["status"], r["row_count"]), ("DISCOVERY", 0))
        self.assertEqual(r["children"][0]["dataset"], "business")
        self.assertEqual(api.inspect(t, response(html.replace("ws.ndc.gov.tw", "example.org").encode()))["status"], "HOLD")
        self.assertEqual(api.inspect(t, response((html + html.replace("test", "other")).encode()))["status"], "HOLD")


if __name__ == "__main__":
    unittest.main()
