"""Synthetic fixtures only. No network, secrets, private IDs or production writes."""
import json
import unittest

from bronzeqa import history as h

_HEADER = ("優先組,市場,月份,歷史代碼,候選日數,官方活動日之間候選日數,官方活動日之間日期,"
           "同組其他待查日期,原因,執行前提\n")
_QUEUE = ("A2,TWSE,2000-06,1234,2,1,2000-06-03,2000-06-01,inside_official_span,"
          "VERIFY_IDENTITY_AND_EXISTING_FILES_FIRST\n")


def twse(data='" 89/06/01","7.50",\r\n" 89/06/03","8.50",\r\n'):
    return ('"89年06月 1234 測試 日收盤價及月平均收盤價"\r\n'
            '"日期","收盤價",\r\n' + data + '"月平均收盤價","8.00",\r\n'
            '"說明:"\r\n').encode("cp950")


def tpex():
    return {"stat": "ok", "date": "20000601", "code": "1234",
            "tables": [{"title": "個股日成交資訊", "subtitle": "1234 測試 89年06月",
                        "date": "20000601", "totalCount": 2,
                        "fields": ["日 期", "成交仟股", "成交仟元", "開盤", "最高",
                                   "最低", "收盤", "漲跌", "筆數"],
                        "notes": ["以上資料不含上櫃股票鉅額交易"],
                        "data": [["89/06/01*", "2", "18", "9", "10", "8", "9", "除權", "3"],
                                 ["89/06/03", "100", "1,000", "10", "11", "9", "10", "1", "14"]]}]}


class TestHistory(unittest.TestCase):
    def setUp(self):
        self.group = h.groups((_HEADER+_QUEUE).encode("utf-8-sig"))[0]
        self.otc = dict(self.group, market="TPEx", key="TPEx_2000-06_1234")

    def test_groups_and_urls(self):
        self.assertEqual(self.group["key"], "TWSE_2000-06_1234")
        self.assertEqual(self.group["dates"], ["2000-06-01", "2000-06-03"])
        self.assertEqual(self.group["priority_dates"], ["2000-06-03"])
        self.assertEqual(h.url_for(self.group), "https://www.twse.com.tw/rwd/zh/afterTrading/"
                         "STOCK_DAY_AVG?date=20000601&stockNo=1234&response=csv")
        self.assertEqual(h.url_for(self.otc), "https://www.tpex.org.tw/www/zh-tw/afterTrading/"
                         "tradingStock?code=1234&date=2000%2F06%2F01&response=json")
        for group in (self.group, self.otc):
            url = h.url_for(group)
            self.assertTrue(h.is_allowed_url(url))
            self.assertFalse(h.is_allowed_url(url + "&date=19990101"))
            self.assertFalse(h.is_allowed_url(url.replace("https", "http")))
            self.assertFalse(h.is_allowed_url(url.replace("2000", "2050")))

    def test_queue_validation(self):
        for row in ["", _QUEUE*2, _QUEUE.replace("1234", "1234&code=5555"),
                    _QUEUE.replace(",2,1,", ",9,1,"), _QUEUE.replace("A2", "A1"),
                    _QUEUE.replace("2000-06-01", "2000-06-03"),
                    _QUEUE.replace("2000-06-03", "2000-06-04"),
                    _QUEUE.replace("2000-06-03", "2000-07-03"),
                    _QUEUE.replace("2000-06-03", "2000-06-31")]:
            with self.subTest(row=row), self.assertRaises(ValueError):
                h.groups((_HEADER+row).encode("utf-8-sig"))

    def test_csv_and_fetch_once(self):
        calls = []
        blob = twse()
        result, returned = h.fetch_one(self.group, lambda url: calls.append(url) or blob)
        self.assertEqual(calls, [h.url_for(self.group)])
        self.assertEqual(returned, blob)
        self.assertEqual(result.pop("url"), calls[0])
        self.assertEqual(result, h.verify(self.group, returned))
        self.assertFalse(result["admissible"])
        self.assertFalse(result["identity_verified"])
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["unit"], "CLOSE_ONLY")
        self.assertEqual(result["seven_displayed_dates"], [])
        self.assertEqual(result["field_counts"]["close"], 2)
        self.assertEqual(result["source_rows"]["2000-06-03"], 4)
        self.assertNotIn("7.50", json.dumps(result))

    def test_monthly_average_never_backfills(self):
        res = h.verify(self.group, twse('" 89/06/01","0",\r\n'))
        self.assertEqual(res["status"], "REVIEW")
        self.assertEqual(res["no_price_dates"], ["2000-06-01"])
        self.assertEqual(res["no_row_dates"], ["2000-06-03"])
        self.assertEqual(res["field_counts"]["close"], 0)

    def test_csv_bad_fixtures(self):
        for payload in [b"", b"<html>blocked</html>", twse()[:51],
                        twse().replace(b"1234", b"2222"),
                        twse().replace(b"89/06/03", b"89/06/01"),
                        twse().replace(b"89/06/03", b"89/07/03"),
                        twse().replace(b"7.50", b"1,00.4"), twse().replace(b"7.50", b"NaN")]:
            with self.subTest(size=len(payload)):
                r = h.verify(self.group, payload)
                self.assertEqual(r["status"], "ERROR")
                self.assertEqual(r["pending_dates"], self.group["dates"])

    def test_json_native_precision_and_missing(self):
        obj = tpex()
        res = h.verify(self.otc, json.dumps(obj).encode())
        self.assertEqual(res["status"], "VERIFIED")
        self.assertEqual(res["unit"], "THOUSAND_SHARES_THOUSAND_TWD")
        self.assertEqual(res["trade_scope"], "TPEX_EXCLUDING_BLOCK")
        self.assertEqual(len(res["seven_displayed_dates"]), 2)
        obj["tables"][0]["data"][0][6] = "----"
        res = h.verify(self.otc, json.dumps(obj).encode())
        self.assertEqual(res["status"], "PARTIAL")
        self.assertIn("ACTIVITY_WITHOUT_CLOSE", res["issues"])
        self.assertEqual(res["covered_dates"], ["2000-06-03"])

    def test_price_range_hold(self):
        obj = tpex()
        obj["tables"][0]["data"][0][6] = "99.0"
        r = h.verify(self.otc, json.dumps(obj).encode())
        self.assertEqual(r["status"], "PARTIAL")
        self.assertEqual(r["range_hold_dates"], ["2000-06-01"])

    def test_bad_tpex_keys_units_and_counts(self):
        for field, bad in [("date", "19990601"), ("totalCount", 3), ("subtitle", "1235 測試 89年06月"),
                           ("fields", ["日期"]*9), ("data", [[], []])]:
            obj = tpex()
            obj["tables"][0][field] = bad
            with self.subTest(field=field):
                self.assertEqual(h.verify(self.otc, json.dumps(obj).encode())["status"], "ERROR")
        data = json.dumps(tpex()).replace('"stat": "ok"', '"stat": "bad", "stat": "ok"')
        self.assertEqual(h.verify(self.otc, data.encode())["issues"], ["DUPLICATE_JSON_KEY"])

    def test_network_policy_is_external(self):
        def get(_):
            raise TimeoutError
        with self.assertRaises(TimeoutError):
            h.fetch_one(self.group, get)
        with self.assertRaises(ValueError):
            h.fetch_one(dict(self.group, stock_id="../1234"), get)


if __name__ == "__main__":
    unittest.main()
