"""Synthetic offline tests. Keep authentic Bronze rows and Drive IDs private."""
import gzip
import hashlib
import io
import json
import unittest
import zipfile

if __package__:
    from .native_contracts import inspect_native, TDCC_TIERS
else:
    from native_contracts import inspect_native, TDCC_TIERS


def encode(x):
    return json.dumps(x, ensure_ascii=False).encode()


def price(**kw):
    table = dict(title="113年02月29日 每日收盤行情", date="113/02/29",
                 fields=["證券代號", "開盤價", "最高價", "最低價", "收盤價", "成交股數"],
                 data=[["0050", "9", "11", "8", "10.10", "1,500"]])
    table.update(kw)
    return encode(dict(date="20240229", stat="OK", tables=[table]))


def packed(files, units=None):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in files.items():
            z.writestr(name, data)
        if units is not None:
            z.writestr("manifest.json", encode(dict(units=units)))
    return stream.getvalue()


def unit(name, b):
    return dict(file=name, source="TWSE", period="2024-02-29",
                sha256=hashlib.sha256(b).hexdigest(), bytes=len(b))


def inspect(body, provider="TWSE", **extra):
    return inspect_native(dict(provider=provider, **extra), body)


class NativeContracts(unittest.TestCase):
    def test_exact_close_not_float(self):
        result = inspect(price(), expected_day="20240229")
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["raw_rows"], 1)
        self.assertIs(result["pit_ready"], False)
        self.assertIs(result["financial_acceptance"], False)
        self.assertEqual({v["metric"]: v["value"] for v in result["silver"]},
                         dict(VOLUME="1500", OPEN="9", HIGH="11", LOW="8", CLOSE="10.10"))
        for r in result["silver"]:
            self.assertEqual((r["key"], r["row"], r["table"], r["day"]), ("TSE:0050", 1, 0, "20240229"))
        self.assertEqual(json.loads(encode(result)), result)

    def test_missing_close_never_filled(self):
        x = inspect(price(data=[["0050", "--", "--", "--", "--", "0"]]))
        self.assertEqual(x["missing_close"], 1)
        self.assertEqual([r["metric"] for r in x["silver"]], ["VOLUME"])

    def test_invalid_or_ambiguous_table(self):
        valid = json.loads(price())
        table = valid["tables"][0]
        for blob in [price(date="113/02/30"), price(title="113年02月28日 每日收盤行情"),
                     price(totalCount=2), price(data=2 * table["data"]),
                     price(data=[["0050", "9", "8", "8", "10", "100"]]),
                     price(data=[["0050", "9", "12", "8", "10", "1,00"]]),
                     price(data=[["0050", "9", "12", "8", "10", "1.5"]]),
                     encode(dict(valid, tables=[table, table])), b'{"stat": "OK","stat":"OK"}',
                     b'{"stat": "OK", "x":NaN}', b'<html>403</html>']:
            with self.subTest(size=len(blob)):
                result = inspect(blob)
                self.assertEqual(result["status"], "QUARANTINE")
                self.assertEqual(result["silver"], [])
        self.assertEqual(inspect(price(), expected_day="20240131")["reason"], "REQUESTED_DAY_DRIFT")

    def test_packaging_and_safe_member(self):
        raw = price()
        self.assertEqual(inspect(gzip.compress(raw))["silver"], inspect(raw)["silver"])
        blob = packed({"x.raw": raw}, [unit("x.raw", raw)])
        self.assertEqual(inspect(blob)["silver"][0]["member"], "x.raw")
        for invalid in [gzip.compress(gzip.compress(raw)), gzip.compress(b"0" * 500_000),
                        packed({"../x": raw}), packed({"a": raw, "A": raw}),
                        packed({"a": raw, "b": raw}), packed({"x": gzip.compress(raw)}),
                        packed({"a": raw}, [unit("a", raw + b"x")]),
                        packed({"a": raw}, [dict(unit("a", raw), source="TPEx")]),
                        packed({"a": raw}, [dict(unit("a", raw), period="2024-02-28")]),
                        packed({"a": raw, "b": raw}, [unit("a", raw), unit("b", raw)])]:
            self.assertEqual(inspect(invalid)["status"], "QUARANTINE")

    def test_no_silent_partial_archive(self):
        raw = price()
        n = price(title="不同資料集")
        result = inspect(packed({"a": raw, "b": n}, [unit("a", raw), unit("b", n)]))
        self.assertEqual(result["unconverted_members"], ["b"])
        self.assertEqual({r["member"] for r in result["silver"]}, {"a"})
        self.assertFalse(result["financial_acceptance"])

    def test_tpex_lots_and_flow(self):
        table = dict(title="上櫃股票融資融券餘額", fields=["代號", "資餘額", "券餘額", "前資餘額(張)", "前券餘額(張)"],
                     data=[["1234", "20", "1", "15", "0"]])
        root = dict(date="20240229", tables=[table], stat="ok")
        rows = inspect(encode(root), "TPEx")["silver"]
        self.assertEqual((rows[0]["unit"], rows[0]["value"], rows[0]["key"]), ("LOT", "20", "OTC:1234"))
        table.update(title="三大法人買賣明細資訊", fields=["代號", "三大法人買賣超股數合計"], data=[["1234", "-1,000"]])
        self.assertEqual(inspect(encode(root), "TPEx")["silver"][0]["value"], "-1000")

    def test_tdcc_adjustment_is_not_a_bucket(self):
        rows = [{"\ufeff資料日期": "20240229", "證券代號": "0050 ", "人數": "1",
                 "股數": str(-1 if i == 16 else i), "持股分級": str(i)} for i in range(1, 18)]
        data = inspect(encode(rows), "TDCC")
        self.assertEqual(len(data["silver"]), 15)
        self.assertEqual(data["silver"][-1]["key"], "TDCC:0050:15")
        self.assertEqual(inspect(encode(rows[:-1]), "TDCC")["status"], "QUARANTINE")
        rows[0]["資料日期"] = "20240301"
        self.assertEqual(inspect(encode(rows), "TDCC")["status"], "QUARANTINE")

    def test_tdcc_html_printed_date_not_dropdown_or_json_total(self):
        text = ('<html><select><option>20241030</option></select>'
                '<p>證券代號：9999</p><span>資料日期：113年02月29日</span>'
                '<table><tr><th>序</th><th>持股/單位數分級</th><th>人數</th>'
                '<th>股數/單位數</th><th>占集保庫存數比例 (%)</th></tr>')
        for level, tier in enumerate(TDCC_TIERS, 1):
            cells = (level, tier, 1 if level == 1 else 0, 10 if level == 1 else 0, 100 if level == 1 else 0)
            text += "<tr>" + "".join(f"<td>{v}</td>" for v in cells) + "</tr>"
        text += '<tr><td>16</td><td>合 計</td><td>1</td><td>10</td><td>100</td></tr></table></html>'
        result = inspect(text.encode(), "TDCC")
        self.assertEqual(len(result["silver"]), 15)
        self.assertEqual(result["silver"][0]["day"], "20240229")
        self.assertEqual(inspect(text.encode(), "TDCC", name="distribution_20240229_1234_x.html")["status"],
                         "QUARANTINE")
        self.assertEqual(inspect(text.replace("1-999", "1-1000").encode(), "TDCC")["status"], "QUARANTINE")
        self.assertEqual(inspect(text.encode(), "TDCC", path=["2024","TDCC","2024-03","x"])["status"],
                         "QUARANTINE")

    def test_futures_sessions_do_not_merge(self):
        header = "交易日期,契約,到期月份(週別),交易時段,成交量," + ",".join(f"w{x}" for x in range(14))
        lines = ["2024/02/29,TX,202403," + s + ",100" + ","*15 for s in ("一般", "盤後")]
        data = inspect("\n".join([header] + lines).encode("cp950"), "TAIFEX")
        self.assertEqual(len({f["key"] for f in data["silver"]}), 2)
        self.assertEqual({f["row"] for f in data["silver"]}, {2, 3})
        self.assertEqual({f["day"] for f in data["silver"]}, {"20240229"})

    def test_limits_and_vendor_units(self):
        row = dict(date="2024-02-29", stock_id="0050", open=1, max=3, min=1, close=2, Trading_Volume=700)
        body = gzip.compress(encode(dict(msg="success", status=200, data=[row])))
        self.assertEqual(inspect(body, "FinMind_Backer")["status"], "STRUCTURE_ONLY")
        data = inspect(body, "FinMind_Backer", dataset_hint="TaiwanStockPrice")
        self.assertTrue(all(f["metric"].startswith("FM_") for f in data["silver"]))
        self.assertEqual(data["silver"][0]["unit"], "NATIVE_VOLUME")
        self.assertIn("FINMIND_PRICE_ADJUSTMENT_UNPROVEN", data["notes"])
        self.assertEqual(inspect(body, "FinMind_Backer", dataset_hint="TaiwanStockPriceAdj")["silver"], [])

    def test_pc_ratio(self):
        head = "日期,賣權成交量,買權成交量,買賣權成交量比率%,賣權未平倉量,買權未平倉量,買賣權未平倉量比率%\n"
        self.assertEqual(len(inspect((head + "2024/02/29,2,4,50,2,8,25,").encode(), "TAIFEX")["silver"]), 2)
        self.assertEqual(inspect((head + "2024/02/29,2,4,25,2,8,25,").encode(), "TAIFEX")["status"], "QUARANTINE")

    def test_manual_and_legacy_held(self):
        self.assertEqual(inspect(price(), "XQ_Manual")["silver"], [])
        self.assertEqual(inspect(b"<html></html>", "MOPS")["silver"], [])
        for body in [None, b"", b"PK12345", b"\x1f\x8b"]:
            self.assertEqual(inspect(body)["status"], "QUARANTINE")


if __name__ == "__main__":
    unittest.main()
