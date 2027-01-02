"""In-memory native originals only. No I/O or live credentials."""
import gzip
import hashlib
import io
import json
import unittest
import zipfile

from . import bronze_content as content
from .test_official import tpex


def sha(data):
    return hashlib.sha256(data).hexdigest()


def inspect(provider, name, data, **overrides):
    row = dict(provider=provider, id="fixture", name=name, parent="p", size=str(len(data)),
               path=provider + "/" + name, sha256=sha(data))
    row.update(overrides)
    before = json.dumps(row, sort_keys=True)
    result = content.inspect_item(row, data)
    assert before == json.dumps(row, sort_keys=True)
    assert result["status"] != "VERIFIED" and result["financial_coverage"] is None
    json.dumps(result, allow_nan=False)
    return result


def archive(entries):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, body in entries:
            z.writestr(name, body)
    return out.getvalue()


def native(provider, dataset, raw, period="2026-12-17", suffix="json"):
    return inspect(provider, f"{dataset}__{period}--{period}__fixture.{suffix}", raw)


class TestBronzeContent(unittest.TestCase):
    def test_integrity_before_parse(self):
        for bad in [dict(sha256="0" * 64), dict(size=2)]:
            r = inspect("TWSE", "item.json", b"bad", **bad)
            self.assertEqual(r["issues"], ["CONTENT_BINDING_MISMATCH"])
        self.assertFalse(inspect("TWSE", "item.json", tpex(), parent="")["metadata_bound"])
        self.assertEqual(inspect("TWSE", "a.zip", b"PK\x03\x04")["status"], "ERROR")

    def test_member_manifest_crc_and_traversal(self):
        body = tpex()
        unit = dict(file="../test", category="prices", period="2026-12-17", sha256="0" * 64)
        data = archive([("manifest.json", json.dumps(dict(units=[unit]))), (unit["file"], body)])
        r = inspect("TPEx", "a.zip", data)
        self.assertEqual(r["status"], "ERROR")
        self.assertTrue({"ZIP_UNSAFE_MEMBER", "ZIP_RECEIPT_CONFLICT"} <= set(r["issues"]))
        self.assertEqual(r["members"], 2)

    def test_archive_cross_period_and_revisions(self):
        a = tpex()
        b = a.replace(b"20261217", b"20261117")
        parts = [("a", a), ("b", b), ("b2", b)]
        units = [dict(file=n, category="prices", period="2026-12-17" if n == "a" else "2026-11-17",
                      sha256=sha(v)) for n, v in parts]
        data = archive(parts + [("unit_manifest.json", json.dumps(dict(units=units)))])
        r = inspect("TPEx", "a.zip", data)
        self.assertTrue(r["cross_month"])
        self.assertEqual((r["periods"], r["primary_rows"]), (2, 3))
        self.assertIn("REPEATED_MEMBER_BYTES", r["issues"])
        self.assertIn("OVERLAPPING_MEMBER_KEYS_OR_REVISION", r["issues"])
        self.assertEqual(len(r["member_index_sha256"]), 64)

    def test_primary_secondary_and_request(self):
        r = native("TPEx", "prices", tpex())
        self.assertEqual(r["variants"], ["TPEX_EMPTY_MANAGED_TABLE"])
        self.assertEqual(r["first"], "2026-12-17")
        r = native("TPEx", "prices", tpex([["0002", "1"]]), "2026-12-16")
        self.assertIn("PRIMARY_TABLE_MISSING_OR_AMBIGUOUS", r["issues"])
        self.assertIn("REQUEST_DATE_MISMATCH", r["issues"])
        self.assertEqual(r["rows"], 2)

    def test_flow_identity_and_duplicates(self):
        t = dict(fields=["代號", "名稱", "買進", "賣出", "買賣超"],
                 data=[["0001", "A", "5", "4", "2"]] * 2)
        raw = json.dumps(dict(stat="OK", date="20261217", tables=[t])).encode()
        r = native("TWSE", "institutional", raw)
        self.assertTrue({"SYMBOL_DIMENSION", "NET_FLOW", "DUPLICATE_NATIVE_KEY"} <= set(r["issues"]))
        self.assertEqual(r["net_checks"], 2)

    def test_vendor_key_time_price_and_lane(self):
        a = dict(stock_id="0001", date="2026-11-30", open=8, close=10, max=9, min=7,
                 Trading_Volume=2, Trading_money=18, Trading_turnover=1)
        b = dict(a, date="2026-12-01", close=None)
        blob = gzip.compress(json.dumps(dict(status=200, msg="success", data=[a, b, b])).encode())
        for provider in ("FinMind_Backer", "FinMind_Free"):
            r = inspect(provider, "TaiwanStockPrice__0001__2026-11-30__2026-12-01__v1.json.gz", blob)
            self.assertEqual((r["provider"], r["rows"], r["distinct_keys"]), (provider, 3, 2))
            self.assertTrue(r["cross_month"])
            self.assertTrue({"DUPLICATE_OR_DIMENSION", "NULL_PRICE_REVIEW", "OHLC"} <= set(r["issues"]))
        self.assertEqual(inspect("FinMind_Free", "a.gz", blob[:-4])["status"], "ERROR")

    def test_taifex_trailing_and_invalid_ohlc(self):
        vals = ["2026/12/17", "TEST", "202701", "123", "買權"] + ["1"] * 12 + ["一般"] + ["1"] * 3
        vals[8] = "8"
        header = ",".join(content.official._OPT_HEADER) + ",\r\n"
        raw = (header + ",".join(vals) + "\r\n").encode("cp950")
        r = native("TAIFEX", "opt", raw, suffix="csv")
        self.assertIn("TAIFEX_OHLC", r["issues"])
        self.assertEqual(r["variants"], ["OPT_HEADER_ONLY_TRAILING_COMMA"])

    def test_tdcc_levels_observation_date(self):
        rows = [dict(資料日期="20261211", 證券代號="0001", 持股分級=str(n), 人數="1", 股數="1")
                for n in range(1, 18)]
        r = native("TDCC", "distribution", json.dumps(rows).encode())
        self.assertEqual((r["primary_rows"], r["last"]), (17, "2026-12-11"))
        self.assertIn("TDCC_LEVEL16_SIGN_CONTRACT_REQUIRED", r["issues"])
        r = native("TDCC", "distribution", json.dumps(rows[:-1]).encode())
        self.assertIn("TDCC_LEVELS_INCOMPLETE", r["issues"])

    def test_ndc_bundle_excludes_missing_end(self):
        data = archive([("series.csv", "年月,領先指標\n2026-10,100\n2026-11,101\n2026-12,-\n")])
        r = inspect("NDC", "business.zip", data, dataset_hint="business")
        self.assertEqual((r["nonempty_cells"], r["first"], r["last"]), (2, "2026-10", "2026-11"))

    def test_x17_pair_and_missing(self):
        def one(role, header, lines):
            body = ("\n".join([",".join(header)] + lines) + "\n").encode("cp950")
            name = f"R12_X17_{role}_2026.1_2026.6.csv"
            return inspect("XQ_MANUAL", name, body, path=f"2026/XQ_MANUAL/{name}")
        line = ",".join(["0001.TW", "20260108", "-99999999"] + ["1"] * 16)
        data = one("DATA", content.finance.XQ_HEADER, [line])
        start = "0001.TW,START,20260101,20260630,,,,,,,R12"
        end = "0001.TW,END,20260101,20260630,20260108,20260108,1,1,1,0,R12"
        run = one("RUN", content.finance.RUN_HEADER, [start, end])
        self.assertTrue(content.compare_x17(data, run)["pair_match"])
        self.assertEqual(data["missing_cells"], 1)
        conflict = one("RUN", content.finance.RUN_HEADER, [start, end.replace(",1,1,1,", ",1,0,0,")])
        self.assertFalse(content.compare_x17(data, conflict)["pair_match"])
        dup = one("DATA", content.finance.XQ_HEADER, [line, line])
        self.assertIn("X17_DUPLICATE_KEY", dup["issues"])
        self.assertFalse(content.compare_x17(dup, run)["pair_match"])

    def test_x33_untrusted_links(self):
        x = content.r12book.X[1:-1]
        book = f'<workbook xmlns="{x}"><sheets/></workbook>'
        rels = '<Relationships><Relationship Id="r1" TargetMode="External"/></Relationships>'
        data = archive([("xl/workbook.xml", book), ("xl/_rels/workbook.xml.rels", rels)])
        r = inspect("XQ_Manual", "book.xlsx", data)
        self.assertEqual(r["status"], "HOLD")
        self.assertIn("BOOK_RELATIONS", r["issues"])
