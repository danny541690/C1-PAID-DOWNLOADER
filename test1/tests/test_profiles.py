"""No private input required. All fixtures are synthetic."""
import io
import json
from pathlib import Path
import tempfile
import unittest

from jarvis import profiles as p


def encode(o):
    return json.dumps(o).encode("utf-8")


class ProfilesTest(unittest.TestCase):
    def test_taifex_only_last_empty_may_be_trimmed(self):
        h = ["交易日期", "契約", "到期月份(週別)", "交易時段"] + [str(i) for i in range(15)]
        r = ["2026/12/22", "TX", "202701", "一般"] + ["1"] * 15
        rows = [h, r + [""], r + ["99"], r[:3] + ["盤後"] + r[4:]]
        out = p.taifex("\n".join(",".join(row) for row in rows).encode("cp950"))
        self.assertEqual((out["valid_width_rows"], out["trailing_empty_trimmed"], out["rejected"]), (2, 1, 1))
        self.assertEqual(out["duplicate_keys"], 0)

    def test_tdcc_hypotheses_do_not_certify(self):
        rows = [{"證券代號": "0012", "\ufeff資料日期": "20261218", "持股分級": str(i),
                 "人數": "1" if i < 17 else "15", "股數": "100" if i < 17 else "1400"}
                for i in range(1, 18)]
        out = p.tdcc(encode(rows))
        self.assertEqual(out["bom_rows"], 17)
        self.assertEqual(out["additive_mismatches"], 1)
        self.assertEqual(out["observed_people_1_15_shares_1_15_minus16_mismatches"], 0)
        self.assertTrue(out["review"])
        self.assertEqual(p.tdcc(encode(rows[:-1]))["not_complete_17"], 1)

    def test_mops_printed_date_is_not_publication(self):
        html = "<b>115年11月份營業收入統計表</b><p>出表日期：115/12/17</p>單位：千元"
        out = p.mops(html.encode("cp950"))
        self.assertEqual(out["observation_month"], "2026-11")
        self.assertEqual(out["printed_date"], "2026-12-17")
        self.assertIsNone(out["first_publication"])
        self.assertFalse(out["pit_ready"])
        with self.assertRaises(ValueError):
            p.mops(html.replace("千元", "萬元").encode())

    def test_ndc_three_flags_and_missing_are_separate(self):
        doc = dict(month="2026-08", pit_verified=False, numeric_verified=True, coverage_certified=True,
                   tables=[{"cells": [{"status": "VALUE_PRESENT"}, {"status": "SOURCE_MISSING_VALUE"}]}])
        out = p.ndc(encode(doc))
        self.assertTrue(out["review"])
        self.assertEqual(out["cells"], 2)
        doc["pit_verified"] = "false"
        with self.assertRaises(ValueError):
            p.ndc(encode(doc))

    def test_backer_duplication(self):
        r = {"date": "2026-12-22", "stock_id": "0012", "close": 30, "Trading_Volume": 2500}
        out = p.backer(encode({"status": 200, "msg": "success", "data": [r, r]}))
        self.assertEqual(out["duplicate_keys"], 1)
        self.assertTrue(out["review"])

    def test_workbook_overview_not_history(self):
        try:
            import openpyxl
        except ImportError:
            self.skipTest("openpyxl is optional except for the workbook profile")
        wb = openpyxl.Workbook()
        sheet = wb.active
        sheet.title = "總覽"
        sheet.append(["", "代號", "", "", "", "", "筆數"])
        sheet.append(["", "P10", "", "", "", "", 0])
        sheet.append(["", "S01", "", "", "", "", 2])
        out = io.BytesIO()
        wb.save(out)
        wb.close()
        result = p.workbook(out.getvalue())
        self.assertEqual(result["scope"], "OVERVIEW_ONLY")
        self.assertEqual(result["zero"], ["P10"])
        self.assertEqual(result["one_or_two"], {"S01": 2})

    def test_one_bad_source_does_not_crash_remaining_files(self):
        with tempfile.TemporaryDirectory() as name:
            (Path(name) / "fut22.csv").write_bytes(b"wrong")
            (Path(name) / "mops11.html").write_text("115年11月份營業收入統計表 出表日期：115/12/17 單位：千元", encoding="utf-8")
            report = p.inspect_folder(name)
        self.assertFalse(report["production_release"])
        self.assertEqual(report["files"]["fut22.csv"]["status"], "HOLD")
        self.assertEqual(report["files"]["mops11.html"]["status"], "REVIEW")


if __name__ == "__main__":
    unittest.main()
