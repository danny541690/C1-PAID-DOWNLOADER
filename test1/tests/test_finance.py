"""Synthetic regression checks. Fixtures never count as market acceptance."""
import csv
import json
from pathlib import Path
import tempfile
import unittest

from jarvis.finance import process, XQ_HEADER, RUN_HEADER

DAY = "20261215"


class FinancePilotTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.temp = Path(folder.name)
        self.files = {s: str(self.temp / (s + ".input"))
                      for s in ("twse", "tpex", "xq_data", "xq_run")}
        self.prices("twse", [["0012", "20.5", "10,000"]])
        self.prices("tpex", [["0034", "18", "5,000"]])
        self.data = [["0012.TW", DAY, "1.5", "2"] + ["0"] * 15,
                     ["0034.TW", DAY, "2", "1"] + ["0"] * 15]
        self.data[0][9] = "-3.2"
        self.run_rows = []
        for code in ("0012.TW", "0034.TW"):
            self.run_rows.extend([
                [code, "START", DAY, DAY, "", "", 0, 0, 0, 0, "R12"],
                [code, "END", DAY, DAY, DAY, DAY, 1, 0, 0, 0, "R12"]])
        self.write_batch()

    def prices(self, source, data, date=DAY):
        fields = ["證券代號", "收盤價", "成交股數"] if source == "twse" else ["代號", "收盤 ", " 成交股數 "]
        table = {"title": "每日收盤行情", "fields": fields, "data": data}
        doc = {"date": date, "stat": "OK", "tables": [{"title": "其他表"}, table]}
        Path(self.files[source]).write_text(json.dumps(doc), encoding="utf-8")

    def write_batch(self):
        for key, header, rows in [("xq_run", RUN_HEADER, self.run_rows), ("xq_data", XQ_HEADER, self.data)]:
            with open(self.files[key], "w", encoding="cp950", newline="") as stream:
                csv.writer(stream).writerows([header] + rows)

    def execute(self, name="partition"):
        out = self.temp / name
        out.mkdir(exist_ok=True)
        counters = process(self.files, DAY, str(out))
        views = {file.stem: [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines()]
                 for file in out.glob("*.jsonl")}
        for key in ("raw", "silver", "gold", "issues"):
            self.assertEqual(counters[key], len(views[key]))
        return counters, views

    def test_link_formula_and_trace(self):
        stats, v = self.execute()
        self.assertEqual((stats["joint_rows"], stats["issues"], stats["pit_rows"]), (2, 0, 0))
        self.assertEqual([r["market"] for r in v["silver"]], ["TSE", "OTC"])
        self.assertEqual(v["silver"][0]["values"]["X08"], "-3.2")
        self.assertEqual(v["gold"][0]["symbol"], "0012")
        self.assertEqual(v["gold"][0]["net_lots"], "-0.5")
        self.assertEqual(v["gold"][0]["net_volume_ratio"], "-0.050000000000")
        self.assertTrue(all(not r["pit_ready"] for r in v["gold"] + v["silver"]))
        parents = set(stats["input_hashes"].values())
        for layer in ("raw", "silver", "gold"):
            for r in v[layer]:
                self.assertLessEqual(set(r["parents"]), parents)
            parents = {r["id"] for r in v[layer]}

    def test_missing_cost_does_not_block_net(self):
        self.data[0][6] = "-99999999.000"
        self.run_rows[1][7:9] = [1, 1]
        self.write_batch()
        stats, v = self.execute()
        self.assertIsNone(v["silver"][0]["values"]["X05"])
        self.assertEqual(stats["gold"], 2)
        self.assertIn("FIELD_GAP", stats["issue_counts"])

    def test_missing_buy_is_not_zero(self):
        self.data[0][2] = "-99999999"
        self.run_rows[1][7:9] = [1, 1]
        self.write_batch()
        stats, v = self.execute()
        self.assertEqual([r["symbol"] for r in v["gold"]], ["0034"])
        self.assertEqual(stats["silver"], 2)

    def test_duplicate_data_quarantines_only_bad_symbol(self):
        self.data.append(self.data[0])
        self.write_batch()
        stats, v = self.execute()
        self.assertIn("DUPLICATE_OR_DATE", stats["issue_counts"])
        self.assertEqual([r["symbol"] for r in v["gold"]], ["0034"])

    def test_missing_run_never_admitted(self):
        del self.run_rows[1]
        self.write_batch()
        stats, v = self.execute()
        self.assertEqual(stats["issue_counts"]["RUN_MISMATCH_OR_WRONG_DAY"], 1)
        self.assertEqual([r["symbol"] for r in v["gold"]], ["0034"])

    def test_no_double_counting_across_markets(self):
        self.prices("tpex", [["0012", "20.5", "10,000"], ["0034", "18", "5,000"]])
        stats, v = self.execute()
        self.assertEqual(stats["issue_counts"]["AMBIGUOUS_MARKET"], 1)
        self.assertEqual([r["symbol"] for r in v["gold"]], ["0034"])

    def test_date_conflict_does_not_affect_other_market(self):
        self.prices("twse", [["0012", "20.5", "10,000"]], "20261216")
        stats, v = self.execute()
        self.assertIn("MARKET_INVALID", stats["issue_counts"])
        self.assertEqual([r["symbol"] for r in v["gold"]], ["0034"])

    def test_zero_denominator_and_invalid_commas(self):
        self.prices("twse", [["0012", "--", "0"]])
        self.prices("tpex", [["0034", "18", "5,00"]])
        stats, v = self.execute()
        self.assertEqual(stats["ratio_rows"], 0)
        self.assertEqual(stats["net_rows"], 2)
        self.assertEqual(v["silver"][1]["null_reasons"]["P05"], "FORMAT")
        self.assertTrue(all(r["net_volume_ratio"] is None for r in v["gold"]))

    def test_replay_deterministic_and_no_overwrite(self):
        a = self.execute()
        self.assertEqual(a, self.execute("new"))
        with self.assertRaises(FileExistsError):
            self.execute()


if __name__ == "__main__":
    unittest.main()
