"""Synthetic independent request fixtures. Never contact the network."""
from copy import deepcopy
import datetime as dt
import json
import unittest

if __package__:
    from . import official, reference
else:
    import official
    import reference


def sample(source):
    tasks, _ = official.plan("2026-12-17", dt.datetime(2026, 12, 17, 23))
    task = next(t for t in tasks if t["provider"] == source and t["dataset"] in ("prices", "prices_indices"))
    twse = source == "TWSE"
    fields = (["證券代號", "開盤價", "最高價", "最低價", "收盤價", "成交股數"] if twse else
              ["代號", "開盤", "最高", "最低", "收盤", "成交股數"])
    table = dict(title="115年12月17日 每日收盤行情" if twse else "上櫃股票行情", fields=fields, data=[
        ["0002", "--", "--", "--", "--", "0"],
        ["0001", "11.0", "13", "10", "12", "1,230"]], totalCount=2)
    blob = json.dumps(dict(date="20261217", stat="ok", tables=[table])).encode()
    response = dict(independent_fetch=True, status=200, request_url=task["request_url"], observed_at="fixture",
                    complete=True, body=blob)
    raw = []
    for i in (1, 2):
        name = ("TSE:" if twse else "OTC:") + f"{i:04d}"
        values = {"VOLUME": ["1230" if i == 1 else "0", "SHARE"]}
        if i == 1:
            for k, v in dict(OPEN=11, HIGH=13, LOW=10, CLOSE=12).items():
                values[k] = [str(v), "NATIVE_PER_SHARE"]
        raw.append(["", 0, i, "20261217", name, values])
    saved = dict(status="PARTIAL_CANDIDATE", raw=raw, raw_rows=2,
                 bronze=[dict(provider=source, dataset_hint=task["dataset"], revision="a"*64)],
                 silver=[[i] + r[3:] for i, r in enumerate(raw)])
    return task, response, saved


class ReferenceTest(unittest.TestCase):
    def test_prices(self):
        for p in ("TWSE", "TPEx"):
            t, r, s = sample(p)
            result = reference.verify(t, r, s)
            self.assertEqual(result["status"], "ACCEPTED")
            self.assertEqual(result["meta"]["reference_facts"], 6)
            self.assertEqual(result["meta"]["missing_ohlc_rows"], 1)
            self.assertEqual(reference.verify(t, dict(r, independent_fetch=False), s)["status"], "HOLD")

    def test_value_and_unit_are_not_self_certifying(self):
        for bad in (["14", "NATIVE_PER_SHARE"], ["12", "TWD"]):
            t, r, s = sample("TWSE")
            s["raw"][0][-1]["CLOSE"] = bad
            self.assertEqual(s["silver"][0][-1]["CLOSE"], bad)
            self.assertEqual(reference.verify(t, r, s)["reason"], "REFERENCE_VALUE_OR_UNIT_DIFFERENCE")

    def test_missing_key_bad_period_and_duplicate(self):
        t, r, s = sample("TPEx")
        changed = deepcopy(s)
        changed["raw"][0][4] = changed["silver"][0][2] = "OTC:0003"
        self.assertEqual(reference.verify(t, r, changed)["reason"], "REFERENCE_KEY_DIFFERENCE")
        for old, new in ((b"20261217", b"20261216"), (b"0001", b"0002"), (b"1,230", b"1.2")):
            self.assertEqual(reference.verify(t, dict(r, body=r["body"].replace(old, new)), s)["status"], "HOLD")


if __name__ == "__main__":
    unittest.main()
