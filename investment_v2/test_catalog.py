"""Offline catalog reconciliation. No paid calls and no CP files required."""
from collections import Counter
from copy import deepcopy
import unittest
from unittest.mock import patch

if __package__:
    from . import catalog
else:
    import catalog


def fixture():
    entries = {}
    for dataset, (_, mode, _) in catalog.FM.items():
        if dataset in catalog.finmind.FIELDS:
            continue
        spec = dict(provider="FinMind_Backer", dataset=dataset)
        code = "ROUTE_OR_NATIVE_EVIDENCE_REQUIRED"
        if mode == "ENTITY_RANGE":
            spec.update(entity="UNBOUND", api_mode=mode)
            code = "DATED_COHORT_OR_PROVEN_GAP_REQUIRED"
        entries[dataset] = dict(spec=spec, code=code)
    return dict(catalog=entries)


class BackerCatalogTests(unittest.TestCase):
    def test_exact_scope_read_only(self):
        state = fixture()
        before = deepcopy(state)
        with patch("http.client.HTTPSConnection", side_effect=AssertionError), \
                patch("bronze_daily.catalog.request", side_effect=AssertionError):
            rows = catalog.coverage(state)
        self.assertEqual(state, before)
        self.assertEqual(len(rows), 63)
        self.assertEqual(len(catalog.finmind.FIELDS), 7)
        self.assertEqual({r["dataset"] for r in rows}, set(catalog.FM)-set(catalog.finmind.FIELDS))
        self.assertTrue(all(set(r) == {"provider", "dataset", "code"} and r["provider"] == "FinMind_Backer"
                            and r["code"].startswith("HOLD_") for r in rows))
        counts = Counter(catalog.FM[r["dataset"]][1] for r in rows)
        self.assertEqual(counts, {"MARKET_DAY":18, "ENTITY_RANGE":15, "EVENT_RANGE":12,
                                  "SERIES_RANGE":9, "SNAPSHOT":8, "MARKET_RANGE":1})
        self.assertEqual(sum("FILING" in r["code"] for r in rows), 4)
        self.assertEqual(sum("PERIOD_DECODER" in r["code"] for r in rows), 2)

    def test_missing_catalog_never_reduces_scope(self):
        for state in [None, {}, {"catalog":[]}, {"catalog":{"corrupt":None}}]:
            rows = catalog.coverage(state)
            self.assertEqual(len(rows), 63)
            self.assertTrue(all(r["code"] == "HOLD_BACKER_CP_BINDING_MISSING" for r in rows))

    def test_do_not_trust_foreign_keys_or_unproven_changes(self):
        state = fixture()
        entries = state["catalog"]
        entries["duplicate"] = entries["TaiwanStockPriceLimit"]
        entries["TaiwanStockTradingDate"]["code"] = "ACCEPTED"
        entries["TaiwanStockWeekPrice"]["spec"]["api_mode"] = "MARKET_DAY"
        entries["x"] = dict(spec=dict(provider="FinMind_Backer",dataset="LOCAL_TEST",url="LOCAL_TEST"))
        entries["y"] = dict(spec=dict(provider="FinMind_Free",dataset="TaiwanStockHoldingSharesPer"))
        result = {r["dataset"]:r["code"] for r in catalog.coverage(state)}
        self.assertEqual(len(result), 63)
        self.assertNotIn("LOCAL_TEST", repr(result))
        self.assertEqual(result["TaiwanStockPriceLimit"], "HOLD_BACKER_CP_BINDING_CONFLICT")
        self.assertEqual(result["TaiwanStockTradingDate"], "HOLD_BACKER_CP_BINDING_REVIEW")
        self.assertEqual(result["TaiwanStockWeekPrice"], "HOLD_BACKER_CP_BINDING_REVIEW")
        self.assertEqual(result["TaiwanStockHoldingSharesPer"], "HOLD_ENTITY_RANGE_DATED_COHORT_REQUIRED")


if __name__ == "__main__":
    unittest.main()
