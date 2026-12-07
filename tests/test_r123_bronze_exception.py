import unittest
import json

from scripts.r11_backer import r123_requests as requests, r123_runtime as runtime, r123_scope as scope
from scripts.r11_backer import r123_supplemental as supplemental


class BronzeExceptionTests(unittest.TestCase):
    def test_monthly_lending_record_confirms_no_trade_without_replay(self):
        row = {"case_id": "historical-lending", "dataset": scope.LENDING, "kind": "empty", "query": {
            "start_date": "2003-09-04", "end_date": "2003-09-04"}}
        published = {"lending": {"2003-09": {"complete": True, "source_key": "TWSE", "days": {"2003-09-03": 1}}}}
        decision = scope.empty_decision(row, published, {}, {}, {})
        self.assertEqual(decision["r123_state"], "OFFICIAL_NO_LENDING_TRANSACTION")
        self.assertTrue(decision["case_closed"])

    def test_issuer_episodes_keep_distinct_ids_but_share_a_group(self):
        old = {"case_id": "missing-empty", "kind": "empty", "dataset": "TaiwanStockPrice",
               "query": {"data_id": "5301", "start_date": "1997-01-01", "end_date": "1997-01-31"}}
        stock = {"case_id": "missing-month", "kind": "stock", "dataset": "TaiwanStockPrice",
                 "scope": "5301", "observation_month": "1997-01"}
        self.assertNotEqual(old["case_id"], stock["case_id"])
        self.assertEqual(scope.group_id(old), scope.group_id(stock))
        self.assertNotEqual(scope.group_id(stock | {"scope": "5302"}), scope.group_id(stock))

    def test_settlement_windows_do_not_refetch_the_existing_native_day(self):
        full = [["2016-01-06", "201601W1"], ["2016-01-13", "201601W2"], ["2016-01-20", "201601"]]
        public = {"settlement": {name: {"keys": full, "source_key": product} for name, product in scope.SETTLEMENT.items()},
                  "previous_settlement_receipts": {name: [{"keys": [["2016-01-13", product, "201601W2"]]}]
                                                   for name, product in scope.SETTLEMENT.items()}}
        plan = requests.settlements(public)
        self.assertEqual(len(plan), 4)
        self.assertTrue(all(not win["start"] <= "2016-01-13" <= win["end"] for win in plan))
        self.assertEqual({x["symbol"] for x in plan}, {"TX", "TXO"})

    def test_qualification_holds_only_its_affected_product(self):
        plan = [{"dataset": ds, "phase": "repair"} for ds in (scope.FUTURES, scope.OPTIONS, scope.LENDING)]
        proof = [{"dataset": scope.FUTURES, "phase": "probe", "outcome": "PROBE_CONFIRMED"},
                 {"dataset": scope.OPTIONS, "phase": "probe", "outcome": "CAPTURED_WITH_PROVIDER_COVERAGE_GAP"}]
        self.assertEqual([x["dataset"] for x in requests.repair_ready(plan, proof)], [scope.FUTURES, scope.LENDING])

    def test_weight_closure_requires_market_capture_for_each_observed_date(self):
        row = {"case_id": "weight", "r123_state": "WEIGHT_RANGE_QUERY_REQUIRES_PROVIDER_CHECK", "case_closed": False,
               "evidence": {}, "query": {"start_date": "2026-11-01", "end_date": "2026-11-27"}}
        days = ["2026-11-25", "2026-11-27"]
        probe = {"dataset": scope.WEIGHTS, "outcome": "PROBE_CONFIRMED", "case_ids": ["weight"],
                 "truth_keys": [], "new_actual_days": days}
        fixed = probe | {"outcome": "BRONZE_COVERAGE_CONFIRMED", "truth_keys": [(days[0], "")]}
        self.assertFalse(runtime.reconcile_cases([row], [probe, fixed])[0]["case_closed"])
        final = fixed | {"truth_keys": [(day, "") for day in days]}
        self.assertTrue(runtime.reconcile_cases([row], [probe, final])[0]["case_closed"])

    def test_checkpoint_keeps_confirmed_and_uncertain_attempts_distinct(self):
        events = [{"source_disposition": "HTTP_ATTEMPT", "unconfirmed": False},
                  {"source_disposition": "HTTP_ATTEMPT", "unconfirmed": True},
                  {"source_disposition": "PERMIT_NOT_SENT", "unconfirmed": False}]
        record = {"sequence": 7, "state": {"events": events, "tasks": {"a": {"status": "READY"}}}}
        progress = runtime.batch_progress("QUALIFICATION_0", "drive", record)
        self.assertEqual((progress["actual_http"], progress["uncertain_attempts"], progress["journal_events"]), (1, 1, 3))
        self.assertEqual(progress["states"], {"READY": 1})

    def test_official_fee_dash_is_distinct_from_volume_with_missing_rate(self):
        raw = {"stat": "OK", "fields": ["券差日期", "證券代號"], "data": [
            ["104/07/24", "-", "-", "-", "-"], ["104/07/27", "0061 ", "元大寶滬深 ", "7,000", "-"]]}
        days = supplemental.monthly_fee_table(json.dumps(raw).encode(), "2015-07")
        self.assertEqual(days["2015-07-24"], [["-", "-", "-", "-"]])
        self.assertEqual(days["2015-07-27"], [["0061", "元大寶滬深", "7,000", "-"]])
        raw["hasMore"] = True
        with self.assertRaisesRegex(ValueError, "R123_BFIF8U_COMPLETE_TABLE"):
            supplemental.monthly_fee_table(json.dumps(raw).encode(), "2015-07")

    def test_principal_settlement_evidence_does_not_close_broader_request(self):
        row = {"dataset":scope.OPTIONS, "r123_state":"SETTLEMENT_QUERY_SCOPE_CORRECTION_REQUIRED",
               "query":{"start_date":"2026-01-01","end_date":"2026-01-31"},"case_closed":False}
        accepted = {scope.OPTIONS: {"unresolved_official_keys": [], "scope_product":"TXO"}}
        proof = {"settlement": {scope.OPTIONS: {"keys":[["2026-01-21","202601"]]}}}
        supplemental.settlement_cases([row], accepted, proof)
        self.assertEqual(row["r123_state"],"SETTLEMENT_PRIMARY_VERIFIED_BROADER_PRODUCT_PENDING")
        self.assertFalse(row["case_closed"])
