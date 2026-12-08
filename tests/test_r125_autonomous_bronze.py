from datetime import date
from io import BytesIO
from zipfile import ZipFile
import unittest

from scripts.r11_backer import r125_index as index, r125_reconcile as reconcile, r125_sources as sources


class AutonomousEvidenceTests(unittest.TestCase):
    def test_full_wide_interval_retains_gaps_and_exact_original_slots(self):
        case={"case_id":"a","dataset":index.WIDE,"case_closed":False,
              "query":{"start_date":"2015-03-01","end_date":"2015-03-04","data_id":"2330"}}
        axes={"trading_dates":["2015-03-02","2015-03-03","2015-03-04"],"issuer_intervals":[]}
        old={"actual_start":"2015-03-02","actual_end":"2015-03-02","row_count":1,"query":{}}
        scope, plan=index.wide_plan([case],axes,{index.LONG:[old]})
        self.assertEqual(scope["a"]["calendar_days"],4)
        self.assertEqual(scope["a"]["without_joint_session_witness"],["2015-03-01"])
        self.assertEqual(len(plan),3)
        self.assertIsNone(plan[1]["archive"])
        proof=index.wide_summary(scope,[{"day":"2015-03-02","state":"LONG_EXACT_DAY_DUAL_SHA","presence":{"2330":["foreign"]}}],{})
        self.assertEqual(proof["a"]["state_counts"]["LONG_AUDIT_PENDING"],2)
        self.assertEqual(proof["a"]["state_counts"]["LIVE_LONG_INSTITUTIONAL_ACTIVITY"],1)

    def test_native_full_certificate_requires_separate_denominators(self):
        a=[("1990-04-01","A"),("1990-05-01","A")]
        unknown=reconcile.genuine_full_scope(a,[],[],a,official_closed=True)
        self.assertEqual(unknown["seven_source_research_coverage_rate"],1)
        self.assertIsNone(unknown["b_denominator"])
        self.assertFalse(unknown["native_full_verified"])
        covered=reconcile.genuine_full_scope(a,a,a,[],official_closed=True,provider_closed=True)
        self.assertTrue(covered["native_full_verified"])
        self.assertFalse(reconcile.genuine_full_scope(a,a,a[:1],a[1:],official_closed=True,
                                                       provider_closed=True)["native_full_verified"])

    def test_ndc_month_is_native_publisher_month_not_release_day(self):
        body=BytesIO()
        with ZipFile(body,"w") as z:
            z.writestr("景氣指標與燈號.csv","Date,領先指標綜合指數,同時指標綜合指數,落後指標綜合指數\n199001,1,2,3\n199002,1,2,3\n")
        self.assertEqual(reconcile.ndc_months(body.getvalue()),["1990-01-01","1990-02-01"])

    def test_repair_never_overlaps_the_confirmed_qualification_months(self):
        months=[date(2024+i//12,i%12+1,1).isoformat() for i in range(34)]
        observed={"dataset":sources.BI,"outcome":"PROBE_CONFIRMED"}
        probes=[{"dataset":sources.BI,"expected_keys":[(m,"") for m in months[12:24]]}]
        catalog={sources.BI:{"normal":[{"maximum_days":3653}]}}
        repaired=reconcile.confirms_repair(probes,[observed],months,catalog)
        self.assertEqual([(r["start"],r["end"]) for r in repaired],[("2024-01-01","2024-12-01"),("2026-01-01","2026-09-01")])
        self.assertEqual(reconcile.confirms_repair(probes,[],months,catalog),[])

    def test_same_publisher_url_is_shared_but_each_case_is_kept(self):
        base={"dataset":sources.INTEREST,"case_closed":False,
              "query":{"data_id":"BOC","start_date":"2009-01-01","end_date":"2009-01-02"}}
        plan=sources.plan([base|{"case_id":"a"},base|{"case_id":"b"}],[],{"trading_dates":[],"issuer_intervals":[]})
        bank,= (x for x in plan if "central_BOC" in x["keys"])
        self.assertEqual(bank["cases"],["a","b"])
        self.assertFalse(sources.allowed("https://www.twse.com.tw.attacker.invalid/"))
        self.assertFalse(sources.allowed("http://www.twse.com.tw/"))

    def test_fresh_probe_plan_respects_native_month_roster(self):
        self.assertEqual(reconcile.initial_candidates([],{"known_partitions":{}},{"stock_groups":[]},[],{},[]),[])

    def test_policy_history_boundaries_can_resume_without_query(self):
        common = {"case_closed":False, "dataset":sources.INTEREST}
        rows = [common|{"case_id":"floor", "processing_lane":"E07", "kind":"boundary"},
                common|{"case_id":"policy-window", "processing_lane":"E02", "kind":"empty", "query":{"data_id":"SNB"}},
                common|{"case_id":"unknown-policy", "processing_lane":"E02", "kind":"empty", "query":{"data_id":"unknown"}}]
        results = reconcile.case_ledger(rows,[],{},{},[],{})
        self.assertEqual([x["r125_policy_axis"]["state"] for x in results],
                         ["DATASET_HISTORY_BOUNDARY","BANK_TOOL_IDENTIFIED","POLICY_TOOL_UNRESOLVED"])
        self.assertEqual(results[1]["r125_policy_axis"]["tool"],"POLICY_RATE_WITH_HISTORICAL_REGIME")
        self.assertTrue(all(not x["case_closed"] for x in results))

    def test_inconsistent_prelisting_native_date_is_not_case_closure(self):
        row = {"case_id":"early", "processing_lane":"E07", "case_closed":False, "kind":"boundary",
               "dataset":"TaiwanStockCapitalReductionReferencePrice"}
        evidence = {"dataset":row["dataset"], "credit_to_historical_coverage":False, "replacement_date":None}
        result, = reconcile.case_ledger([row],[],{},{},[],{},{"early":evidence})
        self.assertEqual(result["r125_native_date_anomaly"],evidence)
        self.assertFalse(result["case_closed"])
