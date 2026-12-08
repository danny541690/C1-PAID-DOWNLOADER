import unittest
from unittest.mock import patch

from scripts.r11_backer import r125_index, r125_p2, r125_p2_replay as replay, r125_p2_rules as rules, rc_pipeline
from scripts.r11_backer.integration_pilot import digest, encode


class BronzeP2EvidenceTests(unittest.TestCase):
    def test_40_days_crossing_three_months_are_all_listed(self):
        scope = rules.Scope(rules.WIDE,"2330","TWSE","2024-01-31","2024-03-10","INSTITUTIONAL_NATIVE_PUBLICATION")
        self.assertEqual([q["month"] for q in rules.obligations(scope,"one",["TWSE"])],["2024-01","2024-02","2024-03"])
        self.assertEqual(rules.obligations(scope,"one",["TWSE"])[1]["scope"]["end"],"2024-02-29")

    def test_boundary_and_shared_calendar_use_no_invented_query(self):
        cal = {"case_id":"calendar","kind":"calendar","case_closed":False,"group_id":"example","range_before":"1999-01-05"}
        _,scope=rules.typed_case(cal)
        self.assertEqual(scope.dataset,rules.CALENDAR)
        self.assertIsNone(scope.start)
        self.assertEqual(rules.adjudicate(cal,{"case_sources":{},"wide":{}})["state"],"SCOPE_UNKNOWN")
        self.assertEqual(rules.typed_case(cal|{"dataset":"InterestRate","kind":"boundary"})[1].meaning,"HISTORICAL_BOUNDARY")

    def test_complete_negative_requires_exact_scope_and_parsed_witness(self):
        scope=rules.Scope(rules.WIDE,"2330","TWSE","2024-01-03","2024-01-03","INSTITUTIONAL_NATIVE_PUBLICATION")
        common={"effect":"COMPLETE_NEGATIVE","original_ref":"file-id","upstream":"TWSE","release_version":"raw-2024-01-03",
                "raw_sha256":"a"*64,"scope":vars(scope),"valid_from":"2024-01-03","valid_through":"2024-01-03",
                "explicit_scope":True,"complete":True,"negative_predicate":"COMPLETE_PUBLISHER_ROSTER_NO_ACTIVITY"}
        self.assertTrue(rules.valid_source(common,scope,effect="COMPLETE_NEGATIVE"))
        self.assertFalse(rules.valid_source(common|{"scope":vars(scope)|{"entity":"2412"}},scope,effect="COMPLETE_NEGATIVE"))
        self.assertFalse(rules.valid_source(common|{"negative_predicate":"HTTP_200"},scope,effect="COMPLETE_NEGATIVE"))
        self.assertEqual(rules.distinct_publishers([common,common|{"original_ref":"mirror"}]),{"TWSE"})

    def test_unknown_day_reopens_wide_and_explicit_closure_can_pass(self):
        row={"case_id":"wide","group_id":"group","kind":"empty","dataset":rules.WIDE,"case_closed":True,
             "query":{"data_id":"3536","start_date":"2024-01-05","end_date":"2024-01-07"}}
        wide={"known_markets":["TWSE"],"days_by_state":{"LONG_EXACT_DAY_DUAL_SHA":["2024-01-05"],"TWSE_OFFICIAL_NO_MATCH_PUBLISHED":["2024-01-05"]}}
        shared={"wide":{"wide":wide},"case_sources":{},"issuer_venue_days":{"3536":{"2024-01-05":["TWSE"]}},
                "full_institutional_days":{"TWSE":["2024-01-05"]}}
        self.assertEqual(rules.adjudicate(row,shared)["transition"],"REOPENED")
        confirmed=rules.adjudicate(row,shared|{"closed_days":{"TWSE":["2024-01-06","2024-01-07"]}})
        self.assertEqual(confirmed["transition"],"MAINTAINED")
        self.assertEqual(confirmed["witness"]["daily_counts"],{"TRADING":1,"NON_TRADING":2})

    def test_non_wide_boundaries_can_close_with_scoped_evidence(self):
        row={"case_id":"oil","group_id":"group","kind":"boundary","dataset":"CrudeOilPrices","processing_lane":"E06","case_closed":False}
        decision=rules.adjudicate(row,{"wide":{},"case_sources":{"oil":{"proof_state":"EXACT_AUTHORIZED_UNIVERSE"}}})
        self.assertEqual(decision["transition"],"NEWLY_CLOSED")

    def test_coverage_diff_compares_actual_keys_and_unknown_denominator(self):
        result=rules.coverage_set([("2024-01-01",)],[("2024-01-01",)],[("2024-01-02",)],[('2024-01-01',)],a_complete=True)
        self.assertEqual(result["A_denominator"],1)
        self.assertEqual(result["B_denominator"],"UNKNOWN")
        self.assertEqual(result["B_missing_from_C"],[("2024-01-01",)])
        self.assertEqual(result["A_missing_from_research"],[])

    def test_candidate_roster_over_twenty_is_scanned(self):
        x={"query_start":"2026-11-26","query_end":"2026-11-27","query":{"end_date":"2026-11-27"}}
        with patch.object(r125_index,"read_native",return_value=[{"date":"2026-11-26"}]) as reader:
            r=r125_index.suspicious(None,{rules.FX:[x]*21})[rules.FX]
        self.assertEqual((reader.call_count,r["eligible"],r["scanned"],r["remaining"]),(21,21,21,0))
        self.assertEqual(r["observations"][0]["query_shape"],"MULTIDAY_RETURNED_START_ONLY")
        self.assertEqual(r125_index.query_shape(x,["2026-11-26"],mode="EVENT_RANGE"),"SPARSE_EVENT_RANGE")
        self.assertEqual(r125_index.query_shape(x|{"query_end":"2026-11-26"},["2026-11-26"]),"LEGAL_SINGLE_DAY")

    def test_finite_contract_planner_has_no_empty_resend_or_double_allocation(self):
        q={"dataset":rules.FX,"start_date":"2026-11-26","end_date":"2026-11-26"}
        candidate={"dataset":rules.FX,"parameters":q,"symbol":None,"start":"2026-11-26","end":"2026-11-26",
                   "mode":"MARKET_DAY","source_ref":{"sha256":"1"},"seed_ref":{"raw_sha":"2"},
                   "expected_keys":[("2026-11-26","USD")],"contract":{"mode":"day"}}
        report=replay.contract_windows([candidate,candidate],[],{},3)
        self.assertEqual([x["admission"] for x in report],["DISPATCHABLE"])
        self.assertEqual(replay.contract_windows([candidate],[],{"empty_parameter_hashes":[digest(encode(q))]},3)[0]["admission"],
                         "REUSE_EXACT_EMPTY_NO_NEW_PROVIDER_EVIDENCE")

    def test_bounded_retry_never_starts_a_fourth_http(self):
        item={"task_id":"a","request_id":"r"}
        task={"pending":{"attempt":3,"grant_id":"g","id":"drive","run":10}}
        outcome={"event":"HTTP_ATTEMPT","retryable":True,"message":"HTTP_503"}
        with patch.object(rc_pipeline.rb,"add_history",return_value={"pending":task["pending"]}):
            terminal=rc_pipeline.after_failure(item,task,outcome,10,attempt_limit=3)
        self.assertEqual(terminal["status"],"REPAIR")
        self.assertEqual(terminal["rc_errors"][0]["attempt"],3)

    def test_p2_write_uses_immutable_exact_size_reader(self):
        phase=r125_p2.Control.__new__(r125_p2.Control)
        phase.drive=object()
        phase.outputs="private_outputs"
        obj={"native_keys":[["2023-09-28","2330"]]}
        with patch.object(r125_p2.old,"immutable",return_value={"id":"saved"}) as persist:
            self.assertEqual(phase.save("B11.json",obj),{"id":"saved"})
        persist.assert_called_once_with(phase.drive,"private_outputs","B11.json",encode(obj),"application/json")
