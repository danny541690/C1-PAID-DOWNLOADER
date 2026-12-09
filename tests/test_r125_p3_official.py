import json
import unittest

from scripts.r11_backer import r125_p3_contracts as rule, r125_p3_evidence as evidence
from scripts.r11_backer import r125_p3_replay as replay, r125_p3_verify as verify


class P3OfficialTests(unittest.TestCase):
    def test_historical_defects_and_unified_native_keys(self):
        master={"sequence":25,"state":{"terminal_fact":{"remaining":394}}}
        archived=[{"closed":False} for _ in range(591)]
        historic=[{"dataset":rule.FX,"core_and_extended":{rule.CORE:{"C":[]}},
                   "partitions":[{"scope":"P2_INCREMENTAL_WITNESS","sets":{"C":[replay.FX_WITNESS]}}]}]
        result=replay.reproduce(master,archived,historic)
        self.assertEqual((result["old_terminal_remaining"],result["case_ledger_remaining"]),(394,591))
        self.assertTrue(result["in_delta"])
        self.assertFalse(result["in_core"])
        observed,_,_=replay.observed_inputs([], [{"dataset":rule.FX,"keys":[replay.FX_WITNESS]}])
        self.assertEqual(observed[rule.FX],{replay.FX_WITNESS})
        self.assertEqual(rule.era_of(replay.FX_WITNESS),rule.CORE)

    def test_requires_explicit_valid_case_id_and_native_scope(self):
        case={"case_id":"I","scope":{"dataset":rule.FX,"entity":"USD","start":"2026-11-26","end":"2026-11-26","venue":"TWSE"}}
        capture={"dataset":rule.FX,"keys":[replay.FX_WITNESS],"query":{},"receipt_id":"R",
                 "file_id":"F","raw_sha256":"S","scope":"TWSE","case_ids":[]}
        linked,rejected=replay.related_captures([case],[capture])
        self.assertFalse(linked)
        self.assertFalse(rejected)
        linked,rejected=replay.related_captures([case],[capture|{"case_ids":["I","X"]}])
        self.assertEqual(linked["I"][0]["native_keys"],[replay.FX_WITNESS])
        self.assertEqual(rejected[0]["case_id"],"X")
        linked,rejected=replay.related_captures([case],[capture|{"case_ids":["I"],"scope":"TPEx"}])
        self.assertFalse(linked)
        self.assertEqual(rejected[0]["reason"],"NO_EXACT_NATIVE_SCOPE_MATCH")

    def test_provider_roster_can_close_but_capture_does_not_prove_it(self):
        keys=[["2026-11-26","USD"]]
        roster={"role":"PROVIDER_NATIVE_ROSTER","dataset":rule.FX,"frequency":"daily","source":"provider-notice",
                "publication_edition":"v1","native_contract_sha256":"doc","independent_of_capture":True,
                "complete_explicit_roster":True,"keys":keys,"publisher_role":"FINMIND_BACKER_CONTRACT_OR_ROSTER"}
        arguments={"role":"PROVIDER_NATIVE_ROSTER","dataset":rule.FX,"frequency":"daily","keys":keys}
        self.assertTrue(rule.compatible_basis(roster,**arguments))
        self.assertFalse(rule.compatible_basis(roster|{"independent_of_capture":False},**arguments))
        self.assertFalse(rule.compatible_basis(roster|{"frequency":"weekly"},**arguments))
        self.assertEqual(rule.coverage_layers([],keys,keys,[])["B_denominator"],rule.UNKNOWN)
        self.assertEqual(rule.coverage_layers([],keys,keys,[],b_complete=True)["acceptance"]["provider_key_coverage"]["state"],"PASS")

    def test_same_size_different_keys_and_research_substitution(self):
        a,b,c,d=([[name]] for name in "ABCD")
        check=rule.coverage_layers(a,b,c,d,a_complete=True,b_complete=True)
        self.assertEqual(verify.check_sets({"sets":check}),{("C",)})
        self.assertEqual(check["B_missing_from_C"],[("B",)])
        alternate=rule.coverage_layers(a,b,c,a,a_complete=True,b_complete=True)
        self.assertEqual(alternate["acceptance"]["publisher_key_coverage"]["state"],"PASS")
        self.assertEqual(alternate["acceptance"]["provider_key_coverage"]["state"],"FAIL")
        checked=replay.finite_delta([{"dataset":"approved","partitions":[{"scope":"x","sets":check}]}])
        self.assertEqual(checked["distinct_confirmed_missing_keys"],1)
        self.assertEqual(checked["actual"]["new_backer_http"],0)
        self.assertFalse(checked["budget"]["prior_phase_budget_reused"])

    def test_raw_native_frequency_and_retain_earlier_observation(self):
        raw={"dataset":rule.MONTHLY_BI,"request_id":"r","receipt_id":"c","file_id":"f",
             "files":[{"params":{"start_date":"1982-01-01","end_date":"1990-01-01"},"raw_sha":"sha","packed_sha":"packed"}]}
        data=[{"date":"1982-01-01"},{"date":"1982-02-01"}]
        contract={"primary_key":["date"],"provider_documented_floor":"1990-01-01","frequency":["monthly"]}
        seen=evidence.normalized_provider_raw(raw,data,contract)
        self.assertEqual(seen["keys"],[("1982-01-01",),("1982-02-01",)])
        self.assertEqual({rule.era_of(key) for key in seen["keys"]},{rule.EXTENSION})
        with self.assertRaisesRegex(ValueError,"QUERY_RANGE"):
            evidence.normalized_provider_raw(raw,[{"date":"1981-01-01"}],contract)

    def test_daily_publisher_success_requires_date_schema_and_roster(self):
        day="2023-06-17"
        actual={"stat":"OK","date":"20230617","selectType":"ALLBUT0999",
                "fields":["證券代號","證券名稱","買賣股數"],"data":[["1234","name",0]],"total":1}
        self.assertEqual(evidence.native_institutional(json.dumps(actual),"TWSE",day),{"1234"})
        for bad in (b"<html>200 Error</html>",json.dumps(actual|{"total":2}),json.dumps(actual|{"date":"20230618"}),
                    json.dumps(actual|{"data":[],"total":0}),json.dumps(actual|{"nextPage":2})):
            self.assertIsNone(evidence.native_institutional(bad,"TWSE",day))

    def test_claim_of_cbdas_zero_without_licensed_file_fails(self):
        proof={"parser":"TPEx_CBDAS002_DAILY_NATIVE","published_product":"CBDAS002","effective_day":"2024-01-02",
               "licensed_distribution_verified":True,"schema_validated":True,"explicit_zero_record_marker":True,"row_count":0,
               "raw_sha256":"abc","original_ref":"file"}
        self.assertTrue(evidence.explicit_cbdas_empty(proof,"2024-01-02"))
        self.assertFalse(evidence.explicit_cbdas_empty(proof,"2024-01-03"))
        self.assertFalse(evidence.explicit_cbdas_empty(proof|{"original_ref":None},"2024-01-02"))
        self.assertFalse(evidence.explicit_cbdas_empty({"status":200,"row_count":0},"2024-01-02"))

    def test_product_and_session_are_native_dimensions(self):
        y=["2024-01-01","202401"]
        k=rule.normalize_scoped("TaiwanFuturesFinalSettlementPrice",[y],"TX")
        w=rule.normalize_scoped("TaiwanFuturesFinalSettlementPrice",[y],"MTX")
        self.assertFalse(k & w)
        self.assertNotEqual(rule.native_tuple({"date":"2024-01-01","dealer_code":"C","futures_id":"X","is_after_hour":0},
                                             rule.OVERRIDES[rule.DEALER]),
                            rule.native_tuple({"date":"2024-01-01","dealer_code":"C","futures_id":"X","is_after_hour":1},
                                             rule.OVERRIDES[rule.DEALER]))

    def test_pit_and_values_have_independent_proof(self):
        row={("k",):{"cash":"2.0"}}
        self.assertEqual(rule.compare_values(row,row,("cash",),left_revision="r",right_revision="r",left_units={},
                                             right_units={})["state"],rule.UNKNOWN)
        self.assertEqual(rule.compare_values(row,row,("cash",),left_revision="r",right_revision="r",left_units={"cash":"unit"},
                                             right_units={"cash":"unit"})["state"],"PASS")
        self.assertEqual(rule.certify_pit([],as_of=None)["state"],rule.UNKNOWN)
        revisions=[{"original_ref":"sha","revision_id":"r","history_complete_for_cutoff":True,"published_at":"2026-12-02T12:00:00+08:00"}]
        self.assertEqual(rule.certify_pit(revisions,as_of="2026-12-01T00:00:00+08:00")["state"],"FAIL")
        self.assertEqual(rule.certify_pit(revisions,as_of="2026-12-03T00:00:00+08:00")["state"],"PASS")

    def test_one_input_manifest_for_artifacts_and_scope(self):
        i=rule.stamp({"inputs":"pinned-receipts"},"M26-001")
        j=rule.stamp({"inputs":"different"},"M26-001")
        self.assertNotEqual(i,j)
        self.assertEqual(rule.identity_item(i,{"remaining":591})["identity"],i)
