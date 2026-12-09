"""Regression tests for the Bronze-only execution path."""
from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts.r11_backer import r125_current as current
from scripts.r11_backer import r125_p5_bronze as cli
from scripts.r11_backer import r125_p5_bronze_evidence as adapters
from scripts.r11_backer import r125_p5_campaign as campaign
from scripts.r11_backer import r125_p5_evidence as evidence
from scripts.r11_backer import r125_p5_raw as raw
from scripts.r11_backer import r125_p5_rules as rules

from test_r125_p5 import case, recipe, typed


class TestBronze(TestCase):
    def test_stock_without_a_legacy_receipt_still_replays_its_official_scope(self):
        scope = case() | {"dataset":"TaiwanStockPrice","entity":"5302","venue_platform":"TPEx",
                          "target_start":"1994-08-01","target_end":"1994-08-31",
                          "original_claim":{"evidence":{"receipt_witness":None}}}
        proofs = [{"revision_id":"version","value":{"issuer":"5302","month":"1994-08",
                                                       "positive_dates":["1994-08-01"]}}]
        result = cli.stock_evidence(None,{"scope":scope},proofs,{}, {})
        self.assertEqual(result["missing_keys"],[["1994-08-01","5302"]])
        self.assertFalse(result["complete_scope"])

    def test_tdcc_pdf_timeline_reads_each_column_without_mixing_frequencies(self):
        page = """投資決策重要數據-股權分散統計
權分散表          94/3       104/2     104/5     統計
          為因應市場資訊透明之   在金管會指導下，   為進一步支持
          政策方針，集保結算所   初次於政府資料開   資料開放政策，
          開始於官網按月公布    放平台按月公布    改為按週公布
"""
        facts = adapters.tdcc_pdf_columns(page)
        self.assertEqual([(r["calendar_month"],r["frequency"]) for r in facts],
                         [("2005-03","monthly"),("2015-02","monthly"),("2015-05","weekly")])
        self.assertTrue(all(r["exact_effective_day"]=="UNKNOWN" for r in facts))
        self.assertEqual(len(adapters.tdcc_pdf_columns(page.replace("改為按週公布","等待確認"))),2)

    def test_publisher_zero_requires_exact_native_date_scope_and_declared_count(self):
        payload = {"stat":"OK","fields":["成交日期","證券代號名稱"],"data":[],"notes":["成交總筆數：0筆"],
                   "params":{"startDate":"20030601","endDate":"20030630","controller":"lending","action":"t13sa710"}}
        self.assertTrue(adapters.publisher_lending(json.dumps(payload).encode(),"2003-06")["explicit_publisher_zero"])
        self.assertIsNone(adapters.publisher_lending(json.dumps(payload|{"notes":[]}).encode(),"2003-06"))
        self.assertIsNone(adapters.publisher_lending(json.dumps(payload).encode(),"2003-07"))

    def test_boc_official_series_changes_do_not_certify_backer_event_scope(self):
        body = {"seriesDetail":{"V39079":{"label":"Target for the overnight rate (business daily)",
                 "metadata":{"unit":"Percent","frequency":"Business daily"}}},"observations":[
                    {"d":"2020-03-01","V39079":{"v":"1"}},
                    {"d":"2020-03-02","V39079":{"v":"1.00"}},
                    {"d":"2020-03-03","V39079":{"v":"0.5"}}]}
        out = adapters.bank_of_canada(json.dumps(body).encode())
        self.assertEqual([x["observation_day"] for x in out["changes_in_observations"]],["2020-03-03"])
        self.assertIs(out["is_provider_event_population"],False)

    def test_typed_policy_intersection_uses_series_and_tool_instead_of_exchange(self):
        root = case() | {"dataset": "InterestRate", "venue_platform": None,
                         "target_start": "1990-01-01", "target_end": "2000-12-31",
                         "resolved_dimensions": {"central_bank": "BANK", "policy_tool": "A",
                                                 "series": "X", "date_role": "effective"}}
        only_day = root | {"target_start": "1996-06-01", "target_end": "1996-06-01"}
        target, sample = map(rules.typed_scope, (root, only_day))
        self.assertTrue(rules.compatible_scope(target, sample, overlap=True))
        self.assertFalse(rules.compatible_scope(target, sample))
        for field, missing in [("central_bank","UNKNOWN"),("policy_tool","B"),("series","Y"),("date_role","publication")]:
            bad = dict(sample["dimensions"]) | {field: missing}
            self.assertFalse(rules.compatible_scope(target, sample | {"dimensions":bad}, overlap=True))

    def test_negative_full_period_is_refuted_by_one_same_scope_positive(self):
        parent = case() | {"target_start":"2015-07-01", "target_end":"2015-07-31"}
        negative = typed(parent,"provider_limit",bounded_explicit_negative=True,upstream="FinMind")
        independent = typed(parent,"independent_boundary",bounded_explicit_negative=True,upstream="TWSE")
        one_day = case()
        positive = typed(one_day,"backer_existing",rows=[{"date":"2015-07-27","stock_id":"1"}])
        self.assertEqual(rules.decision_detail(parent,[negative,independent],[positive])["predicate"],"CONFLICT")
        official = positive | {"role":"official_positive"}
        self.assertEqual(rules.decide(parent,[negative,independent],[official])["state"],"LIMITATION_DOCUMENTED")
        self.assertIsNone(rules.decide(parent,[negative],[]))
        self.assertIsNone(rules.decide(parent,[typed(one_day,"provider_limit",bounded_explicit_negative=True,
                                                   upstream="FinMind"),independent],[]))

    def test_all_proofs_survive_and_the_same_capture_is_counted_only_once(self):
        parent = case()
        a = {"date":"2015-07-27","stock_id":"1","rate":"-"}
        b = a | {"rate": None}
        expected = typed(parent,"provider_expected",fields=["date","stock_id"],rows=[a,b],
                         keys=[rules.tagged_key(a,["date","stock_id"])]*2,provider_population_proven=True)
        observation = typed(parent,"backer_existing",rows=[a,b]) | {"original":{"receipt_id":"xyz"}}
        duplicate = observation | {"original":{"receipt_id":"xyz","ref":"another binding to same original"}}
        self.assertEqual(rules.decide(parent,[expected],[observation,duplicate])["denominator"],2)
        conflicting = expected | {"rows":[a,a]}
        self.assertEqual(rules.decision_detail(parent,[expected,conflicting],[observation])["predicate"],"CONFLICT")

    def test_verify_can_investigate_without_known_positive_keys(self):
        parent = case()
        params = {"dataset":parent["dataset"],"start_date":"2015-07-27","end_date":"2015-07-27"}
        proof = {"original":{"sha256":"a"*64},"question":"Did the provider publish on this exchange day?",
                 "scope":rules.scope_identity(parent),"case_id":parent["case_id"],"new_information":True}
        probe = rules.admit("VERIFY_PROVIDER_WINDOW",parent,params,proof,recipe(),known={"keys":set()})
        self.assertEqual(probe["keys"],[])
        with self.assertRaises(ValueError):
            rules.admit("VERIFY_PROVIDER_WINDOW",parent,params,proof,recipe(),
                        known={"keys":set(),"same_query_without_new_evidence":True})
        with self.assertRaises(ValueError):
            rules.admit("REPAIR_CONFIRMED_KEY",parent,params,proof,recipe(),known={"keys":set()})

    def test_cross_query_reuse_and_row_key_and_revision_are_different_quantities(self):
        params = {"dataset":"D","start_date":"2024-01-04","end_date":"2024-01-04","data_id":"A"}
        older = {"query":params | {"start_date":"2024-01-01","end_date":"2024-01-10"},
                 "row_count":10,"actual_start":"2024-01-01","actual_end":"2024-01-10"}
        unrelated = older | {"query":older["query"] | {"data_id":"B"}}
        self.assertEqual(list(evidence.compatible_captures({"D":[older,unrelated]},params,["date","stock_id"])),[older])
        row = {"date":"2024-01-04","stock_id":"A","rate":"-"}
        result = evidence.incremental_key_counts([row,row|{"rate":3},row|{"stock_id":"B","rate":None}],
                    ["date","stock_id"],{("2024-01-04","A")},null_fields=("rate",),revised=[["2024-01-04","A"]])
        self.assertEqual(result["net_keys"],[("2024-01-04","B")])

    def test_dependency_merge_and_zero_backer_is_enforced_at_selection(self):
        state = campaign.initial({"id":"existing"})
        publicly = campaign.official_task("tdcc", "https://data.gov.tw/file", ["1"], "dated public release")
        privately = {"id":"finmind","channel":"backer","query_hash":"request"}
        campaign.register(state,[publicly,privately])
        campaign.register(state,[publicly|{"case_ids":["2"]}])
        self.assertEqual(campaign.eligible(state,0,allow_backer=False)[0]["case_ids"],["1","2"])
        self.assertEqual(len(campaign.eligible(state,0)),2)
        self.assertEqual(campaign.used(state)["backer_http"],0)

    def test_legacy_high_level_raw_entrypoints_fail_before_io(self):
        with patch.dict("os.environ",{"R125_EXECUTION_POLICY":"BRONZE_ONLY"}):
            for fn,args in [(raw.parquet,(None,None)),(cli.p5.raw_candidates,(None,None,None)),
                            (cli.p5.raw_roundtrip,(None,None)),(cli.p5.execute,(None,))]:
                with self.subTest(fn=fn.__name__), self.assertRaisesRegex(PermissionError,"RAW"):
                    fn(*args)
        with patch.dict("os.environ",{"R125_EXECUTION_POLICY":"MIXED"}):
            with self.assertRaisesRegex(ValueError,"P5_BRONZE_REQUIRED"):
                cli.require_bronze()

    def test_same_batch_master_recovery_uses_single_reserved_successor(self):
        previous = {"sequence":29,"next_id":"existing-reserved-id","state":{}}
        expected = current.pointer(previous,predecessor={"sha256":"prior"},identity={},manifest={},audit={},
                                   terminal={"state":"CLOSURE","remaining":591})
        state = {current.CURRENT:expected}
        journal = Mock()
        winner = {"sequence":30,"state":state,"previous":current.digest(current.encode(previous))}
        journal.head.side_effect = [previous,winner,deepcopy(winner)|{"state":{}}]
        journal.append_and_load.return_value = winner
        self.assertEqual(current.publish(None,journal,previous,state,expected),winner)
        self.assertEqual(current.publish(None,journal,previous,state,expected),winner)
        self.assertEqual(journal.append_and_load.call_count,1)
        with self.assertRaisesRegex(ValueError,"COMPETING_MASTER"):
            current.publish(None,journal,previous,state,expected)
