import json
import unittest
from unittest.mock import patch

from scripts.r11_backer import r125_p5_campaign as campaign, r125_p5_evidence as evidence
from scripts.r11_backer import r125_p5_raw as raw, r125_p5_rules as rules


def case():
    return {"case_id":"p5","dataset":"TaiwanStockSecuritiesLending","venue_platform":"TWSE","entity":None,
            "target_start":"2015-07-27","target_end":"2015-07-27","frequency":["daily"],"native_key":["date","stock_id"]}


def recipe(ds="TaiwanStockSecuritiesLending"):
    return {ds:{"normal":[{"dataset":ds,"mode":"MARKET_DAY","interval":["2001-05-01","2026-11-27"],
        "market":"TWSE","lane":"B03","raw_limit":4194304,"maximum_days":365,"identities":[],"ids_required":False,
        "contract":{"dataset":ds,"grain":"daily_observation","fields":["date","stock_id","rate"],"key_fields":["date","stock_id"],
                    "date_field":"date","date_format":"iso","identity_field":None,"key_policy":"native_multiset",
                    "query_mode":"market_by_day","allowed_parameters":["dataset","start_date","end_date"],
                    "required_parameters":["dataset","start_date"],"byte_limit":4194304}}]}}


def typed(scope, role, **other):
    return {"original":{"sha256":"c" * 64},"complete_for_scope":True,"scope":rules.scope_identity(scope),"role":role,**other}


class NativeProof(unittest.TestCase):
    def test_contract_producer_handles_non_fx_three_kinds(self):
        scope = case()
        params = {"dataset":scope["dataset"],"start_date":"2015-07-27","end_date":"2015-07-27"}
        fact = {"original":{"sha256":"a" * 64},"question":"Confirm exact legal venue and publication day",
                "scope":rules.scope_identity(scope),"case_id":"p5","keys":[["2015-07-27","0061"]],"provider_explicit_keys":True,
                "new_information":True,"revision_applies_to_keys":True,"published_at":"2026-10-20"}
        known = {"keys":set(),"previous_capture":{"receipt":"old"},"capture_day":"2026-09-19"}
        prepared = [rules.admit(kind,scope,params,fact,recipe(),known=known) for kind in rules.prior.KINDS]
        self.assertTrue(all(x["window"]["mode"]=="MARKET_DAY" for x in prepared))
        self.assertEqual(len({x["id"] for x in prepared}),3)
        self.assertEqual(len({x["query_hash"] for x in prepared}),1)
        self.assertEqual(len({x["window"]["request_id"] for x in prepared}),2)
        with self.assertRaises((ValueError, RuntimeError)):
            rules.admit("REPAIR_CONFIRMED_KEY",scope,params,fact|{"provider_explicit_keys":False},recipe(),known=known)

    def test_positive_closure_from_parsed_scope_original(self):
        scope = case()
        schema = {"status_field":"status","success":"ok","observed_field":"published_observation","columns_field":"columns",
                  "rows_field":"data","total_field":"total","dataset_field":"product","dataset_value":"lending",
                  "scope_field":"dataset","entity_field":"issuer","market_field":"market","start_field":"start",
                  "end_field":"end","frequency_field":"frequency","complete_field":"complete",
                  "columns":["date","stock_id","rate"],"native_key":["date","stock_id"]}
        native = {"date":"2015-07-27","stock_id":"0061","rate":"-"}
        official = {"status":"ok","published_observation":"2015-07-27","columns":schema["columns"],
                    "data":[list(native.values()),list(native.values())],"total":2,"product":"lending","dataset":scope["dataset"],
                    "issuer":scope["entity"],"market":scope["venue_platform"],"start":scope["target_start"],
                    "end":scope["target_end"],"frequency":scope["frequency"],"complete":True}
        binding={"schema":schema,"observed":"2015-07-27","case_id":"p5","upstream":"FinMind Backer",
                 "role":"provider_expected","requires_native_null_proof":True}
        result = evidence.scoped_proof(json.dumps(official).encode(),{"object":"source-native"},scope,binding)
        miss = typed(scope,"backer_existing",rows=[native])
        self.assertIsNone(rules.decide(scope,[result],[miss]))
        full = miss | {"rows":[native,native]}
        null_rule = typed(scope,"native_null_rule",column="rate",token="-")
        success = rules.decide(scope,[result,null_rule],[full])
        self.assertEqual((success["closure"],success["denominator"]),("NATIVE_NULL",2))
        clean = result | {"requires_native_null_proof":False}
        self.assertEqual(rules.decide(scope,[clean],[full])["closure"],"EXISTING")
        self.assertEqual(rules.decide(scope,[clean],[full|{"role":"backer_repair"}])["closure"],"REPAIRED")
        self.assertIsNone(rules.decide(scope | {"target_end":"2017-06-30"},[clean],[full]))
        self.assertIsNone(evidence.scoped_proof(b"<html>Login</html>",{"object":"error"},scope,binding))
        self.assertIsNone(evidence.scoped_proof(json.dumps(official|{"total":3}).encode(),{},scope,binding))
        self.assertIsNone(evidence.scoped_proof(json.dumps(official|{"market":"TPEx"}).encode(),{},scope,binding))

    def test_negative_outcomes_need_scoped_independent_originals(self):
        scope = case()
        limit = typed(scope,"provider_limit",upstream="FinMind Backer",bounded_explicit_negative=True)
        independent = typed(scope,"independent_boundary",upstream="TAIFEX",bounded_explicit_negative=True)
        self.assertEqual(rules.decide(scope,[limit, independent],[])["state"],"LIMITATION_DOCUMENTED")
        self.assertIsNone(rules.decide(scope,[limit,independent|{"upstream":"FinMind Backer"}],[]))
        declared = typed(scope,"complete_authoritative_no_data",published_complete_native_zero=True)
        relation = typed(scope,"provider_no_data_rule",bounded_explicit_negative=True)
        self.assertEqual(rules.decide(scope,[declared,relation],[])["denominator"],"N/A")
        self.assertIsNone(rules.decide(scope,[declared],[]))

    def test_neighbor_axes_historical_frequency_multiplicity_and_pit(self):
        self.assertEqual(len(rules.AUTHORITIES),7)
        self.assertEqual(rules.tdcc_frequency("2010-01-29","2015-04-30"),"MONTHLY_BEFORE_TRANSITION")
        self.assertEqual(rules.tdcc_frequency("2010-01-29","2020-01-29"),"SPLIT_OR_UNCERTAIN_TRANSITION")
        self.assertEqual(rules.neighbors("2015-05-03","monthly"),["2015-04","2015-05","2015-06"])
        self.assertEqual(rules.neighbors("2026-01-04","quarterly"),["2025-01","2025-10","2026-01"])
        self.assertIn("1994-06-04", rules.neighbors("1994-06-06","daily",["1994-06-04","1994-06-06","1994-06-07"]))
        self.assertEqual(len(rules.multiset([{"rate":x} for x in [None,"","-","--",0]])),5)
        self.assertEqual(rules.after_pit("2026-09-19",None,"release","2026-12-01T00:00:00+08:00"),"UNKNOWN")
        self.assertEqual(rules.after_pit("2026-09-19","2026-09-20T18:00:00+08:00","release",
                                         "2026-09-20T00:00:00+08:00"),"FAIL")

    def test_b09_legacy_native_identity_joins_only_the_same_dataset(self):
        boundary = {"dataset":"IssuerData","case_id":"BOUNDARY_native","original_claim":{}}
        case = {"dataset":"IssuerData","case_id":"EMPTY_older","original_claim":{"request_id":"old-query"}}
        exact = evidence.historical_request_links([boundary,case])
        self.assertEqual(exact.get(("IssuerData","native")),"BOUNDARY_native")
        self.assertEqual(exact.get(("IssuerData","old-query")),"EMPTY_older")
        self.assertNotIn(("AnotherDataset","native"),exact)

    def test_dated_weight_report_authorizes_a_query_shape_only(self):
        article = """<article>TaiwanStockMarketValueWeight 日頻（交易日）
        資料期間 2026-04-27 ～ 2026-12-02 單日、區間、指定代號查詢結果一致
        dataset=TaiwanStockMarketValueWeight&amp;start_date=2026-12-02&amp;end_date=2026-12-02
        採抽樣方式驗證</article>""".encode()
        facts = evidence.weight_query_contract(article)
        self.assertEqual(facts["sample_observed_bounds"],["2026-04-27","2026-12-02"])
        self.assertFalse(facts["provider_complete_population"])
        self.assertIsNone(evidence.weight_query_contract(article.replace(b"end_date=2026-12-02",b"end_date=2026-12-03")))

    def test_fixed_baseline_and_csv_uniqueness(self):
        previous = [r for r in ("LENDING_NATIVE_PUBLICATION","CENTRAL_BANK_POLICY_EVENT","HISTORICAL_STOCK_TRADE",
                    "INSTITUTIONAL_NATIVE_PUBLICATION","CBDAS002_NATIVE_DAILY","ALL_PRODUCT_SETTLEMENT",
                    "BORROWING_VOLUME_AND_RATE","HISTORICAL_BOUNDARY","NATIVE_UNIVERSE","CURRENCY_AND_QUOTE_KIND",
                    "DEALER_PRODUCT_AND_SIDE","SHARED_MARKET_CALENDAR","TREASURY_SERIES","PUBLISHED_WEIGHT_DAY")]
        dataset_splits = ["TaiwanStockPrice","TaiwanStockPriceAdj","TaiwanStockWeekPrice","TaiwanStockHoldingSharesPer",
                          "TaiwanStockMarketValue","TaiwanStockConvertibleBondDaily","TaiwanStockDayTrading",
                          "TaiwanFuturesOpenInterestLargeTraders"]
        specs = [("test",r) for r in previous] + [(ds,"ISSUER_ACTIVITY") for ds in dataset_splits]
        rows = [{"case_id":str(i),"closed":i>=591,"scope":{"case_id":str(i),"dataset":specs[i%22][0],
                 "intake_role":specs[i%22][1],"unknown_boundary_fields":[]}} for i in range(602)]
        claims = {r["case_id"]:{"reason":"original claim"} for r in rows}
        actual = rules.draft_rows(rows,claims)
        self.assertEqual(sum(r["cohort"]=="M27_OPEN_591" for r in actual),591)
        self.assertEqual(len({r["work_class"] for r in actual if r["cohort"]=="M27_OPEN_591"}),22)
        attachment = ("case_id,claim\n"+"\n".join(f"{i},draft" for i in range(591))).encode()
        self.assertEqual(sum(bool(r["draft"]) for r in rules.draft_rows(rows,claims,attachment)),591)
        with self.assertRaises(ValueError):
            rules.draft_rows(rows,claims,attachment+b"\n0,duplicate")

    def test_native_rows_parquet_policy(self):
        scope = case()
        src = {"receipt_id":"receipt","request_id":"request","files":[{"file_id":"old","raw_sha":"a" * 64,"packed_sha":"b" * 64}],
                "query":{"dataset":scope["dataset"]}}
        row = {"date":"2015-07-27","stock_id":"0061","rate":"-"}
        part = raw.partition(scope["dataset"],[row,row],src,
            {"native_key":["date","stock_id"],"unit":"NATIVE","null_semantics":"DASH"},
            proof={"dual_sha":True,"native_transport_accepted":True,"schema_evidence":"schema"})
        self.assertTrue(part["g02_candidate"])
        self.assertFalse(part["raw_write_authorized"])
        try:
            import pyarrow
        except ModuleNotFoundError:
            self.skipTest("PyArrow is installed in the independent deployment job")
        _, check = raw.parquet(part,[[row,row]],isolated=True)
        self.assertEqual(check["rows_in"],check["rows_out"])
        self.assertEqual(check["rows_out"],2)


class DurableCampaign(unittest.TestCase):
    def test_cancellation_does_not_regrant_paid_or_public_budget(self):
        book = campaign.initial({"id":"release"})
        claimant=[1,1]
        fence=campaign.acquire(book,claimant,100)
        intent={"id":"task","query_hash":"stable","channel":"backer","host":"api.finmindtrade.com"}
        campaign.register(book,[intent])
        attempt=campaign.claim(book,"task",claimant,fence,101)
        campaign.recover(book,{tuple(claimant)},{})
        self.assertEqual(book["tasks"]["task"]["state"],"BACKER_RECONCILE")
        self.assertEqual(campaign.used(book)["backer_http"],3)
        successor=[2,1]
        new=campaign.acquire(book,successor,165,previous_terminal=True)
        resumed=campaign.claim(book,"task",successor,new,166)
        self.assertEqual(attempt["id"],resumed["id"])
        campaign.settle(book,attempt["id"],successor,new,{"actual_http":1,"uncertain_attempts":1},170)
        self.assertEqual(campaign.used(book)["backer_http"],2)
        self.assertEqual(campaign.used(book)["distinct_backer"],1)
        with self.assertRaises(ValueError):
            campaign.settle(book,attempt["id"],claimant,fence,{"actual_http":1},171)

    def test_compiled_tuple_contract_has_same_identity_after_durable_json_readback(self):
        transport = object.__new__(campaign.Campaign)
        transport.record = {"sequence":0,"state":campaign.initial({"id":"release"})}
        class Journal:
            def append_and_load(self,record,state):
                return json.loads(json.dumps({"sequence":record["sequence"]+1,"state":state}))
        transport.journal = Journal()
        task = {"id":"weight","channel":"backer","query_hash":"weight-date",
                "window":{"native_contract":{"key_fields":("date","type","stock_id")}}}
        transport.write(campaign.register,[task])
        transport.write(campaign.register,[task])
        self.assertEqual(transport.record["sequence"],1)
        self.assertEqual(transport.state["tasks"]["weight"]["task"]["window"]["native_contract"]["key_fields"],
                         ["date","type","stock_id"])

    def test_saved_legacy_body_remains_charged_and_is_adopted_without_reissue(self):
        book = campaign.initial({"id":"release"})
        old = [77,1]
        fence = campaign.acquire(book,old,10)
        task = {"id":"public","channel":"official","host":"finmind.github.io"}
        campaign.register(book,[task])
        attempt = campaign.claim(book,"public",old,fence,11)
        artifact = {"id":"raw-object","size":8,"sha256":"d"*64}
        class Original:
            def meta(self,file_id):
                return {"name":f'{attempt["id"]}.raw',"parents":["body-folder"],"shared":False,"mimeType":"image/x-raw"}
        reader = object.__new__(campaign.Campaign)
        reader.drive = Original()
        reader.folder = "state-folder"
        with patch.object(campaign.io,"child_if_present",side_effect=lambda d, p, n: artifact if n.endswith(".raw") else None):
            recovered = reader.recover_public_body("body-folder",attempt)
        self.assertNotIn("http",recovered)
        campaign.recover(book,{tuple(old)},{attempt["id"]:recovered})
        self.assertEqual(book["tasks"]["public"]["state"],"DONE")
        self.assertEqual(campaign.used(book)["public_http"],1)
        self.assertFalse(campaign.eligible(book,80))

    def test_retries_subsets_and_host_concurrency(self):
        book=campaign.initial({"id":"release"})
        worker=[1,1]
        fence=campaign.acquire(book,worker,0)
        def task(ident,host,channel):
            return {"id":ident,"host":host,"channel":channel}
        tasks=[task("a","same","nonofficial"),task("b","same","official"),task("c","other","official"),task("d","4","official")]
        self.assertEqual([x["id"] for x in campaign.wave(tasks,4)],["a","c","d"])
        campaign.register(book,tasks)
        now=1
        for _ in range(3):
            ident=campaign.claim(book,"a",worker,fence,now)["id"]
            campaign.settle(book,ident,worker,fence,{"state":"NON_SUCCESS_RESPONSE","http":429,"next_retry_epoch":now+70},now)
            now+=70
        self.assertEqual((campaign.used(book)["public_http"],campaign.used(book)["nonofficial_http"]),(3,3))
        self.assertEqual(book["tasks"]["a"]["state"],"TECHNICAL_BLOCKED")


if __name__=="__main__":
    unittest.main()
