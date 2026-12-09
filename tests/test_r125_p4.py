from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
import json
import unittest

from scripts.r11_backer import r125_current as current, r125_p4_evidence as ev, r125_p4_public as public
from scripts.r11_backer import r125_p4_reconcile as recon, r125_p4_rules as rule


class DatedEvidenceRepairTests(unittest.TestCase):
    def test_notice_has_four_named_days_and_an_unenumerated_range(self):
        body=(b'<h4 id="2026-12-03">2026-12-03</h4>' +
              ('TaiwanExchangeRate 全期與銀行牌告逐日比對 API 已更新 '
               '2009-03-11 ~ 2019-12-10 共 56 個交易日 '
               '<li><strong>ZAR</strong>：補上 2017-03-24 ~ 2019-12-31 交易日，以及 2012-01-02、'
               '2021-08-19、2021-09-17、2021-09-23</li>').encode())
        parsed=ev.fx_notice(body)
        self.assertEqual(parsed["explicit_days"],["2012-01-02",*rule.ZAR_PRIORITY])
        self.assertEqual(parsed["other_correction_day_count"],56)
        self.assertFalse(parsed["other_days_individually_established"])
        self.assertIsNone(ev.fx_notice(b"<html>200 No rows</html>"))

    def test_native_closed_june_table_checks_date_counts_and_saturday(self):
        fields=["日 期","成交仟股","成交仟元","開盤","最高","最低","收盤","漲跌","筆數"]
        rows=[["83/06/04","0","0","--","--","--","--","--","0"],
              ["83/06/08","1","32","--","32.00","32.00","30.80","0.00","1"]]
        table={"title":"個股日成交資訊","subtitle":"5301 寶得利 83年06月","date":"19940601",
               "fields":fields,"data":rows,"totalCount":2}
        body={"stat":"ok","code":"5301","date":"19940601","flagField":"仟股","tables":[table]}
        parser=lambda source:ev.exact_tpex_month(json.dumps(source).encode(),"5301","1994-06")
        correct=parser(body)
        self.assertEqual(correct["saturday_dates"],["1994-06-04"])
        self.assertEqual(correct["positive_dates"],["1994-06-08"])
        self.assertEqual(correct["native"]["1994-06-04"]["native_row"][3],"--")
        self.assertIsNone(parser(body|{"date":"19940501"}))
        self.assertIsNone(parser(body|{"tables":[table|{"totalCount":3}]}))
        self.assertIsNone(parser(body|{"nextPage":2}))

    def test_related_observation_cannot_change_requested_scope(self):
        catalog={"TaiwanStockPrice":{"frequency":["daily"],"native_key":["date","stock_id"],"unit":"shares","null_semantics":"native"}}
        baseline={"case_id":"c","kind":"boundary","scope":{"dataset":"TaiwanStockPrice","meaning":"HISTORICAL_BOUNDARY","start":None,"end":None}}
        old={"dates":["1994-05-31"],"evidence":{"native_source_first_last":{"first":"1994-05-31","last":"2026-11-27"}}}
        result=rule.scope_for(baseline,old,catalog)
        self.assertEqual(result["reported_observation_days"],["1994-05-31"])
        self.assertEqual(result["unknown_boundary_fields"],["target_start","target_end"])
        self.assertIsNone(result["target_start"])
        self.assertIn("ISSUER_DAILY_MARKET_TRADE",result["semantic_role"])

    def test_market_series_semantics_are_distinct(self):
        self.assertNotEqual(rule.role_for(rule.OPT_LARGE)[0],rule.role_for(rule.bronze.DEALER)[0])
        self.assertEqual(rule.role_for("TaiwanStockHoldingSharesPer")[1],("TDCC",))
        self.assertEqual(rule.role_for("TaiwanStockCashFlowsStatement")[1],("MOPS",))

    def test_cbdas_needs_exact_dated_licensed_complete_original(self):
        scope={"target_start":"2020-01-02","target_end":"2020-01-02"}
        license={"verified_delivery":True,"schema_fields":["code","price"]}
        rows={"product":"CBDAS002","date":"2020-01-02","fields":["code","price"],"totalCount":0,"rows":[],
              "publication_state":"COMPLETE_DAILY_ZERO_ROWS"}
        self.assertTrue(ev.exact_native_cbdas(json.dumps(rows).encode(),scope,license)["explicit_no_trade"])
        self.assertIsNone(ev.exact_native_cbdas(json.dumps(rows).encode(),scope,None))
        self.assertIsNone(ev.exact_native_cbdas(json.dumps(rows|{"totalCount":1}).encode(),scope,license))
        self.assertIsNone(ev.exact_native_cbdas(json.dumps(rows|{"date":"2020-01-03"}).encode(),scope,license))

    def test_empty_old_and_new_natives_and_revision_identity(self):
        old={"cash_buy":0,"cash_sell":"-","spot_buy":None,"spot_sell":"--"}
        self.assertEqual(rule.compare_row(None,None),"UNRESOLVED_EMPTY")
        self.assertEqual(rule.compare_row(None,old),"NEW_NATIVE_KEY")
        self.assertEqual(rule.compare_row(old,old|{"spot_buy":0}),"OBSERVED_VALUE_REVISION")
        self.assertEqual(rule.compare_row(old,old|{"cash_buy":"0.0"}),"SAME_NATIVE_VALUES")
        params={"dataset":rule.bronze.FX,"start_date":"2021-08-19","end_date":"2021-08-19"}
        source={"evidence_id":"r","member_sha256":"d","published_at":"2026-12-03","provider_explicit_keys":True}
        arguments={"source_ref":source,"case_ids":["c"],"prior":[old],"approved_window":["2006-01-02","2026-11-27"],"question":"Verify corrected quote"}
        tasks=[rule.task("REFRESH_PUBLISHED_REVISION",params,[("2021-08-19","ZAR")],edition=x,**arguments) for x in ("A","B")]
        self.assertEqual(tasks[0]["query_hash"],tasks[1]["query_hash"])
        self.assertNotEqual(tasks[0]["task_id"],tasks[1]["task_id"])
        with self.assertRaisesRegex(ValueError,"P4_PHASE_BUDGET"):
            rule.plan_budget(tasks,2)

    def test_missing_publisher_key_proof_does_not_open_backer(self):
        params={"dataset":rule.bronze.FX,"start_date":"2021-08-19","end_date":"2021-08-19"}
        source={"evidence_id":"r","member_sha256":"d","published_at":"2026-12-03"}
        with self.assertRaisesRegex(ValueError,"P4_UNPROVEN_LOCAL_GAP"):
            rule.task("REPAIR_CONFIRMED_KEY",params,[(params["start_date"],"ZAR")],source_ref=source,case_ids=["p"],
                      approved_window=["2006-01-02","2026-11-27"],question="Verify only expected entry",edition="A")

    def test_known_local_part_does_not_close_parent_or_global_scope(self):
        local=[["2021-08-19","ZAR"]]
        self.assertEqual(rule.bronze.coverage_layers([],local,local,[],b_complete=True)["acceptance"]["provider_key_coverage"]["state"],"PASS")
        self.assertEqual(rule.bronze.coverage_layers([],local,local,[])["acceptance"]["provider_key_coverage"]["state"],rule.UNKNOWN)
        scope={"target_start":"2021-01-03","target_end":"2024-01-03"}
        self.assertEqual(rule.date_intersection(scope,[*local,["2025-01-01","USD"]]),{tuple(local[0])})
        self.assertFalse(recon.held("PENDING_OFFICIAL","partial","full scope")["closed"])
        with self.assertRaisesRegex(ValueError,"P4_ZERO"):
            rule.acceptance("PASS","PASS",rule.UNKNOWN,rule.UNKNOWN,denominator=0)

    def test_taipei_day_after_pit_keeps_unknown_publication_and_blocks_early_read(self):
        self.assertEqual(rule.available_time("2026-12-03T20:30:00+00:00"),"2026-12-05T00:00:00+08:00")
        self.assertEqual(rule.pit_evidence("2026-12-03","E",as_of="2026-12-03T23:59:59+08:00",known_complete=True)["state"],"FAIL")
        self.assertEqual(rule.pit_evidence("2026-12-03","E",as_of="2026-12-04T00:00:00+08:00",known_complete=True)["state"],"PASS")
        self.assertEqual(rule.pit_evidence(None,"E",as_of="2026-12-08T00:00:00+08:00",known_complete=True)["state"],rule.UNKNOWN)

    def test_official_http_budget_survives_restart_and_competing_reservations(self):
        with TemporaryDirectory() as path:
            store=Path(path)/"official.sqlite"
            book=public.open_store(store)
            for i in range(299):
                public.reserve(book,f"Task{i}","https://www.twse.com.tw/")
            book.close()
            def contender(id):
                conn=public.open_store(store)
                try:
                    return public.reserve(conn,id,"https://www.twse.com.tw/")
                except ValueError:
                    return None
                finally:
                    conn.close()
            with ThreadPoolExecutor(2) as pool:
                results=list(pool.map(contender,("one","two")))
            self.assertEqual(sorted(x for x in results if x is not None),[300])

    def test_current_fencing_rejects_a_competing_publication(self):
        from scripts.r11_backer.integration_pilot import digest, encode
        initial={"sequence":26,"previous":"p","next_id":"fixed","state":{}}
        class Journal:
            state=initial
            lock=Lock()
            def head(self):
                return self.state
            def append_and_load(self,old,body):
                with self.lock:
                    if self.state==old:
                        self.state={"sequence":27,"previous":digest(encode(old)),"next_id":"later","state":body}
                    return self.state
        ledger=Journal()
        def publish(name):
            pointer=current.pointer(initial,predecessor={"sha256":digest(encode(initial))},identity={"revision":name},
                    manifest={"id":"M"+name},audit={"id":"A"+name},terminal={"state":"DONE","remaining":591})
            try:
                return current.publish(None,ledger,initial,{current.CURRENT:pointer},pointer)
            except ValueError:
                return None
        with ThreadPoolExecutor(2) as pool:
            accepted=list(pool.map(publish,("a","b")))
        self.assertEqual(sum(x is not None for x in accepted),1)
        self.assertEqual(ledger.head()["sequence"],27)
