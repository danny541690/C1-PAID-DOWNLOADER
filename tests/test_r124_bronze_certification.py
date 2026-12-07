import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts.r11_backer import r124_adjudicate as audit, r124_coverage as coverage
from scripts.r11_backer import r124_followup as followup
from scripts.r11_backer import r124_workflow as workflow
from scripts.r11_backer.integration_pilot import digest, encode


class BronzeCertificationTests(unittest.TestCase):
    def test_native_access_requires_a_certified_provider_denominator(self):
        a = [("1998-11-11", "199811"), ("2001-05-16", "200105")]
        b = [a[1]]
        c = [a[1], ("2001-05-17", "200105W3")]
        row = coverage.native_sets(a, b, c, complete_a=True)
        self.assertIsNone(row["b_denominator"])
        self.assertIsNone(row["backer_native_coverage_rate"])
        self.assertEqual(row["official_not_yet_proven_at_provider"], [a[0]])
        self.assertEqual(row["official_provider_captured"], 1)
        self.assertIsNone(row["seven_source_research_coverage_rate"])

    def test_source_scope_requires_a_complete_date_and_identity_match(self):
        fact = {"dataset":"InterestRate","entity":"FED","disposition":"LEGAL_EMPTY_SCOPE_VERIFIED",
                "start":"2026-10-08","end":"2026-11-28","sources":["official-fomc"]}
        case = {"case_id":"exact", "dataset":"InterestRate", "case_closed":False,
                "query":{"data_id":"FED","start_date":"2026-10-08","end_date":"2026-11-28"},"evidence":{}}
        uncovered = case | {"case_id":"neighbor","query":case["query"]|{"end_date":"2026-11-30"}}
        different = case | {"case_id":"other","query":case["query"]|{"data_id":"ECB"}}
        result = audit.do_lane("E02",[case,uncovered,different],{"case_facts":{"InterestRate":[fact]},"source_map":{}})
        self.assertEqual([x["case_closed"] for x in result],[True,False,False])

    def test_prior_positive_boundary_is_only_a_position(self):
        self.assertEqual(audit.policy_position("2010-01-01","2011-01-01",["2012-01-01","2020-01-01"]),
                         "BEFORE_EARLIEST_POSITIVE_ORIGINAL")
        self.assertEqual(audit.policy_position("2010-01-01","2013-01-01",["2012-01-01","2020-01-01"]),
                         "OVERLAPS_POSITIVE_OBSERVATION_INTERVAL")

    def test_settlement_repair_omits_verified_sample_and_unqualified_products(self):
        case = {"case_id":"scope","dataset":audit.FUTURES,"query":{"start_date":"2015-01-01","end_date":"2026-11-28"}}
        native = [["2018-06-20","201806"],["2026-06-17","202606"],["2026-11-18","202611"]]
        base = {"dataset":audit.FUTURES,"product":"TE","keys":native,"source_key":"taifex"}
        proof = {"dataset":audit.FUTURES,"symbol":"TE","outcome":"PROBE_CONFIRMED","truth_keys":native[1:],
                 "start":"2026-06-17","end":"2026-11-18"}
        result = audit.eligible_after_samples([], [proof], [base,base|{"product":"SOF"}], [case], {"weight_probes":[]})
        self.assertEqual([(r["symbol"],r["expected_keys"]) for r in result],[("TE",[tuple(native[0])])])

    def test_a_market_day_probe_does_not_certify_other_months(self):
        r = [{"dataset":"TaiwanStockMarketValueWeight","symbol":None,"outcome":"PROBE_CONFIRMED",
              "truth_keys":[("2025-10-31","")],"start":"2025-10-31","end":"2025-10-31"}]
        next_day = {"dataset":"TaiwanStockMarketValueWeight","symbol":None,"start":"2026-10-30"}
        selected = audit.eligible_after_samples([],r,[],[],{"weight_probes":[r[0],next_day]})
        self.assertEqual(selected,[next_day])

    def test_repair_classifies_calendar_months_and_preserves_native_days(self):
        self.assertEqual(audit.stock_case_window({"observation_month":"1996-02","scope":"5301"}),
                         ("1996-02-01","1996-02-29","5301"))

    def test_zero_price_placeholder_and_unavailable_archive_are_distinct(self):
        stock={"observation_month":"1995-01","scope":"5301"}
        scope={"keys":[],"sources":["jan"],"complete":True}
        def witness(rows):
            raw=json.dumps({"stat":"ok","tables":[{"subtitle":"5301 stock","totalCount":len(rows),"data":rows}]}).encode()
            archive=type("Archive",(),{"read":lambda self,key:raw})()
            return followup.stock_empty_witness(stock,scope,archive,{"jan":{"member":"jan","sha256":digest(raw)}})
        self.assertIsNone(witness([]))
        self.assertIsNone(witness([["84/01/05","0","0","--","--","--","12.5"]]))
        self.assertEqual(witness([["84/01/05","0","0","--","--","--","--"]])[0]["explicit_no_price_dates"],["1995-01-05"])

    def test_policy_calendar_requires_adjacent_decisions_and_exact_effective_window(self):
        query={"data_id":"RBNZ","start_date":"2026-10-08","end_date":"2026-11-28"}
        history=(b'<td>28 October 2026</td><td style="x">2.75</td>'
                 b'<td>2 September 2026&nbsp;</td>\n<td>2.75&nbsp;</td>')
        sources={"rbnz_policy_history":history,
                 "rbnz_oct2026":b"On Wednesday 28 October members voted to hold the OCR at 2.75 percent."}
        self.assertEqual(followup.recent_policy_witness(query,sources.__getitem__)["instrument"],"OFFICIAL_CASH_RATE")
        self.assertIsNone(followup.recent_policy_witness(query|{"end_date":"2026-12-31"},sources.__getitem__))
        sources["rbnz_policy_history"]=history.replace(b"2.75&nbsp;",b"2.50&nbsp;")
        self.assertIsNone(followup.recent_policy_witness(query,sources.__getitem__))
        rbi=(b"Resolution of the Monetary Policy Committee (MPC) December 2 to 4, 2026<br>"
             b"Resolution of the Monetary Policy Committee (MPC) October 5 to 7, 2026<br>"
             b"October 5, 6 and 7, 2026<br>December 2, 3 and 4, 2026<br>"
             b"Minutes of the Monetary Policy Committee Meeting, October 5 to 7, 2026")
        self.assertEqual(followup.recent_policy_witness(query|{"data_id":"RBI"},lambda _:rbi)["instrument"],"POLICY_REPO_RATE")
        missing=rbi.replace(b"December 2, 3 and 4, 2026",b"")
        self.assertIsNone(followup.recent_policy_witness(query|{"data_id":"RBI"},lambda _:missing))

    def test_drive_certificate_preserves_canonical_bytes_for_native_tuples(self):
        payload = {"missing":[("1995-01-04","5302")]}
        expected = encode(payload)
        drive = SimpleNamespace(access="test",raw=lambda _id:expected)
        with patch.object(workflow,"write_json",return_value="file") as write:
            result = workflow.write_verified(drive,"r124","coverage.json",payload)
        write.assert_called_once_with("r124","coverage.json",{"missing":[["1995-01-04","5302"]]},"test")
        self.assertEqual(result,{"id":"file","sha256":digest(expected)})

    def test_archive_resume_rejects_pending_or_changed_batches(self):
        finished={"state":{"tasks":{"native":{"status":"BRONZE_CAPTURE_VERIFIED"}}}}
        master={"state":{"batches":{"name":{"checkpoint_sha256":digest(encode(finished))}}}}
        workflow.require_archived_batch(master,"name",finished)
        with self.assertRaisesRegex(ValueError,"R124_ARCHIVE_RECOVERY_CANNOT_DISPATCH"):
            workflow.require_archived_batch(master,"not-in-master",finished)
        pending={"state":{"tasks":{"native":{"status":"READY"}}}}
        master["state"]["batches"]["name"]["checkpoint_sha256"]=digest(encode(pending))
        with self.assertRaisesRegex(ValueError,"R124_ARCHIVE_RECOVERY_CANNOT_DISPATCH"):
            workflow.require_archived_batch(master,"name",pending)
