"""Only pre-bound evidence can establish scoped observations."""
import datetime as dt
import json
import unittest
from types import SimpleNamespace

from . import bronze_population as pop
from . import official


def row(provider, dataset, name, oid="A"):
    return dict(id=oid, name=name, parent="parent", provider=provider, dataset_hint=dataset,
                sha256="1"*64, private=True, readable=True, size=5, path=f"2026/{provider}/2026-12/{name}")


class PopulationTests(unittest.TestCase):
    def setUp(self):
        self.q = {}
        self.s = {}
        self.records = []

    def report(self):
        inputs = [self.q, self.s, self.records]
        prior = pop._sha(inputs)
        result = pop.build(SimpleNamespace(cp=self.q), self.s, self.records, "2027-01-02")
        self.assertEqual(prior, pop._sha(inputs))
        self.assertEqual(result, json.loads(json.dumps(result)))
        self.assertEqual(result["status"], "HOLD")
        self.assertFalse(result["dispatch"])
        self.assertEqual(sum(p["files"] for p in result["providers"].values()), len(self.records))
        self.assertTrue(all(p["expected"] is p["accuracy"] is None for p in result["providers"].values()))
        return result

    def test_duplicate_ids(self):
        item = row("TAIFEX", "fut", "day.csv")
        self.records = [item, item]
        with self.assertRaisesRegex(ValueError, "DUPLICATE_CENSUS_ID"):
            self.report()

    def test_earliest_label_never_a_denominator(self):
        self.records = [row("TWSE", "prices_indices", "2001-01-01.zip")]
        r = self.report()
        route, = [x for x in r["routes"] if (x["provider"], x["dataset"]) == ("TWSE", "prices_indices")]
        self.assertIsNone(route["first_observed"])
        self.assertIsNone(route["official_history_start"])
        self.assertEqual(route["first_folder"], "2026-12")
        self.assertTrue(route["endpoint_hints"]["endpoint_first"])

    def test_exact_period(self):
        scope = dict(provider="TWSE", dataset="margin", period="2026-12-17", market="TWSE",
                     session="ALL_REPORTED", schema="TEST", unit="NATIVE_FIELDS", frequency="DAY",
                     api_mode="MARKET_DAY", entity="all")
        entry = dict(provider="TWSE", dataset="margin", code="EXACT_PUBLISHED_SCOPE", scope=scope)
        key, sid = pop._sha(entry), pop._sha(scope)
        self.records = [row("TWSE", "margin", "native.json")]
        res = dict(state="RESOLVED", catalog_key=key, catalog_entry_sha256=key,
                   scope_keys=[sid], availability_states=["PUBLISHED"])
        obs = dict(scope_key=sid, state="PUBLISHED", proof_sha256="2"*64)
        receipt = dict(sha256="3"*64)
        pub = dict(key="k", receipt=receipt, pair=dict(scope=scope, observation=obs),
                   actual=25, native=25, sha256="1"*64)
        ac = dict(receipt=receipt, financial_summary=dict(known=True, expected=25), raw_verified=True)
        contract = dict(source="TWSE", dataset="margin", period_start=scope["period"], period_end=scope["period"])
        manifest = dict(layer="BRONZE", artifact=dict(id="A", size=5, sha256="1"*64),
                        contract=contract, rows=dict(count=25))
        self.q = dict(catalog={key:entry}, catalog_resolutions={key:res}, published={sid:pub},
                      evidence={"2"*64:dict(sha256="2"*64)}, acceptance={"k":ac}, manifests={"k":manifest})
        report = self.report()
        self.assertEqual(report["scoped_expected_rows"], 25)
        self.assertEqual(report["providers"]["TWSE"]["first_observed"], "2026-12-17")
        self.records[0]["sha256"] = "5"*64
        moved = self.report()
        self.assertIsNone(moved["providers"]["TWSE"]["first_observed"])
        self.assertEqual(moved["unbound_scope_files"], 1)
        pub["actual"] -= 1
        self.assertEqual(self.report()["catalog"]["invalid"], [key])

    def test_weekly_labels_not_publication(self):
        self.records = [row("TDCC", "distribution", f"distribution_{d}_example.json", d)
                        for d in ["20261217", "20261231"]]
        r = self.report()
        self.assertEqual(len(r["tdcc"]["weeks"]), 2)
        w, = [x for x in r["obligations"] if x["provider"] == "TDCC"]
        self.assertEqual((w["period"], w["status"]), ("2026-12-21", "UNKNOWN"))
        self.assertIsNone(r["providers"]["TDCC"]["last_observed"])

    def test_manual_pairs_and_unbound_book(self):
        self.records = [row("XQ_Manual", "X17", f"R12_X17_{role}_1999.7_1999.12.csv", role)
                        for role in ("RUN", "DATA")]
        self.records.append(row("XQ_Manual", "X33", "JARVIS_R12_33項_1980_20261228.xlsx", "X33"))
        x = self.report()["manual"]
        self.assertEqual((x["paired"], len(x["workbooks"])), (1, 1))
        self.records[0]["private"] = False
        x = self.report()["manual"]
        self.assertEqual((x["paired"], x["unbound"]), (0, 1))

    def test_reuse_bound_task_only(self):
        tasks, _ = official.plan("2026-12-17", dt.datetime(2026, 12, 17, 21))
        task = next(t for t in tasks if t["provider"] == "TPEx" and t["dataset"] == "prices")
        key = pop.task_identity(task)
        ref = row("TPEx", "prices", "a.json")
        self.records.append(ref)
        bronze = dict(status="ACCEPTED", period="2026-12-17", row_count=100,
                      meta=dict(sha256=ref["sha256"], readback_verified=True))
        job = dict(provider="TPEx", dataset="prices", task=task, period=bronze["period"], requested=task["period"],
                   bronze=bronze, raw_ref=dict(ref))
        self.s = dict(frozen=[key], jobs={key:job})
        self.assertEqual(self.report()["providers"]["TPEx"]["bound_jobs"], 1)
        ref["parent"] = "other"
        self.assertEqual(self.report()["providers"]["TPEx"]["bound_jobs"], 0)

    def test_denial_and_pending_entitlement(self):
        self.q = dict(account_probes={"FinMind_Backer": {"http": 200}},
                      dataset_circuit={"NDC|publication_catalog": {"reason": "SOURCE_HTTP_403"}})
        result = self.report()
        self.assertIsNone(result["finmind"]["current_entitlements"])
        self.assertTrue(any(x.get("prior_reason") == "SOURCE_HTTP_403" for x in result["obligations"]))
