import unittest
from unittest.mock import patch

from scripts.r11_backer import bronze_capture, bulk_manifest, executable_manifest_v26 as manifest, rc_schedule, rd_contracts, rd_repairs, rd_series
from scripts.r11_backer.integration_pilot import encode
from scripts.r11_backer.release_rehearsal import RehearsalError

STAMP = "2026-11-29T20:00:00+08:00"
SOURCE = {"file_id": "fixture", "sha256": "a" * 64}


def fixture():
    rule = {"dataset": rd_series.DATASET, "grain": "daily_observation", "date_field": "date", "date_format": "iso",
            "identity_field": "stock_id", "fields": ("date", "price", "stock_id"), "key_fields": ("date", "stock_id"),
            "key_policy": "native_unique", "page_field": None, "cursor_parameter": "page", "byte_limit": 2**20,
            "query_mode": "entity_range", "allowed_parameters": ("dataset", "data_id", "start_date", "end_date"),
            "required_parameters": ("dataset", "data_id", "start_date")}
    name = rd_series.DATASET
    plan = {"dataset": name, "scope": "ISSUER_HISTORY", "mode": "ENTITY_RANGE", "interval": ("2003-01-01", "2005-12-31"),
            "verification": "PROVIDER_SPLIT", "work": "NORMAL", "lane": "B04", "raw_limit": 2**20,
            "contract": rule, "documentation": [], "maximum_days": 731, "identities": ["TAIEX"]}
    row = {"dataset": name, "normal": [plan], "normal_counts": {"requests": 100, "request_sequence_sha256": "b" * 64},
           "exploration_counts": {"requests": 0}}
    axes = {"receipt_and_reservation_intervals": {}, "exact_reuse_query_keys": {}}
    return row, axes


class NativeIndexRevisionTests(unittest.TestCase):
    def setUp(self):
        self.row, self.axes = fixture()
        self.old = {"queue": "normal", "manifest_sha256": "source", "dataset_offset": 0, "window_offset": 0}
        self.cursor = {"sealed": "source", "legacy_anchor": self.old, "lane_turn": 0, "offsets": [42], "dataset_turn": {}}

    def render(self, cursor, limit=1):
        with patch.object(manifest, "read_inputs", return_value=({}, {"rows": [self.row]}, self.axes)):
            return rc_schedule.render({}, lambda name: None, self.old, cursor, limit=limit, captured_at=STAMP,
                                      series_revision=SOURCE)

    def test_two_official_codes_bound_the_whole_interval(self):
        pairs = rd_series.replacement(self.row, self.axes, SOURCE)
        self.assertEqual(4, len(pairs))
        for index in rd_series.SERIES:
            windows = [params for _, params in pairs if params["data_id"] == index]
            self.assertEqual([("2003-01-01", "2004-12-31"), ("2005-01-01", "2005-12-31")],
                             [(p["start_date"], p["end_date"]) for p in windows])

    def test_sealed_lane_is_retained(self):
        plan, query = rd_series.replacement(self.row, self.axes, SOURCE)[0]
        item = manifest.item_from(plan, query, STAMP)
        self.assertEqual(("B04", "SERIES_RANGE", "TAIEX"), (item["lane"], item["mode"], item["scope"]))
        self.assertIn(SOURCE["sha256"], str(item["evidence"]))

    def test_resume_never_recreates_the_sealed_requests(self):
        a, anchor, checkpoint, done, _ = self.render(self.cursor)
        b, _, end, done_later, _ = self.render(checkpoint, limit=10)
        event = checkpoint["index_series_revision"]
        self.assertEqual(58, event["superseded_dispatches"])
        self.assertEqual([42], anchor["offsets"])
        self.assertEqual([101], checkpoint["offsets"])
        self.assertEqual([104], end["offsets"])
        self.assertEqual(4, len({item["request_id"] for item in a + b}))
        self.assertEqual(["TAIEX", "TPEx"], [item["scope"] for item in (a + b)[:2]])
        self.assertFalse(done)
        self.assertTrue(done_later)

    def test_old_cursor_can_already_have_exhausted_its_original_scope(self):
        a, _, checkpoint, done, _ = self.render(self.cursor | {"offsets": [100]}, limit=10)
        self.assertEqual(0, checkpoint["index_series_revision"]["superseded_dispatches"])
        self.assertEqual(4, len(a))
        self.assertTrue(done)

    def test_altered_revision_checkpoint_is_rejected(self):
        _, _, checkpoint, _, _ = self.render(self.cursor)
        checkpoint["index_series_revision"]["source"] = {"sha256": "0" * 64}
        with self.assertRaisesRegex(RehearsalError, "RD_INDEX_REVISION_CHANGED"):
            self.render(checkpoint)

    def test_native_response_cannot_include_the_other_index(self):
        plan, query = rd_series.replacement(self.row, self.axes, SOURCE)[0]
        item = manifest.item_from(plan, query, STAMP)
        correct = {"date": "2003-01-03", "stock_id": "TAIEX", "price": 132.1}
        raw = encode({"status": 200, "data": [correct]})
        _, rows, _ = bronze_capture.page_response(item, query, raw)
        self.assertEqual([correct], rows)
        mixed = encode({"status": 200, "data": [correct, correct | {"stock_id": "TPEx"}]})
        with self.assertRaisesRegex(RehearsalError, "BRONZE_WRONG_RESPONSE_ENTITY"):
            bronze_capture.page_response(item, query, mixed)

    def test_only_an_exact_revised_query_gets_staged_original_priority(self):
        candidate = {"item": {"dataset": "Report"}}
        query = {"dataset": "Report", "start_date": "2000-01-01", "end_date": "2000-01-01"}
        witnesses = {"Report": {"reusable_capture": {"query": query}}}
        with patch("scripts.r11_backer.rd_contracts.adjust", return_value=[{"parameters": query}]):
            self.assertTrue(rd_repairs.staged_original_matches(candidate, witnesses))
        with patch("scripts.r11_backer.rd_contracts.adjust", return_value=[{"parameters": query | {"end_date": "2000-01-02"}}]):
            self.assertFalse(rd_repairs.staged_original_matches(candidate, witnesses))

    def test_options_repair_has_distinct_circuit_and_bounded_full_coverage(self):
        template = self.row["normal"][0]
        plan = template | {"dataset": rd_contracts.OPTIONS, "raw_limit": 8 * 1024**2, "lane": "B08",
                           "contract": template["contract"] | {"dataset": rd_contracts.OPTIONS, "identity_field": "futures_id"}}
        query = {"dataset": rd_contracts.OPTIONS, "data_id": "TXO", "start_date": "2013-12-02", "end_date": "2016-12-01"}
        parent = manifest.item_from(plan, query, STAMP)
        witness = SOURCE | {"dataset": rd_contracts.OPTIONS, "revision": rd_contracts.OPTION_REPAIR}
        children = rd_contracts.adjust(parent, {rd_contracts.OPTIONS: witness}, repair={"request_id": parent["request_id"]})
        self.assertEqual(19, len(children))
        self.assertEqual([(x["start"], x["end"]) for x in children], list(rd_contracts.split_dates(parent["start"], parent["end"], 60)))
        self.assertEqual({bulk_manifest.MAX_RAW}, {x["raw_limit"] for x in children})
        self.assertEqual({bulk_manifest.RD_OPTIONS_VERSION}, {x["source_version"] for x in children})
        self.assertNotEqual(rd_contracts.circuit_key(parent), rd_contracts.circuit_key(children[0]))
        states = {child["task_id"]: {"status": bronze_capture.VERIFIED} for child in children}
        acted, fixed = rd_contracts.completed_repairs({"items": children}, states)
        self.assertEqual(([parent["request_id"]], [parent["request_id"]]), (acted, fixed))
        states[children[-1]["task_id"]]["status"] = "REPAIR"
        self.assertEqual(([parent["request_id"]], []), rd_contracts.completed_repairs({"items": children}, states))
