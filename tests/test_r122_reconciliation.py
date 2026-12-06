import unittest
from unittest.mock import patch

from scripts.r11_backer import r122_intake, r122_verify


class ReconciliationTests(unittest.TestCase):
    def test_manifest_hashes_have_different_roles(self):
        ordinal = 2
        summary = {"batch_number": ordinal, "manifest_sha256": "batch_sha", "commit_master_sequence": 7,
                   "batch_journal_sha256": "checkpoint",
                   "artifacts": {name: {"file_id": name, "sha256": name} for name in r122_intake.FILES[:2]}}
        batch = {"batch_number": ordinal, "index_sha256": "sealed_sha"}
        artifact = {"batch": ordinal, "manifest_sha256": "sealed_sha", "batch_journal_sha256": "checkpoint"}
        class Stub:
            access = None
            def child(self, folder, name):
                return {"id": "summary"}
            def checked(self, ident, sha):
                if ident == "summary":
                    return summary
                if ident == "batch":
                    return batch
                return artifact
        master = {"anchor": {"folder_id": "folder", "sha256": "batch_sha", "summary_sha256": "summary_sha",
                             "file_id": "batch"}, "master_sequence": 7}
        with patch.object(r122_intake, "verify_private_folder"):
            self.assertEqual(r122_intake.select_reports(Stub(), ordinal, master)["summary"], summary)
            artifact["manifest_sha256"] = "batch_sha"
            with self.assertRaisesRegex(ValueError, "ARTIFACT_LINK"):
                r122_intake.select_reports(Stub(), ordinal, master)

    def test_gap_groups_skip_existing_capture_and_stop_at_nontrading_day(self):
        state = "CONFIRMED_NO_EXISTING_TXO_CAPTURE_FOR_OFFICIAL_DATE"
        rows = [{"date": f"2025-07-{i}", "parent_request_id": "p", "state": s}
                for i, s in ((21, state), (22, state), (23, "EXISTING_NATIVE_OBSERVATIONS"), (24, state), (28, state))]
        result = r122_verify.group_txo_missing(rows)
        self.assertEqual([x["days"] for x in result], [["2025-07-21", "2025-07-22"], ["2025-07-24"], ["2025-07-28"]])

    def test_empty_remains_unclassified_without_a_source_witness(self):
        query = {"dataset": "TaiwanOptionDaily", "data_id": "TXO", "start_date": "2025-07-21", "end_date": "2025-07-22"}
        row = {"query": query, "dataset": "TaiwanOptionDaily", "mode": "ENTITY_RANGE"}
        path = "DUAL_SHA_EMPTY_VERIFIED"
        result = r122_verify.classify_empty(row, {}, {}, set(), {}, {}, path)
        self.assertEqual(result[0], "EMPTY_UNCLASSIFIED_EVIDENCE_PENDING")
        result = r122_verify.classify_empty(row, {}, {}, set(), {"2025-07-21": {}}, {}, path)
        self.assertEqual(result[0], "TAIFEX_HAS_TXO_ON_DATES_EMPTY_AT_FINMIND")

    def test_original_sha_missing_is_distinct_from_sha_failure(self):
        page = {"file_id": "p", "bytes": 10, "packed_sha": "digest"}
        folder = "f"
        m = {"size": "10", "parents": ["f"], "shared": False}
        self.assertEqual(r122_verify.object_status(page, folder, {folder: {"p": m}}), "CURRENT_SHA_UNAVAILABLE_PRIOR_V06")
        m["sha256Checksum"] = "wrong"
        self.assertEqual(r122_verify.object_status(page, folder, {folder: {"p": m}}), "CURRENT_DRIVE_SHA_MISMATCH")


if __name__ == "__main__":
    unittest.main()
