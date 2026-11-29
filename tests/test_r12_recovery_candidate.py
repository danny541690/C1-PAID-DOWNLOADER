"""Offline regression tests for the RD recovery candidate (no paid API)."""

import unittest
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from unittest.mock import patch
from urllib.error import HTTPError

from scripts.r11_backer import drive_retry, live_recovery_canary as ledger


class ImmutableLedgerRecoveryTests(unittest.TestCase):
    def test_transient_create_reuses_reserved_id(self):
        value = {"test": 1}
        attempted = []

        def create(*args, **kwargs):
            attempted.append(kwargs["file_id"])
            self.assertEqual(drive_retry.rc_policy(), "deferred")
            self.assertFalse(kwargs["lookup"])
            if len(attempted) == 1:
                raise HTTPError("https://example.invalid", 500, "temporary", {}, None)
            return "reserved"

        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value=None), \
                patch.object(ledger, "read_json", return_value={"ids": ["reserved"]}) as ids, \
                patch.object(ledger, "ensure", side_effect=create), \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 1}'), \
                patch.object(drive_retry, "sleep") as pause:
            self.assertEqual(ledger.write_json("parent", "x.json", value, "access"), "reserved")
            self.assertEqual(attempted, ["reserved", "reserved"])
            ids.assert_called_once()
            pause.assert_called_once_with(60)

    def test_existing_ledger_is_read_not_recreated(self):
        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value={"id": "existing"}), \
                patch.object(ledger, "read_json") as reserve, \
                patch.object(ledger, "ensure", return_value="existing") as ensure, \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 1}'):
            self.assertEqual(ledger.write_json("parent", "x.json", {"test": 1}, "access"), "existing")
            reserve.assert_not_called()
            self.assertFalse(ensure.call_args.kwargs["create"])

    def test_mismatched_existing_ledger_fails_closed(self):
        with drive_retry.recovery_policy(), \
                patch.object(ledger, "find", return_value={"id": "existing"}), \
                patch.object(ledger, "ensure", return_value="existing"), \
                patch.object(ledger, "verify_private_folder"), \
                patch.object(ledger, "read_private_file", return_value=b'{"test": 2}'):
            with self.assertRaisesRegex(ValueError, "LEDGER_READBACK"):
                ledger.write_json("parent", "x.json", {"test": 1}, "access")

    def test_context_is_copied_to_independent_threads(self):
        with drive_retry.recovery_policy(), ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(copy_context().run, drive_retry.rc_policy) for _ in range(2)]
            self.assertEqual([future.result() for future in futures], ["shared", "shared"])


if __name__ == "__main__":
    unittest.main()
