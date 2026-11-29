"""Targeted coverage for the verified large native response path."""

import gzip
from io import BytesIO
from tempfile import TemporaryFile
from unittest import TestCase
from unittest.mock import patch

from scripts.r11_backer import bronze_capture, bulk_manifest, rd_contracts, rd_json_stream, rd_large
from scripts.r11_backer.integration_pilot import digest, encode
from tests.test_r12_v26rd import item, witness


def large_item():
    old = item(rd_contracts.BALANCE, start="2020-06-30")
    return rd_contracts.adjust(old, witness(rd_contracts.BALANCE, "MARKET_DAY_LARGE_STREAM"))[0]


def fixed_gzip(raw):
    packed = gzip.compress(raw, mtime=0)
    return rd_large.PackedOriginal(BytesIO(packed), len(packed), digest(packed), raw_sha=digest(raw))


class LargeTests(TestCase):
    def test_only_balance_sheet_can_expand_its_legal_single_day_cap(self):
        row = large_item()
        self.assertEqual(row["raw_limit"], 64 * 1024**2)
        self.assertEqual(row["parameters"]["start_date"], row["parameters"]["end_date"])
        with self.assertRaisesRegex(ValueError, "RD_LARGE_NATIVE_SCOPE"):
            rd_contracts.adjust(item(), witness(rd_contracts.FIXED, "MARKET_DAY_LARGE_STREAM"))

    def test_rows_and_multiset_match_the_existing_bronze_implementation(self):
        row = large_item()
        values = [{"date": row["start"], "value": "中文"}, {"date": row["start"], "value": 3}] * 2
        raw = encode({"status": 200, "data": values})
        large = fixed_gzip(raw)
        try:
            shape = rd_large.inspect(row, large)
        finally:
            large.close()
        self.assertEqual(shape["rows"], 4)
        expected = digest(encode(sorted(bronze_capture.logical_keys(row, values))))
        self.assertEqual(shape["observed_key_set_sha256"], expected)
        self.assertEqual(shape["raw_sha"], digest(raw))

    def test_exact_date_and_native_unpaginated_shape(self):
        row = large_item()
        for scenario, reason in (
            ({"status": 200, "data": [{"date": "2020-07-01"}]}, "RD_RESPONSE_OUTSIDE_REVISED_WINDOW"),
            ({"status": 200, "data": [], "next_page": "partial-data"}, "BRONZE_INCOMPLETE_PAGINATION"),
        ):
            with self.subTest(reason=reason):
                payload = fixed_gzip(encode(scenario))
                try:
                    with self.assertRaisesRegex(ValueError, reason):
                        rd_large.inspect(row, payload)
                finally:
                    payload.close()

    def test_numeric_and_utf8_tokens_can_span_chunks(self):
        raw = '{"status":200,"number":2.554e-5,"data":[{"date":"2020-06-30","value":"分段串流"}]}'.encode()
        for size in range(1, 13):
            rows = []
            with patch.object(rd_json_stream, "CHUNK", size):
                result = rd_json_stream.envelope(BytesIO(raw), rows.append)
            self.assertEqual(result["number"], 2.554e-5)
            self.assertEqual(rows[0]["value"], "分段串流")

    def test_bad_transport_length_is_rejected_before_acceptance(self):
        row = large_item()
        raw = encode({"status": 200, "data": []})

        class Response(BytesIO):
            status = 200
            headers = {"Content-Length": str(len(raw) + 4)}

        with patch.object(rd_large, "opener", return_value=Response(raw)):
            with self.assertRaisesRegex(ValueError, "TRUNCATED_CONTENT_LENGTH"):
                rd_large.capture("fixture-only", row)

    def test_rejects_a_partial_json_document(self):
        value = fixed_gzip(b'{"status":200,"data":[{"date":"2020-06-30"')
        try:
            with self.assertRaisesRegex(ValueError, "BRONZE_INVALID_JSON"):
                rd_large.inspect(large_item(), value)
        finally:
            value.close()

    def test_large_capture_spools_the_original_in_chunks(self):
        row = large_item()
        data = encode({"date": row["start"], "value": "A" * 1000})

        class Response:
            status, headers = 200, {}

            def __init__(self, file):
                self.file = file

            def read(self, amount):
                assert 0 <= amount <= 128 * 1024
                return self.file.read(amount)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        with TemporaryFile() as raw:
            raw.write(b'{"status":200,"data":[' + (data + b",") * 26_000 + data + b"]}")
            raw.seek(0)
            with patch.object(rd_large, "opener", return_value=Response(raw)):
                packed, shape = rd_large.capture("fixture-only", row)
            try:
                self.assertGreater(shape["raw_bytes"], bulk_manifest.MAX_RAW)
                self.assertEqual(shape["rows"], 26_001)
                self.assertEqual(packed.raw_sha, shape["raw_sha"])
            finally:
                packed.close()
