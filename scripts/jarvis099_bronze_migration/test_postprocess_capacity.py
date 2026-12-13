import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from capacity_audit import inspect_bytes, sha
from postprocess_capacity import analyze, load_parts


def source(name, body, fid, lane):
    return dict(id=fid, name=name, path='2000/' + lane + '/2000-01/' + name,
                lane=lane, size=str(len(body)), sha256Checksum=sha(body),
                category='original')


def zipped(items):
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w', compression=zipfile.ZIP_DEFLATED) as z:
        for name, content in items:
            z.writestr(name, content)
    return out.getvalue()


class PostprocessTests(unittest.TestCase):
    def fixture(self):
        payload = b'date,close\n2000-01-01,12\n'
        a = zipped([('data.csv', payload), ('manifest.json', b'{"v":1}')])
        b = zipped([('data.csv', payload), ('manifest.json', b'{"v":2}')])
        gz = gzip.compress(payload, mtime=0)
        rows = [source('a.zip', a, 'a', 'TWSE'), source('b.zip', b, 'b', 'TPEx'),
                source('plain.csv', payload, 'p1', 'TWSE'),
                source('plain.csv', payload, 'p2', 'TPEx'),
                source('data.gz', gz, 'g', 'FinMind_Backer')]
        records = {r['id']: inspect_bytes(r, body)
                   for r, body in [(rows[0], a), (rows[1], b), (rows[4], gz)]}
        return payload, rows, records

    def test_container_member_and_cross_lane_duplicates_are_separate(self):
        payload, rows, records = self.fixture()
        summary, detail = analyze(rows, records, [])
        self.assertTrue(summary['full_capacity_complete'])
        self.assertEqual(summary['physical_file_identity']['extra_occurrences'], 1)
        self.assertEqual(summary['physical_file_identity']['byte_identical_redundancy_bytes'], len(payload))
        self.assertEqual(summary['zip_member_identity']['extra_occurrences'], 1)
        self.assertEqual(summary['zip_member_identity']['duplicate_groups_across_containers'], 1)
        union = summary['byte_identical_payload_content_union_one_level']
        self.assertEqual(union['gross_bytes'], 5 * len(payload) + 14)
        self.assertEqual(union['unique_bytes'], len(payload) + 14)
        self.assertEqual(union['extra_occurrences'], 4)
        self.assertEqual(union['cross_lane_groups'], 1)
        self.assertEqual(union['matched_representation_groups'], 1)
        # ZIP and GZIP container bytes have not been included as extra payloads.
        keys = set(detail['payloads'])
        self.assertNotIn((rows[0]['sha256Checksum'], int(rows[0]['size'])), keys)
        self.assertNotIn((rows[4]['sha256Checksum'], int(rows[4]['size'])), keys)

    def test_pending_error_or_crc_failure_cannot_be_complete(self):
        payload, rows, records = self.fixture()
        missing = dict(records)
        del missing['b']
        summary, _ = analyze(rows, missing, [])
        self.assertFalse(summary['full_capacity_complete'])
        bad = dict(records)
        bad['b'] = dict(bad['b'], state='ERROR_ARCHIVE_STREAM', expanded_bytes=None)
        summary, _ = analyze(rows, bad, [])
        self.assertFalse(summary['full_capacity_complete'])
        bad = dict(records)
        bad['b'] = dict(bad['b'], crc_verified=False)
        summary, _ = analyze(rows, bad, [])
        self.assertFalse(summary['full_capacity_complete'])
        self.assertEqual(summary['crc_evidence_errors'], 1)

    def test_tdcc_exact_matches_and_nonmatch_are_not_semantic_claims(self):
        payload, rows, records = self.fixture()
        old_member = [{'name': 'old.csv', 'bytes': len(payload), 'sha256': sha(payload)},
                      {'name': 'missing.csv', 'bytes': 7, 'sha256': sha(b'missing')}]
        old = [{'file_id': 'legacy-id', 'path': 'TDCC_ARCHIVE/old.zip',
                'sha256': sha(b'old-container'), 'stored_bytes': len(b'old-container'),
                'expanded_bytes': len(payload) + 7, 'crc_verified': True, 'members': old_member}]
        summary, detail = analyze(rows, records, old)
        self.assertEqual(summary['legacy_tdcc']['status_counts'],
                         {'EXACT_BYTES_FOUND': 1, 'NO_EXACT_MATCH_AT_AUDITED_ONE_LEVEL': 1})
        matched = detail['tdcc_members'][0]
        self.assertEqual(len(matched['matches']), 5)  # 2 plain, 2 ZIP members, 1 GZIP payload.
        self.assertFalse(matched['semantic_equivalence_tested'])
        self.assertFalse(detail['tdcc_archives'][0]['current_outer_file_matches'])
        # Legacy archive contents never inflate current gross size.
        self.assertEqual(summary['capacity']['totals']['one_level_expanded_bytes_known'],
                         5 * len(payload) + 14)

    def test_incomplete_union_marks_legacy_absence_provisional(self):
        payload, rows, records = self.fixture()
        del records['b']
        old = [{'file_id': 'old', 'path': 'old.zip', 'sha256': sha(b'old'), 'stored_bytes': 3,
                'expanded_bytes': 7, 'crc_verified': True,
                'members': [{'name': 'unknown.csv', 'bytes': 7, 'sha256': sha(b'missing')}]}]
        summary, detail = analyze(rows, records, old, publisher_complete=False)
        self.assertEqual(detail['tdcc_members'][0]['status'], 'NOT_FOUND_IN_AUDITED_EVIDENCE_YET')
        self.assertFalse(summary['legacy_tdcc']['complete_for_one_level_exact_match'])

    def test_inherited_gzip_sha_participates_and_is_labeled(self):
        payload, rows, records = self.fixture()
        record = dict(records['g'])
        record['state'] = 'INHERITED_GZIP_LENGTH'
        record['raw_sha'] = record.pop('expanded_sha256')
        record['length_evidence'] = 'HISTORICAL_RECEIPT'
        records['g'] = record
        _, detail = analyze(rows, records, [])
        refs = detail['payloads'][(sha(payload), len(payload))]
        gzip_ref = next(r for r in refs if r['kind'] == 'CURRENT_GZIP_EXPANDED_PAYLOAD')
        self.assertEqual(gzip_ref['hash_evidence'], 'HISTORICAL_RECEIPT')
        self.assertFalse(gzip_ref['fresh_stream_verified'])

    def test_capacity_can_be_known_while_payload_hash_union_is_incomplete(self):
        payload, rows, records = self.fixture()
        records['b'] = {k: v for k, v in records['b'].items() if k != 'members'}
        summary, _ = analyze(rows, records, [])
        self.assertTrue(summary['full_capacity_complete'])
        self.assertFalse(summary['byte_identical_payload_content_union_one_level']['full_one_level_union_complete'])
        self.assertEqual(summary['zip_member_hash_lists_missing'], 1)

    def test_part_file_names_do_not_replace_hash_verification(self):
        body = gzip.compress(json.dumps([{'file_id': 'one'}]).encode())
        checkpoint = {'parts': [{'id': 'private-ref', 'sha256': sha(body), 'bytes': len(body)}]}
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / 'arbitrary-local-name.json.gz').write_bytes(body)
            records, missing = load_parts(folder, checkpoint)
            self.assertEqual(set(records), {'one'})
            self.assertEqual(missing, [])
            (folder / 'arbitrary-local-name.json.gz').write_bytes(b'wrong')
            with self.assertRaises(ValueError):
                load_parts(folder, checkpoint)


if __name__ == '__main__':
    unittest.main()
