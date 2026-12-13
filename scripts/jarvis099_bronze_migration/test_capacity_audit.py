import gzip
import io
import json
import struct
import threading
import unittest
import zipfile

from capacity_audit import (ArchiveWorker, DriveError, Hold, Publisher, adjust_rate,
                            encode, inherit_lengths, inspect_bytes, originals,
                            safe_error, sha, status_for, summarize)


def row(name, body, fid='fixture-id', lane='Synthetic'):
    return dict(id=fid, name=name, path='2000/' + lane + '/2000-01/' + name,
                lane=lane, size=str(len(body)), sha256Checksum=sha(body),
                category='original')


def zipped(items, compression=zipfile.ZIP_DEFLATED):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', compression=compression) as z:
        for name, data in items:
            z.writestr(name, data)
    return buf.getvalue()


class ArchiveTests(unittest.TestCase):
    def test_gzip_measures_multimember_stream_and_sha(self):
        payload = gzip.compress(b'abc', mtime=0) + gzip.compress(b'defg', mtime=0)
        result = inspect_bytes(row('test.json.gz', payload), payload)
        self.assertEqual(result['state'], 'VERIFIED_GZIP_STREAM')
        self.assertEqual(result['expanded_bytes'], 7)
        self.assertEqual(result['expanded_sha256'], sha(b'abcdefg'))
        self.assertEqual(result['market_quality'], 'UNKNOWN')

    def test_hash_mismatch_never_accepts_expanded_size(self):
        payload = gzip.compress(b'original', mtime=0)
        result = inspect_bytes(row('x.gz', payload), payload + b'changed')
        self.assertEqual(result['state'], 'ERROR_STORED_SIZE_OR_SHA')
        self.assertIsNone(result['expanded_bytes'])

    def test_gzip_crc_error_is_recorded_not_reported_complete(self):
        data = bytearray(gzip.compress(b'original', mtime=0))
        data[-8] ^= 1
        data = bytes(data)
        result = inspect_bytes(row('x.gz', data), data)
        self.assertEqual(result['state'], 'ERROR_ARCHIVE_STREAM')
        self.assertIsNone(result['expanded_bytes'])

    def test_zip_crc_and_control_sizes_with_no_extraction(self):
        payload = zipped([('data.csv', b'a,b\n1,2\n'), ('README.md', b'example')])
        result = inspect_bytes(row('x.zip', payload), payload)
        self.assertEqual(result['state'], 'VERIFIED_ZIP_STREAM')
        self.assertEqual(result['expanded_bytes'], 15)
        self.assertTrue(result['crc_verified'])
        self.assertEqual(result['member_name_groups']['control_named']['bytes'], 7)

    def test_zip_corrupt_member_crc_is_failure(self):
        payload = bytearray(zipped([('data.csv', b'abcdef')], zipfile.ZIP_STORED))
        # Local header fixed-size area is 30 bytes; filename is 8 bytes.
        payload[38] ^= 1
        payload = bytes(payload)
        result = inspect_bytes(row('x.zip', payload), payload)
        self.assertEqual(result['state'], 'ERROR_ARCHIVE_STREAM')

    def test_expansion_limit_is_unknown_not_zero(self):
        payload = gzip.compress(b'a' * 1024, mtime=0)
        result = inspect_bytes(row('x.gz', payload), payload, max_expanded=100)
        self.assertEqual(result['state'], 'LIMIT_EXPANDED_BYTE_LIMIT')
        self.assertIsNone(result['expanded_bytes'])
        payload = zipped([('a.csv', b'a' * 1024)])
        result = inspect_bytes(row('x.zip', payload), payload, max_expanded=100)
        self.assertEqual(result['declared_expanded_bytes'], 1024)
        self.assertIsNone(result['expanded_bytes'])

    def test_nested_is_one_level_and_unsafe_path_is_flagged(self):
        nested = zipped([('payload.csv', b'expanded text')])
        payload = zipped([('../escape.csv', b'abc'), ('nested.zip', nested)])
        result = inspect_bytes(row('x.zip', payload), payload)
        self.assertEqual(result['expanded_bytes'], 3 + len(nested))
        self.assertEqual(result['nested_archive_members'], 1)
        self.assertEqual(result['unsafe_member_paths'], 1)
        self.assertEqual(result['expanded_scope'], 'one_archive_level')

    def test_different_containers_preserve_same_data_member_hash(self):
        content = b'date,close\n2000-01-01,12.5\n'
        a = zipped([('data.csv', content), ('manifest.json', b'{"revision":1}')])
        b = zipped([('data.csv', content), ('manifest.json', b'{"revision":2}')])
        self.assertNotEqual(sha(a), sha(b))
        first = inspect_bytes(row('a.zip', a, 'a'), a)
        second = inspect_bytes(row('b.zip', b, 'b'), b)
        ma = {m['name']: m for m in first['members']}
        mb = {m['name']: m for m in second['members']}
        self.assertEqual(ma['data.csv']['sha256'], mb['data.csv']['sha256'])
        self.assertEqual(ma['data.csv']['bytes'], len(content))
        self.assertNotEqual(ma['manifest.json']['sha256'], mb['manifest.json']['sha256'])


class EvidenceTests(unittest.TestCase):
    def test_inherited_gzip_must_bind_to_stored_hash_and_id(self):
        packed = gzip.compress(b'abc', mtime=0)
        source = row('x.gz', packed)
        evidence = dict(file_id=source['id'], bytes=len(packed), packed_sha=sha(packed),
                        raw_bytes=3, raw_sha=sha(b'abc'), raw_size_evidence='TEST_RECEIPT')
        data = gzip.compress((json.dumps(evidence) + '\n').encode())
        result = inherit_lengths(data, {source['id']: source}, 'gzip')
        self.assertEqual(result[source['id']]['expanded_bytes'], 3)
        self.assertFalse(result[source['id']]['fresh_content_check'])
        evidence['packed_sha'] = '0' * 64
        data = gzip.compress((json.dumps(evidence) + '\n').encode())
        with self.assertRaises(Hold):
            inherit_lengths(data, {source['id']: source}, 'gzip')

    def test_zip_historical_size_requires_explicit_expansion_scope(self):
        packed = zipped([('x.txt', b'123')])
        source = row('x.zip', packed)
        evidence = dict(file_id=source['id'], bytes=len(packed), packed_sha=sha(packed), expanded_bytes=3)
        data = gzip.compress((json.dumps(evidence) + '\n').encode())
        with self.assertRaises(Hold):
            inherit_lengths(data, {source['id']: source}, 'zip')

    def test_summary_does_not_count_pending_or_errors_as_known_zero(self):
        first = gzip.compress(b'abc', mtime=0)
        second = gzip.compress(b'def', mtime=0)
        rows = [row('a.gz', first, 'a'), row('b.gz', second, 'b'), row('c.csv', b'xyz', 'c')]
        records = {'a': inspect_bytes(rows[0], first)}
        summary = summarize(rows, records)
        self.assertEqual(summary['totals']['one_level_expanded_bytes_known'], 6)
        self.assertEqual(summary['totals']['archives_pending'], 1)
        self.assertFalse(summary['totals']['one_level_capacity_complete'])
        records['b'] = inspect_bytes(rows[1], b'bad')
        summary = summarize(rows, records)
        self.assertEqual(summary['totals']['archives_errors'], 1)
        self.assertEqual(summary['totals']['archives_pending'], 0)
        self.assertFalse(summary['totals']['one_level_capacity_complete'])

    def test_final_scope_approval_is_required(self):
        payload = gzip.compress(b'abc')
        rows = [row('x.gz', payload)]
        parts = [{'id': 'fixture-ref', 'bytes': 10, 'sha256': 'fixture-sha'}]
        cp = dict(total_eligible_original_files=1,
            source_snapshot_manifest=dict(immutable=True, sha256=sha(encode(parts))),
            r3=dict(scans=dict(source=dict(done=True, objects=1, parts=parts)),
                    scope=dict(bytes=len(payload), lanes={'Synthetic': 1},
                               duplicate_or_unsafe=0, unknown_extensions={})))
        self.assertEqual(len(originals(cp, rows)), 1)
        cp['r3']['scope']['bytes'] += 1
        with self.assertRaises(Hold):
            originals(cp, rows)

    def test_prior_errors_with_no_pending_are_not_complete(self):
        packed = gzip.compress(b'abc')
        source = row('x.gz', packed)
        failed = inspect_bytes(source, b'bad')
        summary = summarize([source], {source['id']: failed})
        self.assertEqual(status_for(summary), 'PARTIAL_ERRORS')
        self.assertEqual(status_for(summary, blocked=True), 'BLOCKED_GLOBAL_ACCESS')


class RuntimeControlTests(unittest.TestCase):
    def test_hard_error_stops_later_reads_and_keeps_unread_files_pending(self):
        packed = gzip.compress(b'abc')
        rows = [row('a.gz', packed, 'a'), row('b.gz', packed, 'b')]

        class RejectingDrive:
            calls = []
            def read(self, fid):
                self.calls.append(fid)
                raise DriveError(401, 'invalid_grant')

        d = RejectingDrive()
        worker = ArchiveWorker(d)
        first = worker(rows[0])
        self.assertIsNone(worker(rows[1]))
        self.assertEqual(d.calls, ['a'])
        self.assertEqual(worker.first_failure['reason'], 'invalid_grant')
        summary = summarize(rows, {'a': first})
        self.assertEqual(summary['totals']['archives_pending'], 1)
        self.assertEqual(summary['totals']['archives_errors'], 1)
        self.assertEqual(status_for(summary, blocked=worker.blocked.is_set()), 'BLOCKED_GLOBAL_ACCESS')

    def test_individual_read_error_does_not_stop_other_files(self):
        packed = gzip.compress(b'abc')
        rows = [row('a.gz', packed, 'a'), row('b.gz', packed, 'b')]

        class MixedDrive:
            def read(self, fid):
                if fid == 'a':
                    raise DriveError(404, 'notFound')
                return packed

        worker = ArchiveWorker(MixedDrive())
        self.assertEqual(worker(rows[0])['state'], 'ERROR_SOURCE_READ')
        self.assertEqual(worker(rows[1])['state'], 'VERIFIED_GZIP_STREAM')
        self.assertFalse(worker.blocked.is_set())

    def test_rate_grows_only_on_clean_window_and_stays_capped(self):
        class FakeRateDrive:
            _rps = 6.0
            _gate = threading.Lock()
            faster_calls = 0
            def faster(self):
                self.faster_calls += 1
                self._rps += 2

        d = FakeRateDrive()
        self.assertEqual(adjust_rate(d, {'errors': 0, 'limited': 0, 'retries': 0}), 8.0)
        self.assertEqual(adjust_rate(d, {'errors': 1, 'limited': 1, 'retries': 1}), 8.0)
        self.assertEqual(d.faster_calls, 1)
        d._rps = 16.0
        self.assertEqual(adjust_rate(d, {'errors': 0, 'limited': 0, 'retries': 0}), 16.0)

    def test_safe_error_does_not_expose_arbitrary_messages(self):
        self.assertEqual(safe_error(ValueError('private-path-or-payload')), {'kind': 'ValueError'})
        self.assertEqual(safe_error(Hold('private-file-id'))['reason'], 'HOLD')
        self.assertEqual(safe_error(DriveError(403, 'private-provider-detail'))['reason'], 'UNRECOGNIZED')


class FakeDrive:
    def __init__(self):
        self.files = {}
        self.counter = 0
        self.written_parents = []

    def children(self, parent, name):
        return [dict(v['meta']) for v in self.files.values()
                if v['meta']['parents'] == [parent] and v['meta']['name'] == name]

    def create(self, parent, name, data, mime):
        self.counter += 1
        fid = 'fake-' + str(self.counter)
        meta = dict(id=fid, name=name, parents=[parent], ownedByMe=True, shared=False, trashed=False)
        self.files[fid] = dict(meta=meta, data=data)
        self.written_parents.append(parent)
        return dict(meta)

    def read(self, fid):
        return self.files[fid]['data']

    def get(self, fid):
        return dict(self.files[fid]['meta'])

    def update(self, fid, data):
        self.files[fid]['data'] = data
        return self.get(fid)


class PublisherTests(unittest.TestCase):
    def test_resume_preserves_exactly_once_aggregation(self):
        d = FakeDrive()
        pub = Publisher(d, 'private-audit-folder', 'config-sha', 'snapshot-sha')
        packed = gzip.compress(b'abc')
        source = row('a.gz', packed, 'a')
        record = inspect_bytes(source, packed)
        pub.chunk([record])
        pub.save(summarize([source], {'a': record}), 'COMPLETE')
        restarted = Publisher(d, 'private-audit-folder', 'config-sha', 'snapshot-sha')
        resumed = restarted.resume()
        summary = summarize([source], resumed)
        self.assertEqual(summary['totals']['one_level_expanded_bytes_known'], 3)
        self.assertEqual(set(d.written_parents), {'private-audit-folder'})
        self.assertEqual(len(resumed), 1)

    def test_competing_checkpoint_update_is_rejected(self):
        d = FakeDrive()
        pub = Publisher(d, 'private-audit-folder', 'c', 's')
        pub.save({}, 'AUDITING')
        d.files[pub.meta['id']]['data'] = b'{}'
        with self.assertRaises(Hold):
            pub.save({}, 'AUDITING')

    def test_duplicate_completed_file_ids_in_resume_are_rejected(self):
        d = FakeDrive()
        pub = Publisher(d, 'private-audit-folder', 'c', 's')
        record = {'file_id': 'one'}
        pub.chunk([record])
        pub.chunk([record])
        pub.save({}, 'AUDITING')
        with self.assertRaises(Hold):
            pub.resume()


if __name__ == '__main__':
    unittest.main()
