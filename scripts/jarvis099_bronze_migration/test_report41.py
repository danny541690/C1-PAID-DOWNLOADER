import csv
import io
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from journal import Hold, encode, sha
from report41 import save_report


def ref(number):
    return dict(id=f'blob{number}', bytes=100, sha256=sha(str(number).encode()))


class PrivateReportTests(unittest.TestCase):
    def setUp(self):
        d = Mock()
        self.s = dict(plan=ref(0), plan_hash='plan', round='round', verified_digest='unchanged')
        self.j = SimpleNamespace(d=d, guard=Mock(), info={'run_id': 7}, folder='private',
                                 r={'repair41': self.s}, blob=Mock(return_value=ref('json')))
        self.bad_meta = {}

        def create(folder, name, body, mime):
            self.raw = body
            self.meta = dict(id='csv', name=name, parents=[folder], mimeType=mime, shared=False,
                             ownedByMe=True, trashed=False)
            self.meta.update(self.bad_meta)
            return self.meta

        d.create.side_effect = create
        d.read.side_effect = lambda key: self.raw
        self.cases, self.latest, self.predecessors, self.events = {}, {}, {}, {}
        for number in range(41, 0, -1):
            legacy = number == 41
            key = f'source{number}'
            name = f'樣本,{number}.gz'
            row = dict(id=key, path='year/lane/' + name, name=name, parents=['src'], size='7',
                       sha256Checksum='digest', md5Checksum='md5', version='2', modifiedTime='time')
            old = dict(id=key, attempts=int(legacy), quality='UNKNOWN',
                       state='COPY_RESULT_UNKNOWN' if legacy else 'HOLD',
                       reason='unknown' if legacy else 'internalError')
            start = dict(ref=ref(1), index=number, sha256=sha(encode(old)))
            self.cases[key] = dict(case_no=number, source=row, parent='dst', op=f'op{number}',
                                   original=old, original_predecessor=start,
                                   reserved_target_id=None if legacy else f'dest{number}',
                                   actions=['reconcile'] if legacy else ['copy'],
                                   preflight={'source_version': '2'})
            event = dict(id=key, attempts=1, state='COPY_RESULT_UNKNOWN' if legacy else 'VERIFIED',
                         authorization={'current_predecessor': start}, post='none' if legacy else 'confirmed',
                         reason='no_candidate' if legacy else 'matched',
                         http=None if legacy else 200, phase='check' if legacy else 'copy',
                         observation={}, target_id=None if legacy else f'dest{number}')
            self.events[key] = [event]
            self.latest[key] = event
            self.predecessors[key] = dict(ref=ref(2), index=number, sha256=sha(encode(event)))

    def save(self):
        save_report(self.j, self.cases, self.latest, self.predecessors, self.events)
        return self.j.blob.call_args.args[1]

    def test_bom_csv_plus_json_chain_and_old_uncertainty(self):
        report = self.save()
        rows = list(csv.DictReader(io.StringIO(self.raw.decode('utf-8-sig'))))
        self.assertTrue(self.raw.startswith(b'\xef\xbb\xbf'))
        self.assertEqual([int(r['case_no']) for r in rows], list(range(1, 42)))
        self.assertEqual(rows[0]['source_name'], '樣本,1.gz')
        self.assertEqual((rows[0]['source_parent'], rows[0]['parent']), ('src', 'dst'))
        self.assertEqual((rows[0]['old_http'], rows[0]['http']), ('', '200'))
        self.assertEqual(json.loads(rows[0]['latest_receipt']), self.predecessors['source1'])
        self.assertEqual((rows[-1]['reserved_target_id'], rows[-1]['verified_target_id']), ('', ''))
        self.assertEqual((rows[-1]['confirmed_posts'], rows[-1]['uncertain_posts']), ('0', '1'))
        self.assertIn('只讀', rows[-1]['next_action'])
        self.assertEqual(report['events'], self.events)
        summary = report['summary']
        self.assertEqual((summary['confirmed_posts'], summary['uncertain_posts']), (40, 1))
        self.assertEqual((summary['verified'], summary['verified_bytes']), (40, 280))
        self.assertEqual(report['quality'], 'COPY_INTEGRITY_ONLY')
        self.assertFalse(report['raw'] or report['pit'])
        self.assertEqual(self.s['csv']['sha256'], sha(self.raw))
        self.assertEqual(self.s['csv']['bytes'], len(self.raw))
        self.assertEqual(self.s['report'], ref('json'))

    def test_preflight_and_failed_reservation_not_counted_as_posts(self):
        sid = 'source2'
        first = dict(self.latest[sid], post='none', state='HOLD', target_id=None, http=403)
        self.events[sid].insert(0, first)
        second = self.latest[sid]
        second.update(attempts=2, post='uncertain')
        second['authorization'] = {'current_predecessor': {'ref': ref(3)}}
        row = self.save()['rows'][1]
        self.assertNotEqual(row['original_predecessor'], row['current_predecessor'])
        self.assertEqual((row['new_attempts'], row['confirmed_posts'], row['uncertain_posts']), (2, 0, 1))

    def test_incomplete_scope_stops_before_writes(self):
        del self.cases['source41']
        with self.assertRaises(Hold):
            self.save()
        self.j.d.create.assert_not_called()
        self.j.blob.assert_not_called()

    def test_csv_identity_and_readback_fail_closed(self):
        for bad in ({'shared': True}, {'parents': ['other']}, {}):
            self.bad_meta = bad
            self.j.d.read.side_effect = lambda _: b'truncated'
            with self.assertRaises(Hold):
                self.save()
            self.j.blob.assert_not_called()
            self.assertNotIn('csv', self.s)

    def test_unconfirmed_json_never_stages_partial_refs(self):
        self.j.blob.side_effect = Hold('unconfirmed')
        with self.assertRaises(Hold):
            self.save()
        self.assertNotIn('csv', self.s)
        self.assertNotIn('report', self.s)
        self.j.d.create.assert_called_once()


if __name__ == '__main__':
    unittest.main()
