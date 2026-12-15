"""Offline end-to-end tests. All IDs, quotes, controls and responses are synthetic."""
from collections import Counter
import io
import time
import unittest
from unittest.mock import Mock, patch
import zipfile

from bronzeqa.history import url_for
from bronzeqa.inventory import FOLDER, PIN, Stop, encode, plan, sha
from bronzeqa.runner import Audit, Pause
from bronzeqa.storage import Store


DAY = '2000-06-01'
SECOND = '2000-06-03'
GROUP = dict(key='TWSE_2000-06_1234', market='TWSE', tier='A2', month='2000-06',
             stock_id='1234', dates=[DAY, SECOND], priority_dates=[SECOND])
QUOTE = encode(dict(date='20000601', stat='OK', tables=[dict(
    title='每日收盤行情', fields='證券代號 證券名稱 開盤價 最高價 最低價 收盤價 成交股數 成交金額 成交筆數'.split(),
    totalCount=1, data=[['1234', '測試', 7, 9, 6, 8, 500, 4000, 3]])]))
REPLY = ('89年06月 1234 測試 日收盤價及月平均收盤價\r\n日期,收盤價\r\n'
         '89/06/01,8\r\n89/06/03,9\r\n月平均收盤價,8.5\r\n').encode('cp950')
TARGETS = {('TWSE', '1234', d) for d in GROUP['dates']}


class MemoryDrive:
    def __init__(self):
        self.entries, self.blobs = {}, {}
        self.reads, self.writes = Counter(), []
        for key in ('state', 'checkpoint'):
            self.add(key, 'controls', key+'.json')['sha256Checksum'] = PIN[key]
        self.add('project', 'tasks', 'project', mime=FOLDER)
        self.add('output', 'project', 'output', mime=FOLDER)

    def add(self, key, parent, name, body=b'', mime='application/json'):
        self.entries[key] = dict(id=key, parents=[parent], name=name, mimeType=mime,
                                 ownedByMe=True, shared=False, trashed=False,
                                 size=str(len(body)), sha256Checksum=sha(body))
        self.blobs[key] = body
        return self.entries[key]

    def children(self, parent, name=None):
        return [dict(f) for f in self.entries.values()
                if f['parents'] == [parent] and (name is None or name == f['name'])]

    def get(self, key):
        return dict(self.entries[key])

    def read(self, key):
        self.reads[key] += 1
        return self.blobs[key]

    def create(self, parent, name, data, mime):
        if parent != 'output' or self.children(parent, name):
            raise AssertionError('writes must be append-only in the audit folder')
        self.writes.append(name)
        return self.add('evidence'+str(len(self.writes)), parent, name, data, mime)


class IntegrationTests(unittest.TestCase):
    def setUp(self):
        network = patch('http.client.HTTPSConnection', side_effect=AssertionError('no network'))
        self.network = network.start()
        self.addCleanup(network.stop)
        self.addCleanup(self.network.assert_not_called)
        self.drive = MemoryDrive()
        self.drive.add('original', 'frozen', 'quote.json', QUOTE)
        self.drive.add('destination', 'bronze', 'quote.json', QUOTE)
        self.row = dict(file_id='original', source='TWSE', dataset='prices',
                        folder_period='2000-06', relative_path='2000/TWSE/2000-06/quote.json',
                        archive_kind='plain', stored_sha256=sha(QUOTE), stored_bytes=str(len(QUOTE)))
        self.live = dict(path=self.row['relative_path'], size=str(len(QUOTE)),
                         sha=sha(QUOTE), accessible=True, version='1')
        self.items = plan({'original': self.row}, {'original': 'destination'},
                          {'destination': self.live})

    def audit(self, run='1-1', epoch='bound'):
        store = Store(self.drive, 'output', 'tasks', 'project', 'checkpoint', 'state', epoch)
        a = Audit(store, run, 'a'*40, time.monotonic())
        a.net.get = Mock(side_effect=AssertionError('unexpected official request'))
        return a

    def test_scan_history_pause_and_resume(self):
        first = self.audit()
        first.scan(self.items, TARGETS)
        self.assertEqual(first.counts['TWSE']['PASS'], 1)
        self.assertEqual(first.cross['official_priced'], 1)
        self.assertEqual(first.observed, {('TWSE', '1234', DAY): 'destination'})
        first.start -= 24*3600
        with self.assertRaises(Pause):
            first.history([GROUP])
        first.net.get.assert_not_called()

        second = self.audit('2-1')
        second.scan(self.items, TARGETS)
        self.assertEqual(second.progress, 0)
        self.assertEqual(second.observed, first.observed)
        second.net.get = Mock(return_value=REPLY)
        second.history([GROUP])
        second.net.get.assert_called_once_with(url_for(GROUP), exact=url_for(GROUP))
        self.assertEqual(second.hstats['existing_candidates'], 1)
        self.assertEqual(second.hstats['new_close_evidence'], 1)
        self.assertEqual(second.hstats['pending_dates'], 0)
        packet = second.store.resume('history-00000.zip')
        h = packet['history'][0]
        self.assertEqual(h['prior_refs'], {DAY: 'destination'})
        self.assertEqual(h['covered_dates'], [SECOND])
        self.assertFalse(h['admissible'] or h['identity_verified'])
        self.assertEqual(packet['attachment_sha256'][h['attachment']], sha(REPLY))
        before = list(self.drive.writes)

        last = self.audit('3-1')
        last.scan(self.items, TARGETS)
        last.history([GROUP])
        self.assertEqual(last.progress, 0)
        self.assertEqual(last.hstats, second.hstats)
        self.assertEqual(last.indices, second.indices)
        self.assertEqual(self.drive.writes, before)
        self.assertEqual(self.drive.reads['destination'], 1)
        last.net.get.assert_not_called()

    def test_copy_result_unknown_is_never_retried(self):
        a = self.audit()
        a.scan(plan({'original': self.row}, {}, {}), TARGETS)
        self.assertEqual(a.counts['TWSE']['HOLD'], 1)
        self.assertEqual(a.faults['COPY_RESULT_UNKNOWN'], 1)
        self.assertEqual(a.fix['HOLD'], 1)
        self.assertEqual(self.drive.reads['original'], 0)
        self.assertEqual(self.drive.reads['destination'], 0)
        self.assertFalse(any(n.startswith('fix-') for n in self.drive.writes))
        a.net.get.assert_not_called()

    def test_sha_recovery_is_quarantined_and_linked_on_resume(self):
        corrupted = b'not the original'
        self.drive.blobs['destination'] = corrupted
        self.live.update(size=str(len(corrupted)), sha=sha(corrupted))
        items = plan({'original': self.row}, {'original': 'destination'},
                     {'destination': self.live})
        a = self.audit()
        a.scan(items, TARGETS)
        self.assertEqual(a.fix['EXACT_RECOVERED_IN_QUARANTINE'], 1)
        self.assertEqual(a.counts['TWSE']['PASS'], 0)
        self.assertEqual(a.observed, {})
        name, = [n for n in self.drive.writes if n.startswith('fix-')]
        fix = a.store.resume(name)
        self.assertEqual(fix['recovery_origin'], 'FROZEN_ORIGINAL')
        self.assertEqual(fix['sha256'], sha(QUOTE))
        self.assertFalse(fix['activated'] or fix['admissible'] or fix['raw_conversion'])
        with zipfile.ZipFile(io.BytesIO(a.store.read(name))) as z:
            self.assertEqual(z.read('response.bin'), QUOTE)
        self.assertEqual(self.drive.blobs['destination'], corrupted)
        again = self.audit('2-1')
        again.scan(items, TARGETS)
        self.assertEqual(again.fix, a.fix)
        self.assertEqual(again.progress, 0)
        self.assertEqual(self.drive.reads['original'], 1)
        a.net.get.assert_not_called()

    def test_replay_rejects_wrong_epoch_and_modified_archive(self):
        a = self.audit()
        a.scan(self.items, TARGETS)
        with self.assertRaisesRegex(Stop, 'RECEIPT_SCOPE'):
            self.audit(epoch='different').scan(self.items, TARGETS)
        self.drive.blobs[a.indices[0]['id']] += b'changed'
        with self.assertRaisesRegex(Stop, 'READBACK_FAILED'):
            self.audit().scan(self.items, TARGETS)

    def test_control_or_output_drift_stops_before_create(self):
        for key, field, value, code in (
            ('checkpoint', 'sha256Checksum', 'stale', 'MIGRATION_DRIFT'),
            ('output', 'shared', True, 'OUTPUT_DRIFT'),
        ):
            with self.subTest(key=key):
                a = self.audit()
                with patch.dict(self.drive.entries[key], {field: value}):
                    with self.assertRaisesRegex(Stop, code):
                        a.store.save('new.zip', {})
                self.assertEqual(self.drive.writes, [])


if __name__ == '__main__':
    unittest.main()
