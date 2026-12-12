"""Run multiple controllers against serialized checkpoints and fake Drive metadata."""
from collections import Counter
from contextlib import redirect_stdout
from copy import deepcopy
import hashlib
import io
import json
import threading
import unittest

import controller
from drive import FOLDER
from journal import Hold
import migration


class Store:
    def __init__(self):
        self.lock = threading.RLock()
        self.blobs = []
        self.data = {}
        self.writes = Counter()
        self.intent = {}
        self.stop_before_receipt = False

    def about(self):
        return {'usage': '100', 'limit': '9000000000'}

    def metrics(self):
        return dict(requests=10, p95=.1, errors=0, retries=0, limited=0, rps=10)

    def add(self, parent, name, content=None):
        with self.lock:
            key = str(len(self.data) + 1)
            row = dict(id=key, parents=[parent], name=name, ownedByMe=True, shared=False,
                       mimeType=FOLDER, version='1', modifiedTime='t0', trashed=False)
            if content is not None:
                row.update(mimeType='application/zip', size=str(len(content)),
                           md5Checksum=hashlib.md5(content).hexdigest(),
                           sha256Checksum=hashlib.sha256(content).hexdigest())
            self.data[key] = row
            return row

    mkdir = add

    def children(self, parent, name=None):
        with self.lock:
            return [dict(item) for item in self.data.values()
                    if item['parents'] == [parent] and (name is None or item['name'] == name)]

    def page(self, query, token):
        rows = self.children(query.split("'")[1])
        i = int(token or 0)
        return rows[i:i+12], str(i+12) if i+12 < len(rows) else None

    def get(self, key):
        return dict(self.data[key])

    def copy(self, source, parent, name, op):
        with self.lock:
            if self.intent.get(source) != (parent, op):
                raise AssertionError('write before durable intent')
            self.writes[source] += 1
            if self.writes[source] > 1:
                raise AssertionError('duplicate copy')
            key = str(len(self.data) + 1)
            self.data[key] = dict(self.data[source], id=key, name=name, parents=[parent],
                                  appProperties={'r3op': op})
            return self.get(key)


class Runner:
    """Emulate process death by discarding everything except saved JSON and Drive."""

    def __init__(self, store, run):
        self.d = store
        self.owner = threading.get_ident()
        self.info = dict(run_id=run, attempt=1)
        self.cp = json.loads(store.checkpoint)
        self.r = self.cp['r3']

    def guard(self):
        if self.owner != threading.get_ident():
            raise AssertionError('worker attempted publication')

    def blob(self, label, data):
        self.guard()
        if label == 'receipts' and self.d.stop_before_receipt:
            self.d.stop_before_receipt = False
            raise InterruptedError('simulated runner loss')
        self.d.blobs.append(json.dumps(data))
        return {'id': len(self.d.blobs) - 1}

    def load(self, ref):
        return json.loads(self.d.blobs[ref['id']])

    def save(self, status, public=True):
        self.guard()
        self.cp['status'] = status
        self.d.checkpoint = json.dumps(self.cp)
        if self.r.get('inflight'):
            batch = self.load(self.r['inflight'])
            self.d.intent = {r['id']: (r['parent'], r['op']) for r in batch['intents']}
        else:
            self.d.intent = {}


class TestMigration(unittest.TestCase):
    def setUp(self):
        d = self.d = Store()
        receipts = []
        for lane in ('alpha', 'beta'):
            src = d.add(d.add('S', '1981' if lane == 'alpha' else '2031')['id'], lane)['id']
            dst = d.add(d.add('T', '1981' if lane == 'alpha' else '2031')['id'], lane)['id']
            year = d.get(d.get(src)['parents'][0])['name']
            for k in range(31):
                name = f'file{k:02d}.zip'
                item = d.add(src, name, b'data')
                if k == 0:
                    target = d.add(dst, name, b'data')
                    receipts.append(dict(source_id=item['id'], source_parent=src, source=lane,
                        path=f'{year}/{lane}/{name}', destination_id=target['id'],
                        destination_parent=dst, bytes=4, sha256=item['sha256Checksum'],
                        md5=item['md5Checksum'], source_quality='UNKNOWN', attempts=1))
        self.src, self.dst = src, dst
        d.checkpoint = json.dumps(dict(source_root_id='S', target_root_id='T',
                                       receipts=receipts, r3=dict(probe=True)))

    def wave(self, run):
        j = self.j = Runner(self.d, run)
        with redirect_stdout(io.StringIO()):
            controller.review_pilots(j)
            for kind in ('source', 'target'):
                controller.scan(j, kind, lambda: False)
            source = controller.load_scan(j, 'source')
            controller.freeze(j, source)
            status = migration.migrate(j, source, lambda: False)
            j.save(status)
            return status

    def test_sample_replay_and_audit_with_delta(self):
        self.assertEqual(self.wave(1), 'CONTINUE')
        self.assertEqual(self.j.r['sample']['verified'], 25)
        self.assertEqual(self.j.r['sample']['slots'], 4)
        self.assertEqual(self.j.r['sample']['lanes'], ['alpha', 'beta'])
        with self.assertRaisesRegex(Hold, 'cross_runner_required'):
            self.wave(1)
        self.d.add(self.src, 'new.zip', b'late')
        self.assertEqual(self.wave(2), 'RECONCILED')
        self.assertEqual(self.j.r['runner_replay']['verified'], 25)
        self.assertEqual(self.j.r['audit']['counts']['delta'], 1)
        self.assertEqual(self.j.cp['total_eligible_original_files'], 62)
        counts = self.j.r['counts']
        self.assertEqual([counts[k] for k in ('verified', 'reused', 'copied', 'bytes')],
                         [62, 2, 60, 248])
        self.assertEqual(len(self.d.writes), 60)
        self.assertFalse(self.j.r['enabled'])

    def test_runner_loss_after_copy_before_receipts(self):
        self.assertEqual(self.wave(1), 'CONTINUE')
        self.d.stop_before_receipt = True
        with self.assertRaises(InterruptedError):
            self.wave(2)
        self.assertEqual(len(self.d.writes), 50)
        self.assertIn('inflight', json.loads(self.d.checkpoint)['r3'])
        self.assertEqual(self.wave(3), 'RECONCILED')
        self.assertNotIn('inflight', self.j.r)
        self.assertEqual(self.j.r['counts']['reused'], 2)
        self.assertEqual(self.j.r['counts']['copied'], 60)
        self.assertEqual(self.j.r['counts']['recovered'], 25)
        self.assertEqual(self.j.r['counts']['verified'], 62)
        self.assertEqual(len(self.d.writes), 60)

    def test_conflict_is_local_and_never_overwritten(self):
        existing = self.d.add(self.dst, 'file01.zip', b'other')
        before = deepcopy(existing)
        self.assertEqual(self.wave(1), 'CONTINUE')
        self.assertEqual(self.wave(2), 'PARTIAL_HOLD')
        self.assertEqual(self.d.get(existing['id']), before)
        self.assertEqual(self.j.r['counts']['hold'], 1)
        self.assertEqual(self.j.r['counts']['verified'], 61)
        self.assertEqual(self.j.r['audit']['counts']['conflicts'], 1)
        self.assertEqual(len(self.d.writes), 59)

    def test_renamed_source_parent_does_not_leak_other_items(self):
        self.assertEqual(self.wave(1), 'CONTINUE')
        prior = set(self.d.writes)
        self.d.data[self.src]['name'] = 'renamed'
        self.assertEqual(self.wave(2), 'PARTIAL_HOLD')
        self.assertGreater(self.j.r['counts']['hold'], 0)
        self.assertTrue(all(self.d.get(k)['parents'] != [self.src]
                            for k in set(self.d.writes) - prior))
        self.assertTrue(self.j.r['audit']['counts']['source_changed'])

    def test_recovery_never_recreates_missing_parent(self):
        self.assertEqual(self.wave(1), 'CONTINUE')
        self.d.data[self.dst]['name'] = 'unexpected'
        count = len(self.d.data)
        with self.assertRaisesRegex(Hold, 'target_parent_missing'):
            self.wave(2)
        self.assertEqual(len(self.d.data), count)

    def test_delayed_ack_only_reconciles_on_next_runner(self):
        from unittest.mock import patch
        from drive import DriveError
        real_copy, real_children = self.d.copy, self.d.children
        invisible = set()

        def fault(source, parent, name, op):
            item = real_copy(source, parent, name, op)
            if not invisible:
                invisible.add(item['id'])
                raise DriveError(0, 'transport')
            return item

        def listing(*args):
            return [x for x in real_children(*args) if x['id'] not in invisible]

        with patch('transfer.sleep'), patch.object(self.d, 'copy', side_effect=fault), \
                patch.object(self.d, 'children', side_effect=listing):
            self.assertEqual(self.wave(1), 'CONTINUE')
            self.assertEqual(self.j.r['counts']['unknown'], 1)
        self.assertEqual(self.wave(2), 'RECONCILED')
        self.assertEqual(self.j.r['counts']['unknown'], 0)
        self.assertEqual(self.j.r['counts']['recovered'], 1)
        self.assertEqual(len(self.d.writes), 60)
