"""End-to-end repair workers with serialized control state and synthetic files."""
from collections import defaultdict
from copy import deepcopy
import json
import threading
import unittest
from unittest.mock import patch

from drive import DriveError
import gate41
from journal import Hold, encode, sha
import plan41
import repair41
from test_evidence41 import FakeDrive, obj
from test_gate41 import fixture, ref


class MemoryDrive(FakeDrive):
    def __init__(self, original, authorize):
        self.__dict__.update(original.__dict__)
        self._lock = threading.Lock()
        self._http = threading.local()
        self.authorize = authorize
        self.posts = defaultdict(list)
        self.fault = {}
        self.allocations = 0

    def page(self, q, token):
        with self._lock:
            return super().page(q, token)

    def generate_ids(self, count):
        self.allocations += 1
        return [f'fixed{i}' for i in range(count)]

    @property
    def last_status(self):
        return getattr(self._http, 'code', None)

    def copy_fixed(self, key, parent, name, op, target_id):
        with self._lock:
            attempt = self.authorize(key, target_id, parent, op)
            self.posts[key].append((attempt, target_id))
            fault = self.fault.get(key)
            if fault == 'timeout':
                self._http.code = None
                raise DriveError(0, 'transport')
            if target_id in self.items:
                raise AssertionError('unexpected repeated POST for a visible target')
            self.items[target_id] = dict(self.items[key], id=target_id, parents=[parent],
                                         name=name, appProperties={'r3op': op})
            if fault == 'lost':
                self._http.code = None
                raise DriveError(0, 'transport')
            if fault == 'conflict':
                self._http.code = 409
                raise DriveError(409, 'httpError')
            self._http.code = 200
            return {'id': 'wrong'} if fault == 'bad_response' else {'id': target_id}


class RepairWorkers(unittest.TestCase):
    def start_patch(self, p):
        self.addCleanup(p.stop)
        return p.start()

    def setUp(self):
        self.start_patch(patch('builtins.print'))
        self.start_patch(patch('repair41.time.sleep'))
        j, b = fixture()
        self.j = j
        j.d = MemoryDrive(j.d, self.authorize)
        # Protected synthetic predecessor is outside the 41-item repair allowlist.
        b['latest']['done'].update(lane='sample', quality='UNKNOWN', bytes=4, reused=False)
        b['by_id']['done'] = dict(id='done')
        b['refs']['done'] = [ref('earlier'), 0]
        v = b['latest']['done']
        b['verified'] = sha(encode(['done', plan41.digest(b['by_id']['done']), 'protected',
                                    v['quality'], b['refs']['done'], plan41.digest(v)]) + b'\n')
        self.original = deepcopy(b)
        probe = encode(dict(type='marker-probe', origin=j.info, fixture=True))
        for key in ('a', 'b'):
            j.d.items[key] = obj(key, key, 'private', 'application/json')
            j.d.blobs[key] = probe
        j.d.items['b']['appProperties'] = dict(r3op=sha(probe))
        j.r.update(scope=dict(lanes={'sample': 42}), ledger_tail=[ref(str(i)) for i in range(30)],
                   probe=dict(id='a', target_id='b', hash=sha(probe), run=j.info),
                   batches=30, evidence_folder='private')
        j.r['last_receipt'] = j.r['ledger_tail'][-1]
        j.cp.update(revision=5195, total_eligible_original_files=42, r3=j.r)
        j.r['counts'], j.r['by_lane'] = repair41.recount(j, b['latest'])
        self.saved = encode(j.cp)
        self.publisher = threading.get_ident()
        self.crash = None
        self.used = set()
        j.blob, j.load, j.persist41 = self.blob, self.load, self.persist
        j.state = dict(checkpoint_revision=j.cp['revision'])
        j.folder = 'private'
        j.cfile = dict(sha256Checksum=sha(self.saved))
        j.unchanged = lambda: self.assertEqual(j.cp['revision'], json.loads(self.saved)['revision'])
        for module in (gate41, plan41, repair41):
            self.start_patch(patch.object(module, 'BASE', sha(self.saved)))
        for module in (gate41, plan41):
            self.start_patch(patch.object(module, 'CASES', plan41.digest(sorted(b['cases']))))
        synthetic = dict(passed=True, parent=j.folder, run=j.info, source_id='a',
                         target_id='b', returned_id='b', reserved_target_id='b',
                         op=sha(probe), target=j.d.items['b'],
                         observations=[dict(phase='repeat_copy', http=409)])
        draft = plan41.preview(j, b)
        with patch('fixed_fixture.run_fixture', return_value=synthetic):
            self.g = repair41.begin(j, b, draft, json.loads(self.saved), j.info)

    def blob(self, label, value):
        self.assertEqual(threading.get_ident(), self.publisher)
        key = f'{label}-{len(self.j.data)}'
        raw = self.j.data[key] = encode(value)
        return dict(id=key, sha256=sha(raw), bytes=len(raw))

    def load(self, pointer):
        data = self.j.data[pointer['id']]
        self.assertEqual(sha(data), pointer['sha256'])
        return json.loads(data)

    def persist(self, status):
        self.assertEqual(threading.get_ident(), self.publisher)
        if self.crash:
            raise InterruptedError(self.crash)
        self.j.cp['revision'] += 1
        self.j.cp['status'] = status
        self.saved = encode(self.j.cp)

    def authorize(self, key, tid, parent, op):
        # Only the accepted checkpoint permits a POST. Orphan blobs cannot.
        s = json.loads(self.saved)['r3']['repair41']
        self.assertEqual(self.load(s['plan'])['reserved'][key], tid)
        inflight = s['inflight']
        auth, = [x['authorization'] for x in self.load(inflight)['rows']
                 if x['authorization']['id'] == key]
        self.assertEqual((auth['reserved_target_id'], auth['parent'], auth['op']),
                         (tid, parent, op))
        self.assertNotIn((inflight['id'], key), self.used)
        self.used.add((inflight['id'], key))
        return auth['attempts']

    def restart(self):
        j = self.j
        self.crash = None
        j.cp = json.loads(self.saved)
        j.r = j.cp['r3']
        j.info = dict(j.info, run_id=j.info['run_id'] + 1, mode='resume-repair41')
        self.g = repair41.replay(j, deepcopy(self.original))

    def item(self, key='src1'):
        return dict(authorization=self.g.envelope(key, True),
                    observation=repair41.confirm(self.j, self.g.cases[key]))

    def test_full_repair_lost_response_409_and_repeated_noop(self):
        j = self.j
        j.d.fault.update(src1='lost', src2='conflict')
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        self.assertEqual(len(j.d.posts), 40)
        self.assertEqual(sum(map(len, j.d.posts.values())), 40)
        self.assertNotIn('src41', j.d.posts)
        self.assertEqual(self.g.latest['done'], self.original['latest']['done'])
        self.assertEqual(self.g.latest['src1']['post'], 'uncertain')
        self.assertEqual(self.g.latest['src2']['http'], 409)
        self.assertEqual(self.g.latest['src41']['state'], 'COPY_RESULT_UNKNOWN')
        self.assertEqual(j.r['counts']['verified'], 41)  # includes one protected row
        self.assertEqual(j.r['counts']['unknown'], 1)
        self.assertEqual(j.r['counts']['hold'], 1)
        self.assertEqual(j.r['counts']['pending'], 0)
        self.assertEqual(sum(v['state'] == 'VERIFIED' for k,v in self.g.latest.items()
                             if k in self.g.cases), 40)
        prior = self.saved, len(j.data), deepcopy(j.d.posts)
        self.restart()
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        self.assertEqual((self.saved, len(j.data), j.d.posts), prior)
        self.assertEqual(j.d.allocations, 1)

    def test_unaccepted_intent_not_replayed(self):
        j = self.j
        self.crash = 'intent orphaned'
        with self.assertRaises(InterruptedError):
            repair41.reserve(j, self.g, [self.item()])
        self.assertFalse(j.d.posts)
        self.assertFalse(self.g.claims)
        self.restart()
        self.assertNotIn('inflight', j.r['repair41'])
        self.assertEqual(self.item()['authorization']['attempts'], 1)

    def test_receipt_orphan_recovers_only_the_accepted_intent(self):
        j = self.j
        item = self.item()
        intent = repair41.reserve(j, self.g, [item])
        row = repair41.dispatch(j, self.g, item, intent)
        self.crash = 'receipt orphaned'
        with self.assertRaises(InterruptedError):
            repair41.commit(j, self.g, [row], intent)
        orphan = j.r['last_receipt']
        self.restart()
        self.assertEqual(j.r['repair41']['inflight'], intent)
        self.assertEqual(self.g.latest['src1']['state'], 'HOLD')
        repair41.recover(j, self.g)
        self.assertNotIn(orphan, j.r['ledger_tail'])
        self.assertNotIn('inflight', j.r['repair41'])
        self.restart()
        self.assertEqual(self.g.latest['src1']['state'], 'VERIFIED')
        self.assertEqual(self.g.latest['src1']['phase'], 'recover_inflight')
        self.assertEqual(self.g.latest['src1']['attempts'], 1)
        self.assertEqual(len(j.d.posts['src1']), 1)

    def test_no_refund_or_fourth_post_and_delayed_adoption(self):
        j = self.j
        j.d.fault['src1'] = 'timeout'
        repair41.reserve(j, self.g, [self.item()])
        self.restart()  # old process died before dispatch
        repair41.recover(j, self.g)
        self.assertFalse(j.d.posts)
        self.assertEqual(self.g.latest['src1']['attempts'], 1)
        for attempt in (2, 3):
            item = self.item()
            intent = repair41.reserve(j, self.g, [item])
            row = repair41.dispatch(j, self.g, item, intent)
            repair41.commit(j, self.g, [row], intent)
            self.restart()
            self.assertEqual(self.g.latest['src1']['attempts'], attempt)
        with self.assertRaises(Hold):
            self.item()
        target = self.g.cases['src1']['reserved_target_id']
        self.assertEqual(j.d.posts['src1'], [(2, target), (3, target)])
        j.d.items[target] = dict(j.d.items['src1'], id=target, parents=['tmonth'],
                                 appProperties={'r3op': self.g.cases['src1']['op']})
        seen = repair41.confirm(j, self.g.cases['src1'])
        late = self.g.make(self.g.envelope('src1', False), seen)
        repair41.commit(j, self.g, [late])
        self.restart()
        self.assertEqual(self.g.latest['src1']['state'], 'VERIFIED')
        self.assertEqual(self.g.latest['src1']['attempts'], 3)
        self.assertEqual(len(j.d.posts['src1']), 2)

    def test_response_identity_disagreement_is_never_success(self):
        j = self.j
        j.d.fault['src1'] = 'bad_response'
        item = self.item()
        intent = repair41.reserve(j, self.g, [item])
        row = repair41.dispatch(j, self.g, item, intent)
        self.assertNotEqual(row['state'], 'VERIFIED')
        self.assertFalse(row['retryable'])
        self.assertEqual(row['reason'], 'returned_id_conflict')

    def test_three_timeouts_one_id_and_no_post_after_restart(self):
        j = self.j
        j.d.fault['src1'] = 'timeout'
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        fixed = self.g.cases['src1']['reserved_target_id']
        self.assertEqual(j.d.posts['src1'], [(1, fixed), (2, fixed), (3, fixed)])
        self.assertEqual([event['attempts'] for event in self.g.events['src1']], [1, 2, 3])
        self.assertEqual(self.g.latest['src1']['state'], 'COPY_RESULT_UNKNOWN')
        self.restart()
        before = self.saved, len(j.data)
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        self.assertEqual(len(j.d.posts['src1']), 3)
        self.assertEqual((self.saved, len(j.data)), before)

    def test_source_get_failure_consumes_reserved_attempt(self):
        j = self.j
        item = self.item()
        pointer = repair41.reserve(j, self.g, [item])
        original = j.d.get

        def denied(key):
            if key == 'src1':
                raise DriveError(403, 'insufficientFilePermissions')
            return original(key)

        with patch.object(j.d, 'get', denied):
            row = repair41.dispatch(j, self.g, item, pointer)
        repair41.commit(j, self.g, [row], pointer)
        self.restart()
        self.assertEqual(row['post'], 'none')
        self.assertEqual(row['http'], 403)
        self.assertEqual(self.g.latest['src1']['attempts'], 1)
        self.assertFalse(j.d.posts)

    def test_late_legacy_readback_no_generation_or_post(self):
        j = self.j
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        self.restart()
        j.d.items['late'] = dict(j.d.items['src41'], id='late', parents=['tmonth'],
                                 appProperties={'r3op': self.g.cases['src41']['op']})
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        result = self.g.latest['src41']
        self.assertEqual((result['state'], result['attempts'], result['post']),
                         ('VERIFIED', 1, 'none'))
        self.assertNotIn('src41', j.d.posts)
        self.assertEqual(j.r['counts']['unknown'], 0)
        previous = self.saved, len(j.data), deepcopy(j.d.posts)
        self.restart()
        self.assertTrue(repair41.repair(j, self.g, lambda: False))
        self.assertEqual((self.saved, len(j.data), j.d.posts), previous)
        self.assertEqual(j.d.allocations, 1)
