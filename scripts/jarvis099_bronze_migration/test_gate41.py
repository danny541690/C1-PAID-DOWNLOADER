"""Anonymous repair authorizations, ledger replay and fault injections."""
from copy import deepcopy
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import evidence41
import gate41
import plan41
import transfer
from journal import Hold, TASK
from test_evidence41 import FakeDrive


def ref(label):
    return dict(id=label, bytes=len(label), sha256=plan41.digest(label))


def fixture():
    d = FakeDrive()
    run = dict(run_id=4, attempt=1, sha='code', workflow_sha='code', mode='repair41',
               job='controller', branch='main')
    j = SimpleNamespace(cp=dict(source_root_id='s', target_root_id='t', task_id=TASK,
                                source_snapshot_manifest=dict(sha256=plan41.SCOPE)),
                        r=dict(owner=run, probe={}), info=run, d=d, data={},
                        blob=Mock(side_effect=AssertionError), save=Mock(side_effect=AssertionError))
    j.load = lambda pointer: deepcopy(j.data[pointer['id']])
    cases, latest, refs, by_id = {}, {}, {}, {}
    for n in range(1, 42):
        legacy = n == 41
        key = f'src{n}'
        name = f'f{n}.gz'
        d.items[key] = dict(d.source, id=key, name=name)
        row = by_id[key] = dict(d.items[key], path='2001/sample/month/' + name, lane='sample',
                                category='original', quality='UNKNOWN')
        old = latest[key] = dict(id=key, path=row['path'], lane=row['lane'],
                                 attempts=int(legacy), bytes=4, quality='UNKNOWN',
                                 state='COPY_RESULT_UNKNOWN' if legacy else 'HOLD',
                                 reason='write_unconfirmed' if legacy else 'internalError')
        if legacy:
            old.update(parent='tmonth', op=transfer._op(row, 'tmonth'), target_id=None)
        refs[key] = [ref('base'), n-1]
        cases[key] = dict(case_no=n, source=row, parent='tmonth', original=old,
                          original_predecessor=plan41.predecessor(*refs[key], old),
                          actions=[plan41.LEGACY] if legacy else [plan41.FIRST, plan41.ADOPT],
                          remaining=3-int(legacy))
    latest['done'] = dict(id='done', state='VERIFIED', target_id='protected', attempts=1)
    b = dict(source=list(by_id.values()), by_id=by_id, cases=cases, latest=latest, refs=refs,
             targets={'protected'}, verified='protected-digest', sidecar={})
    return j, b


class GateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        j, b = fixture()
        cls.pin = plan41.digest(sorted(b['cases']))
        with patch.object(plan41, 'CASES', cls.pin), patch('builtins.print'), \
                patch.object(evidence41, 'probe_visible', return_value=True):
            cls.preview = plan41.preview(j, b)

    def setUp(self):
        pin = patch.object(gate41, 'CASES', self.pin)
        pin.start()
        self.addCleanup(pin.stop)
        self.j, self.b = fixture()
        self.draft = deepcopy(self.preview)
        self.plan = dict(schema='R4.1', cap=3, sha=self.j.info['sha'], round='round',
                         draft_hash=plan41.digest(self.draft),
                         reserved={k: 'dest'+k for k, c in self.b['cases'].items()
                                   if plan41.FIRST in c['actions']})
        self.g = self.fresh(self.b)
        self.j.r['repair41'] = dict(plan_hash=self.g.plan_hash, inflight=None)

    def fresh(self, b):
        return gate41.Gate(self.j, b, self.draft, self.plan)

    def tearDown(self):
        self.j.blob.assert_not_called()
        self.j.save.assert_not_called()

    def observe(self, key, target=None):
        case = self.g.cases[key]
        if target:
            self.j.d.items[target] = dict(self.j.d.items[key], id=target, parents=[case['parent']],
                                          appProperties={'r3op': case['op']})
        return plan41.observe(self.j, case)

    def reserve(self, n, key='src1'):
        auth = self.g.envelope(key, True)
        obs = self.observe(key)
        rows = [dict(authorization=auth, observation=obs)]
        self.g.intent(rows)
        pointer = ref('intent'+str(n))
        self.j.data[pointer['id']] = dict(run=self.j.info, rows=deepcopy(rows))
        return auth, obs, pointer

    def batch(self, row, pointer=None):
        return dict(run=self.j.info, intent=pointer, receipts=[row])

    def test_scope_and_plan_are_pinned(self):
        for field in ('task', 'scope', 'baseline', 'verified_digest', 'implementation', 'set_hash'):
            invalid = dict(self.draft, **{field: 'other'})
            with self.subTest(field=field), self.assertRaises(Hold):
                gate41.Gate(self.j, self.b, invalid, dict(self.plan, draft_hash=plan41.digest(invalid)))
        for key, bad in (('src41', 'extra'), ('src1', 'protected'), ('src1', 'src2'),
                         ('src2', 'destsrc1'), ('src1', '')):
            invalid = dict(self.plan, reserved={**self.plan['reserved'], key: bad})
            with self.subTest(key=key, bad=bad), self.assertRaises(Hold):
                gate41.Gate(self.j, self.b, self.draft, invalid)

    def test_predecessor_and_authority_tampering(self):
        for key in ('done', 'outside'):
            for reserve in (True, False):
                with self.assertRaises(Hold):
                    self.g.envelope(key, reserve)
        auth, obs, _ = self.reserve(1)
        for field in ('scope', 'fingerprint', 'id', 'round', 'sha', 'op', 'parent',
                      'original_predecessor', 'current_predecessor', 'reserved_target_id',
                      'attempts', 'cap', 'action', 'plan_hash'):
            bad = dict(auth, **{field: 'changed'})
            with self.subTest(field=field), self.assertRaises(Hold):
                self.g.intent([dict(authorization=bad, observation=obs)])
        self.g.latest['src1']['reason'] = 'altered'
        with self.assertRaises(Hold):
            self.g.envelope('src1', True)

    def test_claim_requires_durable_intent_and_is_single_use(self):
        auth, obs, pointer = self.reserve(1)
        self.g.claims.add(plan41.digest(auth))
        with self.assertRaises(Hold):
            self.g.claim(auth, obs, pointer)
        self.j.r['repair41']['inflight'] = pointer
        with self.assertRaises(Hold):
            self.g.claim(auth, dict(obs, candidates={'conflict': {}}), pointer)
        self.g.claim(auth, obs, pointer)
        with self.assertRaises(Hold):
            self.g.claim(auth, obs, pointer)

    def test_partial_search_and_permission_gaps(self):
        auth, obs, _ = self.reserve(1)
        for phase in ('direct_get', 'global_op', 'parent_op', 'parent_name'):
            invalid = dict(obs, observations=[v for v in obs['observations'] if v['phase'] != phase])
            with self.subTest(phase=phase), self.assertRaises(Hold):
                self.g.intent([dict(authorization=auth, observation=invalid)])
        obs['ancestry']['target'][-1]['capabilities']['canAddChildren'] = False
        with self.assertRaises(Hold):
            self.g.intent([dict(authorization=auth, observation=obs)])

    def test_legacy_is_read_only_including_late_adoption(self):
        key = 'src41'
        with self.assertRaises(Hold):
            self.g.envelope(key, True)
        auth = self.g.envelope(key, False)
        obs = self.observe(key)
        self.assertEqual(obs['decision'], 'BLOCKED')
        with self.assertRaises(Hold):
            self.g.make(auth, obs, post='confirmed')
        old = self.g.make(auth, obs)
        self.assertEqual(old['state'], 'COPY_RESULT_UNKNOWN')
        self.g.advance(self.batch(old), ref('still-unknown'))
        found = self.observe(key, 'historic')
        accepted = self.g.make(self.g.envelope(key, False), found)
        self.g.advance(self.batch(accepted), ref('adopted'))
        self.assertEqual((accepted['state'], accepted['attempts'], accepted['post']),
                         ('VERIFIED', 1, 'none'))
        with self.assertRaises(Hold):
            self.g.envelope(key, False)

    def test_no_attempt_refund_and_late_success_at_cap(self):
        key, batches = 'src1', []
        for n in (1, 2, 3):
            auth, obs, pointer = self.reserve(n)
            self.assertEqual((auth['attempts'], auth['reserved_target_id']), (n, 'destsrc1'))
            record = self.g.make(auth, dict(obs, decision='BLOCKED', reason='transport'),
                                 post='none' if n == 1 else 'uncertain', phase='recovery')
            batch = self.batch(record, pointer)
            batches.append((batch, ref('receipt'+str(n))))
            self.g.advance(*batches[-1])
            self.assertEqual(self.g.latest[key]['attempts'], n)
        with self.assertRaises(Hold):
            self.g.envelope(key, True)
        receipt = self.g.make(self.g.envelope(key, False), self.observe(key, 'destsrc1'))
        self.assertEqual((receipt['state'], receipt['attempts']), ('VERIFIED', 3))
        batches.append((self.batch(receipt), ref('late')))
        self.g.advance(*batches[-1])
        # Replay a new publisher's immutable intent and receipt chain in order.
        self.j.info = dict(self.j.info, run_id=5, mode='resume-repair41')
        replay = self.fresh(fixture()[1])
        with self.assertRaises(Hold):
            replay.batch(batches[1][0])
        for batch, pointer in batches:
            replay.advance(deepcopy(batch), pointer)
        self.assertEqual(replay.latest, self.g.latest)
        self.assertEqual(replay.predecessors, self.g.predecessors)
        with self.assertRaises(Hold):
            replay.batch(batches[0][0])

    def test_confirmation_and_intent_must_agree(self):
        auth, _, pointer = self.reserve(1)
        result = self.observe('src1', 'destsrc1')
        row = self.g.make(auth, result, post='confirmed', http=409, phase='copy')
        with self.assertRaises(Hold):
            self.g.batch(self.batch(row))
        altered = deepcopy(result)
        altered['candidates']['destsrc1']['appProperties']['r3op'] = 'other'
        with self.assertRaises(Hold):
            self.g.make(auth, altered, post='confirmed', http=409)
        for patch_row in (dict(attempts=0), dict(quality='PASS'), dict(target_id='other')):
            with self.assertRaises(Hold):
                self.g.batch(self.batch(dict(row, **patch_row), pointer))
        self.g.advance(self.batch(row, pointer), ref('accepted'))
        with self.assertRaises(Hold):
            self.g.envelope('src1', True)

    def test_protected_target_and_other_reservations_excluded(self):
        for key, target in [('src1', 'protected'), ('src2', 'destsrc3')]:
            auth = self.g.envelope(key, False)
            observed = self.observe(key, target)
            self.assertEqual(observed['decision'], 'VERIFIED')
            with self.assertRaises(Hold):
                self.g.make(auth, observed)

    def test_nested_pointers_and_source_are_not_mutable_authority(self):
        auth = self.g.envelope('src1', True)
        for field in ('original_predecessor', 'current_predecessor'):
            bad = self.g.envelope('src1', True)
            bad[field]['ref']['id'] = 'orphan'
            with self.assertRaises(Hold):
                self.g.check(bad)
            self.assertEqual(self.g.envelope('src1', True), auth)
        self.g.cases['src1']['source']['name'] = 'changed'
        with self.assertRaises(Hold):
            self.g.check(auth)

    def test_unconfirmed_reservation_and_unused_id(self):
        auth, _, pointer = self.reserve(1)
        proof = self.observe('src1', 'existing')
        with self.assertRaises(Hold):
            self.g.make(auth, proof, post='confirmed', http=200)
        late = self.g.make(auth, proof, post='none')
        self.assertTrue(late['reused'])
        self.g.advance(self.batch(late, pointer), ref('existing-ref'))
        with self.assertRaises(Hold):
            self.g.envelope('src1', True)
