import unittest
from unittest.mock import Mock, patch
import migration
import plan41
from journal import Hold


class Guards(unittest.TestCase):
    @patch("builtins.print", lambda *a, **k: None)
    def test_read_only_tripwire(self):
        d = Mock(spec=['get', 'page', 'read', 'children'])
        d.get.return_value = {'sha256Checksum':plan41.BASE}
        case = dict(original={}, source={}, parent='parent', original_predecessor={})
        b = dict(cases={'one':case}, targets=set(), sidecar={}, verified='ok')
        cp = dict(r3=dict(owner={},probe={}))
        with patch('journal.Journal.__init__', side_effect=AssertionError), \
             patch('plan41.read_base', return_value=b), \
             patch('evidence41.probe_visible', return_value=True), \
             patch('plan41.observe', return_value=dict(decision='CLEAR',reason='ok')):
            draft = plan41.plan(d, [cp,None,{'id':'cp'}], {'sha':'commit'})
            self.assertIsNone(draft['cases']['one']['reserved_target_id'])
        self.assertNotIn('repair41',cp['r3'])

    def test_terminal_commit_window_closed(self):
        for state in ('VERIFIED','HOLD','FAILED'):
            j = Mock(r={})
            with self.assertRaises(Hold):
                migration.commit(j, {'old':dict(state=state,attempts=1)},
                                 [dict(id='old',attempts=2)], 'MIGRATING')
            j.blob.assert_not_called()
            j.save.assert_not_called()

    def test_continuation_requires_pinned_repair_resume(self):
        import continuation
        s = dict(sha='approved',phase='repair',round='round',plan_hash='hash',plan={'id':'ref'})
        r = dict(repair41=s,ledger_pages=[],ledger_tail=[],pilots=[],last_receipt=None)
        j = Mock(r=r,cp=dict(r3=r),info=dict(run_id=9,sha='approved'))
        log = []
        def github(path,body=None):
            if body:
                log.append(body['inputs']['mode'])
            return dict(object=dict(sha='approved'),workflow_runs=[])
        j.persist41.side_effect=log.append
        continuation.enqueue_repair(j,github,'workflow')
        self.assertEqual(log,['CONTINUE','resume-repair41'])
        self.assertEqual(s['continuation']['plan'],s['plan'])
        self.assertFalse(continuation.allowed(j.cp,dict(mode='migrate')))
        j.info = dict(j.info,sha='new')
        with self.assertRaises(Hold):
            continuation.enqueue_repair(j,github,'workflow')
