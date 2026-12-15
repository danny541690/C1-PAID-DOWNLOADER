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
