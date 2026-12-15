"""Synthetic ledger checks. No Drive or migration engine needed."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch, Mock

from bronzeqa import baseline as b


class BaselineTests(unittest.TestCase):
    def test_bad_control_does_not_download(self):
        read = Mock()
        with self.assertRaisesRegex(ValueError, 'state_changed'):
            b.get_mapping({'checkpoint_revision': 5232}, {}, read)
        read.assert_not_called()

    def test_substituted_checkpoint_does_not_download(self):
        read = Mock()
        state = {'checkpoint_sha256': b.CHECKPOINT}
        with patch.object(b, 'STATE', b._sha(b._json(state))):
            with self.assertRaisesRegex(ValueError, 'checkpoint_changed'):
                b.get_mapping(state, {'revision': 5232}, read)
        read.assert_not_called()

    def test_ambiguous_and_empty_targets(self):
        for pair in [('a', 'y'), ('b', 'x'), ('b', None), ('a', 'x'),
                     ('x', 'y'), ('b', 'a'), ('y', 'y'), ('b', '')]:
            with self.subTest(pair=pair):
                mapping, used = {'a': 'x'}, {'x'}
                with self.assertRaisesRegex(ValueError, 'overlapping_id'):
                    b._bind(mapping, used, *pair)
                self.assertEqual(mapping, {'a': 'x'})
                self.assertEqual(used, {'x'})

    def test_valid_pair(self):
        mapping, used = {}, set()
        b._bind(mapping, used, 's1', 't1')
        b._bind(mapping, used, 's2', 't2')
        self.assertEqual(mapping, {'s1': 't1', 's2': 't2'})
        self.assertEqual(used, {'t1', 't2'})

    def test_repeated_shard(self):
        reader = SimpleNamespace(load=Mock())
        with self.assertRaisesRegex(ValueError, 'shard_count'):
            b._protected(reader, {'protected': [{'id': 'x'}] * 21})
        reader.load.assert_not_called()

    def test_bad_shard_order_and_hash(self):
        shards = {'protected': [{'id': f'{i:02d}'} for i in range(21)]}
        reader = SimpleNamespace(load=lambda r: [[r['id'], '', 't'+r['id'], None, [], '']])
        with self.assertRaisesRegex(ValueError, 'protected_mapping'):
            b._protected(reader, shards)
        shards['protected'].reverse()
        with self.assertRaisesRegex(ValueError, 'protected_order'):
            b._protected(reader, shards)

    def test_canonical_bytes(self):
        self.assertEqual(b._json({'甲': '乙', 'a': 1}), '{"a":1,"甲":"乙"}'.encode())

    def test_corrupted_specification(self):
        reader = SimpleNamespace(d=SimpleNamespace(read=lambda _: b'bad'))
        p = SimpleNamespace(SPEC=b._sha(b'good'), TRACE='unused')
        draft = {'sidecar': {'spec': {'id': 'file', 'bytes': 3, 'sha256': p.SPEC}}}
        with self.assertRaisesRegex(ValueError, 'sidecar_changed'):
            b._case_evidence(reader, draft, {}, set(), p)


if __name__ == '__main__':
    unittest.main()
