"""Offline tests. Pass J099_T2_ARCHIVES pointing to two private snapshots for the full case."""
from collections import Counter
from pathlib import Path
import os
import unittest
from unittest.mock import patch
if __package__:
    from . import inventory as inv
else:
    import inventory as inv


class InventoryTests(unittest.TestCase):
    def test_rejects_unregistered_inputs(self):
        with self.assertRaisesRegex(ValueError, 'T2_ARCHIVE_SHA256'):
            next(inv.groups(b'bad', b'bad'))
        with self.assertRaisesRegex(ValueError, 'BATCH_LIMIT'):
            next(inv.batches(b'', b'', start=-1))

    def test_batch_keeps_pair(self):
        parts = [[dict(group_index=i)] for i in range(4)]
        parts[2].append(dict(group_index=2))
        with patch.object(inv, 'groups', return_value=iter(parts)):
            self.assertEqual(list(inv.batches(b'', b'', start=1, size=2)),
                             [parts[1:3], parts[3:]])

    @unittest.skipUnless(os.environ.get('J099_T2_ARCHIVES'), 'private archives optional')
    def test_sealed_archives(self):
        root = Path(os.environ['J099_T2_ARCHIVES'])
        bodies = [(root / name).read_bytes() for name in
                  ('J099_T2_Inventory_205913.zip','J099_T2_Handoff_69.zip')]
        counts = Counter()
        for index, group in enumerate(inv.groups(*bodies)):
            counts['groups'] += 1
            if len(group) == 2:
                self.assertEqual([r['xq_role'] for r in group], ['DATA','RUN'])
                self.assertEqual(group[0]['xq_period'], group[1]['xq_period'])
                counts['pairs'] += 1
            for row in group:
                counts['files'] += 1
                self.assertEqual(row['group_index'], index)
                self.assertEqual(row['prior'], index < 811)
                self.assertEqual(row['used'], row['probe_used'] + row['prior_attempts'])
                if row['prior']:
                    counts[row['prior_status']] += 1
                    self.assertEqual(row['prior_attempts'], 1)
                if row['xq_role'] == 'X33_BOOK':
                    counts['books'] += 1
        self.assertEqual(counts, dict(groups=205857, files=205913, pairs=56, books=1,
                         CANDIDATE=170, PARTIAL_CANDIDATE=90, QUARANTINE=551))


if __name__ == '__main__':
    unittest.main()
