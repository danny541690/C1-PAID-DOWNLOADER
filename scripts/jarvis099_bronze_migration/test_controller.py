from concurrent.futures import ThreadPoolExecutor
from unittest import TestCase
from unittest.mock import Mock, patch
import threading

import controller
from journal import Hold, Journal, directory


class Guards(TestCase):
    def test_only_publisher(self):
        journal = Journal.__new__(Journal)
        journal.thread = threading.get_ident()
        with ThreadPoolExecutor(1) as pool:
            with self.assertRaises(Hold):
                pool.submit(journal.save, 'INVALID').result()
        journal.guard()

    def test_live_owner(self):
        old = dict(repo=controller.REPO, run_id=27, attempt=1)
        with patch('controller.github', return_value=dict(status='in_progress')):
            with self.assertRaises(Hold):
                controller.check_owner(old, {})
        with patch('controller.github', return_value=dict(status='completed', id=27, run_attempt=1)):
            controller.check_owner(old, {})

    def test_duplicate_directories(self):
        d = Mock()
        d.children.return_value = [{}, {}]
        with self.assertRaises(Hold):
            directory(d, 'target', 'year')
        d.mkdir.assert_not_called()

    def test_storage_hold(self):
        j = Mock(r={'scope': {'bytes': 250}, 'counts': {'bytes': 20}},
                 cp={'total_eligible_original_files': 10})
        j.d.about.return_value = dict(usage='90', limit='100')
        with self.assertRaises(Hold):
            controller.capacity(j)
        self.assertGreater(j.r['capacity']['gap_bytes'], 0)

    def test_provider_revision_churn_and_external_body(self):
        journal = Journal.__new__(Journal)
        journal.thread = threading.get_ident()
        d = journal.d = Mock()
        meta = dict(id='one', name='one', parents=['a'], version='1', shared=False,
                    ownedByMe=True, trashed=False, mimeType='application/json', modifiedTime='t',
                    capabilities={'canEdit': True}, sha256Checksum=controller.sha(b'old'))
        d.get.side_effect = [dict(meta, version='2'), dict(meta, version='3',
                             sha256Checksum=controller.sha(b'good')), dict(meta, version='4')]
        d.read.return_value = b'good'
        journal.update(meta, b'good')
        with self.assertRaises(Hold):
            journal.update(meta, b'bad')
        self.assertEqual(d.update.call_count, 1)
