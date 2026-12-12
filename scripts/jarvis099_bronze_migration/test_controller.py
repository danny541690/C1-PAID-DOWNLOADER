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

    @patch('builtins.print')
    def test_continuation_published_before_one_dispatch(self, _print):
        import continuation
        j = Mock(r=dict(enabled=True, owner=dict(run_id=7), batches=2, blockers=[]),
                 info=dict(run_id=7, sha='ok'), cp={'status': 'CONTINUE', 'production_migration_complete': False})
        j.cp['r3'] = j.r
        events = []
        j.save.side_effect = events.append

        def github(path, body=None):
            if body:
                events.append('dispatch')
            return {'object': {'sha': 'ok'}, 'workflow_runs': []}

        continuation.enqueue(j, github, 'test', [1, 0, False, False])
        self.assertEqual(events, ['CONTINUE', 'dispatch'])
        info = dict(mode='resume', run_id=8, sha='ok')
        self.assertTrue(continuation.allowed(j.cp, info))
        self.assertFalse(continuation.allowed(j.cp, dict(info, sha='changed')))
        with self.assertRaises(Hold):
            continuation.enqueue(j, github, 'test', continuation.signature(j.r))
        self.assertEqual(events.count('dispatch'), 1)

    def test_any_existing_queued_job_prevents_second_dispatch(self):
        import continuation
        j = Mock(r=dict(enabled=True, batches=2, blockers=[]),
                 info=dict(run_id=8, sha='ok'), cp={'production_migration_complete': False})
        fake = Mock(return_value={'object': {'sha': 'ok'}, 'workflow_runs': [{'id': 9}]})
        with self.assertRaises(Hold):
            continuation.enqueue(j, fake, 'test', [1, 0, False, False])
        j.save.assert_not_called()

    @patch('journal.time.sleep')
    def test_journal_response_loss(self, _sleep):
        from drive import DriveError
        j = Journal.__new__(Journal)
        j.thread = threading.get_ident()
        j.info, j.folder, j.d = {'run_id': 1}, 'private', Mock()

        def uncertain(parent, name, data, mime):
            j.d.read.return_value = data
            raise DriveError(0, 'transport')

        j.d.create.side_effect = uncertain
        j.d.children.side_effect = [[], [dict(id='recovered', parents=['private'],
                                               shared=False, ownedByMe=True)]]
        ref = j.blob('test', {'x': 1})
        self.assertEqual(j.load(ref), {'x': 1})
        self.assertEqual(j.d.create.call_count, 1)
        self.assertEqual(j.d.children.call_count, 2)
