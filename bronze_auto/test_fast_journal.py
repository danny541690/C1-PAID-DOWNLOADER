"""Offline parity, interruption and integrity tests for QA007 quick replay."""
import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bronze_auto import journal as j
from bronze_auto import journal_replay as jr


class Store(j.LocalStore):
    """Use the real local write-once store, count media reads separately."""
    def __init__(self, path):
        super().__init__(path)
        self.replaying = False
        self.reads = []
        self.fault = None

    def read(self, object_id, expected_ref=None):
        self.reads.append(object_id)
        return super().read(object_id, expected_ref)

    def write_once(self, object_id, name, data):
        if name.startswith(jr._PREFIX) and self.fault:
            raise self.fault
        return super().write_once(object_id, name, data)


class ReplayTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name))
        p = patch.object(jr, '_MIN_ROWS', 4)
        p.start()
        self.addCleanup(p.stop)
        self.root = self.store.generate_id()
        j.Journal.bootstrap(self.store, 'old', writer_epoch=1, root_id=self.root,
                            bootstrap_evidence={'concurrency_group': 'offline'})
        self.old = self.writer(1, 'old')
        state = self.old.begin()
        candidate = self.old.put_blob(b'trade', kind='response')
        self.receipt = candidate
        state['receipts']['item'] = candidate
        state['tasks']['item'] = {'status': 'PENDING'}
        self.heads = []
        for i in range(1, 11):
            state['attempts']['item'] = i
            events = [{'operation_id': 'capture', 'phase': 'INTENT', 'attempt': i}]
            self.heads.append(self.old.commit(state, events))
        self.store.reads.clear()

    def writer(self, epoch, label=None):
        return j.Journal(self.store, self.root, label or str(epoch), writer_epoch=epoch)

    def warm(self, expected=10):
        worker = self.writer(2)
        self.store.replaying = True
        state = worker.begin()
        self.store.replaying = False
        self.assertEqual(worker.replay_profile['prefetch_workers'], 4)
        self.assertEqual(worker.replay_profile['anchor_sequence'], 0)
        self.assertEqual(worker.replay_profile['tail_entries'], expected)
        self.assertFalse(any(r['name'].startswith(jr._PREFIX) for r in self.store.children()))
        worker.commit(state, [{'type': 'MAINTENANCE'}])
        self.assertEqual(worker.replay_profile['packs_written'], 1)
        self.store.reads.clear()
        return next(row for row in self.store.children() if row['name'].startswith(jr._PREFIX))

    def test_anchor_prefix_and_tail_parity(self):
        pack = self.warm()
        fast = self.writer(3)
        state = fast.begin()
        self.assertEqual(fast.replay_profile['anchor_sequence'], 10)
        self.assertEqual(fast.replay_profile['tail_entries'], 1)
        self.assertEqual(fast.replay_profile['packs_read'], 1)
        self.assertIn(pack['id'], self.store.reads)
        self.assertIn(self.heads[-1]['id'], self.store.reads)
        self.assertNotIn(self.heads[1]['id'], self.store.reads)
        reads = len(self.store.reads)
        self.store.reads.clear()
        full = self.writer(3)
        self.assertEqual(state, full.begin(use_anchors=False))
        self.assertLess(reads, len(self.store.reads))
        self.assertEqual(fast.events(), full.events())
        self.assertEqual(fast.head, full.head)
        self.assertEqual(fast.reconcile(), full.reconcile())
        self.assertEqual(fast.reconcile()['unresolved_intents'][0]['attempt'], 10)
        with self.assertRaises(j.StateRegression):
            fast.commit(dict(state, attempts={}), [])
        with self.assertRaises(j.IntegrityError):
            fast.commit(state, [dict(fast.events()[0], attempt=100)])

    def test_duplicate_sequence_and_missing_link_rejected(self):
        self.warm()
        checkpoint = self.heads[2]
        duplicate = self.store.generate_id()
        self.store.write_once(duplicate, checkpoint['name'], self.store.read(checkpoint['id']))
        with self.assertRaisesRegex(j.IntegrityError, 'DUPLICATE_CHECKPOINT_SEQUENCE'):
            self.writer(3).begin()
        self.store._path(duplicate).unlink()
        self.store._path(checkpoint['id']).unlink()
        worker = self.writer(3)
        with self.assertRaisesRegex(j.IntegrityError, 'CHECKPOINT_GAP'):
            worker.begin()
        with self.assertRaisesRegex(j.JournalError, 'BEGIN_REQUIRED'):
            worker.commit(j.empty_state(), [])

    def test_wrongly_repacked_event_cannot_be_admitted(self):
        pack = self.warm()
        doc = json.loads(gzip.decompress(self.store.read(pack['id'])))
        doc['rows'][0][1][0]['attempt'] = 999
        payload = gzip.compress(j.canonical(doc))
        self.store._path(pack['id']).unlink()
        fake = pack['name'].replace(pack['sha256'], j.digest(payload))
        self.store.write_once(self.store.generate_id(), fake, payload)
        worker = self.writer(3)
        worker.begin()
        self.assertEqual(worker.replay_profile['fallbacks'], 1)
        self.assertEqual(worker.events()[0]['attempt'], 1)

    def test_event_or_current_state_loss_fails_closed(self):
        self.warm()
        checkpoint = json.loads(self.store.read(self.heads[1]['id']))
        event = checkpoint['events']
        body = self.store.read(event['id'])
        self.store._path(event['id']).unlink()
        with self.assertRaises(j.JournalError):
            self.writer(3).begin()
        self.store.write_once(event['id'], event['name'], body)
        state = checkpoint['state']
        self.store._path(state['id']).unlink()
        with self.assertRaises(j.JournalError):
            self.writer(3).begin()

    def test_missing_business_artifact_is_quarantined(self):
        self.warm()
        self.store._path(self.receipt['id']).unlink()
        worker = self.writer(3)
        worker.begin()
        self.assertEqual(worker.artifact_issues[0]['level'], 'L2')
        self.assertIn(self.receipt['id'], worker._quarantined_blob_ids)

    def test_single_writer_and_stale_fence(self):
        self.warm()
        with self.assertRaises(j.StaleWriter):
            self.writer(1).begin()
        first, second = self.writer(3, 'one'), self.writer(3, 'two')
        state = first.begin()
        second.begin()
        first.commit(state, [{'type': 'AUDIT'}])
        with self.assertRaises(j.StaleWriter):
            second.commit(state, [{'type': 'RACE'}])
        with self.assertRaises(j.StaleWriter):
            second.begin()

    def test_no_optional_cache_side_effect_on_failed_write(self):
        worker = self.writer(2)
        state = worker.begin()
        self.store.fault = j.JournalError('CACHE_OFFLINE')
        worker.commit(state, [{'type': 'DONE'}])
        self.assertEqual(worker.replay_profile['pack_write_issue'], 'JournalError')
        restored = self.writer(3)
        self.assertEqual(state, restored.begin())
        self.assertEqual(restored.events()[-1]['type'], 'DONE')

    def test_huge_event_falls_back_to_direct_reads(self):
        # A document larger than the cache limit must still be admitted once.
        self.old.commit(self.old.load_state(), [{'type': 'BIG', 'details': 'x'*31000}])
        with patch.object(jr, '_MAX_DECODED', 26000):
            self.warm(11)
            reader = self.writer(3)
            reader.begin()
            self.assertEqual(reader.replay_profile['tail_entries'], 2)
            self.assertEqual(reader.events()[-2]['details'], 'x'*31000)

    def test_equal_event_objects_are_read_once_during_warmup(self):
        for _ in range(9):
            self.old.commit(self.old.load_state(), [])
        writer = self.writer(2)
        self.store.replaying = True
        state = writer.begin()
        self.store.replaying = False
        self.assertEqual(writer.replay_profile['event_hits'], 8)
        writer.commit(state, [])
        reader = self.writer(3)
        reader.begin()
        self.assertEqual(reader.replay_profile['anchor_sequence'], 19)
        self.assertEqual(reader.events(), writer.events())

    def test_no_second_root_after_history_loss(self):
        self.store._path(self.root).unlink()
        with self.assertRaisesRegex(j.IntegrityError, 'MISSING_ROOT'):
            j.Journal.open_or_bootstrap(self.store, 'second', writer_epoch=2,
                bootstrap_evidence={'concurrency_group': 'offline'})

    def test_critical_shards_rechecked(self):
        with patch.object(j, 'STATE_SHARD_THRESHOLD_ITEMS', 2):
            worker = self.writer(2)
            state = worker.begin()
            state['tasks']['extra'] = {}
            worker.commit(state, [])
            self.store._path(worker._state_shard_refs[0]['id']).unlink()
            with self.assertRaisesRegex(j.IntegrityError, 'CRITICAL_STATE_SHARD'):
                self.writer(3).begin()



class MetadataStore:
    """In-memory emulator with separate metadata and payload access counts."""
    folder_id = 'qa-test'
    replaying = True
    def __init__(self):
        self.data, self.refs, self.counter = {}, {}, 0
        self.reads = []

    def validate_scope(self):
        pass

    def children(self):
        return list(self.refs.values())

    def generate_id(self):
        self.counter += 1
        return str(self.counter)

    def get(self, key):
        if key not in self.refs:
            raise j.MissingObject('ABSENT')
        return self.refs[key]

    def write_once(self, key, name, data):
        if key in self.data:
            raise j.WriteConflict('CONFLICT')
        self.data[key] = data
        self.refs[key] = j._ref(key, self.folder_id, name, data)
        return self.refs[key]

    def read(self, key, expected_ref=None):
        self.reads.append(key)
        ref = self.get(key)
        if expected_ref is not None:
            j._match(ref, expected_ref)
        data = self.data[key]
        j._match(ref, j._ref(key, self.folder_id, ref['name'], data))
        return data


def benchmark(count=13_220, repeated=False):
    """Synthetic snapshot for repeatable read-count checks. No network I/O."""
    store = MetadataStore()
    root_id = store.generate_id()
    head = j.Journal.bootstrap(store, 'first', root_id=root_id, writer_epoch=1,
                              bootstrap_evidence={'concurrency_group': 'offline'})['root']
    root = json.loads(store.data[root_id])
    slot = root['next_slot']
    for seq in range(1, count+1):
        if not repeated or seq == 1:
            event = j.canonical([{'type': 'HEARTBEAT', 'event_id': str(seq), 'index': seq}])
            events = store.write_once(store.generate_id(), 'BLOB--events--'+j.digest(event)+'.bin', event)
        doc = {'kind': 'qa007-r4-checkpoint', 'schema_version': 1, 'root_id': root_id,
               'writer_id': 'first', 'writer_epoch': 1, 'sequence': seq, 'previous': head,
               'state': root['state'], 'events': events, 'next_slot': store.generate_id(),
               'receipts': []}
        head = store.write_once(slot, f'CHECKPOINT-{seq:09d}.json', j.canonical(doc))
        slot = doc['next_slot']
    make = lambda: j.Journal(store, root_id, 'test', writer_epoch=2)
    warmup = make()
    state = warmup.begin()
    stats = {'sealed': count, 'total_with_tail': count+1,
             'cold_payload_reads': len(store.reads), 'cold_event_hits': warmup.replay_profile['event_hits']}
    warmup.commit(state, [{'type': 'NEW_TAIL'}])
    reference = None
    for mode in ('direct', 'anchor'):
        reader = make()
        store.reads.clear()
        observed = reader.begin(use_anchors=mode == 'anchor')
        stats[mode+'_payload_reads'] = len(store.reads)
        outputs = j.digest(j.canonical([observed, reader.head, reader.events(), reader.reconcile()]))
        if reference is None:
            reference = outputs
        stats['views_match'] = outputs == reference
    stats.update(reader.replay_profile)
    return stats


class ReadCountTests(unittest.TestCase):
    def test_packs_and_tail_read_count(self):
        stats = benchmark(1_060)
        self.assertTrue(stats['views_match'])
        self.assertEqual(stats['packs_read'], 3)
        self.assertEqual(stats['anchor_sequence'], 1_060)
        self.assertEqual(stats['anchor_payload_reads'], 10)
        self.assertEqual(stats['direct_payload_reads'], 2_124)


if __name__ == '__main__':
    unittest.main()
