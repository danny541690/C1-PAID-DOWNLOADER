"""Anonymous controls only. No live transport, copy, or checkpoint writer."""
from copy import deepcopy
import json
import threading
import unittest
from unittest.mock import patch

from drive import FOLDER
from journal import Hold, Journal, REPO, TASK, encode, sha
import publish41


class Memory:
    def __init__(self):
        self.meta, self.body, self.writes = {}, {}, []
        self.fail = None

    def add(self, key, parent, name, data=b'', mime='application/json'):
        meta = dict(id=key, parents=[parent], name=name, mimeType=mime,
                    sha256Checksum=sha(data), modifiedTime='v1', ownedByMe=True,
                    shared=False, trashed=False, capabilities=dict(canEdit=True, canAddChildren=True))
        self.meta[key], self.body[key] = meta, data
        return deepcopy(meta)

    def children(self, parent, name):
        return [self.get(k) for k, x in self.meta.items()
                if x['name'] == name and x['parents'] == [parent]]

    def get(self, key):
        return deepcopy(self.meta[key])

    def read(self, key):
        return self.body[key]

    def create(self, parent, name, data, mime):
        assert parent in ('evidence', 'index', 'reference')
        key = 'generated-' + str(len(self.meta))
        self.writes.append(name)
        return self.add(key, parent, name, data, mime)

    def update(self, key, data, mime):
        assert key in ('state', 'entry', 'latest', 'result')
        if self.fail == key:
            raise OSError('interrupted summary')
        self.writes.append(key)
        self.body[key] = data
        self.meta[key].update(sha256Checksum=sha(data), modifiedTime='changed')
        return self.get(key)


def fixture(complete=False):
    j = Journal.__new__(Journal)
    j.thread = threading.get_ident()
    j.task, j.folder = 'task', 'evidence'
    j.info = dict(repo=REPO, sha='code', workflow_sha='code', run_id=42, attempt=1, mode='repair41')
    d = j.d = Memory()
    j.index = d.add('index', 'target', '01_GitHub', mime=FOLDER)
    d.add('reference', 'system', 'Reference', mime=FOLDER)
    d.add('evidence', 'task', 'R3_Evidence', mime=FOLDER)
    d.add('analysis', 'task', 'Analysis_41_20261215', mime=FOLDER)
    d.add('entry', 'analysis', '00_START_HERE.md', b'original analysis', 'text/markdown')
    pointer = dict(task_id=TASK, folder_id='analysis', entry=dict(id='entry'),
                   analysis_status='original', prior_revision={'revision': 'previous'})
    d.add('latest', 'shared', TASK + '_Analysis41_LATEST.json', encode(pointer))
    j.result = d.add('result', 'task', 'result.md', b'old migration', 'text/markdown')
    j.state = dict(checkpoint_revision=10, active_task_id=TASK,
                   execution_repository=dict(full_name=REPO, workflow_head_sha_observed='old'),
                   instruction_revision='R3_PAID_REPO_BINDING')
    j.sfile = d.add('state', 'shared', 'CURRENT_STATE.json', encode(j.state))
    status = 'RECONCILED' if complete else 'PARTIAL_HOLD'
    n = 0 if complete else 1
    scans = {k: dict(tag=['gen', k, 'root'], done=True, pages=2, objects=3)
             for k in ('source_final', 'target_final')}
    audit = dict(done=True, generation='gen', ledger_head='head', plan_hash='plan', status=status,
                 scans=scans, counts=dict(missing=n, hold=n, conflicts=0, duplicates=0, extra=0,
                                          source_changed=0, delta=2, failed=0, unknown=0))
    audit['report'] = j.blob('proof', audit)
    repair = dict(audit=audit, plan_hash='plan', phase='publication_pending', run_history=[j.info],
                  baseline_digest='digest', verified_digest='digest', fixture=j.blob('probe', {'passed': True}))
    for k in ('plan', 'draft', 'csv'):
        repair[k] = j.blob(k, {'kind': k})
    report = dict(task_id=TASK, audit_generation='gen', audit_report=audit['report'], plan_hash='plan', plan=repair['plan'], csv=repair['csv'],
                  quality='COPY_INTEGRITY_ONLY', pit=False, raw=False,
                  rows=[dict(source_id=i, new_state='VERIFIED' if i < 41-n else 'COPY_RESULT_UNKNOWN')
                        for i in range(41)],
                  summary=dict(cases=41, verified=41-n, verified_bytes=41-n, confirmed_posts=40,
                               uncertain_posts=1, historical_uncertain_posts=1))
    repair['report'] = j.blob('report', report)
    j.r = dict(counts=dict(verified=3-n, bytes=30-10*n, hold=n, unknown=n, failed=0, pending=0),
               by_lane=dict(A=dict(VERIFIED=3-n)), scope=dict(bytes=30, lanes=dict(A=3)),
               evidence_folder='evidence', repair41=repair, scans={}, owner=deepcopy(j.info),
               formal_run_id=1, ledger_pages=[], ledger_tail=[])
    j.cp = dict(r3=j.r, status=status, task_folder_id='task', task_id=TASK, shared_folder_id='shared',
                target_root_id='target', reference_folder_id='reference', revision=11,
                updated_utc='2026-01-01T21:00:00+00:00', quality='COPY_INTEGRITY_ONLY',
                raw_entry_permitted_by_this_task=False, source_read_only=True, blockers=[],
                total_eligible_original_files=3, production_migration_complete=complete,
                full_copy_progress_percent=(3-n)*100/3, source_snapshot_manifest=dict(sha256='scope'),
                next_actions=['next'])
    j.cfile = d.add('checkpoint', 'task', 'checkpoint.json', encode(j.cp))
    d.writes.clear()
    return j


@patch.object(publish41, 'ENTRY_PIN', sha(b'analysis|entry|latest'))
class Publish(unittest.TestCase):
    def test_partial_unknown_not_success(self):
        j = fixture()
        self.assertFalse(publish41.consistent(j, 'PARTIAL_HOLD'))
        self.assertFalse(j.d.writes)
        refs = publish41.publish(j, 'PARTIAL_HOLD')
        self.assertEqual(refs['success_indexes'], {})
        self.assertEqual(j.state['as_of_date_taipei'], '2026-01-02')
        self.assertEqual(j.state['checkpoint_revision'], 11)
        self.assertEqual(j.state['instruction_revision'], 'R3_PAID_REPO_BINDING')
        self.assertFalse(j.state['production_migration_complete'])
        self.assertEqual(j.state['r3_provenance']['execution_repository']['workflow_head_sha_observed'], 'old')
        pointer = json.loads(j.d.read('latest'))
        self.assertEqual(pointer['manifest'], refs['manifest'])
        self.assertEqual(pointer['receipt']['name'], refs['receipt']['name'])
        self.assertEqual(pointer['entry']['sha256'], sha(j.d.read('entry')))
        self.assertEqual(pointer['prior_review']['entry'], {'id': 'entry'})
        self.assertIn('404', j.d.read('entry').decode())
        self.assertIn(b'old migration', j.d.read('result'))
        self.assertTrue(publish41.consistent(j, 'PARTIAL_HOLD'))
        receipt = json.loads(j.d.read(refs['receipt']['id']))
        self.assertFalse(receipt['publication_pending'])
        for meta in receipt['controls'].values():
            data = j.d.read(meta['id'])
            self.assertEqual((meta['bytes'], meta['sha256']), (len(data), sha(data)))

    def test_reconciled_crash_replay_and_noop(self):
        for key in ('result', 'state', 'latest', 'entry'):
            with self.subTest(key=key):
                j = fixture(True)
                original = j.d.read('checkpoint')
                j.d.fail = key
                with self.assertRaises(OSError):
                    publish41.publish(j, 'RECONCILED')
                self.assertFalse(publish41.consistent(j, 'RECONCILED'))
                j.d.fail = None
                j.info = dict(j.info, run_id=43, mode='resume-repair41')
                j.r['owner'] = j.info
                refs = publish41.publish(j, 'RECONCILED')
                self.assertEqual(set(refs['success_indexes']), {'Bronze', 'Reference'})
                self.assertEqual(j.state['last_run']['run_id'], 42)
                self.assertEqual(json.loads(j.d.read(refs['receipt']['id']))['publisher']['run_id'], 43)
                self.assertEqual(original, j.d.read('checkpoint'))
                j.d.writes.clear()
                self.assertTrue(publish41.consistent(j, 'RECONCILED'))
                self.assertEqual(publish41.publish(j, 'RECONCILED'), refs)
                self.assertEqual([], j.d.writes)

    def test_archive_mismatch_and_external_revision_do_not_overwrite(self):
        for changed in ('latest', 'manifest'):
            with self.subTest(changed=changed):
                j = fixture(True)
                refs = publish41.publish(j, 'RECONCILED')
                key = 'latest' if changed == 'latest' else refs['manifest']['id']
                tampered = json.loads(j.d.read(key))
                tampered['note'] = 'other writer'
                if key == 'latest':
                    j.d.update(key, encode(tampered), 'application/json')
                else:
                    j.d.add(key, 'evidence', refs['manifest']['name'], encode(tampered))
                j.d.writes.clear()
                with self.assertRaises(Hold):
                    publish41.publish(j, 'RECONCILED')
                self.assertEqual(j.d.writes, [])

    def test_lagged_result_only_and_missing_receipt(self):
        j = fixture(True)
        refs = publish41.publish(j, 'RECONCILED')
        j.d.update('result', b'old migration', 'text/markdown')
        j.result = j.d.get('result')
        j.d.writes.clear()
        self.assertFalse(publish41.consistent(j, 'RECONCILED'))
        publish41.publish(j, 'RECONCILED')
        self.assertEqual(j.d.writes, ['result'])
        j.d.meta.pop(refs['receipt']['id'])
        j.d.writes.clear()
        self.assertFalse(publish41.consistent(j, 'RECONCILED'))
        publish41.publish(j, 'RECONCILED')
        self.assertEqual(j.d.writes, [refs['receipt']['name']])

    def test_invalid_proof_or_evidence_stops_before_write(self):
        for fault in ('identity', 'completion', 'report', 'generation', 'counts', 'revision'):
            with self.subTest(fault=fault):
                j = fixture(True)
                x = j.r['repair41']
                if fault == 'identity':
                    j.d.meta['entry']['shared'] = True
                elif fault == 'completion':
                    j.cp['production_migration_complete'] = False
                elif fault == 'generation':
                    x['audit']['scans']['source_final']['tag'][0] = 'earlier'
                elif fault == 'report':
                    j.d.body[x['report']['id']] = b'changed'
                elif fault == 'counts':
                    j.r['counts']['bytes'] -= 1
                j.cfile = j.d.add('checkpoint', 'task', 'checkpoint.json', encode(j.cp))
                if fault == 'revision':
                    j.cp['revision'] -= 1
                with self.assertRaises(Hold):
                    publish41.publish(j, 'RECONCILED')
                self.assertEqual(j.d.writes, [])
