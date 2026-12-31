"""Offline tests of the existing writer's no-work and follow-up decisions."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from . import idle_gate, runtime
from .controller import initial_state
from .performance import configure
from .policy import encode, sha


class IdleGate(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 31, 7, 45, tzinfo=timezone.utc)
        self.config = json.loads(Path(runtime.__file__).with_name('config.json').read_text())
        state = initial_state()
        state.update(stage={'state': 'CLOSED'}, imports={'legacy': {'ordered_register': True},
            'campaign_migration': {'total': 10}}, history_cursor=10, history_summary={'total': 10},
            historical_planning={'completed': True, 'receipt': {'sha256': 'routes'}},
            route_consumer={'revision': sha(encode(['routes', 'worker']))},
            startup_context={'documents': [], 'config_sha256': 'cfg', 'rules_sha256': 'rule'},
            last_report={'id':'prior'}, price_review_v1={'cursor': 2, 'end': 2})
        self.reconciliation = {'requires_reconciliation': False}
        self.c = SimpleNamespace(state=state, clock=lambda: self.now, workers=8, lane_weights={},
            journal=Mock(sequence=3, root_id='r', replay_profile={}), inheritance={'anchor': {}},
            reconcile=Mock(return_value=self.reconciliation), revision='worker',
            daily_enabled=True, history_enabled=True, repair_enabled=True, commit=Mock(),
            report=Mock(return_value={'quality':'PARTIAL'}), tick=Mock())
        self.c.journal.put_blob.return_value = {'id':'new'}
        configure(self.c, self.config)
        self.s = state
        idle_gate.set_baseline(self.c, self.now)

    def quiet(self):
        return idle_gate.can_reuse(self.c, 'schedule', True, self.reconciliation, self.now)

    def reason(self):
        return idle_gate.work_reason(self.c, self.reconciliation, self.now)

    def test_closed_plan_and_context(self):
        self.assertTrue(self.quiet())
        self.assertFalse(idle_gate.can_reuse(self.c,'workflow_dispatch',True,self.reconciliation,self.now))
        self.assertFalse(idle_gate.can_reuse(self.c,'schedule',False,self.reconciliation,self.now))
        self.s['startup_context']['documents'].append(dict(name='control',original_id='x',sha256='new'))
        self.assertFalse(self.quiet())

    def test_no_sliding_stale_reuse_and_cutoff(self):
        prior = self.now
        self.now += timedelta(minutes=15)
        self.assertEqual(idle_gate.work_reason(self.c,self.reconciliation,prior), 'REPLAN')
        self.now = prior + timedelta(hours=6)
        self.assertFalse(self.quiet())
        self.now = prior - timedelta(seconds=1)
        self.assertFalse(self.quiet())

    def test_due_and_paused(self):
        self.s['tasks']['x'] = row = dict(status='RETRY', phase='repair',
            next_due=(self.now + timedelta(minutes=1)).isoformat(), task=dict(
                provider='TAIFEX', dataset='fut', window='latest'))
        self.assertIsNone(self.reason())
        self.now += timedelta(minutes=1)
        self.assertEqual(self.reason(), 'DISPATCH')
        self.s['dataset_circuit']['TAIFEX|fut'] = {'state':'PAUSED'}
        self.assertIsNone(self.reason())
        row['task']['dataset'] = 'opt'
        self.assertEqual(self.reason(),'DISPATCH')

    def test_unknown_outcomes_and_unfinished_work(self):
        for key in ['unresolved_intents', 'pending_write', 'unlinked_events', 'artifact_issues',
                    'requires_reconciliation']:
            with self.subTest(key=key):
                self.assertEqual(idle_gate.work_reason(self.c, {**self.reconciliation,key:True},self.now),
                                 'RECONCILE')
        for status in ['CAPTURED', 'IN_FLIGHT', 'UNRESOLVED_INTENT', 'CAPTURED_HOLD']:
            self.s['tasks']['x'] = dict(status=status, pending_ref={'id':'capture'})
            self.assertTrue(self.reason())
        self.s['tasks']['x'].update(last_validation_revision='worker', publication_pending=True)
        self.assertTrue(self.reason())

    def test_completed_history_and_repairs(self):
        self.s['history_cursor'] = 9
        self.assertEqual(self.reason(),'HISTORY')
        self.s['history_cursor'] = 10
        self.s['route_consumer']['revision'] = 'old'
        self.assertEqual(self.reason(),'ROUTES')
        self.s['route_consumer']['revision'] = sha(encode(['routes','worker']))
        self.s['price_review_v1']['cursor'] = 1
        self.assertEqual(self.reason(),'PRICE_REVIEW')

    def test_planner_discovers_new_market_day(self):
        # No elapsed day inferred from a stale work_status or previous report.
        self.c.lifecycle = object()
        self.c.enroll = Mock()
        self.s['work_status'] = 'NO_READY_TASK'
        root = Path(runtime.__file__).resolve().parents[1]
        paths = [str(root/'scripts/jarvis099_bronze_migration'), str(root/'vendor_daily')]
        with patch.object(sys, 'path', paths + sys.path), patch('bronze_auto.production.budget',return_value={}):
            runtime.rolling_plan(self.c, self.config, self.now)
            self.now += timedelta(minutes=15)  # TWSE 16:00 Asia/Taipei
            runtime.rolling_plan(self.c, self.config, self.now)
        proposals = self.c.enroll.call_args.args[0]
        self.assertTrue(any(x['provider']=='TWSE' and x['period_end']=='2026-12-31'
                            for x in proposals))
        self.assertFalse(any(x['provider']=='TPEx' and x['period_end']=='2026-12-31'
                             for x in proposals))

    def test_stage_signal_only_after_durable_close(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp)/'out'
            with patch.dict(os.environ, GITHUB_OUTPUT=str(output)):
                runtime.stage_start(self.c,1,'100:1:stage1')
                self.s['dispatch_sequence'] += 3
                self.s['lane_served']['latest_acceptance'] = 2
                self.c.commit.side_effect = RuntimeError('test write failure')
                with self.assertRaises(RuntimeError):
                    runtime.close_stage(self.c,1,'100:1:stage1','DISPATCH')
                self.assertFalse(output.exists())
                self.c.commit.side_effect = None
                result = runtime.close_stage(self.c,1,'100:1:stage1','DISPATCH')
                self.assertEqual('stage2_required=true\n', output.read_text())
                self.assertEqual(result['stage_totals']['source_reservations'], 3)
                self.assertEqual(result['stage_totals']['acceptance_starts'], 2)

    def test_live_entry_idle_still_plans_and_audits(self):
        with ExitStack() as stack:
            tmp = stack.enter_context(TemporaryDirectory())
            out = Path(tmp)/'out'
            stack.enter_context(patch.dict(os.environ,GITHUB_EVENT_NAME='schedule', GITHUB_OUTPUT=str(out)))
            def mock(name, value=None):
                return stack.enter_context(patch('bronze_auto.'+name,return_value=value))
            mock('runtime.writer_identity', ('100:1:stage1',100,'worker'))
            mock('runtime.existing_drive')
            mock('runtime.locations', ('bronze','tasks','project'))
            mock('runtime.runtime_folder','folder')
            mock('durable.PersistentStore')
            mock('runtime.Journal.open_or_bootstrap',self.c.journal)
            mock('runtime.Controller',self.c)
            mock('runtime.HttpClient')
            mock('runtime.read_shared_context',deepcopy(self.config))
            mock('runtime.unchanged_prefix', True)
            adopt = mock('bridge.adopt')
            self.c.inheritance = None
            planned = mock('runtime.rolling_plan',0)
            audit = mock('runtime.audit_registered_lineage',{'status':'NOT_DUE'})
            continue_work = mock('runtime.continue_work')
            result = runtime.production_tick(deepcopy(self.config),240,1)
            self.assertTrue(result['idle_reuse'])
            self.assertEqual(result['execution'],'NO_READY_TASK')
            self.assertEqual(out.read_text(),'stage2_required=false\n')
            self.assertEqual(self.s['stage']['state'],'CLOSED')
            self.c.reconcile.assert_called_once()
            self.assertEqual(self.s['stage']['receipt'], self.s['last_report'])
            self.assertTrue(self.s['stage']['idle_reuse'])
            self.c.journal.put_blob.assert_not_called()
            adopt.assert_not_called()
            planned.assert_called_once()
            audit.assert_called_once()
            self.c.tick.assert_not_called()
            continue_work.assert_not_called()

    def test_sealed_prefix_requires_same_object_scope_digest_and_size(self):
        name = self.config['adoption_name']
        digest = self.config['adoption_sha256']
        self.s['imports']['legacy'].update(sealed='family', index={
            'name': name, 'size': 12, 'id': 'file', 'parent':'project', 'sha256': digest})
        self.s['component_incidents'] = {'PREFIX_ADOPTION': {'status': 'READY'}}
        meta = dict(ownedByMe=True, shared=False, trashed=False, id='file', name=name,
                    parents=['project'], sha256Checksum=digest, size='12')
        d = Mock()
        d.children.return_value = [meta]
        self.assertTrue(runtime.unchanged_prefix(self.c,d,'project',self.config))
        for field, changed in [('parents',['other']), ('id','other'),('name','alias'),
                               ('shared', True), ('size', 13), ('sha256Checksum','changed')]:
            with self.subTest(field=field):
                d.children.return_value = [{**meta, field: changed}]
                self.assertFalse(runtime.unchanged_prefix(self.c,d,'project',self.config))

    def test_no_lineage_or_history_readback_when_not_due(self):
        self.s['manifests'] = {'x':{'manifest_id':'mid'}}
        self.s['lineage_audited'] = {'mid':{'checked_at':self.now.isoformat()}}
        d = Mock()
        r = runtime.audit_registered_lineage(self.c,d)
        self.assertEqual(r['status'],'NOT_DUE')
        d.get.assert_not_called()
        self.c.journal.put_blob.assert_not_called()

    def test_changed_task_input_and_backer(self):
        self.s['published']={'native':{'sha256':'NEW'}}
        self.assertFalse(self.quiet())
        self.assertFalse(idle_gate.backer_paused(self.s))
        self.s['dataset_circuit']['FinMind_Backer|p']={'state':'PAUSED'}
        self.assertTrue(idle_gate.backer_paused(self.s))


if __name__ == '__main__':
    unittest.main()
