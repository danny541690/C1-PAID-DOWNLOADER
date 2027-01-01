"""History isolation, legacy handoff, fenced save recovery and deterministic resumption."""
import json
import gzip
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
import os

from bronze_auto.journal import LocalStore, digest
from . import history, inventory
from .ledger import Book, checked
from .test_pipeline import price, node


class Context:
    def __init__(self, n):
        self.groups = []
        for i in range(n):
            item = node(price(), name='test'+str(i))
            item.update(task='task'+str(i), group_index=i, used=0, prior=False)
            self.groups.append([item])
        self.reads = []
        self.fail = set()

    def inventory(self):
        return iter(self.groups)

    def read(self, row):
        self.reads.append(row['task'])
        if row['task'] in self.fail:
            raise TimeoutError('private URL must not be logged')
        return price()


class HistoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = LocalStore(tmp.name)
        self.b = self.book()
        self.ctx = Context(4)

    def book(self):
        return Book(self.store,'offline',1,'rev','scope')

    def execute(self,limit=None):
        return history.run(self.ctx,self.b,2,time.monotonic()+600,limit=limit)

    def records(self):
        ref = self.b.state['history'][-1]['ref']
        return list(map(json.loads,gzip.decompress(checked(self.store,ref)).splitlines()))[1:]

    def test_resume_and_isolate(self):
        self.ctx.fail.add('task1')
        self.assertEqual(self.execute(3)['cursor'],3)
        self.assertEqual(self.b.seq,3)
        self.assertEqual(self.b.state['history_counts']['new_gold'],2)
        self.assertNotIn('private URL',str(self.records()))
        self.assertEqual(self.records()[1]['level'],'L1')
        self.b = self.book()
        self.assertEqual(self.execute(1)['cursor'],4)
        self.assertEqual(len(set(self.ctx.reads)),4)
        self.assertEqual(len(self.ctx.reads),4)
        self.assertEqual(self.b.state['history_issues'],1)
        self.assertEqual(self.b.state['history_lanes'],{'TWSE':4})

    def test_reconcile_prior_and_retry_only_selected_failure(self):
        for group in self.ctx.groups:
            group[0].update(prior=True,prior_status='QUARANTINE',prior_level='L2',
                            prior_issues=['CONTRACT'],used=1,prior_bundle_sha256='0'*64,
                            prior_counts={'gold':0,'raw':0,'silver':0})
        self.ctx.groups[2][0]['used'] = 3
        self.ctx.groups[3][0].update(prior_status='CANDIDATE',prior_issues=[],prior_level='L0')
        self.b.state['history_retry_allow'] = ['task1','task2','task3']
        self.execute(4)
        self.assertEqual(self.ctx.reads,['task1'])
        self.assertEqual([x['action'] for x in self.records()],
                         ['RETAIN','CONVERT','HOLD_BUDGET','RETAIN'])
        self.assertEqual([x['used'] for x in self.records()],[1,2,3,1])

    def test_after_stage_crash_recover_not_redownload(self):
        with patch.object(self.b, 'recover', side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.execute(4)
        self.b = self.book()
        self.assertEqual(self.b.state['cursor'],0)
        self.assertEqual(self.execute(0)['cursor'],4)
        self.assertEqual(len(self.ctx.reads),4)
        self.assertEqual(self.b.state['history_counts']['new_gold'],4)

    def test_unresolved_write_holds_only_history(self):
        original = self.store.write_once
        def fail(oid, name, data):
            if name.startswith('IV2-HISTORY'):
                raise TimeoutError
            return original(oid,name,data)
        with patch.object(self.store,'write_once',side_effect=fail):
            with self.assertRaises(TimeoutError):
                self.execute(4)
        self.b = self.book()
        self.assertEqual(self.execute(4)['status'],'UNRESOLVED_WRITE')
        self.assertEqual(self.b.state['cursor'],0)
        self.assertEqual(len(self.ctx.reads),4)

    def test_interrupted_intent_uses_next_attempt(self):
        with patch.object(self.b, 'stage', side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.execute(2)
        self.b = self.book()
        self.execute(2)
        self.assertEqual([r['used'] for r in self.records()],[2,2])

    def test_time_budget(self):
        r = history.run(self.ctx,self.b,2,time.monotonic()+1)
        self.assertEqual([r['cursor'], self.b.seq],[0,0])

    @unittest.skipUnless(os.environ.get('J099_T2_ARCHIVES'), 'private archives optional')
    def test_retained_811_no_external_requests(self):
        root = Path(os.environ['J099_T2_ARCHIVES'])
        self.ctx.inventory = lambda: inventory.groups(*[(root / n).read_bytes() for n in
            ('J099_T2_Inventory_205913.zip','J099_T2_Handoff_69.zip')])
        self.assertEqual(self.execute(811)['cursor'],811)
        self.assertEqual(self.ctx.reads,[])
        totals = self.b.state['history_counts']
        self.assertEqual([totals[k] for k in ('retained','retained_raw','retained_gold','issues')],
                         [811,134840,19946,623])


if __name__ == '__main__':
    unittest.main()
