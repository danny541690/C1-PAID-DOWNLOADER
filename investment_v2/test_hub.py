"""Synthetic full workflow including read-after-write, independent price GET and resume."""
import datetime as dt
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import tempfile
import unittest
import time

from bronze_auto.journal import LocalStore,StaleWriter
from bronze_auto.controller import task_identity
from . import engine,finmind,hub,official
from .ledger import checked,put,reserve,Book,summary,unpack
from .test_finmind import row,payload
from .test_reference import sample

class Flow(unittest.TestCase):
    def setUp(self):
        td=tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.stores={s:LocalStore(Path(td.name)/s,s) for s in ('ledger','bronze','release','audit')}
        self.ctx=SimpleNamespace(**self.stores,cp={'tasks':{},'attempts':{},'acceptance':{}},
                                 read=lambda ref: checked(self.stores[ref['parent']],ref),
                                 native=lambda task,day:self.stores['bronze'])
        self.b=Book(self.ctx.ledger,'test',1,'r1','full')
        self.now=dt.datetime(2027,1,1,22)
        self.end=time.monotonic()+400
        self.tasks=[sample(p)[0] for p in ('TWSE','TPEx')]
        self.paid=finmind.plan('2026-12-23',dt.datetime(2026,12,23,21))[0][0]
        self.net=[]
    def get(self,t):
        self.net.append(t['provider'])
        if t['provider']==finmind.BACK:
            return payload([row(t)])
        return sample(t['provider'])[1]
    def test_pipeline(self):
        with patch.object(engine,'planner',return_value=(self.tasks,[])),\
             patch.object(engine.HttpClient,'request',side_effect=self.get):
            v=hub.execute(self.ctx,self.b,'incremental',2,self.now,self.end)
            self.assertEqual(len(v['accepted']),2)
            self.assertFalse(v['releases'])
            v=hub.execute(self.ctx,self.b,'publish',2,self.now,self.end)
            self.assertEqual(v['info']['official']['status'],'COMMITTED')
            self.assertEqual(len(self.net),4)
            nextbook=Book(self.ctx.ledger,'resume',2,'r2','incremental')
            hub.execute(self.ctx,nextbook,'incremental',2,self.now,self.end)
            self.assertEqual(len(self.net),4)
            self.assertEqual(len(nextbook.state['releases']),1)
            self.assertEqual(unpack(checked(self.ctx.audit,nextbook.state['report']))['total'],2)
    def test_limit_and_skip(self):
        keys=engine.freeze(self.ctx,self.b,[self.paid]*3+[self.tasks[0]],[])
        self.assertEqual(len(keys),2)
        engine.daily(self.ctx,self.b,keys,2,self.end,SimpleNamespace(request=self.get),
                     account=lambda role:dict(state='AUTH',reason='DENIED'))
        self.assertEqual(self.net,['TWSE'])
        self.assertEqual(summary(self.b.state)['total'],2)
        self.assertEqual(self.b.state['jobs'][keys[0]]['error']['level'],'L3')
    def test_backer_after_pilot(self):
        keys=engine.freeze(self.ctx,self.b,[self.paid],[])
        engine.daily(self.ctx,self.b,keys,2,self.end,SimpleNamespace(request=self.get),
                     account=lambda role:dict(state='OK',remaining=50))
        self.assertEqual(self.net,[finmind.BACK])
        self.assertEqual(self.b.state['jobs'][keys[0]]['bronze']['status'],'ACCEPTED')
    def test_budget(self):
        k=engine.register(self.b.state,self.ctx.cp,self.tasks[0])
        for i in range(4):
            engine.daily(self.ctx,self.b,[k],2,self.end,
                         SimpleNamespace(request=lambda t:dict(status=503)))
            self.b.state['jobs'][k]['after']=0
        self.assertEqual(self.b.state['attempts'][k]['lifetime_download'],3)
    def test_replay(self):
        t,r,_=sample('TPEx')
        ref=put(self.ctx.bronze,reserve(self.ctx.bronze,'old',r['body']),r['body'])
        k=engine.register(self.b.state,self.ctx.cp,t)
        self.b.state['jobs'][k]['replay']=ref
        engine.daily(self.ctx,self.b,[k],1,self.end,SimpleNamespace(request=self.get))
        self.assertFalse(self.net)
        self.assertEqual(self.b.state['jobs'][k]['raw_ref'],ref)
    def test_slot_protects_parent(self):
        self.b.commit('BEGIN')
        second=Book(self.ctx.ledger,'other',2,'r','incremental')
        second.commit('OTHER')
        with self.assertRaises(Exception):
            self.b.commit('STALE')
        with self.assertRaisesRegex(ValueError,'STALE_WORKER'):
            Book(self.ctx.ledger,'old',1,'r','incremental')
    def test_recover_without_second_write(self):
        self.b.stage({'x':('candidate',b'data',{})})
        fresh=Book(self.ctx.ledger,'resume',2,'r','incremental')
        recovered=[]
        fresh.recover(lambda k,item,raw:recovered.append(raw))
        self.assertEqual(recovered,[b'data'])
        self.assertFalse(fresh.state['pending'])
    def test_scope_and_threshold(self):
        tasks,unknown=engine.planner(self.ctx,self.now)
        self.assertEqual(len(tasks),240)
        self.assertEqual(len(set(map(task_identity,tasks))),240)
        self.assertEqual(len([t for t in tasks if t['provider']==finmind.BACK]),70)
        self.assertFalse(hub.quality(None,None)['pause'])
        self.assertTrue(hub.quality(100,99)['pause'])
        self.assertFalse(hub.quality(100,99,critical=1)['pause'])
        self.assertFalse(hub.quality(1000,989)['pause'])
        self.assertTrue(unknown)
    def test_disabled_clock(self):
        v=hub.execute(self.ctx,self.b,'tick',4,self.now,self.end)
        self.assertEqual(v['execution'],'IDLE')
        self.assertFalse(self.ctx.ledger.children())
    def test_official_revision_does_not_rewrite(self):
        from . import correction,publish
        t,r,_=sample('TWSE')
        key,=engine.freeze(self.ctx,self.b,[t],[])
        engine.daily(self.ctx,self.b,[key],1,self.end,SimpleNamespace(request=self.get))
        prior=self.b.state['jobs'][key]['raw_ref']
        newer=dict(r,body=r['body'].replace(b'1,230',b'1,240'))
        with patch.object(engine.HttpClient,'request',return_value=newer):
            self.assertEqual(publish.run(self.ctx,self.b,[key],self.end)['status'],'HOLD')
            self.assertEqual(correction.reconcile(self.ctx,self.b,[key],self.end),[key])
            self.assertEqual(publish.run(self.ctx,self.b,[key],self.end)['status'],'VERIFIED')
            after=self.b.state['jobs'][key]['raw_ref']
            self.assertNotEqual(after['id'],prior['id'])
            self.assertEqual(self.ctx.read(prior),r['body'])
            self.assertEqual(self.ctx.read(after),newer['body'])
            self.assertEqual(correction.reconcile(self.ctx,self.b,[key],self.end),[])
            self.assertEqual(self.b.state['attempts'][key]['lifetime_repair'],1)
    def test_catchup_verifies_without_publication(self):
        with patch.object(engine,'planner',return_value=(self.tasks,[])),\
             patch.object(engine.HttpClient,'request',side_effect=self.get):
            v=hub.execute(self.ctx,self.b,'catchup',2,self.now,self.end)
            self.assertEqual(v['info']['official']['status'],'VERIFIED')
            self.assertEqual(len(v['releases']),0)
            self.assertEqual(len(v['by_dataset']),2)
            self.assertFalse(hub.due(self.b.state,self.b.state['frozen'],time.time()))
            self.assertEqual(v['completeness']['status'],'UNKNOWN')
            self.assertTrue(all(q['rate']==1 for q in v['scope_quality'].values()))
    def test_one_failed_source_does_not_hide_others(self):
        keys=engine.freeze(self.ctx,self.b,[self.paid]+self.tasks,[])
        def missing(role):
            raise TimeoutError()
        engine.daily(self.ctx,self.b,keys,2,self.end,SimpleNamespace(request=self.get),account=missing)
        self.assertEqual(sorted(self.net),['TPEx','TWSE'])
        self.assertEqual(len(summary(self.b.state)['accepted']),2)
        self.assertEqual(self.b.state['jobs'][keys[0]]['status'],'DEFERRED')
