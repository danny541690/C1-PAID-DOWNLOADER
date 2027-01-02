"""Synthetic regression cases for the single repair entry point."""
import datetime as dt
import time
from unittest import TestCase
from unittest.mock import patch
from . import engine, hub, recovery21, test_hub, test_market21
from .ledger import checked, put, reserve, unpack


class Repair21(TestCase):
    def setUp(self):
        self.f=test_hub.Flow()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.b=self.f.b
        self.b.scope='repair'
        self.s=self.b.state
        self.jobs=self.s['jobs']

    def route(self,source,dataset,period):
        tasks,_=engine.official.plan(period,dt.datetime.fromisoformat(period+'T22:00'))
        return next(t for t in tasks if (t['provider'],t['dataset'])==(source,dataset))

    def exhausted(self):
        t=self.f.tasks[1]
        request=self.route('TPEx','prices','2026-12-18')
        q,k=engine.freeze(self.f.ctx,self.b,[t,request],[])
        self.jobs[k].update(prior_http=525,status='EXHAUSTED',
            error=dict(reason='BUDGET_REACHED',time='2026-12-18T02:00:00Z'))
        self.s['attempts'][k].update(incident_download=3,lifetime_download=3)
        self.jobs[q].update(bronze={'status':'ACCEPTED'})
        self.s['publish_checks']={'old':{'verified':[q]}}
        raw=self.f.get(t)['body']
        ref=put(self.b.store,reserve(self.b.store,'independent',raw),raw)
        info=dict(status=200,observed_at='2026-12-18T04:00:00Z',request_url=t['request_url'],
                  independent_fetch=True,complete=True)
        self.s['publish_references']={q:dict(ref=ref,info=info)}
        return k,q,info

    def test_later_success_cannot_credit_different_date(self):
        k,q,_=self.exhausted()
        recovery21.recover_tpex(self.b,[k,q])
        self.assertEqual(self.jobs[k]['status'],'READY')
        self.assertNotIn('bronze',self.jobs[k])
        a=self.s['attempts'][k]
        self.assertEqual((a['generation'],a['lifetime_download']),(1,3))
        self.jobs[k]['status']='EXHAUSTED'
        recovery21.recover_tpex(self.b,[k,q])
        self.assertEqual(a['generation'],1)

    def test_stale_or_wrong_route_never_reopens(self):
        k,q,info=self.exhausted()
        for change in [dict(independent_fetch=False),dict(observed_at='2026-12-18T01:00:00Z'),
                       dict(request_url=self.jobs[k]['task']['request_url']),dict(complete=False)]:
            with patch.dict(info,change):
                recovery21.recover_tpex(self.b,[k,q])
                self.assertEqual(self.jobs[k]['status'],'EXHAUSTED')
        self.s['publish_references'][q]['ref']['sha256']='a'*64
        recovery21.recover_tpex(self.b,[k,q])
        self.assertEqual(self.s['attempts'][k]['generation'],0)

    def test_one_403_does_not_close_another_source(self):
        k,q=engine.freeze(self.f.ctx,self.b,self.f.tasks,[])
        self.s['source_cooldown']={'TPEx':time.time()+900}
        self.assertEqual(engine.choose(self.s,[k,q],4,set(),time.time()),[k])
        self.assertFalse(hub.due(self.s,[q],time.time()))
        self.assertTrue(hub.due(self.s,[q],time.time()+901))

    def test_reference_recovery_stays_within_route_and_budget(self):
        tasks=[self.route('TAIFEX',ds,day) for ds,day in
               [('opt','2026-12-17'),('opt','2026-12-18'),('fut','2026-12-17')]]
        k,q,f=engine.freeze(self.f.ctx,self.b,tasks,[])
        self.s['publish_attempts']={key:dict(terminal='HTTP_403',count=1,
            at='2026-12-18T01:00:00Z') for key in (q,f)}
        self.jobs[k].update(bronze={'status':'ACCEPTED'},raw_ref={'id':'fixture'},
                            observed_at='2026-12-18T02:00:00Z')
        recovery21.resume_taifex(self.b,k)
        self.assertNotIn('terminal',self.s['publish_attempts'][q])
        self.assertEqual(self.s['publish_attempts'][q]['count'],1)
        self.assertEqual(self.s['publish_attempts'][f]['terminal'],'HTTP_403')

    def test_repair_frozen_upgrade_and_rerun(self):
        day='2024-02-29'
        t=self.route('TWSE','valuation',day)
        k,=engine.freeze(self.f.ctx,self.b,[t],[])
        raw=test_market21.encode(test_market21.fixture('TWSE','valuation'))
        ref=put(self.f.ctx.bronze,reserve(self.f.ctx.bronze,'fixture',raw),raw)
        self.jobs[k].update(raw_ref=ref,period=day,bronze={'status':'ACCEPTED'},status='QUARANTINE',
            partition={'id':'previous'},error={'observed':{'issues':['MARKET_CONTRACT_REQUIRED']}})
        with patch.object(engine,'planner',side_effect=AssertionError('SCOPE_DRIFT')), \
             patch.object(engine.HttpClient,'request',side_effect=AssertionError('NETWORK')), patch.object(hub.native_check,'run',return_value={'status':'HOLD'}):
            for _ in range(2):
                view=hub.execute(self.f.ctx,self.b,'repair',2,self.f.now,time.monotonic()+200)
                row=self.jobs[k]
                self.assertEqual(row['status'],'PARTIAL_CANDIDATE')
                self.assertEqual(row['validation']['rule'],'J099_MARKET_21')
                self.assertEqual(row['validation']['counts']['silver'],1)
                self.assertEqual(view['progress']['frozen'],1)
                self.assertFalse(view['releases'])
                self.assertEqual(row['layer_history'][0]['partition']['id'],'previous')
                self.assertEqual(len(row['layer_history']),1)
                self.assertEqual(checked(self.f.ctx.bronze,row['raw_ref']),raw)
                self.assertEqual(unpack(checked(self.f.ctx.audit,self.s['report']))['research'],'HOLD')
        self.assertEqual(self.s['attempts'][k]['lifetime_download'],0)
