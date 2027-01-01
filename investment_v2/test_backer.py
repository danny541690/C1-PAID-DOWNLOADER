"""Lapse and renewal are simulated. No API request or account mutation."""
from pathlib import Path
import datetime as dt
import time
import tempfile
import unittest
from unittest.mock import Mock,patch
from types import SimpleNamespace
from bronze_auto.journal import LocalStore
from . import finmind as fm,engine,backer,hub
from .test_reference import sample
from .test_finmind import row,payload,encoded
from .ledger import Book,checked

class GateTest(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store=LocalStore(Path(tmp.name)/'l','ledger')
        self.b=Book(self.store,'r1',1,'sha','catchup')
        self.ctx=SimpleNamespace(cp={'tasks':{},'attempts':{}},native=lambda t,p:self.store,
                                 read=lambda ref:checked(self.store,ref))
        self.tasks=fm.plan('2026-12-23',dt.datetime(2026,12,23,22))[0]
        self.t=self.tasks[0]
        self.k=engine.register(self.b.state,self.ctx.cp,self.t)
        self.good=lambda p:dict(state='OK',remaining=10)
        self.expired=lambda _:dict(state='AUTH',reason='FINMIND_REGISTER_ONLY',remaining=None)
        self.deadline=time.monotonic()+100
        self.fake=Mock()
    def grant(self):
        t=backer._canary()
        self.fake.request.return_value=payload([row(t),dict(row(t),stock_id='2317')])
        self.b.state['backer']['next_check']=0
        return backer.check(self.b,self.fake,self.good)
    def test_expired_role_durable_other_lanes_continue(self):
        b=self.b
        client=Mock()
        client.request.side_effect=lambda t:sample(t['provider'])[1]
        other=[engine.register(b.state,self.ctx.cp,sample(p)[0]) for p in ('TWSE','TPEx')]
        keys=[self.k]+other
        engine.daily(self.ctx,b,keys,3,self.deadline,client,account=self.expired)
        self.assertTrue(backer.closed(b.state))
        self.assertEqual(b.state['attempts'][self.k]['lifetime_download'],0)
        self.assertEqual(client.request.call_count,2)
        self.assertTrue(all(b.state['jobs'][k]['bronze']['status']=='ACCEPTED' for k in other))
        fresh=Book(self.store,'r2',2,'new','catchup')
        self.assertFalse(backer.check(fresh,self.fake,self.good))
        self.fake.request.assert_not_called()
        self.assertFalse(engine.choose(fresh.state,[self.k],4,set(),time.time()))
        self.assertFalse(hub.due(fresh.state,[self.k],time.time()))
        self.assertGreater(fresh.state['backer']['next_check']-time.time(),86000)
    def test_shared_free_not_blocked_by_paid_auth(self):
        b=self.b
        backer.pause(b,'EXPIRED')
        free=dict(self.t,provider=fm.FREE,entity='2330',market='TWSE',gap_evidence={'id':'test_only'})
        free_key=engine.register(b.state,self.ctx.cp,free)
        self.assertEqual(engine.choose(b.state,[self.k,free_key],4,set(),time.time()),[free_key])
        self.assertEqual(engine.choose(b.state,[self.k,free_key],4,{'FinMind_shared'},time.time()),[])
        self.assertFalse(engine.finmind.free_tasks(self.ctx.cp,self.ctx.read)[0])
    def test_paid_reply_required_and_old_totals_survive(self):
        other=engine.register(self.b.state,self.ctx.cp,self.tasks[1])
        self.fake.request.return_value=dict(status=400,body=encoded(dict(status=400,msg='Your level is register.')))
        engine.daily(self.ctx,self.b,[self.k,other],4,self.deadline,self.fake,account=self.good)
        self.assertEqual(self.fake.request.call_count,1)
        self.assertTrue(backer.closed(self.b.state))
        target=next(k for k in [self.k,other] if self.b.state['jobs'][k]['status']=='DEFERRED')
        a=self.b.state['attempts'][target]
        self.assertEqual(a['lifetime_download'],1)
        self.b.state['backer']['next_check']=0
        self.assertFalse(backer.check(self.b,self.fake,self.good))
        self.assertTrue(backer.closed(self.b.state))
        self.assertEqual(a['lifetime_download'],1)
        self.assertTrue(self.grant())
        self.assertEqual(self.b.state['jobs'][target]['status'],'READY')
        self.assertEqual(a['lifetime_download'],1)
        self.assertEqual(a['generation'],1)
        self.assertEqual(len(a['recovery_evidence']),1)
        self.assertTrue(backer.check(self.b,self.fake,self.good))
        self.assertEqual(self.fake.request.call_count,3)
    def test_missing_or_free_plan_does_not_spend_market_requests(self):
        backer.pause(self.b,'NO_TOKEN')
        self.b.state['backer']['next_check']=0
        self.assertFalse(backer.check(self.b,self.fake,self.expired))
        self.fake.request.assert_not_called()
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'],0)
        self.assertEqual(fm._classify(402,dict(msg='Subscription expired'))[0],'AUTH')
        self.assertEqual(fm._classify(429,dict(msg='Quota'))[0],'QUOTA')
    def test_no_false_reopen_on_timeout_empty_or_first_symbol(self):
        backer.pause(self.b,'DENIED')
        for reply in (dict(status=503,body=b''),payload([]),payload([row(backer._canary())])):
            self.b.state['backer']['next_check']=0
            self.fake.request.return_value=reply
            self.assertFalse(backer.check(self.b,self.fake,self.good))
        self.assertTrue(backer.closed(self.b.state))
    def test_usage_check_level_hint_never_promotes(self):
        with patch.dict(fm.os.environ,{'FINMIND_BACKER_TOKEN':'SYNTHETIC','FINMIND_FREE_TOKEN':'FAKE'}), \
                patch.object(fm.http.client,'HTTPSConnection') as conn:
            resp=conn.return_value.getresponse.return_value
            resp.status=200
            resp.read.return_value=encoded(dict(user_count=1,api_request_limit=600,level='register'))
            self.assertEqual(fm.account(fm.BACK)['state'],'AUTH')
            self.assertEqual(fm.account(fm.FREE)['state'],'OK')
    def test_paused_replay_not_read_and_missing_secret_never_falls_back(self):
        job=self.b.state['jobs'][self.k]
        job['replay']={'id':'paid-raw'}
        self.ctx.read=Mock(side_effect=AssertionError('paused data read'))
        engine.daily(self.ctx,self.b,[self.k],1,self.deadline,self.fake,account=self.expired)
        self.ctx.read.assert_not_called()
        self.fake.request.assert_not_called()
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'],0)
        with patch.dict(fm.os.environ,{'FINMIND_FREE_TOKEN':'FREE_ONLY'},clear=True):
            self.assertEqual(fm.account(fm.BACK)['state'],'AUTH')
    def test_lapse_does_not_stop_a_proved_free_job(self):
        # The actual proof builder is covered separately in test_finmind.
        free=dict(self.t,provider=fm.FREE,entity='2330',market='TWSE',gap_evidence={'id':'fixture'})
        k=engine.register(self.b.state,self.ctx.cp,free)
        def role(p):
            return self.expired(p) if p==fm.BACK else self.good(p)
        self.fake.request.return_value=payload([row(free)])
        engine.daily(self.ctx,self.b,[self.k,k],2,self.deadline,self.fake,account=role)
        self.assertTrue(backer.closed(self.b.state))
        self.assertEqual(self.fake.request.call_count,1)
        self.assertEqual(self.fake.request.call_args.args[0]['provider'],fm.FREE)
        self.assertEqual(self.b.state['jobs'][k]['bronze']['status'],'ACCEPTED')
