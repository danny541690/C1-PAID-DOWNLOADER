"""No GitHub, Drive or market access. Synthetic immutable file and interrupted-worker tests."""
from unittest import TestCase
from unittest.mock import patch
import time
from bronzeqa_tests.test_qa007_hub import Memory
from bronzeqa import qa007_store as s,qa007_pulse as p,qa007_fix as f

DAY='2024-09-13'
def reply(day="113/09/13",duplicate=False):
    row=["0000","SAMPLE","4","0","2","4","1","3","2,000","6,000","2"]
    rows=[row,row] if duplicate else [row]
    return s.encode(dict(date="20240913",stat="ok",tables=[dict(date=day,title="上櫃股票行情",
             fields=f.COLUMNS,data=rows,totalCount=len(rows))]))
class Disk(Memory):
    def get(self,k):
        if k not in self.entries:raise s.DriveError(404,"notFound")
        return super().get(k)
class Tick(TestCase):
    def setUp(self):
        self.d=Disk()
        self.rev='a'*40
        self.env=dict(run="10",commit=self.rev,raw_authorized=False)
        self.snap=s.digest(["R3",self.rev,p.DOC,p.HISTORY,p.GATE])
        m=patch.object(s,'SCOPE',s.sha(self.d.project.encode()))
        m.start(); self.addCleanup(m.stop)
        self.j=s.Journal(self.d,self.d.project,self.snap,self.env,1)
        self.j.start(tick="10")
    def plan(self,done=True):
        return p.plan(self.d,self.d.project,self.rev,'12',False,lambda run:done)
    def next(self,recover=False):
        j=s.Journal(self.d,self.d.project,self.snap,self.env,2)
        j.start(tick="12",recover=recover)
        return j
    def test_schedule_never_starts(self):
        d=Disk()
        self.assertEqual(p.plan(d,d.project,self.rev,'12',False)[0],'NOT_STARTED')
    def test_approved_first_job(self):
        d=Disk()
        self.assertEqual(p.plan(d,d.project,self.rev,'12',True)[0],'START')
    def test_lease_only(self):self.assertEqual(self.plan()[0],"RECONCILE_ONLY")
    def test_control_budget(self):
        self.assertEqual(p.choose(dict(state="BATCH",job=8),0),"LIMIT")
    def test_active(self):
        self.j.advance("CONTINUE",[],480,next_job=2)
        self.assertEqual(self.plan(False)[0],"WAIT_WORKER")
    def test_clean_continue(self):
        self.j.advance("CONTINUE",[self.j.put("evidence",b"abc")],480,next_job=2)
        self.assertEqual(self.plan()[0],"CONTINUE")
        self.assertEqual(self.next().links[-1]['processed'],480)
        self.assertRaises(s.Stop,self.next)
    def test_clean_expiry(self):
        self.j.until=time.time()+5
        self.j.advance("BATCH",[],480)
        self.assertEqual(self.plan()[0],"WAIT_LEASE")
        with patch('time.time',return_value=self.j.until+901):
            self.assertEqual(self.plan()[0],"RECOVER")
            self.assertEqual(self.next(True).links[-1]['recovered'],True)
    def test_unlinked(self):
        self.j.advance("CONTINUE",[],480,next_job=2)
        self.j.put("pending.intent",b'?')
        self.assertRaisesRegex(s.Stop,"UNLINKED_WRITE",self.next)
    def test_used_slot(self):
        self.j.advance("CONTINUE",[],480,next_job=2)
        self.d.mkdir("other","unrelated",b'x',key=self.j.slot)
        self.assertRaisesRegex(s.Stop,"SLOT_OCCUPIED",self.next)
    def test_blocked(self):
        self.j.advance("BLOCKED",[],0)
        self.assertEqual(self.plan()[0],'BLOCKED')
    def test_terminal(self):
        self.j.advance("TERMINAL",[],0)
        self.assertEqual(self.plan()[0],'TERMINAL')
    def test_bad_version(self):
        self.assertRaises(s.Stop,p.admit,dict(QA_REVISION="bad"),lambda *a:"")
    def test_no_progress(self):
        self.j.advance("CONTINUE",[],0,next_job=2)
        self.assertRaises(s.Stop,self.plan)
    def test_duplicate(self):
        self.assertRaises(ValueError,f.verify,reply(duplicate=True),DAY)
    def test_wrong_day(self):
        self.assertRaises(ValueError,f.verify,reply("113/09/12"),DAY)
    def test_official_only(self):
        self.assertRaises(s.Stop,f.one_get,"https://example.invalid/")
    def fetch(self,codes,previous=0,body=None):
        log=dict(calls=0,retries=0,paused=False,receipts=[])
        def spy(day):
            self.assertEqual(day,DAY)
            self.assertTrue(any(k.endswith(".intent") for k in self.j.cache))
            return codes.pop(0),reply() if body is None else body
        return f.fetch(self.j,DAY,log,spy,lambda t:None,previous),log
    def test_readback(self):
        (msg,r),log=self.fetch([503,200])
        self.assertEqual((r["rows"],log["calls"],log["retries"]),(1,2,1))
        self.assertEqual(self.fetch([])[0][0],"RECONCILE_ONLY")
    def test_limit(self):
        self.assertEqual(self.fetch([500]*3)[1]["calls"],3)
    def test_carry(self):
        self.assertEqual(self.fetch([500],2)[1]["calls"],1)
    def test_unknown(self):
        self.assertEqual(self.fetch([],None)[1]["calls"],0)
    def test_throttle(self):self.assertTrue(self.fetch([429])[1]["paused"])
    def test_unconfirmed(self):self.assertTrue(self.fetch([0])[1]["paused"])
    def test_bad_download(self):self.assertEqual(self.fetch([200],body=b'html')[0][0],"HOLD_RESPONSE")
    def test_no_snapshot(self):
        self.assertEqual(f.repair(self.j,self.d,[],[],{}, {},False)["calls"],0)
    def test_local(self):
        fid=self.d.mkdir("source","good",reply())
        bad=dict(source="TPEx",sha256="bad",inspection=dict(date_min="2026-10-16"))
        good=dict(source="TPEx",destination=fid,version='1',bytes=len(reply()),sha256=s.sha(reply()),
                  inspection=dict(status='REVIEW'),quote_days={DAY:[1]})
        index=[dict(file_id='old',target=DAY,observed='2026-10-16',bad_sha256='bad',candidate_file_ids='new')]
        refs={'old':bad,'new':good}
        o=f.repair(self.j,self.d,index,[dict(day=DAY,calendar='OBSERVED')],refs,refs,True,transport=lambda _:1/0)
        self.assertEqual((len(o['overlay']),o['calls']),(1,0))
        self.assertFalse(o['overlay'][0]['business_accepted'])
    def test_budget_ledger(self):
        entry=dict(day=DAY,state='CONFIRMED_DAMAGE',pending=False,history_complete=True,
                   key=s.digest(["TPEx","prices","dailyQuotes",DAY,"all"]),attempt_receipts=[s.sha(b'a')],basis_sha256=s.sha(b'b'))
        b=s.encode(dict(schema="TPEx-GET-HISTORY-1",project=s.PROJECT,rows=[entry]))
        self.d.mkdir(self.d.project,'QA007_R3_REQUESTS.json',b)
        with patch.dict("os.environ",QA_REQUESTS_SHA=s.sha(b)):
            self.assertEqual(f.verified_attempts(self.j),{DAY:1})

    def test_end_to_end_tick_and_resume(self):
        d=Disk()
        task=d.mkdir("shared","Tasks")
        proj=d.mkdir(task,s.PROJECT)
        scope=s.sha(proj.encode())
        calls=[]
        def simulate(dd,env,job,*,tick,recover):
            j=s.Journal(dd,proj,self.snap,env,job)
            j.start(tick=tick,recover=recover)
            calls.append((env['run'],tick,job))
            if job==1:
                j.advance("CONTINUE",[j.put("demo",b"job1")],480,next_job=2)
                return True
            j.advance("TERMINAL",[],480)
            return False
        def run(num,event):
            e=dict(GITHUB_RUN_ID=str(num),GITHUB_EVENT_NAME=event)
            return p.pulse(e,d,self.rev)
        with patch.object(p,"SCOPE",scope),patch.object(s,"SCOPE",scope),\
             patch.object(p.hub,"locate",return_value=({"shared_folder_id":"shared"}, {},1,2,3,4)),\
             patch.object(p.inv,"pinned"),patch.object(p.hub,"execute",side_effect=simulate),\
             patch.object(p,"terminal",return_value=True):
            self.assertEqual(run(29,"schedule"),"NOT_STARTED")
            self.assertEqual(run(30,"workflow_dispatch"),"CONTINUE")
            self.assertEqual(run(31,"schedule"),"TERMINAL_CHECK_RECEIPT")
            self.assertEqual(run(32,"schedule"),"TERMINAL")
            self.assertEqual(calls,[("30","30",1),("30","31",2)])
    def test_admit_main_uses_pinned_branch(self):
        e=dict(QA_REVISION=self.rev,QA_ENABLED_SHA=self.rev,GITHUB_EVENT_NAME='schedule',GITHUB_REF='refs/heads/main',
               GITHUB_WORKFLOW_REF=p.REPO+'/'+p.FLOW+'@refs/heads/main',GITHUB_RUN_ATTEMPT='1',GITHUB_RUN_ID='12',
               GITHUB_REPOSITORY=p.REPO)
        def git(*args):
            if args[0]=='rev-parse':return self.rev
            if args[0]=='show':return {'HEAD':p.PIN,'HEAD^':p.hub.PREVIOUS_SHA,'HEAD^^':p.hub.BASE}[args[-1]]
            return '' if args[0]=='status' else 'A\tbronzeqa/qa007_fix.py'
        self.assertEqual(p.admit(e,git),self.rev)
        e['GITHUB_RUN_ATTEMPT']='2'
        self.assertRaises(s.Stop,p.admit,e,git)
