"""No GitHub, Drive or market access. Synthetic immutable file and interrupted-worker tests."""
from unittest import TestCase
from unittest.mock import patch
import time, threading, tempfile, json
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
    def test_terminal_requires_receipt(self):
        self.j.advance("TERMINAL",[],0)
        self.assertEqual(self.plan()[0],"RECONCILE_ONLY")
    def finish(self,j,partial=False):
        receipt=j.put("RECEIPT.json",s.encode(dict(
            run=j.env["run"],snapshot=j.snapshot,commit=j.env["commit"],
            processed=480,raw_authorized=False,unprocessed=int(partial),
            execution="DRIVE_PAUSED" if partial else "SCAN_ENDED")))
        j.advance("TERMINAL",[receipt],480)
        j.put("CANDIDATE_ONLY.json",s.encode(dict(receipt=receipt,checkpoint=j.last,
                                                   raw_authorized=False)))
    def test_complete_hold(self):
        self.finish(self.j)
        self.assertEqual(self.plan()[0],"TERMINAL")
    def test_partial_stop(self):
        self.finish(self.j,True)
        self.assertEqual(self.plan()[0],"PARTIAL_STOP")
    def test_wrong_receipt(self):
        self.finish(self.j)
        fid=self.j.cache["RECEIPT.json"]["id"]
        self.d.contents[fid]=b"{}"
        self.assertRaises(s.Stop,self.plan)
    def test_orphan_marker(self):
        d=Disk()
        d.mkdir(d.project,"R3-CAMPAIGN-"+self.rev+".json",b"{}")
        for mode in (False,True):
            self.assertEqual(p.plan(d,d.project,self.rev,'40',mode)[0],"RECONCILE_ONLY")
    def test_batch_proof_and_tasks(self):
        work=[dict(task_key="T",file_id="F",destination=None,stored_sha256="x",source="TPEx",
                   dataset="prices",scope="base",folder_period=DAY[:7],live=None)]
        p.hub.batch(self.d,self.j,0,work,{"workers":1},set(),{},threading.Event())
        expected=self.j.last
        proofs=p.hub.collect(self.j,work,{},[])[4]
        self.assertEqual(proofs[0]["checkpoint"],expected)
        self.assertNotEqual(proofs[0]["previous"],expected)
        self.j.advance("CONTINUE",[],1,next_job=2)
        self.assertEqual(p.hub.collect(self.j,work,{},[])[4][0]["checkpoint"],expected)
        self.assertRaisesRegex(s.Stop,"INTENT_DRIFT",p.hub.collect,self.j,
                               [dict(work[0],stored_sha256="y")],{},[])
    def test_push_provenance(self):
        e=dict(GITHUB_EVENT_NAME="push",GITHUB_SHA="f"*40)
        doc=dict(before=p.DEPLOY_BASE,after=e["GITHUB_SHA"],ref="refs/heads/main",
                 repository={"full_name":p.REPO},forced=False,created=False,deleted=False)
        self.assertTrue(p.deployment_push(e,doc))
        for key,value in (("before","0"*40),("after","x"),("ref","refs/heads/demo"),
                          ("forced",True),("created",True),("deleted",True),("repository",{})):
            self.assertFalse(p.deployment_push(e,dict(doc,**{key:value})))
        self.assertFalse(p.deployment_push(dict(e,GITHUB_EVENT_NAME="schedule"),doc))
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
        daily=d.mkdir(d.mkdir(task,"FD-BRONZE-DAILY-001"),"R3_RUNS")
        d.mkdir(daily,"CURRENT.json",s.encode(dict(active=None,revision=9,raw_authorized=False,
                    latest=dict(run="49972575963",status="FINISHED"))))
        scope=s.sha(proj.encode())
        calls=[]
        def simulate(dd,env,job,*,tick,recover):
            j=s.Journal(dd,proj,self.snap,env,job)
            j.start(tick=tick,recover=recover)
            calls.append((env['run'],tick,job))
            if job==1:
                j.advance("CONTINUE",[j.put("demo",b"job1")],480,next_job=2)
                return True
            self.finish(j)
            return False
        def run(num,event):
            e=dict(GITHUB_RUN_ID=str(num),GITHUB_EVENT_NAME=event)
            return p.pulse(e,d,self.rev)
        with patch.object(p,"SCOPE",scope),patch.object(s,"SCOPE",scope),\
             patch.object(p.hub,"locate",return_value=({"shared_folder_id":"shared"}, {},1,2,3,4)),\
             patch.object(p.inv,"pinned"),patch.object(p.hub,"predecessor"),patch.object(p.hub,"execute",side_effect=simulate),\
             patch.object(p,"terminal",return_value=True):
            self.assertEqual(run(29,"schedule"),"NOT_STARTED")
            self.assertEqual(run(29,"workflow_dispatch"),"NOT_STARTED")
            self.assertEqual(run(30,"push"),"CONTINUE")
            self.assertEqual(run(31,"schedule"),"TERMINAL")
            self.assertEqual(run(32,"schedule"),"TERMINAL")
            self.assertEqual(calls,[("30","30",1),("30","31",2)])
    def env_git(self):
        e=dict(QA_REVISION=self.rev,GITHUB_EVENT_NAME='schedule',GITHUB_REF='refs/heads/main',
               GITHUB_WORKFLOW_REF=p.REPO+'/'+p.FLOW+'@refs/heads/main',GITHUB_RUN_ATTEMPT='1',GITHUB_RUN_ID='12',
               GITHUB_REPOSITORY=p.REPO)
        def git(*args):
            if args[0]=='rev-parse':return self.rev
            if args[0]=='show':return {'HEAD':p.WORKER_BASE,'HEAD^':p.R3,'HEAD^^':p.PIN,
                                       'HEAD^^^':p.hub.PREVIOUS_SHA,'HEAD^^^^':p.hub.BASE}[args[-1]]
            return '' if args[0]=='status' else '\n'.join('M\t'+f for f in p.CHANGES)+'\nA\tbronzeqa/qa007_recovery.py\nA\tbronzeqa_tests/test_qa007_recovery.py'
        return e,git
    def test_admit_main_uses_pinned_branch(self):
        e,git=self.env_git()
        self.assertEqual(p.admit(e,git),self.rev)
        for key,x in (("GITHUB_RUN_ATTEMPT","2"),("GITHUB_REF","refs/heads/dev"),
                      ("GITHUB_EVENT_NAME","pull_request"),("QA_REVISION","b"*40)):
            self.assertRaises(s.Stop,p.admit,dict(e,**{key:x}),git)
    def test_admit_push_readonly(self):
        e,git=self.env_git()
        with tempfile.NamedTemporaryFile(mode="w",encoding="utf-8") as f:
            e.update(GITHUB_EVENT_PATH=f.name,GITHUB_EVENT_NAME="push",GITHUB_SHA="f"*40)
            json.dump(dict(before=p.DEPLOY_BASE,after=e["GITHUB_SHA"],ref=e["GITHUB_REF"],forced=False,
                           created=False,deleted=False,repository=dict(full_name=p.REPO)),f)
            f.flush()
            self.assertEqual(p.admit(e,git),self.rev)
            self.assertRaisesRegex(s.Stop,"UNAPPROVED_PUSH",p.admit,dict(e,GITHUB_SHA="d"*40),git)
    def test_extra_diff(self):
        e,git=self.env_git()
        self.assertRaisesRegex(s.Stop,"PULSE_SCOPE",p.admit,e,
            lambda *a:git(*a)+("\nM\tsecret.txt" if a[0]=="diff" else ""))
    def test_stale_parent(self):
        e,git=self.env_git()
        self.assertRaisesRegex(s.Stop,"PULSE_VERSION",p.admit,e,
            lambda *a:"0"*40 if a[0]=="show" else git(*a))
    def test_real_journal_batches_two_runs_and_readback(self):
        """Run production batch, restore, reconcile and finalization with synthetic inputs."""
        from unittest.mock import Mock
        from contextlib import ExitStack
        d=Disk()
        tasks=d.mkdir("root","Tasks")
        proj=d.mkdir(tasks,s.PROJECT)
        daily=d.mkdir(d.mkdir(tasks,"FD-BRONZE-DAILY-001"),"R3_RUNS")
        current=dict(active=None,revision=9,raw_authorized=False,
                     latest=dict(run="49972575963",status="FINISHED"))
        d.mkdir(daily,"CURRENT.json",s.encode(current))
        cp=dict(shared_folder_id="root",target_root_id="b")
        scope=s.sha(proj.encode())
        d.metrics=lambda:{}
        d.about=lambda:{}
        z=Mock()
        z.read.return_value=s.packed([])
        work=[dict(task_key=str(i),file_id=str(i),destination=None,stored_sha256="",
                   source=s.LANES[i%8],dataset="synthetic",scope="frozen",
                   folder_period="2024-09",folder_year="2024",pre=[],live=None)
              for i in range(1500)]
        body=reply()
        fid=d.mkdir("bronze","one.json",body)
        live={fid:dict(sha=s.sha(body),size=str(len(body)),version="1",accessible=True,parent="bronze")}
        work[1].update(destination=fid,relative_path="one.json",live=live[fid],stored_sha256=s.sha(body))
        prior=dict(head=s.digest(current),recovery={},register={},units=[])
        exp=dict(population=None,groups=[])
        seed=dict(cutoff="test",prior=prior["head"],expected=s.digest(exp),sign=p.inv.fingerprint(live,[]),
                  work=s.digest([x["task_key"] for x in work]))
        def freeze(d,j,*args):
            j.advance("PRECHECK",[j.put("S1.json.gz",s.packed(dict(R4=dict(price_days=[]))))],0)
            j.advance("FROZEN",[j.put("SNAPSHOT.json",s.encode(seed)),j.put("REGISTER.json.gz",s.packed(work)),
                    j.put("DAILY.json.gz",s.packed(prior)),j.put("EXPECTED.json.gz",s.packed(exp))],0)
            return seed,work,prior,exp
        with ExitStack() as ctx:
            for obj,key,val in ((p,"SCOPE",scope),(s,"SCOPE",scope),(p.hub,"SCOPE",scope),
                 (p.hub,"predecessor",lambda *a:{}),(p.hub,"locate",lambda d:(cp,{},1,2,3,dict(id="gh"))),
                 (p.hub,"immutable",lambda *a:(z,None,[],[],[],None)),(p.hub,"freeze",freeze),
                 (p.inv,"pinned",lambda *a:None),(p.inv,"live_tree",lambda *a:(live,[])),
                 (p,"terminal",lambda r:True)):
                ctx.enter_context(patch.object(obj,key,val))
            def tick(i,kind):
                return p.pulse(dict(GITHUB_RUN_ID=str(i),GITHUB_EVENT_NAME=kind),d,self.rev)
            self.assertEqual(tick(40,"push"),"CONTINUE")
            self.assertEqual(tick(41,"schedule"),"TERMINAL")
            n=d.attempts
            self.assertEqual(tick(42,"schedule"),"TERMINAL")
            self.assertEqual(d.attempts,n)
            folder=s.descend(d,proj,self.snap+"-40")
            def load(name):return s.unpack(s.child(d,folder,name))
            report=json.loads(s.child(d,folder,"RECEIPT.json"))
            self.assertEqual(report["processed"],1500)
            self.assertEqual(report["unprocessed"],0)
            self.assertEqual(report["hash_verified_files"],1)
            self.assertEqual(report["global_decision"],"HOLD")
            self.assertFalse(report["raw_authorized"])
            self.assertFalse(d.children(proj,"QA007_CURRENT.json"))
            self.assertEqual(report["market_requests"],0)
            self.assertEqual(len(load("NEXT_FILE_REVIEWS.json.gz")),1500)
            self.assertEqual(sum(v["files"] for v in report["status_by_source"].values()),1500)
            proofs=load("B00.json.gz")
            controls=load("B10.json.gz")
            self.assertEqual(sum(ctl["rows"] for ctl in controls),1500)
            self.assertEqual(len(proofs),len(controls))
            for proof in proofs:
                c=proof["checkpoint"]
                checkpoint=json.loads(s.child(d,folder,c["name"],c["sha256"]))
                self.assertEqual(checkpoint["state"],"BATCH")
                self.assertEqual(checkpoint["previous"],proof["previous"])
                self.assertEqual(checkpoint["artifacts"],[proof["intent"],proof["batch"],proof["readback"]])
            for ref in report["files"]:
                self.assertEqual(s.sha(s.child(d,folder,ref["name"])),ref["sha256"])

    def test_quote_diagnostics_are_counted(self):
        x=dict(task_key="a",file_id="b",destination="c",stored_sha256="d",source="TPEx",
               dataset="prices",scope="base",folder_period="2024-09",
               live=dict(accessible=True,sha="d",size=1,version="1"))
        with patch.object(self.d,"read",return_value=b"x"),patch.object(p.hub,"analyse",
                    return_value=dict(issues=["ONE"],quote_issues=["ONE","TWO"])):
            self.assertEqual(p.hub.read_candidate(self.d,x,set(),threading.Event())["issues"],["ONE","TWO"])
