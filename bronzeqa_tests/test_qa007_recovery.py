"""Offline tests. Never contact a provider or create a live campaign."""
import json
import time
from unittest import TestCase
from unittest.mock import patch, Mock
from bronzeqa import qa007_recovery as r, qa007_store as s, qa007 as hub
from bronzeqa_tests.test_qa007_r3 import Disk


class Fake(Disk):
    def get(self,key):
        val = super().get(key)
        val["capabilities"] = dict(canListChildren=True)
        return val

    def page(self, q):
        return [], None


class Recovery(TestCase):
    def setUp(self):
        self.d = Fake()
        for m in (patch.object(s,"SCOPE",s.sha(self.d.project.encode())),
                  patch.object(time,"sleep")):
            m.start()
            self.addCleanup(m.stop)
        self.env = dict(run="1",commit="a"*40)
        j = self.j = s.Journal(self.d,self.d.project,r.SNAP,self.env,1)
        j.start(tick="1")
        j.executor = "b"*40
        self.d.write_events = []
        self.d.write_context = {}
        self.part = [dict(file_id=str(i),source="TWSE",live=None,dataset="x",
                          folder_period="2024-01",task_key=s.digest(i),scope="frozen",
                          stored_sha256="a",destination=None) for i in range(12)]
        self.control = dict(workers=4,drive={})

    def read(self,rows):
        return [hub.read_candidate(self.d,x,set(),Mock()) for x in rows]

    def handle(self,plan=None,reader=None):
        return r.handle(self.j,0,self.part,plan,self.control,reader or self.read,{})

    def crash(self,mode):
        j=self.j
        original=j.put
        def fail(n,*args):
            result=original(n,*args)
            if n.endswith(mode):
                raise RuntimeError("crash")
            return result
        with patch.object(j,"put",side_effect=fail):
            self.assertRaises(RuntimeError,self.handle)
        return self.new_run()

    def new_run(self):
        prev=self.j
        prev.until=0
        new=s.Journal(self.d,self.d.project,r.SNAP,self.env,prev.job+1)
        new.executor=prev.executor
        new.tick=str(new.job)
        new.seq=prev.seq
        new.last=prev.last
        new.links=[json.loads(s.encode(t)) for t in prev.links]
        new.slot=prev.slot
        new.recovering=True
        with patch.object(r,"ANCHOR",0):
            extra={k for k in new.cache if k.startswith("batch-")}
            pending=r.recover_plan(new,0,extra)
        new.advance("LEASE",[],0)
        self.j=new
        return pending

    def test_404_or_ambiguous_post_never_replayed(self):
        n=self.d.attempts
        self.d.fault="before"
        self.assertRaises(s.DriveError,self.j.put,"batch",b"x")
        self.assertEqual(n+1,self.d.attempts)
        event=self.d.write_events[0]
        self.assertEqual(0,event["first_post_error"]["code"])
        self.assertEqual([404]*3,[x["code"] for x in event["get_errors"]])
        self.assertEqual(event["outcome"],"UNCONFIRMED")

    def test_post_lost_but_saved_or_conflict(self):
        self.d.fault="after"
        row=self.j.put("x",b"v")
        self.d.fault=None
        self.assertEqual(row,s.fixed(self.d,row["id"],self.j.folder,"x",b"v"))
        self.assertEqual([x["first_post_error"]["code"] for x in self.d.write_events],[0,409])
        self.assertTrue(all(x["outcome"]=="READ_BACK" for x in self.d.write_events))

    def test_get_visibility_lag(self):
        native=self.d.get
        calls=[]
        def get(k):
            if not calls:
                calls.append(1)
                raise s.DriveError(404,"notFound")
            return native(k)
        n=self.d.attempts
        with patch.object(self.d,"get",side_effect=get):
            self.j.put("batch",b"x")
        self.assertEqual(self.d.attempts,n+1)
        self.assertEqual(self.d.write_events[-1]["get_errors"][0]["code"],404)

    def test_redaction(self):
        value=s.diagnostic(s.DriveError(403,"Bearer FAKE_CREDENTIAL"))
        self.assertNotIn("FAKE_CREDENTIAL",str(value))

    def test_saved_result_only(self):
        plan=self.crash(".json.gz")
        self.handle(plan,Mock(side_effect=AssertionError("repeat")))
        self.assertEqual(self.j.links[-1]["repair"],"VERIFY_ONLY")
        self.assertEqual(len(self.d.children(self.j.folder,plan["result"])),1)

    def test_saved_content_can_be_verified_after_read_cap(self):
        plan=self.crash(".json.gz")
        plan["attempt"]=r.LIMIT
        self.handle(plan,Mock(side_effect=AssertionError("repeat")))
        self.assertEqual(self.j.links[-1]["attempt"],r.LIMIT)
        self.assertEqual(self.j.links[-1]["repair"],"VERIFY_ONLY")

    def test_publication_budget(self):
        plan=self.crash(".json.gz")
        plan["finish_attempt"]=r.LIMIT
        self.assertRaisesRegex(s.Stop,"FINISH_LIMIT",self.handle,plan)

    def test_stop_on_unconfirmed_permission_error(self):
        plan=self.crash(".intent")
        self.j.active_plan=plan
        self.d.write_events.append(dict(first_post_error=s.diagnostic(
            s.DriveError(403,"insufficientFilePermissions")), outcome="UNCONFIRMED"))
        r.block(self.j,s.DriveError(404,"notFound"))
        self.assertFalse(self.j.links[-1]["retryable"])

    def test_saved_control_only_commit(self):
        plan=self.crash(".B10.json")
        self.handle(plan,Mock(side_effect=AssertionError("repeat")))
        self.assertEqual(self.j.links[-1]["repair"],"COMMIT_ONLY")
        self.assertEqual(self.j.links[-1]["attempt"],1)
        self.assertEqual(self.j.links[-1]["processed"],12)

    def test_incomplete_intent_after_crash(self):
        plan=self.crash(".intent")
        old=plan["ids"].copy()
        self.handle(plan)
        self.assertEqual(self.j.links[-1]["attempt"],2)
        self.assertEqual({m["name"]:m["id"] for m in self.j.links[-1]["artifacts"]},old)

    def test_retry_limit_persists(self):
        plan=self.crash(".intent")
        plan["attempt"]=3
        n=self.d.attempts
        self.assertRaisesRegex(s.Stop,"ATTEMPT_LIMIT",self.handle,plan)
        self.assertEqual(n,self.d.attempts)

    def test_late_result(self):
        plan=self.crash(".intent")
        self.d.mkdir(self.j.folder,plan["result"],b"late")
        self.assertRaisesRegex(s.Stop,"LATE_WRITE",self.handle,plan)

    def test_conflicting_saved_result(self):
        plan=self.crash(".json.gz")
        m=self.j.cache[plan["result"]]
        self.d.contents[m["id"]]=b"different"
        self.assertRaises(s.Stop,self.handle,plan)

    def test_reassembled_shards(self):
        with patch.object(r,"CHUNK",340):
            self.handle()
        c=self.j.links[-1]
        self.assertGreater(len(c["shards"]),1)
        self.assertEqual(self.read(self.part),r.read_rows(self.j,c["artifacts"][1],c["shards"]))
        self.assertRaises(s.Stop,r.read_rows,self.j,c["artifacts"][1],c["shards"][::-1])

    def test_resume_only_missing_shards(self):
        with patch.object(r,"CHUNK",340):
            plan=self.crash(".part-00000")
            read=Mock(side_effect=self.read)
            self.handle(plan,read)
            self.assertLess(sum(len(c.args[0])for c in read.call_args_list),len(self.part))

    def test_budget_handoff_and_next_window(self):
        self.j.job=8
        self.assertEqual(r.roll_forward(self.j,12,0,"TIME_BOUNDARY"),"CONTINUE")
        c=self.j.links[-1]
        self.assertEqual((c["next_job"],c["next_window"]),(9,2))
        self.assertEqual(r.decision(c,lambda _:True,time.time()),"TAKEOVER")
        self.assertEqual(r.decision(c,lambda _:False,time.time()),"WAIT_WORKER")

    def test_untrusted_block(self):
        self.assertRaisesRegex(s.Stop,"UNAPPROVED_BLOCK",r.decision,dict(state="BLOCKED",job=2),lambda _:True,0)
        self.assertEqual(r.decision(dict(state="BLOCKED",job=3),lambda _:True,0),"BLOCKED")

    def test_pressure(self):
        work=self.part*40
        self.assertEqual(r.decision_size(work,0,self.control,10**10,5000,1),480)
        self.control["drive"]["limited"]=1
        self.assertEqual(r.decision_size(work,0,self.control,10**10,5000,1),120)
        work[0]["live"]=dict(size=64*1024**2)
        self.assertEqual(r.decision_size(work,0,self.control,10**10,5000,1),1)

    def test_official_no_calendar_guess(self):
        data=dict(units=[],register={},head="x")
        cal=[dict(status="NO_IDENTIFIED_OBSERVATION")]
        self.assertEqual(r.official_gaps(data,{}, {},cal),[])
        self.assertIn("UNKNOWN",cal[0]["availability"])
        data["units"]=[dict(key="t",source="TWSE",dataset="prices_indices",stage="FILE_VERIFIED",
                            period="2024-01-01",request_key="x")]
        data["register"]={"id":dict(task_key="t",request_key="x",stage="FILE_VERIFIED",sha256="abc")}
        self.assertEqual(len(r.official_gaps(data,{}, {},cal)),1)
        self.assertEqual(len(r.official_gaps(data,{}, {"id":{"sha256":"abc"}},cal)),1)
        self.assertFalse(r.official_gaps(data,{"other":{"sha":"abc"}},{},cal))

    def test_no_resubmit_after_failure(self):
        plan=self.crash(".intent")
        self.j.active_plan=plan
        r.block(self.j,s.DriveError(404,"notFound"))
        self.assertEqual(self.j.links[-1]["state"],"BLOCKED")
        self.assertTrue(self.j.links[-1]["retryable"])

    def test_large_report(self):
        with patch.object(r,"CHUNK",10):
            desc=r.save_report(self.j,"M.gz",b"a"*27)
        doc=json.loads(self.j.load(desc["name"]))
        self.assertEqual(sum(x["size"] for x in doc["parts"]),27)
        self.assertEqual(doc["sha256"],s.sha(b"a"*27))
