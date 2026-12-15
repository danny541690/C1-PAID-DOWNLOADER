"""Offline checks for the incrementally replayable QA004 journal."""
from unittest import TestCase
from unittest.mock import Mock,patch
from pathlib import Path
from collections import Counter
import time,json,gzip,os,tempfile,io,zipfile
from bronzeqa_tests.test_integration import MemoryDrive
from bronzeqa.inventory import encode,sha,Stop,FOLDER
from bronzeqa.storage import Store,archive,unbox
from bronzeqa.repair_engine import Repairs,LocalProblem,Deadline
from bronzeqa.repair_ledger import task,decide,identity
from bronzeqa import repair_runner as rr

class TestRepairPipeline(TestCase):
    def setUp(self):
        self.net=patch('http.client.HTTPSConnection',side_effect=AssertionError('offline'))
        self.no_net=self.net.start();self.addCleanup(self.net.stop);self.addCleanup(self.no_net.assert_not_called)
        self.d=d=MemoryDrive();d.add('qa3','tasks','qa3',mime=FOLDER)
        d.add('src','qa3','src',mime=FOLDER)
        d.add('input','src','INPUT.json')['sha256Checksum']=rr.INPUT
        self.batch='check-other-'+'1'*24+'.zip'
        self.x=dict(file_id='orig',destination='dest',source='NDC',relative_path='2002/NDC/2002-01/test.json',
                    dataset='table',folder_period='2002-01',stored_sha256=sha(b'x'),stored_bytes='1',archive_kind='plain')
        self.r=dict(self.x,scope='frozen',status='HOLD',issues=['READ_FAILED'],pre=[],
                    live={'version':'1','parent':'bronze','sha':sha(b'x')})
        self.add(self.batch,receipts=[self.r],market={})
    def add(self,name,**kw):
        self.d.add(name,'src',name,archive(dict(epoch=rr.INPUT,commit=rr.PARENT,receipt_name=name,**kw)),'application/zip')
    def make(self,rid='100-1'):
        source=Store(self.d,'src','tasks','qa3','checkpoint','state',rr.INPUT)
        out=Store(self.d,'output','tasks','project','checkpoint','state','e')
        return Repairs(source,out,rid,'a'*40,{'orig':self.x},{},{self.batch:['orig']},rr.PARENT)
    def test_replay_and_handoff(self):
        a=self.make();a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        a.process(self.batch)
        self.assertEqual(len(a.retry_plan()),1)
        result=rr.handover(a,False,'WAITING_FOR_QA003')
        self.assertEqual(result['queue_count'],1)
        b=self.make('101-1');b.load();rr.reconcile_previous(b)
        b.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        rr.one_wave(b,2)
        self.assertEqual(next(iter(b.tickets.values()))['attempts'],2)
        rr.one_wave(b,2);self.assertEqual(b.progress,1)
        rr.one_wave(b)
        self.assertEqual(len(b.retry_plan()),0)
        old=next(iter(b.tickets.values()))
        self.assertEqual((old['attempts'],old['action']),(3,'RETRY_LIMIT'))
        c=self.make('102-1');c.load();rr.reconcile_previous(c)
        self.assertEqual(c.tickets,b.tickets)
        self.assertEqual(c.summary(False,1)['queue_count'],1)
        _,blobs=c.export(False,1)
        self.assertEqual(json.loads(gzip.decompress(blobs['next_round.jsonl.gz'])),old)
        self.assertEqual(gzip.decompress(blobs['verified_replacements.jsonl.gz']),b'')
    def test_error_to_exact_only_once(self):
        a=self.make()
        a.recover_one=Mock(side_effect=[(dict(status='REVIEW',reason='TRANSIENT_READ'),b''),
            (dict(status='EXACT',reason='EXACT_REVERIFIED',validation={'status':'PASS'},activated=False,
            admissible=False,sha256=sha(b'x')),b'x')])
        a.process(self.batch);rr.one_wave(a);rr.one_wave(a)
        self.assertEqual(a.recover_one.call_count,2)
        self.assertEqual(a.summary(False,1)['queue_count'],0)
        row=next(iter(a.tickets.values()))
        self.assertEqual(row['action'],'RESOLVED_ISOLATED')
        b=self.make('101-1');b.load()
        self.assertEqual(a.tickets,b.tickets)
        self.assertFalse(row['raw_authorized'])
        del self.d.entries[a.out.files[row['bundle']]['id']]
        with self.assertRaises(Stop):self.make().load()
    def test_do_not_repeat_ambiguous_request(self):
        a=self.make();a.net.get=Mock(side_effect=TimeoutError)
        u='https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date=20240110&response=json&selectType=ALL'
        with self.assertRaises(TimeoutError):a.fetch('k',1,u)
        with self.assertRaisesRegex(LocalProblem,'REQUEST_RESULT_UNKNOWN'):self.make().fetch('k',1,u)
        self.assertEqual(a.net.get.call_count,1)
        with self.assertRaises(Stop):a.fetch('k',1,'https://not-allowed.invalid/')
    def test_file_issue_plus_market_exception(self):
        a=self.make();r=dict(self.r,status='REVIEW',issues=['PRICE_RANGE_REVIEW'])
        market=dict(counts={'review_keys':4},issues={'LEVEL':4},exceptions_sha256=sha(b'test'))
        entries=list(a.sources(self.batch,dict(receipts=[r],period='2002-01',market=market,commit=rr.PARENT,attachment_sha256={'market_exceptions.csv.gz':sha(b'test')})))
        self.assertEqual([k['kind'] for k,_ in entries],['file','market'])
        self.assertEqual(entries[-1][0]['row_count'],4)
        with self.assertRaises(Stop):list(a.sources(self.batch,dict(receipts=[r],period='2002-01',market=market,commit=rr.PARENT,attachment_sha256={'market_exceptions.csv.gz':'other'})))
    def test_refuses_release_or_invisible_change(self):
        a=self.make()
        t=task(self.batch,'file','x','TWSE','2000-01',[])
        with self.assertRaises(Stop):decide(t,dict(status='CORRECTED',reason='OK'))
        with self.assertRaises(Stop):a.summary(True,1)
        a.src.files[self.batch]['sha256Checksum']='bad'
        with self.assertRaises(Stop):a.process(self.batch)
        with self.assertRaises(Stop):rr.dispatch(dict(GITHUB_REPOSITORY=rr.REPO,GITHUB_REF='refs/heads/main'))
    def test_history_unknown_stays_pending(self):
        key='history-00000.zip'
        self.add(key,history=[dict(key='TWSE_2001-01_1234',status='HOLD',issues=['EXHAUSTED'],
                  admissible=False,identity_verified=False,pending_dates=['2001-01-12'])])
        a=self.make();a.process(key)
        row=next(iter(a.tickets.values()))
        self.assertEqual(row['action'],'PROVE_MARKET_SCOPE')
        self.assertFalse(a.retry_plan())
    def test_partial_and_next_round(self):
        a=self.make();a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        with patch.object(rr,'IDLE',0):rr.execute(a,'repair-only',time.monotonic())
        b=self.make('101-1');b.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        rr.execute(b,'next-round',time.monotonic())
        self.assertEqual(b.progress,1)
        self.assertEqual(next(iter(b.tickets.values()))['attempts'],2)
        self.assertEqual(b.stats['HOLD'],1)
    def test_commit_resume_on_deadline(self):
        a=self.make();a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        a.check_time=Mock(side_effect=[None,None,Deadline()])
        with tempfile.TemporaryDirectory() as t,patch.dict(os.environ,{'GITHUB_OUTPUT':t+'/out'}):
            self.assertEqual(rr.execute(a,'repair-only',time.monotonic()),'TIME_BOUNDARY')
            self.assertEqual(Path(t+'/out').read_text(),'continue=yes\n')
        c=self.make('101-1');c.load();rr.reconcile_previous(c)
        self.assertEqual(c.tickets,a.tickets)
    def test_duplicate_queue_and_false_pass_denied(self):
        a=self.make()
        with self.assertRaises(Stop):list(a.sources(self.batch,dict(receipts=[self.r,self.r],commit=rr.PARENT)))
        with self.assertRaises(Stop):list(a.sources(self.batch,dict(receipts=[dict(self.r,status='PASS')],commit=rr.PARENT)))
    def test_imported_closed_candidate_cannot_be_promoted(self):
        a=self.make()
        a.recover_one=Mock(return_value=(dict(status='CANDIDATE',reason='NEW_VERSION',sha256=sha(b'new')),b'new'))
        a.process(self.batch)
        s=a.summary(False,1)
        self.assertEqual((s['queue_count'],s['closed_files_in_isolation']),(1,0))
        self.assertEqual(next(iter(a.tickets.values()))['action'],'VERIFY_NEW_VERSION')
        self.assertFalse(a.retry_plan())
    def test_interrupted_third_attempt(self):
        a=self.make();a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        a.process(self.batch);rr.one_wave(a,2)
        with patch.object(a,'process',side_effect=Deadline()):
            with self.assertRaises(Deadline):rr.manual_wave(a,True)
        b=self.make('101-1');b.load();b.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        rr.manual_wave(b,False);rr.manual_wave(b,False)
        self.assertEqual(b.progress,1)
        self.assertEqual(next(iter(b.tickets.values()))['action'],'RETRY_LIMIT')
    def test_new_version_can_import_only_unresolved(self):
        from bronzeqa.repair_handoff import verified_backlog
        a=self.make()
        a.out.epoch=sha(encode(dict(task=rr.PROJECT,version=1,commit=a.commit,parent=rr.PARENT,qa003_input=rr.INPUT,raw_admission='HOLD')))
        a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        a.process(self.batch)
        rr.handover(a,False,'WAITING_FOR_QA003')
        blob=a.out.read('HANDOVER-100-1.zip')
        row,=verified_backlog(blob,sha(blob),a.commit)
        self.assertEqual(row['action'],'RETRY')
        self.assertEqual(row['source_receipt'],a.inputs[self.batch])
        with self.assertRaises(Stop):verified_backlog(blob,'0'*64,a.commit)
        with self.assertRaises(Stop):verified_backlog(blob,sha(blob),'b'*40)
    def test_final_proof_or_missing_result(self):
        a=self.make()
        a.read_source=Mock(side_effect=LocalProblem('TRANSIENT_READ'))
        a.process(self.batch)
        a.tickets.update({str(i):{'kind':'history'}for i in range(7106)})
        counts={'NDC':{'HOLD':1}}
        summary=dict(by_source=counts,history={'groups':7106,'existing_candidates':0,
          'new_close_evidence':0,'pending_dates':130747},daily_public={'targets':0},
          checked_occurrences=1,raw_admission='HOLD',tree_changed=False,converted=False,
          release_authorized=False,blocked_folders=[],file_gate_counts={},commit=rr.PARENT)
        idx=[dict(name=self.batch,**a.inputs[self.batch])]
        final=archive(dict(summary,epoch=rr.INPUT,receipt_name='FINAL.zip'),
                      {'batch_index.json.gz':gzip.compress(encode(idx))})
        self.d.add('final','src','FINAL.zip',final)
        rr.refresh(a.src)
        self.assertFalse(rr.source_done(a))
        self.d.add('result','src','RESULT.md',rr.human(summary))
        rr.refresh(a.src)
        with patch.object(rr,'FILES',1):
            self.assertTrue(rr.source_done(a))
            a.by_source['NDC']['HOLD']=2
            with self.assertRaises(Stop):rr.source_done(a)
