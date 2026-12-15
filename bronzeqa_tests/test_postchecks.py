import gzip,json,os,time
from unittest import TestCase
from unittest.mock import patch,Mock
from bronzeqa import engine,finmind,runner
from bronzeqa.inventory import sha,live_tree,plan,FOLDER,Stop
from bronzeqa.readiness import gates
from bronzeqa.storage import Store
from bronzeqa_tests.test_integration import MemoryDrive
from bronzeqa_tests.test_finmind import metadata,DAY

def store(d):
    return Store(d,'output','tasks','project','checkpoint','state','e')

class PostChecks(TestCase):
    def test_paid_ambiguous_not_sent_again(self):
        d=MemoryDrive();x=metadata(DAY)
        with patch.dict(os.environ,{'FINMIND_BACKER_TOKEN':'synthetic'}),patch.object(finmind,'_paused',False), \
             patch.object(finmind,'refetch_fm',side_effect=TimeoutError)as fn:
            with self.assertRaises(TimeoutError):engine.paid_candidate(store(d),x)
            self.assertEqual(engine.paid_candidate(store(d),x)['reason'],'PAID_RESULT_UNKNOWN')
            self.assertEqual(fn.call_count,1)

    def test_paid_reply_replayed(self):
        d=MemoryDrive();x=dict(metadata(DAY),destination='target')
        with patch.dict(os.environ,{'FINMIND_BACKER_TOKEN':'synthetic'}),patch.object(finmind,'_paused',False), \
             patch.object(finmind,'refetch_fm',return_value=({'status':'CANDIDATE'},b'answer'))as fn:
            a=engine.paid_candidate(store(d),x)
            self.assertEqual(a['response_sha256'],sha(b'answer'))
            self.assertEqual(engine.paid_candidate(store(d),x),a)
            self.assertEqual(fn.call_count,1)
            self.assertEqual(engine.fix(d,store(d),None,dict(x,pre=[]),None,{'issues':['READ_FAILED']})['status'],'HOLD')

    def test_controls_and_delta(self):
        d=MemoryDrive()
        for n in ('shared','gh','other','year'):
            f=d.add(n,'root',n,mime=FOLDER);f['capabilities']={'canListChildren':n!='other'}
        d.add('x','year','new',b'new')['capabilities']={'canDownload':True}
        d.add('s','shared','note')
        d.page=lambda q,t:([i for i in d.entries.values() if "'"+i['parents'][0]+"' in parents" in q],None)
        live,blocks=live_tree(d,'root','shared','gh')
        self.assertEqual(len(blocks),1)
        self.assertEqual(list(live),['x'])
        self.assertEqual(plan({},{},live)[0]['scope'],'delta')
        with self.assertRaises(Stop):live_tree(d,'root','missing','gh')

    def test_file_gates_no_release(self):
        x=dict(file_id='s',scope='frozen',source='NDC',status='PASS',issues=[],destination='d',
               stored_sha256=sha(b'x'),observed_sha256=sha(b'x'))
        y=dict(x,file_id='z',status='ERROR',exact_restore=True)
        z=dict(x,file_id='t',scope='delta')
        report,b=gates([x,y,z])
        self.assertEqual(report['counts']['FILE_CHECKS_PASSED'],1)
        self.assertEqual(report['counts']['RESTORED_COPY_VERIFIED_ISOLATED'],1)
        self.assertTrue(all(not json.loads(s)['conversion_authorized'] for s in gzip.decompress(b).splitlines()))
        self.assertTrue(all(u['verdict']=='HOLD' for u in report['uses'].values()))
        self.assertEqual(gates([x,y,z],True)[0]['counts']['BLOCKED'],3)
        with self.assertRaises(Stop):gates([x,x])

    def test_dispatch_restrictions(self):
        for ref,mode in [('refs/heads/main','bronze-only'),('refs/heads/'+runner.BRANCH,'resume')]:
            with patch.dict(os.environ,dict(GITHUB_REPOSITORY=runner.REPO,GITHUB_REF=ref,GITHUB_EVENT_NAME='workflow_dispatch',QA_MODE=mode)):
                with self.assertRaisesRegex(Stop,'UNAPPROVED_EXECUTION'):runner.run()

    def test_no_data_is_not_a_transport_block(self):
        from bronzeqa.public import Public
        net=Public()
        net.get=Mock(return_value=b'{"stat":"no matches"}')
        g=dict(tier='B',key='TPEx_2001-01_1234',market='TPEx',stock_id='1234',
               dates=['2001-01-10'],priority_dates=[],month='2001-01')
        packet,_=engine.historical_batch([g]*4,{},net,lambda:None)
        self.assertFalse(net.blocked)
        self.assertTrue(all(r['pending_dates']==g['dates'] for r in packet['history']))
