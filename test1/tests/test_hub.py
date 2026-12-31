import tempfile, unittest, json, hashlib, sqlite3, datetime, copy
from pathlib import Path
from unittest.mock import patch
from tests import test_finance as fixture
from jarvis import hub,plan
from jarvis.verify import trace,sha
from run import pull, inventory

class HubChecks(unittest.TestCase):
    def setUp(self):
        self.f=fixture.FinancePilotTest()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.root=self.f.temp
        self.inputs=self.root/'B';self.inputs.mkdir()
        self.state=self.root/'state'
        self.manifest={'jobs':[self.add('20261215')]}
    def add(self,day):
        files={}
        for k,p in self.f.files.items():
            target=self.inputs/(k+day)
            target.write_bytes(Path(p).read_bytes().replace(b'20261215',day.encode()))
            files[k]=dict(name=target.name,sha256=sha(target),drive_id=k)
        return dict(files=files,day=day)
    def go(self,mode='bootstrap',**kw):
        return hub.run(self.manifest,self.inputs,self.state,mode,**kw)['results']
    def test_reuse_rename(self):
        a=self.go()[0]
        k=self.manifest['jobs'][0]['files']['xq_data']
        (self.inputs/k['name']).rename(self.inputs/'new.csv');k['name']='new.csv'
        b=self.go('maintain')[0]
        self.assertEqual((a['action'],b['action']),('STAGED','REUSE'))
        self.assertEqual(a['candidate'],b['candidate'])
    def test_ledger_after_crash(self):
        with self.assertRaises(KeyboardInterrupt):self.go(crash=True)
        with patch('jarvis.hub.finance.process',side_effect=AssertionError):
            self.assertEqual(self.go()[0]['action'],'RECOVERED')
    def test_tampered_artifact(self):
        a=self.go()[0]
        (self.state/a['candidate']/'gold.jsonl').write_bytes(b'')
        self.assertEqual(self.go()[0]['reason'],'COMMITTED_OUTPUT_CHANGED')
    def test_repair_one_day(self):
        self.manifest['jobs'].append(self.add('20261216'))
        self.assertEqual(len(self.go(workers=2)),2)
        self.f.data[0][2]='3'
        self.f.write_batch()
        self.manifest['jobs'][0]=self.add('20261215')
        a=self.go('repair',day_filter='20261215')
        self.assertEqual([r['action'] for r in a],['STAGED'])
        b=self.go('maintain')
        self.assertEqual([r['action'] for r in b],['REUSE','REUSE'])
        self.state=self.root/'rebuilt'
        c=self.go(workers=1)
        self.assertEqual([r['receipt'] for r in b],[r['receipt'] for r in c])
    def test_drift_isolated(self):
        self.manifest['jobs'].append(self.add('20261216'))
        (self.inputs/'twse20261215').write_bytes(b'tampered')
        self.assertEqual([e['action'] for e in self.go()],['HOLD','STAGED'])
    def test_budget(self):
        with patch('jarvis.hub.finance.process',side_effect=OSError) as m:
            for i in range(3):self.assertEqual(self.go()[0]['action'],'HOLD')
            self.assertEqual(self.go('repair',day_filter='20261215')[0]['reason'],'ATTEMPT_LIMIT')
            self.assertEqual(m.call_count,3)
    def test_same_day_conflict(self):
        self.manifest['jobs']*=2
        with self.assertRaises(ValueError):self.go()
    def test_ledger_tamper(self):
        self.go()
        db=sqlite3.connect(self.state/'ledger.sqlite')
        db.execute("UPDATE event SET hash='0' WHERE seq=1");db.commit();db.close()
        with self.assertRaisesRegex(ValueError,'BROKEN_LEDGER'):self.go()
    def test_bidirectional(self):
        folder=self.state/self.go()[0]['candidate']
        a=trace(folder,'0012')
        self.assertEqual(len(a['ancestors']),6)
        parent=next(k for k in a['ancestors'] if k.startswith('raw:'))
        self.assertIn(a['selected']['id'],trace(folder,parent)['descendants'])
    def test_pinned_pull_no_duplicate(self):
        class Stub:
            calls=0
            def read(inner,key):
                inner.calls+=1;return Path(self.f.files[key]).read_bytes()
        src=Stub()
        for i in range(2):pull(self.manifest,self.root/'cache',src)
        self.assertEqual(src.calls,4)
    def test_scan(self):
        result=inventory(self.inputs,self.root/'inventory',2)
        self.assertEqual(result['files'],4)
        self.assertEqual(result['financial_quality'],'UNKNOWN')
    def test_incomplete_observation(self):
        self.manifest['jobs'][0]['expected']={'silver':3}
        self.assertEqual(self.go()[0]['action'],'HOLD')
    def test_directory_escape(self):
        self.manifest['jobs'][0]['files']['twse']['name']='../twse.input'
        self.assertEqual(self.go()[0]['action'],'HOLD')

    def test_one_market_failed_is_partial(self):
        self.f.prices('tpex',[['0034','7','13']],date='20261214')
        self.manifest['jobs'][0]=self.add('20261215')
        a=self.go()[0]
        self.assertEqual(a['receipt']['source_status'],'PARTIAL')
        self.assertEqual(a['receipt']['counts']['silver'],1)
    def test_prior_successes_not_failures(self):
        for i in range(4):
            j=self.manifest['jobs'][0]
            j['expected']={k:2 for k in ('silver','gold','net_rows','ratio_rows')[:i+1]}
            self.assertEqual(self.go()[0]['action'],'STAGED')
    def test_verified_trace(self):
        folder=self.state/self.go()[0]['candidate']
        self.assertEqual(hub.verified_trace(folder,'0012')['selected']['symbol'],'0012')
        (folder/'receipt.json').write_text('{}')
        with self.assertRaisesRegex(ValueError,'RECEIPT_MISMATCH'):
            hub.verified_trace(folder,'0012')
    def test_same_pair_shared(self):
        alt=self.add('20261216')
        self.f.data.extend([[r[0],'20261216']+r[2:] for r in self.f.data])
        for r in self.f.run_rows:
            r[3]='20261216'
            if r[1]=='END':r[5]='20261216';r[6]=2
        self.f.write_batch()
        j=self.add('20261215')
        for k in ('xq_data','xq_run'):alt['files'][k]=j['files'][k]
        result=hub.run({'jobs':[j,alt]},self.inputs,self.state)
        self.assertEqual(result['pair_scans'],1)
        self.assertEqual([r['action'] for r in result['results']],['STAGED']*2)

class Policies(unittest.TestCase):
    def test_99_and_unknown(self):
        self.assertEqual(plan.threshold(None,[]),'UNKNOWN')
        self.assertEqual(plan.threshold(range(100),list(range(99))*2),'PARTIAL_DEFER')
        self.assertEqual(plan.threshold(range(100),range(100),True),'HOLD')
    def test_window_across_month(self):
        days=[(datetime.date(2025,12,1)+datetime.timedelta(days=i)).strftime('%Y%m%d') for i in range(70)]
        res=plan.impact(days,days[30],20,'rank')
        self.assertEqual(res['context'],days[11:30])
        self.assertEqual(res['outputs'],days[30:50])
        self.assertEqual(res['universe'],'ALL_ELIGIBLE')
    def test_pit(self):
        v=[{'accepted':True,'known_at':d} for d in (None,'2026-12-01T08:00:00+08:00','2026-12-02T08:00:00+08:00')]
        self.assertEqual(plan.visible(v,'2026-12-01T10:00:00+08:00'),v[1])
        self.assertIsNone(plan.visible(v,'2026-11-01T10:00:00+08:00'))
    def test_no_blind_download(self):
        self.assertEqual(plan.routing(valid_local=True),'VERIFY_LOCAL')
        self.assertEqual(plan.routing(unknown_write=True,gap_proven=True),'RESOLVE_RECEIPT')
        self.assertEqual(plan.routing(valid_local=True,receipt=True),'COMMIT_RECEIPT_ONLY')
        self.assertEqual(plan.routing(manual=True,gap_proven=True),'WAIT_MANUAL')
        self.assertEqual(plan.routing(attempts=3,gap_proven=True),'HOLD_BUDGET')
