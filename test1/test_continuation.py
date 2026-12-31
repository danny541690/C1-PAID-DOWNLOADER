"""Offline regression. No private inputs, no connection to live systems."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from bronze_auto.journal import LocalStore,WriteConflict
from test1 import layers,segments
from test1.catalog import digest
from test1.test_native_contracts import price
from test1.jarvis import finance
from test1.bootstrap import live_reader


def item(i,b=None,**extra):
    b=price() if b is None else b
    return dict(dict(task='task'+str(i),revision=digest(b),size=len(b),id=str(i),
        provider='TWSE',dataset_hint='prices',lane='history_acceptance',parent='root',
        used=0,observed='NOT_PROBED',gate='PROBE_BRONZE',path=['2024','TWSE','2024-02','test'],name='test'),**extra)


class Continuation(unittest.TestCase):
    def setUp(self):
        f=tempfile.TemporaryDirectory()
        self.addCleanup(f.cleanup)
        self.store=LocalStore(f.name)
        self.g=[(item(i),) for i in range(4)]
        self.id=dict(epoch=3,writer='runner',commit='version')
        self.info=dict(files=4,ledger='a'*64,predecessor='b'*64)
        self.calls=[]
    def read(self,t):
        self.calls.append(t['id'])
        return price()
    def tick(self,**kw):
        return segments.run(self.store,self.g,self.info,self.id,'scope',self.read,limit=2,**kw)
    def test_chunk_resume(self):
        r=self.tick(stop_after=1)
        self.assertEqual((r['cursor'],r['counts']['gold_candidates']),(2,2))
        self.assertEqual(self.tick(workers=1)['remaining'],0)
        r=self.tick()
        self.assertEqual(r['groups_this_run'],0)
        self.assertCountEqual(self.calls,['0','1','2','3'])
        self.assertFalse(r['publication'])
        self.assertIsNone(r['financial_coverage'])
    def test_recover_after_bundle(self):
        original=segments.append
        def fail(*args,**kwargs):
            if args[2]=='COMMIT':
                raise TimeoutError
            return original(*args,**kwargs)
        with patch.object(segments,'append',fail),self.assertRaises(TimeoutError):
            self.tick()
        self.assertEqual(self.tick()['counts']['files'],4)
        self.assertEqual(len(self.calls),4)
    def test_bounded_abandon(self):
        with patch.object(segments,'pack',side_effect=TimeoutError):
            for _ in range(3):
                with self.assertRaises(TimeoutError):
                    self.tick()
        self.assertEqual(self.tick()['counts']['QUARANTINE'],2)
        self.assertCountEqual(self.calls,['2','3'])
    def test_attempt_does_not_reset(self):
        self.g[0][0]['used']=3
        self.g[1][0]['revision']='f'*64
        result=self.tick()
        self.assertEqual(result['counts']['QUARANTINE'],2)
        self.assertNotIn('0',self.calls)
        self.assertEqual(result['counts']['gold_candidates'],2)
    def test_no_stale_epoch(self):
        self.tick(stop_after=1)
        self.id['epoch']=2
        with self.assertRaisesRegex(ValueError,'STALE_WRITER'):
            self.tick()
    def test_bad_inventory_slot(self):
        self.tick(stop_after=1)
        self.store.write_once('unauthorised','IV1-E-false.json',b'{}')
        with self.assertRaisesRegex(ValueError,'EVENT_NAME'):
            self.tick()
    def test_fork_does_not_commit(self):
        self.tick(stop_after=1)
        old=segments.open_head(self.store,'scope','a'*64)
        self.tick()
        with self.assertRaises(WriteConflict):
            segments.append(self.store,old,'INTENT',self.id)
    def test_formula_and_trace(self):
        s=layers.convert(self.g[0],[price()])
        self.assertEqual(s['gold'][0][2],'0.122222222222')
        self.assertEqual(layers.trace(s,gold=0)['raw'],[0])
        self.assertEqual(layers.trace(s,raw=0)['gold'],[0])
        s['gold'][0][2]='0'
        with self.assertRaisesRegex(ValueError,'GOLD_FORMULA'):
            layers.audit(self.g[0],s)
    def test_ambiguous_metric(self):
        s=layers.convert(self.g[0],[price()])
        s['raw'].append(s['raw'][0])
        s['silver'].append([1]+s['silver'][0][1:])
        with self.assertRaisesRegex(ValueError,'DUPLICATE_FACT'):
            layers.audit(self.g[0],s)
    def test_xq_pair(self):
        a=(','.join(finance.XQ_HEADER)+'\n0050.TW,20240229,9,2'+',0'*15+'\n').encode()
        b=(','.join(finance.RUN_HEADER)+'\n0050.TW,START,20240201,20240229,,,,,,,R12\n'+
            '0050.TW,END,20240201,20240229,20240229,20240229,1,0,0,0,R12\n').encode()
        g=(item(1,a),item(2,b))
        s=layers.convert(g,[a,b])
        self.assertEqual(s['gold'][0][2],'7')
        self.assertEqual(len(layers.trace(s,gold=0)['bronze']),2)
        self.assertFalse(s['pit_ready'])
        bad=b.replace(b',1,0,0,0,',b',2,0,0,0,')
        self.assertFalse(layers.convert((item(1,a),item(2,bad)),[a,bad])['gold'])
    def test_read_drift(self):
        class D:
            moved=False
            def get(self,oid):
                return dict(id=oid,ownedByMe=True,shared=False,trashed=False,name='test',
                            size=len(price()),sha256Checksum=digest(price()),parents=['other' if self.moved else 'root'])
            def read(self,oid):
                self.moved=True
                return price()
        with self.assertRaisesRegex(ValueError,'READ_DRIFT'):
            live_reader(D(),'root')(item(0,path=['test']))
