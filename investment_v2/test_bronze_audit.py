import datetime as dt
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from bronze_auto.journal import LocalStore,MissingObject
from . import bronze_audit as audit, bronze_census as census, hub
from .ledger import Book,digest,pack,reserve,put

class Audit(unittest.TestCase):
    def setUp(self):
        f=tempfile.TemporaryDirectory()
        self.addCleanup(f.cleanup)
        self.ctx=SimpleNamespace(ledger=LocalStore(Path(f.name)/'ledger','ledger'),
            audit=LocalStore(Path(f.name)/'audit','audit'),bronze='root',cp={})
        self.book=Book(self.ctx.ledger,'1-1',10001,'branch','bronze_audit')
        self.a=self.book.state['bronze_audit']=dict(root='root',base={'sha256':audit.BASE},
            protocol=audit.PROTOCOL,cutoff='2027-01-02',census=[],files=0,folders=0,
            excluded=[],restricted=[],content=[],workers=2,cursor=0,compared=0,
            comparisons=[],lanes={},status='INVENTORY',pair_counts={},pair_reasons={},x17={},x17_pairs={})
        self.book.commit("TEST_BEGIN")
        self.j=audit.Journal(self.ctx,self.book,self.a)
        self.seg=dict(parents=['root'],dirs=[],rows=[{'id':'f1'}])

    def test_written_checkpoint_interrupted(self):
        with patch.object(self.j,'finish',side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                self.j.save('census',self.seg)
        resumed=Book(self.ctx.ledger,'2-1',20001,'branch','bronze_audit')
        a=resumed.state['bronze_audit']
        with patch.object(self.ctx.audit,'write_once',side_effect=AssertionError):
            audit.Journal(self.ctx,resumed,a).finish()
        self.assertEqual(a['files'],1)
        self.assertNotIn('saving',a)
        self.assertEqual(resumed.seq,3)

    def test_unknown_upload_never_posts_again(self):
        with patch.object(audit,'put',side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                self.j.save('census',self.seg)
        with self.assertRaises(MissingObject):
            self.j.finish()
        self.assertIn('saving',self.a)
        self.assertEqual(self.a['files'],0)
        with self.assertRaisesRegex(ValueError,'UNRESOLVED_SEGMENT'):
            self.j.save('census',self.seg)

    def test_cp1096_report_is_in_audit_store_only(self):
        ctx=self.ctx
        report=pack(dict(mode='repair'))
        ref=put(ctx.audit,reserve(ctx.audit,'prior.json.gz',report),report)
        state={'control':{'auto':False},'report':ref}
        writes=[]
        b=SimpleNamespace(state=state,seq=1096,store=ctx.ledger,head={'sha256':audit.BASE},
                          commit=lambda kind,**kw:writes.append(kind))
        a=audit.begin(ctx,b,'2027-01-02',2)
        self.assertEqual(writes,['BRONZE_BEGIN'])
        self.assertIs(audit.Journal(ctx,b,a).store('result'),ctx.audit)

    def test_isolation(self):
        with patch.object(audit,'run',return_value={'execution':'CONTINUE'}) as call, \
             patch.object(hub,'recover',side_effect=AssertionError), \
             patch.object(hub.engine,'daily',side_effect=AssertionError), \
             patch.object(hub.correction,'reconcile',side_effect=AssertionError):
            hub.execute(self.ctx,self.book,'bronze_audit',2,None,42)
            call.assert_called_once()
            with self.assertRaisesRegex(ValueError,'HANDOFF'):
                hub.execute(self.ctx,self.book,'repair',2,None,42)

    def test_population(self):
        self.assertIsNone(audit.gate(None,1)['rate'])
        clear=dict(unknown=False,writes=False,errors=False,gaps=False)
        self.assertEqual(audit.gate(100,99,**clear),dict(status='HOLD',rate=.99,slow=True))
        self.assertEqual(audit.gate(100,100,**clear)['status'],'BRONZE_PASS')
        for reason in clear:
            self.assertEqual(audit.gate(100,100,**dict(clear,**{reason:True}))['status'],'HOLD')

    def test_adapt(self):
        self.assertEqual(audit.choose(2,dict(rps=10,p95=.5),0,50,500,8),3)
        self.assertEqual(audit.choose(2,dict(limited=1),0,50,500,8),1)

    def test_tree_and_resume(self):
        d=SimpleNamespace(page=lambda q,t:([dict(id='f',parents=['root'],name='a.csv',trashed=False,
            mimeType='text/csv',size=1,shared=False,ownedByMe=True,sha256Checksum=digest(b'x'))],None))
        self.ctx.d=d
        with patch.object(census,'hints',return_value={}) as hints:
            r=census.observe(self.ctx,self.a,self.j.save,self.j.read,time.monotonic()+20)
            d.page=None
            self.assertEqual(r,census.observe(self.ctx,self.a,self.j.save,self.j.read,time.monotonic()+20))
            hints.assert_called_once()
        d.read=lambda oid:b'y'
        self.assertEqual(audit.inspect(d,r[0],{})['status'],'ERROR')
        r[0]['private']=False
        self.assertEqual(audit.inspect(d,r[0],{})['level'],'L3')

    def test_legacy_scope(self):
        with self.assertRaisesRegex(ValueError,'RECONCILE'):
            self.book.state['pending']['k']={}
            audit.begin(self.ctx,self.book,'2027-01-01',2)

    def test_integration_no_replay(self):
        from . import bronze_population,bronze_sources
        d=SimpleNamespace(page=lambda q,t:([dict(id='f',parents=['root'],name='a.csv',trashed=False,
            mimeType='text/csv',size=1,shared=False,ownedByMe=True,sha256Checksum=digest(b'x'))],None),
            metrics=lambda:{},read=lambda _:b'x')
        self.ctx.d=d
        with patch.object(census,'hints',return_value={}), \
             patch.object(bronze_population,'build',return_value=dict(providers={})), \
             patch.object(bronze_sources,'run',return_value=dict(accepted={})) as sources:
            args=('bronze_audit',2,dt.datetime(2027,1,2),time.monotonic()+100)
            r=hub.execute(self.ctx,self.book,*args)
            self.assertEqual(r['cursor'],1)
            self.assertEqual(r['execution'],'REVIEW_HOLD')
            self.assertEqual(r['gate']['status'],'HOLD')
            b=Book(self.ctx.ledger,'2-1',20001,'branch','bronze_audit')
            self.assertEqual(hub.execute(self.ctx,b,*args),{'execution':'IDLE'})
            self.assertEqual(b.seq,self.book.seq)
            sources.assert_called_once()
