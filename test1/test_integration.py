"""All fixtures are local, no access tokens required."""
import gzip
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from test1 import workset as w, catalog as c, universe as u, batch
from test1.jarvis.verify import sha
from test1.jarvis import hub


class Integration(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.p=Path(tmp.name)
        self.state=self.p/'state'
        self.cache=self.p/'inputs'
        self.cache.mkdir()
        raw=b'{"bad":true}'
        self.h=c.digest(raw)
        (self.cache/self.h).write_bytes(raw)
        self.m=dict(name='row',path=['row'],parents=['b'],mimeType='text/plain',id='file',
                    ownedByMe=True,shared=False,trashed=False,size=str(len(raw)),sha256Checksum=self.h)
        self.doc=dict(run='3',root='b',files=1,folders=0,scan_end='end',start='2026-12-31T01:00:00Z',
                      research='HOLD',official_publish=False,scope='BRONZE_READ_ONLY')
        self.index=self.p/'index'
        self.seal([self.m])

    def seal(self,rows):
        self.part=self.p/'T1-3-files-0.gz'
        self.part.write_bytes(gzip.compress(b''.join(c.encode(r)+b'\n' for r in rows)))
        self.doc['parts']=[dict(name=self.part.name,sha256=sha(self.part),size=self.part.stat().st_size)]
        self.index.write_bytes(c.encode(self.doc))
        self.hsh=sha(self.index)

    def freeze(self):
        return w.freeze(self.index,self.hsh,self.state,'b')

    def test_replay_no_duplicate(self):
        a=self.freeze()
        self.assertEqual(a,self.freeze())
        self.assertEqual(a['actions'],{'HOLD_CONTRACT':1})

    def test_tamper(self):
        self.part.write_bytes(b'changed')
        with self.assertRaisesRegex(ValueError,'PART_MISMATCH'):self.freeze()

    def test_missing_parent(self):
        self.seal([self.m|dict(parents=['missing'])])
        with self.assertRaisesRegex(ValueError,'PATH_DRIFT'):self.freeze()

    def test_duplicated_id(self):
        self.seal([self.m,self.m])
        with self.assertRaisesRegex(ValueError,'TREE_CONFLICT'):self.freeze()

    def test_tampered_view(self):
        x=self.freeze()
        (self.state/x['work']).write_bytes(b'x')
        with self.assertRaisesRegex(ValueError,'WORKSET_CORRUPT'):self.freeze()

    def test_ceiling_and_unknown(self):
        self.assertEqual(u.expected([],[],'A',['price'],[])['decision'],'UNKNOWN')
        day='2001-01-01'
        cal=[dict(day=day,market='A',open=True,verified=True,evidence='fixture')]
        ids=[dict(security=i,market='A',start=day,end=None,verified=True,evidence='fixture') for i in range(100)]
        matched=[(day,'A',i,'p') for i in range(99)]
        self.assertEqual(u.expected(cal,ids,'A',['p'],matched)['decision'],'PARTIAL_DEFER')
        self.assertEqual(u.expected(cal,ids,'A',['p'],matched,True)['decision'],'HOLD')
        with self.assertRaisesRegex(ValueError,'IDENTITY_OVERLAP'):
            u.expected(cal,ids+ids,'A',['p'],matched)

    def test_pit(self):
        t='2026-01-02T23:00:00+08:00'
        m=dict(observed=t,published=t,received=t,accepted=t,evidence='proof',unit_proof='u',identity_proof='i')
        self.assertTrue(u.pit(m,t))
        self.assertFalse(u.pit(m,'2026-01-02T14:00:00+00:00'))
        self.assertFalse(u.pit(m|{'received':None},t))

    def test_revision(self):
        self.assertEqual(w.route(self.m,self.m|{'sha256Checksum':'0'*64}),'REVISION_BRONZE')
        self.assertEqual(w.route(self.m,self.m),'PROBE_BRONZE')
        self.assertEqual(w.route(self.m,self.m|dict(verified_receipt=True,rule_current=True)),'CONFIRM_RECEIPT')

    def test_lease_conflict(self):
        with hub.lease(self.state), self.assertRaises(BlockingIOError):self.freeze()

    def test_probe_attempts(self):
        self.freeze()
        with patch.object(batch,'probe',side_effect=OSError) as io:
            for mode in ('bootstrap','repair','maintain','repair'):
                batch.local_batch({'file':self.m},self.cache,self.state,'3',mode)
            self.assertEqual(io.call_count,3)

    def test_private_commit_unknown(self):
        class Mock:
            writes=0
            def children(self,*args):return []
            def create(self,*args):self.writes+=1;raise TimeoutError()
        d=Mock()
        with patch.object(c,'DEST',c.digest(b'test')), self.assertRaises(ValueError):
            c.save(d,'test','T1-1-scan.json',b'abc')
        self.assertEqual(d.writes,1)
