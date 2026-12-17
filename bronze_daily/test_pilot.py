import unittest,os
from unittest.mock import patch
from . import pilot as p,adapters as a
from .access import account,FREE,BACK,sha,encode,put
class Disk:
    def __init__(self):self.store={}
    def children(self,parent,name=None):
        return [dict(id=k,parents=[parent],name=k,sha256Checksum=sha(v),size=len(v),shared=False,ownedByMe=True,trashed=False)
                for k,v in self.store.items() if name in (k,None)]
    def read(self,id):return self.store[id]
    def create(self,parent,name,b,mime):
        if name in self.store:raise AssertionError('duplicate')
        self.store[name]=b
class Test(unittest.TestCase):
    def setUp(self):
        self.d=Disk();self.item=(FREE,'price_2330',p.DAY)
        self.b=encode(dict(status=200,data=[dict(date=p.DAY,stock_id='2330',close=10)]))
    def journal(self):return p.Journal(self.d,'unit',{'run':'1'})
    def test_reopen(self):
        with patch.object(p,'fetch',return_value=self.b) as f:
            r=self.journal().work(self.item);r2=self.journal().work(self.item,True)
            self.assertEqual((r['state'],r['file'],f.call_count,r2['calls']),('STRUCTURE_OK',r2['file'],1,0))
    def test_kill(self):
        with patch.object(p,'fetch',side_effect=KeyboardInterrupt) as f:
            with self.assertRaises(KeyboardInterrupt):self.journal().work(self.item)
            self.assertEqual(self.journal().work(self.item)['reason'],'UNKNOWN_RECONCILE_ONLY')
            self.assertEqual(f.call_count,1)
    def test_cap(self):
        with patch.object(p,'fetch',side_effect=TimeoutError),patch.object(p.time,'sleep'):
            self.assertEqual(self.journal().work(self.item)['calls'],3)
            self.assertEqual(self.journal().work(self.item)['calls'],0)
    def test_timeout(self):
        with patch.object(p,'fetch',side_effect=[TimeoutError(),self.b]),patch.object(p.time,'sleep'):
            self.assertEqual(self.journal().work(self.item)['attempt'],2)
    def test_isolation(self):
        with patch.object(p,'fetch',side_effect=[ValueError('HTTP_403'),self.b]):
            self.assertEqual(self.journal().work(('TWSE','margin',p.DAY))['calls'],1)
            self.assertEqual(self.journal().work(self.item)['state'],'STRUCTURE_OK')
    def test_conflict(self):
        put(self.d,'unit','same',b'x')
        with self.assertRaises(ValueError):put(self.d,'unit','same',b'y')
        self.assertEqual(self.d.read('same'),b'x')
    def test_tiers(self):
        with patch.dict(os.environ,{'FINMIND_FREE_TOKEN':'same','FINMIND_BACKER_TOKEN':'same'}):
            from .access import credentials
            self.assertEqual(credentials(FREE),credentials(BACK))
        with patch.dict(os.environ,{},clear=True):self.assertEqual(account(FREE)['state'],'TOKEN_MISSING')
    def test_scopes(self):
        self.assertEqual(len(set(a.jobs(p.DAY))),29)
        for item in a.jobs(p.DAY):self.assertTrue(a.route(*item)[0].startswith('https://'))
        for item in [(BACK,'price_2330',p.DAY),(FREE,'TaiwanStockPrice',p.DAY)]:
            with self.assertRaises(ValueError):a.route(*item)
    def test_bad_dates(self):
        with self.assertRaises(ValueError):a.validate(*self.item,self.b.replace(p.DAY.encode(),b'2024-01-02'))
    def test_bad_code(self):
        with self.assertRaises(ValueError):a.validate(*self.item,self.b.replace(b'2330',b'2454'))
    def test_bad_width(self):
        with self.assertRaises(ValueError):a.market(encode(dict(date='20261216',fields=['市值'],data=[[1,2]])),'marketcap',p.DAY)
    def test_margin(self):
        header=['代號','餘額']
        x=dict(date='20261216',fields=header,groups=[dict(title='融資',span=2)],data=[['2330',23]])
        self.assertEqual(a.market(encode(x),'margin',p.DAY)['rows'],1)
        x['groups'][0]['span']=1
        with self.assertRaises(ValueError):a.market(encode(x),'margin',p.DAY)
    def test_no_data_skip(self):
        with patch.object(p,'fetch') as f:
            with self.assertRaises(ValueError):self.journal().work(self.item,True)
            f.assert_not_called()
    def test_tdcc(self):
        rows=[{'\ufeff資料日期':'20261211','證券代號':str(i)+' ','持股分級':str(j),'人數':15 if j==17 else 1,'股數':14 if j==17 else 1} for i in range(10) for j in range(1,18)]
        self.assertEqual(a.validate('TDCC','distribution',p.DAY,encode(rows))['securities'],10)
        rows[0]['股數']=2
        with self.assertRaises(ValueError):a.validate('TDCC','distribution',p.DAY,encode(rows))
    def test_ndc_lag(self):
        obj={'series':[{'last':'2026-10'}]}
        with patch.object(a.ndc,'parse_bundle'),patch.object(a.ndc,'availability',return_value=obj):
            self.assertEqual(a.validate('NDC','business',p.DAY,b'')['period'],'2026-10')
            obj['series'][0]['last']='2026-08'
            with self.assertRaises(ValueError):a.validate('NDC','business',p.DAY,b'')
