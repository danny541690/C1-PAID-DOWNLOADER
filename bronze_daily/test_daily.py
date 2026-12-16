import unittest,datetime as dt
from urllib.parse import parse_qs,urlparse
from .daily import admission,check_unit,SOURCES,collect_unit
from .catalog import FM,OFF,catalog,ALIAS
from .access import FREE,BACK,encode,sha
from .adapters import route,validate,SETS
from .plan import sessions,monthly,releases
from .report import summarize
from .pilot import DAY
from .quality import number
TODAY=dt.date.fromisoformat(DAY)
class Daily(unittest.TestCase):
    def setUp(self):
        self.row=dict(source='TWSE',dataset='margin',period=DAY,scope='',published=DAY,market_open=True,legacy_checked=True,version_checked=True,publication_sha256=sha(b'x'),target_period=DAY,state='PUBLISHED_GAP')
        self.record={'raw':'HOLD','as_of':DAY,'history_count':205077,'gate':'PASS','sources':dict.fromkeys(SOURCES,'PASS'),'units':[self.row]}
        self.record.update(dict.fromkeys('calendar archive replay oauth isolation coverage schedule'.split(),True))
    def test_duplicates(self):
        self.record['units']*=2
        with self.assertRaises(ValueError):admission(self.record,TODAY)
    def test_failed_source(self):
        self.record['sources'][FREE]='TOKEN_MISSING'
        with self.assertRaises(ValueError):admission(self.record,TODAY)
    def test_stale_run(self):
        with self.assertRaises(ValueError):admission(self.record,TODAY+dt.timedelta(days=1))
    def test_closure(self):
        for item in [dict(market_open=False),dict(legacy_checked=False),dict(published='2026-12-17'),dict(period='2025-01-01'),dict(state='UNKNOWN')]:
            with self.assertRaises(ValueError):check_unit(self.row|item,TODAY)
    def test_taipei_calendar(self):
        rows=[['2026-09-25','中秋節','放假'],['2026-09-26','補行交易','']]
        days=sessions(TODAY,{2026:dict(queryYear=2026,total=2,data=rows,stat='ok')})
        self.assertIn('2026-09-26',days);self.assertNotIn('2026-09-25',days)
        self.assertEqual(monthly(TODAY),['2026-08','2026-09','2026-10','2026-11'])
        with self.assertRaises(ValueError):sessions(TODAY,{2026:dict(queryYear=2026,total=3,data=rows,stat='ok')})
    def test_publication(self):
        page='<tr><td>115-11-27</td><td>115年10月份景氣概況新聞稿</td></tr>'.encode()
        self.assertEqual(releases(page,TODAY),{'2026-10':'2026-11-27'})
        with self.assertRaises(ValueError):releases(page,dt.date(2026,11,26))
    def test_contracts(self):
        self.assertEqual(len({(s,k)for s,k,r in catalog()}),401)
        self.assertEqual(len(SOURCES),8)
        self.assertEqual(len(FM),70)
        for k,(_,rule,keys) in FM.items():
            args='2330' if rule=='ENTITY_RANGE' and k not in SETS else ''
            url,_=route(BACK,k,DAY,args)
            q=parse_qs(urlparse(url).query)
            self.assertEqual(q['dataset'],[k])
            self.assertEqual('data_id'in q,bool(args))
            self.assertEqual(rule=='SNAPSHOT','start_date'not in q)
            self.assertTrue(keys)
    def test_no_alias(self):
        for k in ALIAS:
            with self.assertRaises(ValueError):route('TAIFEX','form_'+k,DAY,'{}')
    def test_discovery(self):
        for k in OFF['taifex']:self.assertTrue(route('TAIFEX','api_'+k,DAY)[0].endswith('/'+k))
        for k in OFF['tdcc']:
            if k=='1-5':continue
            if k in OFF['tdcc_history']:self.assertTrue(route('TDCC','api_'+k,DAY)[0].endswith('/'+k))
            else:
                with self.assertRaises(ValueError):route('TDCC','api_'+k,DAY)
    def test_tdcc_drift(self):
        with self.assertRaises(ValueError):validate('TDCC','api_1-1',DAY,encode([{'other':0}]))
    def test_filing(self):
        url,b=route('MOPS','BalanceSheet','20263','2330,2317')
        self.assertEqual(parse_qs(b.decode())['companyId'],['2330','2317'])
        with self.assertRaises(ValueError):route('MOPS','BalanceSheet','20263','2330,2330')
    def test_mixed_dates(self):
        with self.assertRaises(ValueError):validate(BACK,'TaiwanStockTotalReturnIndex',DAY,encode(dict(status=200,data=[dict(date='2026-12-15')])))
    def test_gap_cap(self):
        with self.assertRaises(ValueError):check_unit(self.row|dict(source=FREE,dataset='price_2330',official_gap=True,daily_gap_count=51),TODAY)
    def test_report(self):
        item=dict(self.row,seconds=1.2,status='NEW',repair=True,bytes=100,calls=2)
        r=summarize([self.row,self.row|dict(period='2026-12-15')],[item],'u',{'TWSE':'l'})[0]
        self.assertEqual((r['deferred'],r['completion'],r['gap'],r['repair_ok']),(1,0.5,1,1))
    def test_missing(self):
        self.assertIsNone(number('--'));self.assertIsNone(number(''));self.assertIsNone(number(None))
        self.assertEqual(number('0'),0)
    def test_no_quota(self):
        with self.assertRaises(ValueError):collect_unit(None,None,self.row,TODAY,None,None,2)
    def test_join(self):
        from .evidence import link
        prior=dict(self.row,state='VERIFIED',file='fixture',bytes=1,sha256=sha(b'1'),accepted=True)
        inv=dict(as_of=DAY,denominator=205077,complete=True,units=[prior])
        trial=dict(raw='HOLD',gate='PASS',sources=self.record['sources'],checks={},units=[])
        release=dict(as_of=DAY,units=[dict(self.row,state='PUBLISHED')])
        self.assertEqual(link(release,inv,trial,TODAY)['units'][0]['state'],'VERIFIED')
        prior['state']='UNKNOWN'
        self.assertEqual(link(release,inv,trial,TODAY)['units'],[])
        prior['state']='ABSENT'
        self.assertEqual(link(release,inv,trial,TODAY)['units'][0]['state'],'PUBLISHED_GAP')
        trial['units']=[prior]
        self.assertEqual(link(release,inv,trial,TODAY)['units'][0]['state'],'REUSE_PILOT')
    def test_no_replay_as_verified(self):
        from .evidence import link
        trial=dict(raw='HOLD',gate='REVIEW')
        with self.assertRaises(ValueError):link(dict(as_of=DAY),dict(as_of=DAY,denominator=205077,complete=True),trial,TODAY)
    def test_cycle_replay(self):
        from .pilot import Journal
        from .access import FOLDER
        from unittest.mock import patch
        class Store:
            def __init__(self):self.rows={};self.bytes={}
            def children(self,parent,name=None):return [m for m in self.rows.values() if m['parents']==[parent] and name in (None,m['name'])]
            def get(self,f):return self.rows[f]
            def read(self,f):return self.bytes[f]
            def mkdir(self,p,name):self.create(p,name,b'',FOLDER)
            def create(self,p,name,b,mime):
                index=str(len(self.rows))
                self.rows[index]=dict(name=name,id=index,parents=[p],sha256Checksum=sha(b),size=len(b),ownedByMe=True,shared=False,trashed=False,mimeType=mime)
                self.bytes[index]=b
        storage=Store();job=lambda:Journal(storage,'private',{'run':'test'})
        b=encode(dict(fields=['代號','融資餘額'],date=DAY.replace('-',''),data=[['2330',200]]))
        with patch('bronze_daily.pilot.fetch',return_value=b)as get:
            a=collect_unit(storage,job(),self.row,TODAY,'task','root',10)
            count=len(storage.rows)
            b=collect_unit(storage,job(),self.row,TODAY,'task','root',10)
            self.assertEqual((a['file'],b['status'],len(storage.rows),get.call_count),(b['file'],'EXISTING',count,1))
            self.assertEqual(a['status'],'NEW')
            r=self.row|dict(state='VERIFIED',file=a['file'],bytes=a['bytes'],sha256=a['sha256'])
            self.assertEqual(collect_unit(storage,job(),r,TODAY,'task','root',0)['calls'],0)
            with self.assertRaises(ValueError):collect_unit(storage,job(),r|dict(sha256='0'*64),TODAY,'task','root',0)
