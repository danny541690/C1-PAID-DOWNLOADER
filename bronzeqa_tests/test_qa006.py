import unittest,json,gzip
from unittest.mock import patch
from bronzeqa.qa006 import KEYS,dual,profile,Stop,strict,REV,sha,encode,confirm,archive,BASE,C,live,PRICE,S
class QA006(unittest.TestCase):
    key='TWSE_2000-04_1317'
    dates=['2000-04-01']
    def pair(self,price='0.00',title='89年04月 1317 甲 日收盤價及月平均收盤價',dup=False):
        lines=['"'+title+'"','"日期","收盤價",']+['" 89/04/01","'+price+'",']*(2 if dup else 1)+[
        '"說明:"','"以上成交資料採市場交易時間之資料計算。"','"權證證券代號可重複使用，權證顯示之名稱係目前存續權證之簡稱。"','','']
        return '\r\n'.join(lines).encode('cp950'),encode(dict(stat='OK',date='20000401',title=title,fields=['日期','收盤價'],
            data=[[' 89/04/01',price]]*(2 if dup else 1)))
    def test_pair(self):self.assertEqual(dual(self.key,self.dates,*self.pair()),1)
    def test_positive(self):
        with self.assertRaises(Stop):dual(self.key,self.dates,*self.pair('1.00'))
    def test_mismatch(self):
        with self.assertRaises(Stop):dual(self.key,self.dates,self.pair()[0],self.pair('1.00')[1])
    def test_wrong_security(self):
        with self.assertRaises(Stop):dual('TWSE_2000-04_1318',self.dates,*self.pair())
    def test_truncated(self):
        a,b=self.pair()
        with self.assertRaises(Stop):dual(self.key,self.dates,a[:-2],b)
    def test_duplicates(self):
        with self.assertRaises(Stop):dual(self.key,self.dates,*self.pair(dup=True))
    def test_missing_target(self):
        with self.assertRaises(Stop):dual(self.key,['2000-04-03'],*self.pair())
    def test_registry(self):
        self.assertEqual(len(KEYS),70)
        self.assertIn('trading_session',KEYS['TaiwanOptionDaily'][1])
        self.assertIn('revenue_month',KEYS[REV][1])
        self.assertNotEqual(KEYS[PRICE][0],KEYS[PRICE+'Adj'][0])
    def diagnostics(self,t,data,mode='MARKET_DAY',corrupt=False):
        blob=encode(dict(msg='success',status=200,data=data))
        meta=dict(relative_path=t+'__'+mode+'__2025-01-01__2025-01-01__id',one_level_expanded_bytes=len(blob),
                  expanded_sha256=sha(blob) if not corrupt else 'a'*64)
        return strict(profile(t,meta,gzip.compress(blob))['diagnostics'])
    def test_pit(self):
        r=dict(date='2025-01-01',stock_id='0101',revenue_month=12,revenue_year=2024,revenue=20,create_time='')
        self.assertEqual(self.diagnostics(REV,[r]),{'vendor_time_blank':1})
    def test_calendar(self):
        self.assertEqual(self.diagnostics(S+'TradingDate',[dict(date='2025-01-02')],'SNAPSHOT'),{'future_calendar':1})
    def test_multiplicity(self):
        r=dict(date='2025-01-01',stock_id='0001',transaction_type='x')
        self.assertEqual(self.diagnostics(S+'SecuritiesLending',[r,r]),{'repeat_key':1})
    def test_no_close(self):
        r=dict(date='2025-01-01',stock_id='0001',Trading_Volume=2,Trading_money=3,Trading_turnover=1,
               min=0,max=0,open=0,close=0)
        self.assertEqual(self.diagnostics(PRICE,[r]),{'no_positive_close':1})
    def test_empty(self):self.assertEqual(self.diagnostics(PRICE,[]),{'empty':1})
    def test_corrupt(self):
        with self.assertRaises(Stop):self.diagnostics(PRICE,[],corrupt=True)
    def test_fail_closed(self):
        with patch.dict('os.environ',dict(GITHUB_SHA='1'*40),clear=True):
            with self.assertRaises(Stop):live()
    def test_release_forbidden(self):
        b=archive(dict(commit=BASE,qa005=C,raw='HOLD'),{'summary.json':encode({'raw_admission':'PASS'})})
        with self.assertRaises(Stop):confirm(b,BASE)
