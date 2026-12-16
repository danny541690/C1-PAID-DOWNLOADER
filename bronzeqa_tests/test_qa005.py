import unittest,json
from bronzeqa.inventory import Stop
from bronzeqa.qa005 import strict,bind,safe,check8,json_avg,verified,classify_history
class QA005(unittest.TestCase):
    def test_decimal(self):
        self.assertTrue(strict(b'1792662682.8148358').is_finite())
    def test_nan(self):
        for n in [b'NaN',b'Infinity',b'-Infinity']:
            with self.assertRaises(ValueError):strict(n)
    def test_duplicate(self):
        with self.assertRaises(Stop):strict(b'{"x":1,"x":2}')
    def test_scope(self):
        for name in ('../a','/a','x/../a','x\\a','z:a','a//b'):
            with self.assertRaises(Stop):safe(name)
    def test_alias(self):
        r=dict(file='01_RAW/2026/TWSE/2026-01/a',state='CAPTURED_DATE_STRUCTURE',sha256='s',bytes=3,source='TWSE')
        f=lambda d:bind(r,'TWSE','2026-01',d)
        self.assertEqual(f({'a':('s',3)})[0],'PATH_REBOUND')
        for bad in ({'a':('s',4)},{'a':('t',3)},{'a':('s',3),'b/a':('s',3)},{}):
            with self.assertRaises(Stop):f(bad)
        r['file']='00_INBOX/quarantine/TWSE/x';r['state']='HTTP_OR_PARSE_HOLD'
        self.assertEqual(f({})[0],'QUARANTINE_REVIEW')
    def test_width(self):
        k='TWSE_2000-05_1317';dates=['2000-05-02']
        j=dict(stat='OK',fields=['日期','收盤價'],date='20000501',title='89年05月 1317 測試 日收盤價及月平均收盤價',
               data=[['89/05/02','8.00'],['月平均收盤價','8.00']])
        run=lambda:json_avg(k,dates,json.dumps(j).encode())
        self.assertEqual(run()['covered_dates'],dates);self.assertFalse(run()['admissible'])
        j['data'][0][1]='--';self.assertEqual(run()['pending_dates'],dates)
        j['data'][0].append('9')
        with self.assertRaises(Stop):run()
        j['data'][0].pop();j['title']=j['title'].replace('1317','1318')
        self.assertEqual(run()['status'],'ERROR')
    def test_hash(self):
        with self.assertRaises(Stop):verified(b'a','bad')
    def test_loss(self):
        with self.assertRaises(Stop):classify_history(dict(status='PARTIAL',pending_dates=['a'],no_price_dates=[]))
