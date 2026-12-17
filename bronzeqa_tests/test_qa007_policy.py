import unittest
from datetime import datetime,timedelta,timezone
from dataclasses import replace
from bronzeqa.qa007_policy import *
class QA007(unittest.TestCase):
    def setUp(self):
        self.t=datetime(2025,12,5,16,tzinfo=timezone(timedelta(hours=8)))
        self.k=Key('price','TPEx','issuer#1','2025-12-05','close','regular','TWD','rs','v1')
        self.e=Evidence(self.k,'TPEx','a'*64,'b'*64,self.t,True,'c'*64)
        self.args=dict(asof=self.t,official='TPEx',checks=dict.fromkeys(CHECKS,True))
    def call(self,obs,**more):
        return decide({self.k:self.t},{},obs,**{**self.args,**more})
    def test_ticket(self):
        self.assertNotEqual(ticket('A','market','market_exceptions.csv.gz'),ticket('B','market','market_exceptions.csv.gz'))
    def test_official_only(self):
        r=self.call([self.e]);self.assertEqual(r['decision'],'ELIGIBLE_FOR_REVIEW');self.assertFalse(r['raw_authorized'])
    def test_vendor_duplicate(self):
        self.assertEqual(self.call([self.e,replace(self.e,source='FinMind_Free')])['covered'],1)
    def test_vendor_no_approval(self):
        self.assertEqual(self.call([replace(self.e,source='FinMind_Backer')])['decision'],'HOLD')
    def test_vendor_explicit(self):
        self.assertEqual(self.call([replace(self.e,source='FinMind_Free')],supplement_allowed=True)['covered'],1)
    def test_conflict(self):
        self.assertEqual(self.call([self.e,replace(self.e,value_hash='d'*64,source='FinMind_Free')])['decision'],'HOLD')
    def test_pit(self):
        self.assertEqual(self.call([replace(self.e,available=self.t+timedelta(seconds=1))])['decision'],'HOLD')
    def test_foreign_key(self):
        self.assertEqual(self.call([replace(self.e,key=replace(self.k,identity='issuer#2'))])['decision'],'HOLD')
    def test_scope(self):
        with self.assertRaises(ValueError):self.call([self.e],official='TWSE')
    def test_mixed(self):
        with self.assertRaises(ValueError):decide({self.k:self.t,replace(self.k,basis='adjusted'):self.t},{},[],**self.args)
    def test_all_exempt(self):
        r=decide({self.k:self.t},{self.k:'a'*64},[],**self.args)
        self.assertEqual(r['decision'],'NOT_APPLICABLE');self.assertIsNone(r['coverage'])
    def test_no_universe(self):
        self.assertEqual(decide({},{},[],**self.args)['decision'],'HOLD')
        self.assertIsNone(self.call([self.e],checks={})['coverage'])
    def test_hold_proof(self):
        for check in CHECKS:
            self.assertEqual(self.call([self.e],checks={**self.args['checks'],check:'true'})['decision'],'HOLD')
    def test_missing(self):self.assertEqual(self.call([])['decision'],'HOLD')
    def test_unknown_not_resent(self):
        self.assertEqual(schedule('COPY_RESULT_UNKNOWN',local=True),'HOLD_NO_RESEND')
    def test_local_first(self):
        self.assertEqual(schedule('WRONG_PERIOD',local=True),'CHECK_LOCAL_FIRST')
    def test_limiting(self):
        for r in ['401','403','429']:self.assertEqual(schedule(r),'PAUSE_SOURCE')
    def test_three(self):
        self.assertEqual(schedule('TIMEOUT',confirmed=True,allowlisted=True,attempts=2),'OFFICIAL_CANDIDATE_ONLY')
        self.assertEqual(schedule('TIMEOUT',confirmed=True,allowlisted=True,attempts=3),'HOLD_LIMIT')
    def test_unknown_gap(self):self.assertEqual(schedule('CORRUPT'),'REVIEW')
    def test_no_redundant(self):self.assertEqual(schedule('OFFICIAL_VERIFIED'),'NO_REQUEST')
    def test_d1(self):
        self.assertEqual(len(LANES),8)
        for src,ds in [('FinMind_Free','price_2330'),('FinMind_Backer','TaiwanStockPrice')]:
            p=f'2025/{src}/2025-12/D1_{ds}_2025-12-05_'+'a'*64+'.json'
            self.assertEqual(intake(p,'a'*64),'D1_CONTENT_CHECK')
            self.assertEqual(intake(p,'b'*64),'D1_HOLD')
            self.assertEqual(intake(p.replace('12-05','02-30'),'a'*64),'D1_HOLD')
    def test_unknown(self):
        self.assertEqual(intake('2025/Unknown/2025-12/data.json','a'*64),'UNKNOWN_PATH')
