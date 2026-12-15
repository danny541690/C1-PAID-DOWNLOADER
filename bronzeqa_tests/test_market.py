"""No network or real market observations. All fixtures are synthetic."""
import csv
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from bronzeqa.market import inspect_market, reconcile

DAY = '2024-01-10'
VALUES = [10, 12, 8, 11, 10000, 110000, 6]
CODE = '1234'


def blob(d):
    return json.dumps(d, ensure_ascii=False).encode()


def provider(code=CODE, values=VALUES, dataset='TaiwanStockPrice', dt=DAY,
             mode='MARKET_DAY', begin=DAY, end=DAY, month=None):
    keys = 'open max min close Trading_Volume Trading_money Trading_turnover'.split()
    row = {'date': dt, 'stock_id': code, **dict(zip(keys, values))}
    data = blob({'status': 200, 'msg': 'success', 'data': [row]})
    meta = {'source':'FinMind_Backer', 'dataset':dataset, 'file_id':'provider',
            'relative_path':f'{dataset}__{mode}__{begin}__{end}__test.json.gz',
            'folder_period':month}
    return inspect_market(gzip.compress(data), meta)


def official(values=VALUES, code=CODE, venue='TWSE'):
    title, fields = ('每日收盤行情', '證券代號 證券名稱 開盤價 最高價 最低價 收盤價 成交股數 成交金額 成交筆數')
    if venue == 'TPEx':
        title, fields = ('上櫃股票行情', '代號 名稱 開盤 最高 最低 收盤 成交股數 成交金額(元) 成交筆數')
    return blob({'date':DAY, 'stat':'OK', 'tables':[
        {'title':title, 'fields':fields.split(), 'totalCount':1, 'data':[[code, '測試', *values]]}
    ]})


def quote(**kwargs):
    return inspect_market(official(**kwargs), {'source':kwargs.get('venue', 'TWSE'), 'file_id':'daily'})


class TestMarket(unittest.TestCase):
    def calc(self, *items):
        with tempfile.TemporaryDirectory() as d:
            s = reconcile(iter(items), Path(d))
            self.assertFalse(s['release_authorized'])
            self.assertIsNone(s['true_missing_rate'])
            self.assertEqual(set(p.name for p in Path(d).iterdir()),
                             {'market_summary.json', 'market_exceptions.csv.gz'})
            with gzip.open(Path(d)/'market_exceptions.csv.gz', 'rt', encoding='utf-8-sig') as f:
                audit = list(csv.DictReader(f))
            self.assertEqual(len(audit), s['counts']['review_keys'])
            if audit:
                self.assertNotIn('110000', audit[0]['flags'])
            return s

    def test_decimal_and_overlap(self):
        p = quote(values=['10.00', '12', '8', '11.0', '10,000', 110000, 6])
        s = self.calc(p, quote(), provider())
        self.assertEqual(s['counts']['identical_overlaps'], 1)
        self.assertEqual(s['counts']['seven_displayed'], 1)
        self.assertEqual(s['counts']['same_close'], 1)
        self.assertEqual(s['issues'], {})

    def test_unverified_provider_absence(self):
        self.assertIn('FM_FULL_DAY_NOT_OBSERVED', self.calc(quote())['issues'])
        s = self.calc(quote(), provider(code='4567'))
        self.assertIn('FM_MARKET_DAY_ROW_NOT_OBSERVED_IN_BATCH', s['issues'])
        self.assertIn('FM_MARKET_UNCONFIRMED', s['issues'])

    def test_conflict_no_repair(self):
        s = self.calc(quote(), provider(values=VALUES[:3]+[10]+VALUES[4:]))
        self.assertIn('CONFLICT_CLOSE', s['issues'])
        self.assertEqual(s['counts']['seven_displayed'], 0)
        self.assertEqual(s['counts']['covered_display_fields'], 6)

    def test_unknown_no_quote(self):
        s = self.calc(quote(values=['---'] * 4 + [11, 100, 3]), provider())
        self.assertIn('TURNOVER_WITHOUT_CLOSE', s['issues'])
        self.assertIn('FM_CLOSE_WITHOUT_OFFICIAL_CLOSE', s['issues'])
        self.assertEqual(s['counts']['official_priced'], 0)

    def test_issue_between_same_source_versions(self):
        s = self.calc(quote(), quote(values=VALUES[:-1]+[7]))
        self.assertIn('SAME_SOURCE_CONFLICT', s['issues'])

    def test_market_collision(self):
        s = self.calc(quote(), quote(venue='TPEx'), provider())
        self.assertIn('MARKET_COLLISION', s['issues'])
        self.assertEqual(s['counts']['same_close'], 0)

    def test_non_ordinary(self):
        for code in ('0050','9101','1321B','TAIEX'):
            self.assertEqual(quote(code=code)['rows'], [])

    def test_adjusted_price_not_substituted(self):
        s = self.calc(provider(dataset='TaiwanStockPriceAdj'))
        self.assertEqual(s['status'], 'NO_QUOTES')

    def test_wrong_capture_date_and_duplicate_field(self):
        self.assertIn('MARKET_CAPTURE_REVIEW', provider(dt='2024-01-09')['issues'])
        d = b'{"date":"20240102",'+official()[1:]
        self.assertTrue(inspect_market(d, {'source':'TWSE'})['issues'])

    def old_tpex(self):
        t = {'title':'個股日成交資訊','date':'20240101','subtitle':'1234 測試',
             'fields':'日_期 成交仟股 成交仟元 開盤 最高 最低 收盤 漲跌 筆數'.replace('_','').split(),
             'data':[['113/01/10',10,110,10,12,8,11,1,6]]}
        return inspect_market(blob({'tables':[t]}), {'source':'TPEx', 'file_id':'old'})

    def test_old_precision(self):
        q = self.old_tpex()
        for raw in [[10000,110000], [10499,110345], [10,110]]:
            s = self.calc(q, provider(values=VALUES[:4]+raw+[6]))
            self.assertIn('THOUSAND_PRECISION_ONLY', s['issues'])
            self.assertEqual(s['counts']['conflict_fields'], 0)
            for f in ['volume', 'amount']:
                self.assertEqual(s['counts'][f+'_thousands_display_only'], 1)
                self.assertEqual(s['counts'][f+'_fm_only'], 1)
                self.assertNotIn(f+'_same_display', s['counts'])
        s = self.calc(q)
        self.assertEqual(s['counts']['covered_display_fields'], 5)
        self.assertEqual(s['counts']['seven_displayed'], 0)
        self.assertIn('UNAVAILABLE_VOLUME', s['issues'])
        self.assertIn('UNAVAILABLE_AMOUNT', s['issues'])
        s = self.calc(q, provider(values=VALUES[:-1]+[7]))
        self.assertEqual(s['counts']['conflict_fields'], 1)
        self.assertIn('CONFLICT_TRADES', s['issues'])

    def test_mixed_official_units(self):
        s = self.calc(self.old_tpex(), quote(venue='TPEx'))
        self.assertIn('SAME_SOURCE_DIFFERENT_UNITS_REVIEW', s['issues'])
        self.assertNotIn('SAME_SOURCE_CONFLICT', s['issues'])

    def test_cross_partition_entity_not_joined(self):
        for last, folder in [('2024-02-01','2024-01'), (DAY,'2023-12')]:
            p = provider(mode='ENTITY_RANGE', end=last, month=folder)
            self.assertEqual(p['rows'], [])
            self.assertEqual(p['excluded'], 1)
            s = self.calc(p, quote())
            self.assertIn('FM_ENTITY_CROSS_PARTITION_UNMATCHED', s['issues'])
            self.assertFalse(s['cross_partition_entity_join'])
            self.assertEqual(s['counts']['same_close'], 0)
            self.assertNotIn('FM_MARKET_UNCONFIRMED', s['issues'])
            self.assertNotIn('FM_MARKET_DAY_ROW_NOT_OBSERVED_IN_BATCH', s['issues'])
        p = provider(mode='ENTITY_RANGE', end='2024-02-01', dt='2024-03-01')
        self.assertIn('MARKET_CAPTURE_REVIEW', p['issues'])
        self.assertIn('FM_ENTITY_CROSS_PARTITION_UNMATCHED', p['issues'])

    def test_single_month_entity_not_global_day(self):
        p = provider(mode='ENTITY_RANGE', end='2024-01-31', month='2024-01')
        s = self.calc(p, quote())
        self.assertEqual(s['counts']['same_close'], 1)
        self.assertEqual(s['observed_fm_market_days'], 0)

    def test_twse_monthly_does_not_use_mean(self):
        b = '113年01月 1234 測試 日收盤價及月平均收盤價\n日期,收盤價\n113/01/10,11\n月平均收盤價,99'.encode('cp950')
        q = inspect_market(b, {'source':'TWSE', 'file_id':'close'})
        s = self.calc(q)
        self.assertEqual(s['counts']['official_priced'], 1)
        self.assertEqual(s['counts']['covered_display_fields'], 1)
        self.assertEqual(self.calc(q, provider())['counts']['seven_displayed'], 1)

    def test_zip_metadata_and_mismatch(self):
        for dt in (DAY, '2020-01-01'):
            m = {'category':'prices_indices', 'source':'TWSE', 'file':'daily', 'period':dt}
            b = io.BytesIO()
            with zipfile.ZipFile(b,'w') as z:
                z.writestr('manifest.json',blob({'units':[m]}))
                z.writestr('daily',official())
            q = inspect_market(b.getvalue(), {'source':'TWSE', 'archive_kind':'zip'})
            self.assertEqual(bool(q['rows']), dt == DAY)
            self.assertEqual(bool(q['issues']), dt != DAY)
