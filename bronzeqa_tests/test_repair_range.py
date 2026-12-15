"""Synthetic credentials-free provider captures. No exchange price claims."""
import gzip
import json
from unittest import TestCase
from unittest.mock import Mock

from bronzeqa.inventory import encode, sha
from bronzeqa.market import FM_FIELDS
from bronzeqa.repair_range import market_index, repair_range

A, B = '1998-12-31', '1999-01-04'
C = '1999-01-01'


def row(day, code='1234', **updates):
    base = dict(date=day, stock_id=code, open=101.25, max=110, min=96, close=102,
                Trading_Volume=400, Trading_money=40555, Trading_turnover=15, spread=-1)
    return {**base, **updates}


def capture(data, start=A, end=B, stock='1234', raw=None):
    mode = 'MARKET_DAY' if stock is None else 'ENTITY_RANGE'
    params = {'dataset':'TaiwanStockPrice', 'start_date':start}
    if stock is not None:
        params.update(end_date=end, data_id=stock)
    token = sha(encode(dict(parameters=params, source_version='FinMind_v4_native_history_v26',
                            endpoint='https://api.finmindtrade.com/api/v4/data', mode=mode, capture=None)))
    if raw is None:
        raw = encode(dict(status=200,msg='success',data=data))
    blob = gzip.compress(raw,mtime=0)
    title = f'TaiwanStockPrice__{mode}__{start}__{end}__{token}__r12_1.json.gz'
    meta = dict(file_id='test-'+token, source='FinMind_Backer',dataset='TaiwanStockPrice',
                archive_kind='gzip', folder_period=start[:7],stored_bytes=str(len(blob)),
                stored_sha256=sha(blob),one_level_expanded_bytes=str(len(raw)),expanded_sha256=sha(raw),
                relative_path=f'{start[:4]}/FinMind_Backer/{start[:7]}/{title}')
    return blob, meta


def days(*groups):
    index, raw = {}, {}
    for group in groups:
        dt = group[0]['date']
        b, m = capture(group, dt, dt, None)
        index[m['file_id']] = m
        raw[m['file_id']] = b
    return market_index(index), lambda m: raw[m['file_id']]


class RangeTests(TestCase):
    def setUp(self):
        self.sample = capture([row(A),row(B)])
        self.daily = days([row(A)], [row(B)])

    def test_calendar_before_market_day(self):
        read = Mock(side_effect=AssertionError('must not read non-overlap'))
        info = repair_range(*self.sample, {'1999-01-05':{}},read)
        self.assertTrue(info['outside_research_window'])
        self.assertTrue(info['partition_corrected'])
        self.assertEqual(info['reason'],'NO_MARKET_DAY_OVERLAP')
        self.assertEqual(info['counts']['no_day_reference'],2)
        self.assertEqual(info['actual_month_row_spans'],{'1998-12':[[1,1]],'1999-01':[[2,2]]})
        self.assertEqual(info['status'],'REVIEW')
        read.assert_not_called()

    def test_original_positions_not_sorted_away(self):
        info = repair_range(*capture([row(B),row(A),row(C)]), {})
        self.assertEqual(info['actual_month_row_spans']['1999-01'],[[1,1],[3,3]])
        self.assertEqual(info['records'],3)
        self.assertEqual(info, repair_range(*capture([row(B),row(A),row(C)]), {}))

    def test_full_match_is_provider_only(self):
        info = repair_range(*self.sample, *self.daily)
        self.assertEqual(info['status'],'MATCHED')
        self.assertEqual(info['counts']['same_display'],2)
        self.assertEqual(info['compared_fields'],7)
        self.assertFalse(info['admissible'] or info['release_authorized'] or info['official_verified'])
        for secret in ('"stock_id"', '101.25','40555','"close":'):
            self.assertNotIn(secret,json.dumps(info))

    def test_partial_reference_and_absent_reader(self):
        self.assertEqual(repair_range(*self.sample,*days([row(A)]))['reason'],'PARTIAL_MARKET_DAY_OVERLAP')
        self.assertEqual(repair_range(*self.sample,self.daily[0])['reason'],'DAY_REFERENCE_NOT_READ')
        self.assertEqual(repair_range(*self.sample,*days([row(A,'BBBB')]))['reason'],'DAY_CODE_NOT_SEEN')

    def test_seven_independent_checks(self):
        for name in FM_FIELDS:
            with self.subTest(name=name):
                altered = row(B, **{name:row(B)[name]+1})
                info = repair_range(*self.sample,*days([row(A)],[altered]))
                self.assertEqual(info['reason'],'PROVIDER_VALUE_CONFLICT')
                self.assertEqual(info['conflicting_fields'],{name:1})
                self.assertEqual(info['counts']['same_display'],1)

    def test_missing_or_duplicate_column_or_key(self):
        missing = row(A)
        del missing['Trading_money']
        for bad in ([missing], [row(A),row(A)], [row(A),row(B,'5678')], [row(A,'5678')],
                    [row('1999-01-05')], [row('1998-12-30')], [row('1998-13-01')],
                    [row(A,close=None)], [row(A,open=True)], [row(A,Trading_turnover=1.1)],
                    [row(A,Trading_money=-10)], [row(A,code=1234)], []):
            with self.subTest(rows=bad):
                info = repair_range(*capture(bad), *self.daily)
                self.assertFalse(info['partition_corrected'])
                self.assertEqual(info['status'],'REVIEW')
                self.assertFalse(info['actual_month_row_spans'])
        raw = encode(dict(msg='success',status=200,data=[row(A)])).replace(b'"open":',b'"open":42,"open":')
        self.assertFalse(repair_range(*capture([],raw=raw),{})['partition_corrected'])

    def test_invalid_scope_or_storage(self):
        b, x = self.sample
        for change in (dict(stored_bytes=3),dict(stored_sha256='0'*64),dict(scope='delta'),
                       dict(expanded_sha256='1'*64),dict(one_level_expanded_bytes='999999999'),
                       dict(folder_period='2001-01'), dict(pre=['PATH_CHANGED']),
                       dict(dataset='TaiwanStockPriceAdj'),dict(source='TWSE')):
            self.assertFalse(repair_range(b,{**x,**change},{})['partition_corrected'])
        self.assertFalse(repair_range(*capture([row(A)], A, A),{})['partition_corrected'])
        self.assertFalse(repair_range(*capture([row(A)],'1990-01-01',B),{})['partition_corrected'])
        bad = b[:-6]
        self.assertFalse(repair_range(bad,dict(x,stored_sha256=sha(bad),stored_bytes=len(bad)),{})['partition_corrected'])

    def test_duplicate_altered_or_foreign_day(self):
        data, reader = self.daily
        info = repair_range(*self.sample,*days([row(A),row(A)]))
        self.assertEqual(info['reason'],'INVALID_DAY_REFERENCE')
        info = repair_range(*self.sample, {B:data[A]}, reader)
        self.assertEqual(info['reason'],'INVALID_DAY_REFERENCE')
        info = repair_range(*self.sample, data, lambda m:b'tampered')
        self.assertEqual(info['reason'],'INVALID_DAY_REFERENCE')
        with self.assertRaises(ValueError):
            market_index({'wrong-id':data[A]})
        with self.assertRaises(ValueError):
            market_index({data[A]['file_id']:data[A],'second':dict(data[A],file_id='second')})

    def test_caller_stop_is_not_swallowed(self):
        def stop(meta):
            raise TimeoutError
        with self.assertRaises(TimeoutError):
            repair_range(*self.sample, self.daily[0], stop)

    def test_prevent_zero_or_bad_range_promotion(self):
        for val in (row(A,close=0), row(A,max=1)):
            info = repair_range(*capture([val]),*days([val]))
            self.assertEqual(info['status'],'REVIEW')
            self.assertEqual(info['reason'],'QUOTE_SEMANTICS_UNCONFIRMED')
        info = repair_range(*capture([row('2000-02-10')], '2000-01-10','2000-02-10'), {})
        self.assertFalse(info['outside_research_window'])
