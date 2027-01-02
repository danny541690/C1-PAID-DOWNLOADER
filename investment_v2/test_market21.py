"""No network, credentials, Drive identifiers or authentic market rows."""
from copy import deepcopy
from hashlib import sha256
import json
import unittest

from test1 import market21 as rule
from test1.native_contracts import inspect_native
from investment_v2 import pipeline


def _table(title, fields, row, **extra):
    return dict(title=title, date='113/02/29', fields=fields.split(),
                totalCount=1, data=[row], **extra)


def _groups(*pairs):
    return [dict(title=t, span=n) for t, n in pairs]


def fixture(src, dataset):
    pair = src, dataset
    fields = rule._FIELDS[pair]
    title = rule._TITLES[pair][0]
    issuer = ['0001', 'A']
    if dataset == 'valuation':
        row = issuer + (['9', '0', '112', '-', '3.15', '112/4'] if src == 'TWSE'
                        else ['N/A', '0.1', '112', '2.3', '3.15', '112Q4'])
        return [_table(title, fields, row)]
    if dataset == 'foreign_holdings':
        return [_table(title, fields, ['1'] + issuer + ['300', '200', '100', '66.66%', '33.33%', '100%', ''])]
    if dataset == 'indices':
        return [_table(title, fields, ['甲', '123', '-1', '-0.81', '']),
                _table('', fields.replace('指數 ', '報酬指數 ', 1), ['甲', '133', '-1', '-0.75', ''])]
    if dataset == 'lending':
        counts = '40 8 5 1 42 500 140 8 5 -1 142 50'.split()
        t = _table(title, fields, issuer + counts + [''])
        if src == 'TWSE':
            counts[5] = counts[11] = '0'
            t.update(totalCount=2, total=2, hints='單位：股',
                     groups=_groups(('股票', 2), ('融券', 6), ('借券賣出', 6), ('', 1)))
            t['data'].append(['', '合計'] + counts + [''])
        return [t]
    if src == 'TWSE':
        summary = dict(title='113年02月29日 信用交易統計', fields='項目 買進 賣出 現金(券)償還 前日餘額 今日餘額'.split(),
                       data=[['融資(交易單位)', '6', '3', '1', '12', '14'],
                             ['融券(交易單位)', '2', '1', '0', '8', '7'],
                             ['融資金額(仟元)', '30', '15', '5', '60', '70']])
        row = issuer + '6 3 1 12 14 100 2 1 0 8 7 100 0'.split() + ['']
        return [summary, _table(title, fields, row,
                                groups=_groups(('股票', 2), ('融資', 6), ('融券', 6), ('', 1), ('', 1)))]
    row = issuer + '12 6 3 1 14 0 14 100 8 1 2 0 7 0 7 100 0'.split() + ['']
    return [_table(title, fields, row, summary=[['', '合計(張)'] + row[2:], ['', '融資金(仟元)']])]


def encode(tables):
    return json.dumps(dict(date='20240229', stat='OK', tables=tables)).encode()


def meta(src, dataset):
    return dict(provider=src, dataset_hint=dataset, market_rule=rule.RULE, expected_day='2024-02-29')


class Market21(unittest.TestCase):
    def test_all_contracts_replay_exactly_one_primary_row(self):
        self.assertEqual(len(rule.SUPPORTED), 8)
        for src, name in sorted(rule.SUPPORTED):
            with self.subTest(pair=(src, name)):
                body = encode(fixture(src, name))
                group = [dict(meta(src, name), id='synthetic', size=len(body), revision=sha256(body).hexdigest())]
                readback = json.loads(json.dumps(pipeline.convert(group, [body])))
                proof = pipeline.audit(group, readback, [body])
                self.assertEqual(proof['counts'], dict(bronze=1, raw=1, silver=1, gold=0))
                self.assertEqual(pipeline.trace(readback, raw=0)['silver'], [0])
                self.assertEqual(proof['research'], 'HOLD')
                self.assertFalse(proof['financial_verified'] or proof['pit_ready'] or proof['publication'])
                self.assertEqual(readback['raw'][0][1:4], [int((src, name) == ('TWSE', 'margin')), 1, '20240229'])

    def test_preserve_units_and_omit_unavailable_ratios(self):
        def facts(src, name):
            x = inspect_native(meta(src, name), encode(fixture(src, name)))
            return {r['metric']: (r['value'], r['unit']) for r in x['silver']}
        self.assertEqual(facts('TWSE', 'margin')['MARGIN_BALANCE'], ('14', 'TRADING_UNIT'))
        self.assertEqual(facts('TPEx', 'margin')['SHORT_BALANCE'], ('7', 'LOT'))
        self.assertEqual(facts('TWSE', 'lending')['BORROWED_SALE_OUTSTANDING'], ('142', 'SHARE'))
        self.assertEqual(facts('TPEx', 'lending')['BORROWED_SALE_OUTSTANDING'], ('142', 'TPEX_LENDING_NATIVE'))
        self.assertEqual(facts('TPEx', 'indices')['PRICE_INDEX_CLOSE'], ('123', 'INDEX_POINT'))
        self.assertEqual(facts('TPEx', 'foreign_holdings')['FOREIGN_PLUS_CN_PCT'], ('33.33', 'PERCENT'))
        self.assertNotIn('PE', facts('TWSE', 'valuation'))
        self.assertNotIn('PE', facts('TPEx', 'valuation'))
        self.assertEqual(facts('TWSE', 'valuation')['DIVIDEND_YIELD'], ('0', 'PERCENT'))

    def test_malformed_tables_fail_closed(self):
        for pair in sorted(rule.SUPPORTED):
            tables = fixture(*pair)
            for change in ('date', 'totalCount', 'fields', 'data'):
                bad = deepcopy(tables)
                t = bad[int(pair == ('TWSE', 'margin'))]
                if change == 'data':
                    t['data'][0].pop()
                elif change == 'fields':
                    t['fields'][0] = 'ERROR'
                elif change == 'totalCount':
                    t['totalCount'] += 1
                else:
                    t['date'] = '113/02/28'
                with self.subTest(pair=pair, change=change):
                    doc = inspect_native(meta(*pair), encode(bad))
                    self.assertEqual(doc['status'], 'QUARANTINE')
                    self.assertFalse(doc['silver'])

    def test_content_and_labels(self):
        def rejected(src, name, edit):
            tables = fixture(src, name)
            edit(tables)
            self.assertEqual(inspect_native(meta(src, name), encode(tables))['status'], 'QUARANTINE')
        rejected('TWSE', 'margin', lambda t: t[1]['groups'].reverse())
        rejected('TWSE', 'margin', lambda t: t[0]['data'][0].__setitem__(5, '17'))
        rejected('TWSE', 'lending', lambda t: t[0].update(hints='單位：張'))
        rejected('TWSE', 'lending', lambda t: t[0]['data'][-1].__setitem__(6, '0'))
        rejected('TPEx', 'lending', lambda t: t[0]['data'][0].__setitem__(11, '1'))
        rejected('TPEx', 'margin', lambda t: t[0]['summary'][0].__setitem__(6, '15'))
        rejected('TPEx', 'foreign_holdings', lambda t: t[0]['data'][0].__setitem__(7, '35%'))
        rejected('TPEx', 'indices', lambda t: t.reverse())
        rejected('TWSE', 'valuation', lambda t: t[0]['data'][0].__setitem__(5, 'NaN'))
        rejected('TPEx', 'valuation', lambda t: t[0].update(totalCount=2, data=t[0]['data'] * 2))

    def test_opt_in_and_legacy_tpex_margin(self):
        tables = fixture('TPEx', 'margin')
        item = meta('TPEx', 'margin')
        original = dict(item)
        del original['market_rule']
        self.assertEqual(inspect_native(original, encode(tables))['reason'], 'MARKET_CONTRACT_REQUIRED')
        self.assertEqual(inspect_native(dict(item, market_rule='unknown'), encode(tables))['status'], 'QUARANTINE')
        tables[0]['title'] = '上櫃股票融資融券餘額'
        self.assertEqual(inspect_native(item, encode(tables))['silver'],
                         inspect_native(original, encode(tables))['silver'])
