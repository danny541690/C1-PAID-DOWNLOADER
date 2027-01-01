"""Offline regression suite. No credentials, live identifiers or market payloads."""
import hashlib
import json
import unittest
from unittest.mock import patch

from test1.jarvis import finance
if __package__:
    from . import pipeline as p
else:
    import pipeline as p


def node(body, provider='TWSE', hint='prices_indices', name='source'):
    return dict(provider=provider, dataset_hint=hint, name=name, size=len(body),
                id='local-' + name, revision=hashlib.sha256(body).hexdigest())


def price(closing='10'):
    table = dict(title='113年02月29日 每日收盤行情', date='113/02/29',
                 fields=['證券代號', '開盤價', '最高價', '最低價', '收盤價', '成交股數'],
                 data=[['0050', '9', '11', '8', closing, '1,234']])
    return json.dumps(dict(date='20240229', stat='OK', tables=[table])).encode()


def pair():
    day = '20240229'
    data = [finance.XQ_HEADER, ['0050', day, '5', '3'] + ['1'] * 15]
    run = [finance.RUN_HEADER, ['0050', 'START', day, day] + [''] * 6 + ['R12'],
           ['0050', 'END', day, day, day, day, '1', '0', '0', '0', 'R12']]
    bodies = [''.join(','.join(row) + '\n' for row in records).encode()
              for records in (data, run)]
    group = [node(b, 'XQ_Manual', 'X17', 'R12_X17_' + role + '_period.csv')
             for b, role in zip(bodies, ('DATA', 'RUN'))]
    return group, bodies


def readback(group, bodies):
    return json.loads(json.dumps(p.convert(group, bodies)))


class PipelineTests(unittest.TestCase):
    def test_new_otc_title_uses_otc_only(self):
        table = dict(title='上櫃股票行情', fields=['代號', '開盤', '最高', '最低', '收盤', '成交股數'],
                     data=[['1234', '10', '11', '8', '9', '1234'],
                           ['5678', '---', '---', '---', '---', '0']])
        b = json.dumps(dict(date='20261217', stat='OK', tables=[table])).encode()
        group = [node(b, 'TPEx', 'prices')]
        s = readback(group, [b])
        self.assertEqual(s['silver'][0][2], 'OTC:1234')
        self.assertEqual(p.audit(group, s, [b])['formulas'], {'INTRADAY_RETURN': 1})
        self.assertEqual(s['gold'][0][2], '-0.100000000000')
        self.assertEqual(s['notes'], ['MISSING_CLOSE_1'])
        self.assertEqual(readback([node(b)], [b])['status'], 'QUARANTINE')

    def test_price_and_directions(self):
        group = [node(price())]
        s = readback(group, [price()])
        self.assertEqual(s['gold'], [[[0], 'INTRADAY_RETURN', '0.111111111111', 'RATIO']])
        self.assertEqual(p.trace(s, raw=0)['gold'], [0])
        self.assertEqual(p.trace(s, gold=0)['raw'], [0])
        self.assertFalse(p.audit(group, s)['bronze_replayed'])
        self.assertTrue(p.audit(group, s, [price()])['bronze_replayed'])
        self.assertFalse(s['financial_verified'] or s['pit_ready'])
        with self.assertRaisesRegex(ValueError, 'BRONZE_DRIFT'):
            p.audit(group, s, [price('11')])

    def test_bad_formula_even_if_legacy_accepts(self):
        group = [node(price())]
        s = readback(group, [price()])
        s['gold'][0][2] = '0.999999999999'
        with patch.object(p.layers, 'derive', return_value=s['gold']):
            with self.assertRaisesRegex(ValueError, 'GOLD_RATIO'):
                p.audit(group, s)

    def test_forged_consistent_projection_fails_replay(self):
        group = [node(price())]
        s = readback(group, [price()])
        for row in [s['raw'][0], s['silver'][0]]:
            row[-1]['VOLUME'][0] = '1'
        s['verification'] = p._receipt(p._inputs(group), s)
        with self.assertRaisesRegex(ValueError, 'BRONZE_REPLAY_MISMATCH'):
            p.audit(group, s, [price()])

    def test_layer_link_and_receipt(self):
        group = [node(price())]
        s = readback(group, [price()])
        s['verification']['counts']['gold'] += 1
        with self.assertRaisesRegex(ValueError, 'RECEIPT_DRIFT'):
            p.audit(group, s)
        s['silver'][0][0] = 10
        with self.assertRaisesRegex(ValueError, 'RAW_REFERENCE'):
            p.audit(group, s)

    def test_tdcc_tier_edges(self):
        data = [{'資料日期': '20240229', '證券代號': '0050', '人數': '1',
                 '股數': str(i if i <= 15 else 0 if i == 16 else 120), '持股分級': str(i)}
                for i in range(1, 18)]
        b = json.dumps(data, ensure_ascii=False).encode()
        group = [node(b, 'TDCC', 'distribution')]
        s = readback(group, [b])
        self.assertEqual(p.audit(group, s, [b])['formulas'], {'HOLDING_SHARE': 15})
        self.assertEqual(s['gold'][0][2], '0.008333333333')
        self.assertEqual(len(p.trace(s, gold=0)['raw']), 15)

    def test_xq_pairing_and_net(self):
        group, bodies = pair()
        s = readback(group, bodies)
        self.assertEqual(s['gold'], [[[0], 'NET_LOTS', '2', 'LOT']])
        self.assertEqual(p.audit(group, s, bodies)['formulas'], {'NET_LOTS': 1})
        self.assertEqual(len(p.trace(s, gold=0)['bronze']), 2)
        with self.assertRaisesRegex(ValueError, 'X17_ROLE_OR_PERIOD'):
            p.convert(group[::-1], bodies[::-1])
        self.assertEqual(p.convert(group[:1], bodies[:1])['status'], 'QUARANTINE')

    def test_quarantine_is_not_pass(self):
        b = b'<html>Rate limited</html>'
        group = [node(b)]
        s = readback(group, [b])
        self.assertEqual(p.audit(group, s, [b])['status'], 'QUARANTINE')
        self.assertEqual(s['silver'] + s['gold'], [])
        self.assertEqual(s['research'], 'HOLD')
        self.assertIsNone(s['verification']['financial_coverage'])


if __name__ == '__main__':
    unittest.main()
