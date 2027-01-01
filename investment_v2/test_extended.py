"""Additional local parser tests. No vendor access, no user data or credentials."""
import json
import unittest
from test1.native_contracts import inspect_native


def inspect(provider,hint,body,name=''):
    return inspect_native(dict(provider=provider,dataset_hint=hint,name=name),body)


def vendor(*rows, hint='TaiwanStockPrice', name=''):
    payload = json.dumps(dict(status=200,msg='success',data=rows)).encode()
    return inspect('FinMind_Backer',hint,payload,name)


def opt(strike='150.0000',side='買權',session='一般'):
    return f"2026/12/17,CAO,202612W4,{strike},{side},-,-,-,-,0,60.5,0,-,-,21.8,18.3,,{session},-,-,20261223"


OPT = ('交易日期,契約,到期月份(週別),履約價,買賣權,開盤價,最高價,最低價,收盤價,成交量,結算價,未沖銷契約數,'
       '最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,是否因訊息面暫停交易,交易時段,漲跌價,漲跌%,契約到期日,\n')


def report(total='123',unit='千元'):
    header = ('公司代號 公司名稱 當月營收 上月營收 去年當月營收 上月比較增減(%) '
              '去年同月增減(%) 當月累計營收 去年累計營收 前期比較增減(%)').split()
    tr = lambda vals: ''.join('<td>'+c+'</td>' for c in vals)
    body = tr('0050 公司 123 87 79 0 0 500 600 0 備註'.split())
    row = tr([total]+ '87 79 0 0 500 600 0'.split())
    return (f'<html>上櫃公司115年11月份(累計與當月)營業收入統計表 出表日期：115/12/17 單位：{unit}'
            +'<table><tr>'+''.join('<th>'+t+'</th>' for t in header)+'</tr><tr>'+body+
            '</tr><tr><th>全部國外上櫃公司合計</th>'+row+'</tr></table></html>').encode()


class ContractTests(unittest.TestCase):
    def test_only_hold_conflicting_vendor_prices(self):
        a = dict(stock_id='1234', date='2026-12-23',open=8,max=11,min=10,close=10,Trading_Volume=1)
        result = vendor(a,dict(a,stock_id='0099',open=10))
        self.assertEqual(result['status'],'VERIFIED')
        self.assertEqual([r['metric'] for r in result['silver'] if r['row']==1],['FM_VOLUME'])
        self.assertIn('VENDOR_OHLC_HELD_ROW_1',result['notes'])
        self.assertEqual(len(result['silver']),6)
        self.assertFalse(result['financial_acceptance'])
        self.assertEqual(vendor(a,a)['status'],'QUARANTINE')

    def test_adj_needs_bound_identity_and_distinct_metrics(self):
        a = dict(stock_id='1234',date='2026-12-23',open=10,max=11,min=10,close=10,Trading_Volume=1)
        self.assertFalse(vendor(a,hint='TaiwanStockPriceAdj')['silver'])
        r = vendor(a,hint='TaiwanStockPriceAdj',name='TaiwanStockPriceAdj__2026-12-23.json')
        self.assertTrue(all(v['metric'].startswith('FM_ADJ_') for v in r['silver']))
        self.assertEqual(len(r['silver']),5)

    def test_vendor_native_scale(self):
        cases = [('MarketValue',dict(market_value=1)),('PER',dict(PER=1,PBR=2,dividend_yield=3)),
                 ('DayTrading',dict(Volume=20,BuyAmount=12,SellAmount=14)),
                 ('Shareholding',dict(ForeignInvestmentShares=1,NumberOfSharesIssued=2)),
                 ('MarginPurchaseShortSale',dict(MarginPurchaseTodayBalance=5,ShortSaleTodayBalance=9))]
        for dataset, values in cases:
            row = dict(stock_id='0099',date='2026-12-23',**values)
            r = vendor(row,hint='TaiwanStock'+dataset)
            self.assertEqual(len(r['silver']),len(values))
            self.assertFalse(r['pit_ready'])
            self.assertEqual(r['silver'][0]['key'],'FM:0099')
        bad = dict(stock_id='0099',date='2026-12-23',ForeignInvestmentShares=1.1,NumberOfSharesIssued=2)
        self.assertEqual(vendor(bad,hint='TaiwanStockShareholding')['status'],'QUARANTINE')

    def test_option_session_and_strike(self):
        f = lambda *rows: inspect('TAIFEX','opt',(OPT+'\n'.join(rows)).encode('cp950'))
        r = f(opt(),opt(side='賣權'),opt(session='盤後'))
        self.assertEqual(len({v['key'] for v in r['silver']}),3)
        self.assertEqual(r['silver'][0]['unit'],'CONTRACT')
        self.assertEqual(f(opt(),opt(strike='150'))['status'],'QUARANTINE')
        self.assertEqual(f(opt()+',junk')['status'],'QUARANTINE')
        self.assertEqual(f(opt(side='未知'))['status'],'QUARANTINE')

    def test_mops_market_unit_and_totals(self):
        r = inspect('MOPS','otc',report())
        self.assertEqual(len(r['silver']),2)
        self.assertEqual(r['silver'][0]['unit'],'TWD_1000')
        self.assertEqual(r['silver'][0]['day'],'20261130')
        self.assertIn('MOPS_PRINTED_2026-12-17',r['notes'])
        self.assertFalse(r['pit_ready'])
        for hint,body in [('sii',report()),('otc',report(total='124')),('otc',report(unit='元'))]:
            self.assertEqual(inspect('MOPS',hint,body)['status'],'QUARANTINE')


if __name__ == '__main__':
    unittest.main()
