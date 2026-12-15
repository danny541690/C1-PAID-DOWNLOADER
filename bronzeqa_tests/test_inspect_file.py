import gzip
import hashlib
import io
import json
import unittest
import zipfile
from unittest.mock import patch

from bronzeqa.inspect_file import inspect_blob


def sha(b):
    return hashlib.sha256(b).hexdigest()


def as_json(data):
    return json.dumps(data,ensure_ascii=False).encode()


def inspect(b,source='TWSE',kind='plain',**kwargs):
    m=dict(source=source,relative_path='',stored_sha256=sha(b),stored_bytes=len(b),
           folder_period='2025-06',archive_kind=kind)
    m.update(kwargs)
    return inspect_blob(b,m)


def price(**kwargs):
    r=dict(date='2025-06-02',stock_id='0001',open=15,min=14,max=16,close=15,
           Trading_Volume=1000,Trading_money=15000,Trading_turnover=1)
    return dict(r,**kwargs)


def backer(rows):
    raw=as_json(dict(status=200,msg='success',data=rows))
    return inspect(gzip.compress(raw),'FinMind_Backer','gzip',dataset='TaiwanStockPrice',
                   relative_path='TaiwanStockPrice__MARKET_DAY__2025-06-02__2025-06-02__a.json.gz',
                   expanded_sha256=sha(raw),one_level_expanded_bytes=len(raw))


def quote():
    return dict(date='20250602',stat='ok',tables=[
        {}, dict(title='上櫃股票行情',fields=['代號','開盤','最高','最低','收盤','成交股數','成交金額(元)','成交筆數'],
                 data=[['1234',10,11,9,10,1000,10000,1]]),
        dict(title='管理股票',fields=[],data=[])])


def pack(items):
    out=io.BytesIO()
    catalog=[]
    with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED)as z:
        for i,(name,content)in enumerate(items):
            z.writestr(name,content)
            catalog.append(dict(member_name=name,member_index=str(i),bytes=str(len(content)),sha256=sha(content)))
    return out.getvalue(),catalog


class InspectTests(unittest.TestCase):
    def test_hash_length_and_shape(self):
        b=as_json(quote())
        self.assertEqual(inspect(b,'TPEx')['status'],'PASS')
        self.assertEqual(inspect(b,stored_bytes=1)['status'],'ERROR')
        self.assertIn('STORED_SHA256_MISMATCH',inspect(b,stored_sha256='0'*64)['issues'])
        self.assertIn('EXPANDED_SIZE_MISMATCH',inspect(b,one_level_expanded_bytes='12')['issues'])
        self.assertIn('SOURCE_BINDING_INCOMPLETE',inspect_blob(b,{})['issues'])

    def test_empty_or_blocked(self):
        self.assertEqual(inspect(b'')['status'],'ERROR')
        self.assertIn('UPSTREAM_BLOCK_OR_ERROR',inspect(b'<title>403 Forbidden</title>')['issues'])
        self.assertEqual(inspect(b'<html>secret value</html>','FinMind_Backer')['status'],'ERROR')
        self.assertNotIn('secret',str(inspect(b'<html>secret value</html>','FinMind_Backer')))
        self.assertEqual(backer([])['status'],'REVIEW')
        self.assertEqual(inspect(b'{"status":429}','FinMind_Backer')['status'],'ERROR')

    def test_gzip_including_trailer(self):
        raw=gzip.compress(b'{"status":200,"msg":"success","data":[]}')
        for b in [raw[:-2], raw[:-8]+b'\x00'*8, raw+b'junk']:
            self.assertIn('CONTAINER_CORRUPT',inspect(b,'FinMind_Backer','gzip')['issues'])

    def test_price_keys_dates_numeric(self):
        self.assertEqual(backer([price()])['status'],'PASS')
        self.assertIn('DUPLICATE_DATE_SECURITY',backer([price(),price()])['issues'])
        self.assertIn('DATE_INVALID',backer([price(date='2025-02-29')])['issues'])
        self.assertIn('REQUEST_DATE_MISMATCH',backer([price(date='2025-06-03')])['issues'])
        self.assertIn('PRICE_RANGE_REVIEW',backer([price(close=99)])['issues'])
        self.assertIn('NEGATIVE_PRICE_OR_ACTIVITY',backer([price(Trading_money=-10)])['issues'])
        self.assertIn('ACTIVITY_WITHOUT_CLOSE',backer([price(close=0)])['issues'])
        p=price()
        del p['max']
        self.assertIn('PRICE_COLUMNS_MISSING',backer([p])['issues'])

    def test_json_last_row_and_unique_keys(self):
        b=as_json(quote())
        self.assertEqual(inspect(b+b';')['status'],'ERROR')
        self.assertEqual(inspect(b'{"data":[NaN]}')['status'],'ERROR')
        self.assertIn('JSON_DUPLICATE_KEYS',inspect(b'{"x":2,"x":1}')['issues'])
        self.assertEqual(inspect(b'{"x":2}\n{"y":3','TDCC',relative_path='tdcc.jsonl')['status'],'ERROR')
        o=quote()
        o['tables'][1]['data'].append(['2345'])
        self.assertIn('ROW_WIDTH_MISMATCH',inspect(as_json(o),'TPEx')['issues'])
        o['date']='20250531'
        self.assertIn('FOLDER_PERIOD_MISMATCH',inspect(as_json(o),'TPEx')['issues'])

    def test_secret_and_broken_encoding(self):
        self.assertIn('ENCODING_OR_BINARY_UNKNOWN',inspect(b'\xff\x00\x8a')['issues'])
        self.assertIn('ENCODING_OR_BINARY_UNKNOWN',inspect(b'{"d":"\xef\xbf\xbd"}')['issues'])
        self.assertNotIn('SECRET',str(inspect(b'{"status":429,"error":"SECRET"}')))

    def test_zip_member_id_and_binding(self):
        payload=as_json(quote())
        man=as_json(dict(units=[dict(period='2025-06-02',source='TPEx',file='q.raw',sha256=sha(payload))]))
        b,items=pack([('manifest.json',man),('q.raw',payload)])
        self.assertEqual(inspect(b,'TPEx','zip',zip_members=items)['status'],'PASS')
        self.assertIn('ZIP_MEMBER_INDEX_MISSING',inspect(b,'TPEx','zip')['issues'])
        self.assertIn('CONTAINER_CORRUPT',inspect(b[:-8],'TPEx','zip')['issues'])
        items[-1]['bytes']='3'
        self.assertIn('ZIP_MEMBER_BINDING',inspect(b,'TPEx','zip',zip_members=items)['issues'])
        self.assertIn('ZIP_MEMBER_INDEX_MISMATCH',inspect(b,'TPEx','zip',zip_members=items[:1])['issues'])

    def test_zip_manifest_date_digest(self):
        u=dict(period='2025-06-03',file='d.raw',sha256='0'*64,category='prices')
        b,ix=pack([('d.raw',as_json(quote())),('manifest.json',as_json(dict(units=[u])))])
        r=inspect(b,'TPEx','zip',zip_members=ix)
        self.assertIn('ZIP_RECEIPT_CONFLICT',r['issues'])
        self.assertIn('REQUEST_DATE_MISMATCH',r['issues'])

    def test_zip_not_extracted_and_last_member_checked(self):
        b,ix=pack([('../x.raw',as_json(quote())),('b.raw',b'{"bad":')])
        r=inspect(b,'TPEx','zip',zip_members=ix)
        self.assertIn('ZIP_UNSAFE_MEMBER',r['issues'])
        self.assertIn('MEMBER_PARSE_ERROR',r['issues'])
        self.assertEqual(r['members'],2)

    def test_large_json_and_caps(self):
        with patch('bronzeqa.inspect_file.MAX_JSON',4):
            self.assertIn('LARGE_JSON_REVIEW',inspect(as_json([{},[],True,False,None,'a\"bc',1.5]))['issues'])
            for bad in [b'[1,2,]',b'{"abc":12',b'{"x":04}',b'{"s":"\\q"}']:
                self.assertEqual(inspect(bad)['status'],'ERROR')
        with patch('bronzeqa.inspect_file.MAX_EXPANDED',4):
            self.assertIn('RESOURCE_LIMIT_REVIEW',inspect(gzip.compress(b'{"k":33}'),'TWSE','gzip')['issues'])

    def test_tdcc_negative_adjustment(self):
        data='''<table><tr><th>序</th><th>持股分級</th><th>人數</th><th>股數</th><th>比例</th></tr>
        <tr><td>1</td><td>1-10</td><td>2</td><td>70</td><td>101</td></tr>
        <tr><td>2</td><td>差異數調整</td><td></td><td>-1</td><td>-1</td></tr>
        <tr><td>3</td><td>合 計</td><td>2</td><td>69</td><td>100</td></tr></table>'''
        good=inspect(data.encode(),'TDCC')
        self.assertNotIn('TDCC_TOTAL_CONFLICT',good['issues'])
        self.assertIn('TDCC_SIGNED_ADJUSTMENT_REVIEW',good['issues'])
        self.assertIn('TDCC_TOTAL_CONFLICT',inspect(data.replace('69','71').encode(),'TDCC')['issues'])

    def test_ndc_not_a_native_workbook(self):
        d=as_json(dict(month='2025-06',representation='EXTRACTED_NATIVE_CELL_TEXT',tables=[]))
        self.assertIn('NDC_NATIVE_ATTACHMENT_REQUIRED',inspect(d,'NDC')['issues'])

    def test_mops_publish_date_not_period(self):
        p='公司114年06月份 出表日 114/07/09<table><tr><td>公司代號</td><td>營收</td></tr></table>'
        r=inspect(p.encode('cp950'),'MOPS')
        self.assertNotIn('FOLDER_PERIOD_MISMATCH',r['issues'])
        self.assertIn('MOPS_ANNOUNCEMENT_TIME_UNVERIFIED',r['issues'])

    def test_taifex_dual_header(self):
        p=('組合式序號,日期,契約數,交易時段\n組合式序號,子序號,契約,到期月份,履約價格,買/賣權,成交價格,成交數量\n'
           'C1,2025/06/10,1,一般,\nC1,1,TX,202506,-,-,10000,5,\n')
        r=inspect(p.encode(),'TAIFEX')
        self.assertEqual(r['status'],'PASS')
        self.assertIn('TAIFEX_DETAIL_COUNT',inspect(p.replace('1,一般','2,一般').encode(),'TAIFEX')['issues'])
        self.assertIn('TAIFEX_ORPHAN_DETAIL',inspect(p.replace('C1,1,TX','C2,1,TX').encode(),'TAIFEX')['issues'])

    def test_csv_quoted_newline_logical_record(self):
        self.assertEqual(inspect(b'a,b\n1,"two\nfields"\n','TAIFEX')['records'],1)
        self.assertEqual(inspect(b'a,b\n1,"truncated','TAIFEX')['status'],'ERROR')
