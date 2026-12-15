"""Synthetic, offline tests for immutable manifest corrections."""
import copy
import io
import json
import unittest
import zipfile

from bronzeqa.inventory import sha
from bronzeqa.repair_zip import repair_zip
from bronzeqa.inspect_file import inspect_blob


def _bytes(obj):
    return json.dumps(obj, ensure_ascii=False, indent=2).encode()


def _fixture(change=None, modify_manifest=None, modify_raw=None, extra=False):
    report = {
        'stat':'OK', 'date':'20020703',
        'tables':[
            {'title':'091年07月03日 信用交易統計',
             'fields':'項目 買進 賣出 現金(券)償還 前日餘額 今日餘額'.split(),
             'data':[['融資(交易單位)','16','12','4','100','100'],
                     ['融券(交易單位)','20','35','3','150','162'],
                     ['融資金額(仟元)','55','25','12','310','328']]},
            {'title':'091年07月03日 融資融券彙總 (全部)',
             'fields':('代號 名稱 買進 賣出 現金償還 前日餘額 今日餘額 次一營業日限額 '
                       '買進 賣出 現券償還 前日餘額 今日餘額 次一營業日限額 資券互抵 註記').split(),
             'groups':[{'title':k,'span':v} for k,v in [
                 ('股票',2),('融資',6),('融券',6),('',1),('',1)]],
             'data':[['1234','合成','16','12','4','100','100','2,000','20','35','3','150','162','2,000','2',' ']]}
        ]}
    name = '1'*24+'.raw'
    unit = dict(source='TWSE', category='margin', period='2002-07-03',month='2002-07',
                url='https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date=20020703&response=json&selectType=ALL',
                unit_id='1'*24,file=name,bytes=33,rows=4,codes_found=['1234'],
                status='SAVED_BASIC_VERIFIED',numeric_verified=False,pit_verified=False)
    if change:
        change(unit,report)
    raw = _bytes(report)
    if modify_raw:
        raw = modify_raw(raw)
    unit.setdefault('sha256',sha(raw))
    manifest = _bytes(dict(units=[unit],numeric_verified=False,pit_verified=False))
    if modify_manifest:
        manifest = modify_manifest(manifest)
    entries = [(name, raw),('manifest.json',manifest)]
    if extra:
        entries.append(('surprise',b'extra'))
    result = io.BytesIO()
    with zipfile.ZipFile(result,'w',zipfile.ZIP_DEFLATED) as z:
        for n,content in entries:
            z.writestr(zipfile.ZipInfo(n), content, compress_type=zipfile.ZIP_DEFLATED)
    original = result.getvalue()
    meta = dict(source='TWSE', relative_path='2002/TWSE/2002-07/fixture.zip',
                stored_sha256=sha(original),stored_bytes=str(len(original)),
                archive_kind='zip',file_id='synthetic',folder_period='2002-07',
                one_level_expanded_bytes=str(sum(len(v) for n,v in entries)),
                zip_members=[dict(member_index=str(i),member_name=n,bytes=str(len(v)),sha256=sha(v))
                             for i,(n,v) in enumerate(entries)])
    return original,meta


class TestReceiptRepair(unittest.TestCase):
    def no_output(self, *args):
        result,b = repair_zip(*args)
        self.assertEqual(result['status'],'REVIEW')
        self.assertRegex(result['reason'],r'^[A-Z0-9_]+$')
        self.assertEqual(b,b'')

    def test_deterministic_byte_only_version(self):
        blob,x = _fixture()
        before = copy.deepcopy(x)
        info,b = repair_zip(blob,x)
        self.assertEqual(info['status'],'CORRECTED')
        self.assertEqual(info['reason'],'ZIP_MANIFEST_BYTES_ONLY')
        self.assertEqual((info,b),repair_zip(blob,x))
        self.assertEqual(x,before)
        self.assertNotEqual(blob,b)
        self.assertFalse(info['admissible'] or info['activated'] or info['original_modified'])
        self.assertEqual(info['stored_sha256'],sha(b))
        self.assertEqual(info['original_sha256'],sha(blob))
        with zipfile.ZipFile(io.BytesIO(blob)) as z, zipfile.ZipFile(io.BytesIO(b)) as fixed:
            self.assertIsNone(fixed.testzip())
            self.assertEqual(z.namelist(),fixed.namelist())
            source = z.read(z.namelist()[0])
            self.assertEqual(source,fixed.read(fixed.namelist()[0]))
            self.assertEqual(info['payload_sha256'],sha(source))
            self.assertEqual(z.read('manifest.json').replace(b'"bytes": 33',b'"bytes": '+str(len(source)).encode()),
                             fixed.read('manifest.json'))
        revised = {**x,**info}
        self.assertEqual(inspect_blob(b,revised)['status'],'PASS')
        self.no_output(b,revised)

    def test_original_digest_size_scope_and_member_binding(self):
        blob,x = _fixture()
        for field,value in [('stored_bytes',5), ('stored_sha256','0'*64), ('folder_period','2002-10'),
                            ('scope','delta'), ('source','TPEx'), ('file_id',''), ('pre',['PATH_CHANGED']),
                            ('one_level_expanded_bytes',0),('relative_path','2002/TWSE/2002-01/wrong.zip')]:
            with self.subTest(field=field):
                self.no_output(blob,dict(x,**{field:value}))
        for field,value in [('bytes',52),('member_name','wrong.raw'),('member_index',1),('sha256','0'*64)]:
            y = copy.deepcopy(x)
            y['zip_members'][0][field] = value
            self.no_output(blob,y)
        self.no_output(blob[:-2],x)
        self.no_output(*_fixture(extra=True))

    def test_stale_bytes_not_sole_defect(self):
        for key,value in [('url','https://invalid.example'), ('final_url','https://invalid.example'),
                          ('period','2002-07-04'), ('source','MOPS'), ('method','POST'),
                          ('rows',5),('unit_id','x'),('codes_found',['0001']),('category','prices_indices'),
                          ('sha256','0'*64),('bytes',True),('bytes',-1),('status','not valid')]:
            with self.subTest(field=key):
                self.no_output(*_fixture(lambda u,d:u.update({key:value})))

    def test_duplicate_json_and_forged_payload_shape(self):
        self.no_output(*_fixture(modify_manifest=lambda m:m.replace(b'"bytes":',b'"bytes": 1, "bytes":')))
        self.no_output(*_fixture(modify_raw=lambda m:m.replace(b'"stat":',b'"stat": "OK", "stat":')))
        self.no_output(*_fixture(lambda u,d:d.update(date='20020702')))
        self.no_output(*_fixture(lambda u,d:d.update(stat='ERROR')))
        self.no_output(*_fixture(lambda u,d:d['tables'][1]['data'][0].pop()))
        self.no_output(*_fixture(lambda u,d:d['tables'][1]['fields'].__setitem__(0,'wrong key')))
        self.no_output(*_fixture(lambda u,d:d['tables'][1].update(totalCount=3)))
        self.no_output(*_fixture(lambda u,d:d['tables'][0].update(title='091年07月04日 信用交易統計')))

    def test_balance_and_duplicate_key(self):
        def duplicate(u,d):
            detail = d['tables'][1]['data']
            detail.append(detail[0][:])
            u['rows'] += 1
        self.no_output(*_fixture(duplicate))
        self.no_output(*_fixture(lambda u,d:d['tables'][1]['data'][0].__setitem__(2,'17')))
        self.no_output(*_fixture(lambda u,d:d['tables'][0]['data'][1].__setitem__(5,'161')))
        self.no_output(*_fixture(lambda u,d:d['tables'][1]['data'][0].__setitem__(8,'N/A')))
