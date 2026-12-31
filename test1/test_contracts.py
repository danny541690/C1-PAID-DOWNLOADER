"""Offline regression checks. Only generated fixtures, no credentials."""
import gzip
import hashlib
import io
import json
import unittest
import zipfile

if __package__:
    from .contracts import probe
else:
    from contracts import probe


def market(**updates):
    return json.dumps(dict(dict(stat='OK', date='19990615', fields=['證券代號', '收盤價', '成交股數'],
                                data=[['1', '10', '200']]), **updates), ensure_ascii=False).encode()


def archive(*items):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w', zipfile.ZIP_DEFLATED) as z:
        for filename, data in items:
            z.writestr(filename, data)
    return stream.getvalue()


def run(raw, provider='TWSE', **fields):
    m = dict(id='fixture', name='snapshot', size=str(len(raw)), sha256Checksum=hashlib.sha256(raw).hexdigest(),
             path=['1999', provider, '06', 'snapshot'])
    m.update(fields)
    result = probe(m, raw)
    assert not result['accepted'] and not result['source_verified']
    return result


class TestProbe(unittest.TestCase):
    def test_identity(self):
        self.assertIn('SHA256_MISMATCH', run(market(), sha256Checksum='0'*64)['issues'])
        self.assertIn('SIZE_MISMATCH', run(market(), size=0)['issues'])
        self.assertIn('PATH_BINDING', run(market(), name='other')['issues'])

    def test_period_observation(self):
        x = run(market(date='20010101'))
        self.assertEqual(x['status'], 'REVIEW')
        self.assertEqual(x['dates'], ['2001-01-01'])

    def test_replay_and_archive_equivalence(self):
        b = market()
        expected = run(b)
        self.assertEqual(expected['status'], 'STRUCTURE_ONLY')
        self.assertEqual(expected, run(b))
        for body in [archive(('table.json', b)), gzip.compress(b)]:
            result = run(body)
            self.assertEqual(result['key_content_digest'], expected['key_content_digest'])
            self.assertEqual(result['payload_sha256'], expected['sha256'])
            self.assertNotEqual(result['sha256'], expected['sha256'])

    def test_blind_duplicate(self):
        self.assertIn('DUPLICATE_NATIVE_KEY', run(market(data=[['1', '10', '2']]*2))['issues'])
        self.assertEqual(run(b'{"stat":"OK","stat":"OK"}')['status'], 'HOLD')

    def test_unsafe(self):
        for body in [archive(('../path', market())), archive(('a', b'1'), ('A', b'2')),
                     archive(('a', b'1'), ('b', b'2')), archive(('a', b'x'*300000)),
                     gzip.compress(b'0'*200000), gzip.compress(gzip.compress(market())),
                     archive(('a', market()))[:-3], gzip.compress(market())[:-3]]:
            with self.subTest(n=len(body)):
                self.assertEqual(run(body)['status'], 'HOLD')

    def test_unknown(self):
        self.assertEqual(run(b'<html>403</html>')['status'], 'HOLD')
        self.assertEqual(run(market(), 'other')['status'], 'HOLD')
        self.assertEqual(run(market(), 'XQ_Manual')['status'], 'HOLD')
        self.assertEqual(run(market(date=''))['dates'], [])

    def test_no_vendor_guess(self):
        raw = b'{"status":200,"data":[{"date":"1999-06-15","stock_id":"1","close":10}]}'
        self.assertIn('VENDOR_DATASET_UNPROVEN', run(raw, 'FinMind_Backer')['issues'])

    def test_taifex(self):
        raw = '交易日期,契約,到期月份,交易時段\n1999/06/15,TST,199906,一般\n'.encode()
        self.assertEqual(run(raw, 'TAIFEX')['dataset'], 'fut')
        self.assertEqual(run(raw, 'TAIFEX')['dates'], ['1999-06-15'])


if __name__ == '__main__':
    unittest.main()
