from pathlib import Path
import csv
import gzip
import io
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from bronzeqa import coverage
from bronzeqa.inventory import Stop

DT = '2000-01-08'  # Saturday preserved when the exchange calendar says so.


def rec(fid, source='TWSE', **kw):
    r = dict(source=source, scope='frozen', file_id=fid, folder_period=DT[:7],
             status='PASS', market_days=[DT], records=1, issues=[])
    if source == coverage.FM:
        r.update(dataset='TaiwanStockPrice',
                 relative_path=f'TaiwanStockPrice__MARKET_DAY__{DT}__{DT}__fake.json.gz')
    r.update(kw)
    return r


def fixture():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        for y in range(2000,2005):
            z.writestr(f'parsed/{y}/calendar_check.csv',
                       f'date,market\n{y}-01-08,TWSE\n{y}-01-08,TPEx\n')
        z.writestr('final_daily/daily_final.csv', f'date,market,P\n{DT},TPEx,12\n')
    return buf.getvalue()


class CoverageTest(unittest.TestCase):
    def run_case(self, records):
        buf = fixture()
        with patch.object(coverage,'PIN',{'round2':coverage.sha(buf)}), \
             patch.object(coverage,'ERA',{y:1 for y in range(2000,2005)}), \
             tempfile.TemporaryDirectory() as d:
            data = coverage.assess(iter(records),buf,Path(d))
            rows = {}
            for name, h in data['output_sha256'].items():
                p = Path(d) / name
                self.assertEqual(coverage.sha(p.read_bytes()),h)
                with gzip.open(p,'rt',encoding='utf-8-sig') as fp:
                    rows[name] = list(csv.DictReader(fp))
            self.assertFalse(data['release_authorized'])
            self.assertIsNone(data['true_missing_rate'])
            return data, rows

    def test_corrupt_control(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(Stop):
                coverage.assess([],b'not the control',Path(d))

    def test_missing_both_not_universe(self):
        data, rows = self.run_case([])
        self.assertEqual(data['reference_market_days'],12)
        self.assertEqual(data['calendar_market_days_without_round2_summary'],9)
        self.assertEqual(data['date_stream_states']['BOTH_DAY_STREAMS_UNVERIFIED'],12)
        self.assertEqual(len(rows['coverage_months.csv.gz']),7*324)
        self.assertEqual(len(rows['coverage_finmind.csv.gz']),70)

    def test_not_an_official_file(self):
        data, _ = self.run_case([rec('m',source='MOPS'),rec('fm',source=coverage.FM)])
        self.assertEqual(data['date_stream_states']['OFFICIAL_DAY_UNVERIFIED'],2)
        self.assertEqual(data['sources']['MOPS']['empty_month_candidates'],323)
        self.assertEqual(data['backer_dataset_labels_observed'],1)

    def test_partial_evidence(self):
        data, _ = self.run_case([rec('m'),rec('fm',source=coverage.FM),
                                 rec('held',source='TPEx',status='REVIEW',issues=['BAD_UNIT'])])
        self.assertEqual(data['date_stream_states']['BOTH_STREAMS_OBSERVED'],1)
        self.assertEqual(data['date_stream_states']['OFFICIAL_DAY_UNVERIFIED'],1)
        self.assertEqual(data['risk_flags']['ISSUE_UNIT'],1)

    def test_no_adj_or_entity_as_complete(self):
        data, _ = self.run_case([rec('t'),rec('f1',source=coverage.FM,
                                 relative_path='TaiwanStockPrice__ENTITY_RANGE__fake'),
                                 rec('f2',source=coverage.FM,dataset='TaiwanStockPriceAdj')])
        self.assertEqual(data['date_stream_states']['FULL_PROVIDER_DAY_UNVERIFIED'],1)

    def test_duplicate_and_monthless(self):
        data, _ = self.run_case([rec('x'),rec('x'),rec('f','TAIFEX',folder_period='2026/_ANNUAL')])
        self.assertEqual(data['risk_flags']['DUPLICATE_OR_UNBOUND_ID'],1)
        self.assertEqual(data['sources']['TAIFEX']['non_month_folder'],1)
        self.assertEqual(data['sources']['TAIFEX']['empty_month_candidates'],324)
