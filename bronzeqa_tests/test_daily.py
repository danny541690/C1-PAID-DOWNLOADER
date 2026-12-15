"""Offline daily route and evidence checks, no external requests."""
from unittest import TestCase
from unittest.mock import Mock, patch
from bronzeqa import daily
from bronzeqa.public import PublicUnavailable
from bronzeqa_tests.test_market import DAY, official


def request(market='TWSE', day=DAY):
    return dict(key=market + '_' + day, market=market, date=day, basis='BOTH_CALENDARS')


def record(market, status='PASS', day=DAY, **kw):
    return dict(source=market, status=status, market_days=[day], **kw)


class DailyChecks(TestCase):
    def plan(self, records, cal=None, prior=None):
        with patch.object(daily.coverage, '_calendar', return_value=(cal or {},prior or {})), \
             patch.object(daily, '_today', return_value='2025-02-03'):
            return daily.pending(iter(records), b'')

    def test_history_cutoffs_and_closed_days(self):
        days = [('TWSE','2004-02-10'), ('TWSE','2004-02-11'), ('TPEx','2007-04-20'),
                ('TPEx','2007-04-21'), ('TWSE','2025-02-03'), ('TPEx','2025-02-05')]
        cal = dict.fromkeys(days,'BOTH_CALENDARS')
        self.assertEqual(self.plan([], cal), [request(*days[3]),request(*days[1])])

    def test_review_suppresses_but_never_justifies(self):
        key = ('TWSE', DAY)
        cal = {key:'OBSERVED_SAMPLE_DAY'}
        self.assertFalse(self.plan([],cal,{key:0}))
        self.assertFalse(self.plan([record('TWSE','REVIEW')],cal,{key:1}))
        self.assertEqual(self.plan([record('TWSE','ERROR')],cal,{key:1})[0]['basis'],
                         'PRIOR_OFFICIAL_POSITIVE')
        fm = record('FinMind_Backer', relative_path=f'TaiwanStockPrice__MARKET_DAY__{DAY}__{DAY}__r.json')
        self.assertFalse(self.plan([fm,record('TWSE','REVIEW')]))
        self.assertFalse(self.plan([fm,record('TWSE',issues=['REVIEW'])]))
        self.assertFalse(self.plan([fm]))
        self.assertFalse(self.plan([dict(fm,dataset='TaiwanStockPriceAdj'),record('TWSE')]))
        self.assertFalse(self.plan([dict(fm,relative_path='TaiwanStockPrice__ENTITY_RANGE'),record('TWSE')]))
        result = self.plan([fm,fm,record('TWSE')])
        self.assertEqual(result,[dict(request('TPEx'),basis='FM_FULL_AND_OTHER_MARKET')])
        self.assertFalse(self.plan([fm,record('TWSE'),record('TPEx','REVIEW')]))

    def test_success_quarantine(self):
        for market in ('TWSE','TPEx'):
            net = Mock()
            net.get.return_value = official(venue=market)
            info, raw = daily.probe(request(market),net)
            self.assertEqual(info['status'],'CANDIDATE')
            self.assertFalse(info['admissible'])
            self.assertEqual(raw,net.get.return_value)
            self.assertEqual(info['sha256'],daily.sha(raw))
            self.assertEqual(info['positive_rows'],1)
            net.mark_valid.assert_called_once_with(info['url'])

    def test_bad_content_discarded(self):
        for raw in (b'',b'{}',official(venue='TPEx'),official().replace(DAY.encode(),b'2024-01-11'),
                    official(values=[1,1,1,0,1,1,1])):
            net = Mock()
            net.get.return_value = raw
            info, saved = daily.probe(request(),net)
            self.assertEqual(info['status'],'ERROR')
            self.assertFalse(saved)
            self.assertNotIn('sha256',info)
            net.mark_invalid.assert_not_called()

    def test_html_pause_counter(self):
        net = Mock()
        net.get.return_value = b"<html>unexpected response</html>"
        info, raw = daily.probe(request(), net)
        self.assertFalse(raw)
        net.mark_invalid.assert_called_once_with(info["url"])

    def test_blocked_and_out_of_scope(self):
        net = Mock()
        for bad in (request('TWSE','2000-01-01'),request('MOPS'),dict(request(),key='other')):
            info, raw = daily.probe(bad,net)
            self.assertEqual(info['status'],'HOLD')
            self.assertFalse(raw)
        net.get.assert_not_called()
        net.get.side_effect = PublicUnavailable('sensitive text')
        info, raw = daily.probe(request(),net)
        self.assertEqual(info['issues'],['DAILY_UNAVAILABLE'])
        self.assertFalse(raw)
