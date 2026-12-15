"""Synthetic receipts. No GitHub, Drive or network access."""
from unittest import TestCase
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from bronzeqa import repair_official as ro
from bronzeqa.inventory import Stop, sha
from bronzeqa.public import PublicUnavailable
from bronzeqa_tests.test_market import DAY, official
from bronzeqa_tests.test_history import twse


class TestRetry(TestCase):
    def setUp(self):
        self.g = dict(key='TWSE_2000-06_1234', tier='A2', market='TWSE', stock_id='1234',
                      dates=['2000-06-01','2000-06-03'], priority_dates=['2000-06-03'], month='2000-06')
        self.ids = {('TWSE','1234',d) for d in self.g['dates']}
        self.day = dict(market='TWSE', date=DAY, key='TWSE_'+DAY,
                        url=ro.refetch._build('TWSE', 'prices_indices', DAY), basis='PRIOR_OFFICIAL_POSITIVE',
                        status='HOLD', issues=['EXHAUSTED'], admissible=False)
        self.history = dict(key=self.g['key'], tier='A2', original_dates=self.g['dates'],
                            pending_dates=self.g['dates'], covered_dates=[], prior_refs={}, utc='clock',
                            status='HOLD', issues=['EXHAUSTED'], admissible=False, identity_verified=False)
        p = patch.multiple(ro, _days={('TWSE',DAY):self.day['basis']},
                           _groups={self.g['key']:self.g}, _identity=frozenset())
        p.start()
        self.addCleanup(p.stop)

    def blocked(self, kind, row):
        get = Mock()
        self.assertFalse(ro.can_retry(kind,row))
        detail, raw = ro.official_retry(kind,row,get)
        self.assertFalse(raw)
        self.assertEqual(detail['status'],'REVIEW')
        get.assert_not_called()

    def test_requires_calendar_and_identity_proofs(self):
        self.blocked('history', self.history)
        with patch.object(ro, '_identity', set(list(self.ids)[:1])):
            self.blocked('history', self.history)
        with patch.object(ro, '_days', {}):
            self.blocked('daily', self.day)
        with self.assertRaises(Stop):
            ro.bind_official(b'wrong',b'wrong')
        self.blocked('daily', self.day)

    def test_denies_ambiguous_access_blocked_saved_and_data_absent(self):
        for kind, row in [('daily', self.day), ('history', self.history)]:
            for reason in ('ACCESS_PAUSED','CIRCUIT_OPEN','RETRY_LATER','403','429',
                           'captcha','TPEX_STATUS','NO_DAILY_ROW','NO_POSITIVE_CLOSE','HTTP_REVIEW'):
                self.blocked(kind,dict(row,issues=[reason]))
            for delta in [dict(attachment='existing'),dict(sha256='old'),dict(status='ERROR'),
                          dict(status='CANDIDATE'),dict(admissible=True),dict(issues=['EXHAUSTED','403'])]:
                self.blocked(kind,dict(row,**delta))
        self.blocked('daily',dict(self.day,url=self.day['url']+'&stock=1'))
        self.blocked('daily',dict(self.day,basis='FM_FULL_AND_OTHER_MARKET'))
        self.blocked('daily',dict(self.day,market=[]))

    def test_daily_verified_candidate(self):
        get = Mock(return_value=official())
        self.assertTrue(ro.can_retry('daily', self.day))
        detail, raw = ro.official_retry('daily', self.day, get)
        get.assert_called_once_with(self.day['url'])
        self.assertEqual(detail['status'],'CANDIDATE')
        self.assertEqual(detail['sha256'],sha(raw))
        self.assertFalse(detail['admissible'] or detail['activated'])
        self.assertEqual(detail['validation']['positive_rows'],1)

    def test_history_only_bound_future_proof(self):
        with patch.object(ro, '_identity', self.ids):
            self.blocked('history',dict(self.history,identity_verified=True))
            self.blocked('history',dict(self.history,prior_refs={'2000-06-01':'ref'}))
            self.blocked('history',dict(self.history,pending_dates=['2000-06-03']))
            self.assertTrue(ro.can_retry('history',self.history))
            get = Mock(return_value=twse())
            detail, raw = ro.official_retry('history',self.history,get)
            url=ro.history.url_for(self.g)
            get.assert_called_once_with(url,exact=url)
            self.assertEqual(detail['status'],'CANDIDATE')
            self.assertEqual(raw,twse())
            self.assertFalse(detail['admissible'])

    def test_errors_redacted_and_no_inner_retries(self):
        for exc in (PublicUnavailable('private'),TimeoutError('private'),
                    HTTPError('private',429,'private',{},None)):
            get = Mock(side_effect=exc)
            detail, raw = ro.official_retry('daily',self.day,get)
            self.assertNotIn('private',repr(detail))
            self.assertFalse(raw)
            if isinstance(exc, HTTPError):
                self.assertEqual(detail['reason'],'ACCESS_PAUSED')
            get.assert_called_once()
        with self.assertRaises(Stop):
            ro.official_retry('daily',self.day, Mock(side_effect=Stop('GUARD')))

    def test_empty_invalid_html_and_wrong_day(self):
        for blob in (b'',b'<html>captcha</html>',b'{}',official().replace(DAY.encode(),b'2024-02-07')):
            detail, raw = ro.official_retry('daily',self.day,Mock(return_value=blob))
            self.assertFalse(raw)
            self.assertEqual(detail['status'],'REVIEW')
