import json
import unittest
from datetime import datetime,timezone
from bronze_auto import performance as perf, scheduler as sch
from bronze_auto.operations import apply_controls
from bronze_auto.policy import source_account


class Performance(unittest.TestCase):
    def test_queue_controls(self):
        for lane in sch.LANES:
            window,kind=lane.split('_')
            rows={k:dict(task=dict(window=window,provider=p,work_kind=kind),
                       phase=kind,status='CAPTURED' if kind=='acceptance' else 'PENDING')
                  for k,p in [('one','TWSE'),('two','TPEx')]}
            def pick(**controls):
                return sch.select(['one','one','two'],rows,datetime.now(timezone.utc),{},
                    sch.weights(),source_account,{},dict(TWSE=2,TPEx=2),limit=8,
                    acceptance=kind=='acceptance',options={lane:controls})
            with self.subTest(lane=lane):
                self.assertEqual(pick(enabled=False),[])
                self.assertEqual(pick(max_inflight=1),['one'])
                self.assertEqual(pick(),['one','two'])
                for bad in [dict(weight=0),dict(enabled=1),dict(max_inflight=17),dict(url='bad')]:
                    with self.assertRaises(ValueError):
                        apply_controls({},dict(lanes={lane:bad}))

    def test_activity_not_an_imputation(self):
        r=dict(open=0,max=0,min=0,close=0,Trading_Volume=0,Trading_money=0,Trading_turnover=0)
        q=perf.classify_prices(json.dumps(dict(data=[r,dict(r,Trading_Volume=1),
            dict(r,open=1,max=1,min=1,close=2),None])).encode())
        self.assertFalse(q['accepted'])
        self.assertEqual(q['counts'],dict(ZERO_ACTIVITY_PRICE_REVIEW=1,ACTIVE_PRICE_REVIEW=1,
            OHLC_SESSION_REVIEW=1,SHAPE_REVIEW=1))

    def test_push_never_bootstraps(self):
        from unittest.mock import patch
        from bronze_auto.runtime import production_tick
        with patch.dict('os.environ',GITHUB_EVENT_NAME='push'):
            self.assertEqual(production_tick({},240,1)['source_requests'],0)
