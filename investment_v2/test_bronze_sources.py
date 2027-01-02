"""Offline tests with real fenced Book slots, immutable bytes, no network."""
import copy
import datetime as dt
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from bronze_auto.controller import task_identity
from bronze_auto.journal import LocalStore, StaleWriter
from bronze_auto.policy import new_attempt_state
from bronze_auto.runtime import FOLDER
from . import bronze_sources as bs, official
from .ledger import Book, checked, put, reserve
from .test_reference import sample


class BronzeSourceTest(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        stores = {p: LocalStore(Path(td.name) / p, p) for p in ('bronze', 'ledger', 'legacy')}
        self.ctx = SimpleNamespace(**stores, cp={'tasks': {}},
            read=lambda ref: checked(stores[ref['parent']], ref),
            native=lambda t, d: stores['bronze'])
        self.b = Book(self.ctx.ledger, 'test', 1, 'commit', 'bronze_audit')
        self.end = time.monotonic() + 500
        s = self.b.state
        s.update(bronze_audit={})
        qtask, resp, _ = sample('TPEx')
        q = task_identity(qtask)
        body = resp.pop('body')
        resp['observed_at'] = '2027-01-01T01:15:00+00:00'
        ref = put(self.ctx.ledger, reserve(self.ctx.ledger, 'independent', body), body)
        s['publish_references'] = {q: dict(ref=ref, info=resp)}
        s['jobs'][q] = dict(task=qtask, provider='TPEx', dataset='prices', requested=qtask['period'],
                            bronze={'status': 'ACCEPTED'})
        tasks, _ = official.plan('2026-12-21', dt.datetime(2026, 12, 21, 22))
        t = next(z for z in tasks if (z['provider'], z['dataset']) == ('TPEx', 'prices'))
        self.k = k = task_identity(t)
        self.answer = dict(resp, request_url=t['request_url'], body=body.replace(b'20261217', b'20261221'))
        s['jobs'][k] = dict(task=t, provider='TPEx', dataset='prices', requested=t['period'],
                            status='RETRY', prior_http=525,
                            error=dict(stage='FETCH', level='L1', reason='READ_OR_FETCH_TimeoutError'))
        s['jobs']['witness'] = dict(provider='TPEx', dataset='valuation', status='PARTIAL_CANDIDATE',
            requested=t['period'], bronze=dict(status='ACCEPTED', period=t['period'],
                                               meta=dict(readback_verified=True)))
        s['jobs'][q]['status'] = 'PARTIAL_CANDIDATE'
        s['attempts'][k] = dict(new_attempt_state(), generation=1, incident_download=2,
            lifetime_download=2, cycle_start_download=1, incident_repair=2, lifetime_repair=2,
            cycle_start_repair=2, recovery_evidence=[dict(kind='SOURCE_RECOVERED',
            independently_verified=True, verified_key=q, observed_at=resp['observed_at'],
            reference=ref, sha256=ref['sha256'])])
        s['jobs'][k]['error']['attempt'] = copy.deepcopy(s['attempts'][k])
        s['frozen'] = [q, k, 'witness']
        self.ctx.cp['tasks'][k] = dict(status='EXHAUSTED', last_capture_failed=True,
            active_attempt_kind='SOURCE_READ', response=dict(status=525, observed_at='2026-12-21T11:00:00Z'))
        p = patch.object(bs.HttpClient, 'request', return_value=self.answer)
        self.net = p.start()
        self.addCleanup(p.stop)

    def step(self, inventory=()):
        result = bs.run(self.ctx, self.b, iter(inventory), self.end)
        self.b.commit('BRONZE_TEST_STOP')
        return result

    def restart(self):
        seq = self.b.epoch + 1
        self.b = Book(self.ctx.ledger, 'run' + str(seq), seq, 'next', 'bronze_audit')

    def test_readback_and_restart_no_redownload(self):
        before = copy.deepcopy(self.b.state['jobs'])
        view = self.step()
        self.assertEqual(view['new'], 1, view['tasks'][self.k])
        receipt = view['accepted'][self.k]
        self.assertEqual(receipt['period'], '2026-12-21')
        self.assertEqual(self.ctx.read(receipt['ref']), self.answer['body'])
        self.assertTrue(receipt['acceptance']['meta']['readback_verified'])
        self.assertIsNone(receipt['acceptance']['meta']['financial_coverage'])
        self.assertFalse(view['qualified'])
        self.restart()
        self.assertEqual(self.step()['new'], 1)
        self.assertEqual(self.b.state['jobs'], before)
        self.assertEqual(self.net.call_count, 1)
        self.assertEqual(len(self.ctx.bronze.children()), 1)
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'], 3)
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_repair'], 2)

    def test_timeout_budget_persists_and_exhausts(self):
        self.net.side_effect = TimeoutError('sensitive')
        self.assertEqual(self.step()['retry'], [self.k])
        self.restart()
        self.step()
        self.assertEqual(self.net.call_count, 1)
        self.b.state['bronze_audit']['source_work']['tasks'][self.k]['after'] = 0
        self.assertEqual(self.step()['held'], 1)
        self.restart()
        self.assertFalse(self.step()['retry'])
        self.assertEqual(self.net.call_count, 2)
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'], 4)
        self.assertNotIn('sensitive', str(self.b.state))

    def test_uncertain_write_only_reconciles_reserved_id(self):
        with patch.object(bs, 'put', side_effect=TimeoutError()):
            view = self.step()
        self.assertEqual(view['pending'], [self.k])
        ref = view['tasks'][self.k]['ref']
        self.restart()
        self.assertEqual(self.step()['pending'], [self.k])
        self.assertFalse(self.ctx.bronze.children())
        put(self.ctx.bronze, ref, self.answer['body'])
        self.restart()
        self.assertEqual(self.step()['accepted'][self.k]['ref'], ref)
        self.assertEqual(self.net.call_count, 1)

    def test_missing_reserved_id_bounded_read_only(self):
        with patch.object(bs, 'put', side_effect=TimeoutError()):
            for _ in range(5):
                view = self.step()
                self.restart()
        self.assertEqual(view['pending'], [self.k])
        self.assertEqual(view['tasks'][self.k]['read_checks'], 3)
        self.assertFalse(self.ctx.bronze.children())
        self.assertEqual(self.net.call_count, 1)

    def test_lost_download_attempt_never_reset(self):
        self.b.state['attempts'][self.k]['incident_download'] -= 1
        self.assertEqual(self.step()['held'], 1)
        self.net.assert_not_called()

    def test_ambiguous_access_to_month(self):
        self.b.state['bronze_audit']['restricted'] = [{'parts': ['2026', 'TPEx', '2026-12']}]
        self.assertEqual(self.step()['held'], 1)
        self.net.assert_not_called()

    def test_fetch_intent_after_crash_not_automatically_resent(self):
        self.net.side_effect = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.step()
        self.restart()
        self.assertEqual(self.step()['held'], 1)
        self.assertEqual(self.net.call_count, 1)
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'], 3)

    def test_post_success_lost_reply(self):
        def write_and_timeout(*args):
            put(*args)
            raise TimeoutError()
        with patch.object(bs, 'put', side_effect=write_and_timeout):
            view = self.step()
        self.assertEqual(view['new'], 1)
        self.assertEqual(view['tasks'][self.k]['write_error'], 'TimeoutError')

    def test_provider_pause_and_no_paid_calls(self):
        self.net.return_value = dict(self.answer, status=403)
        for p in ('NDC', 'TAIFEX', 'MOPS', 'FinMind_Backer', 'FinMind_Free'):
            self.b.state['frozen'].append(p)
            self.b.state['jobs'][p] = dict(provider=p, status='DEFERRED', dataset='test',
                requested='2026-12-28', error={'reason': 'HTTP_403'})
        self.assertEqual(self.step()['status_counts'], {'PAUSED': 4})
        self.restart()
        self.assertIn('TPEx', self.step()['paused'])
        self.assertEqual(self.net.call_count, 1)

    def test_full_stock_and_priority_evidence(self):
        def row(day, ds):
            return dict(provider='TPEx', path='2026/TPEx/' + day[:7],
                        name=ds + '__' + day + '--' + day + '__' + 'a' * 24 + '.json', id=day)
        result = self.step([row('2026-12-21', 'prices'), row('2026-12-16', 'institutional'),
                            row('2026-11-02', 'foreign_holdings')])
        self.assertEqual(self.net.call_count, 0)
        self.assertEqual(result['held'], 1)
        findings = result['findings']
        dec = [f for f in findings if f['period'] == '2026-12-16']
        self.assertEqual(len(dec), 16)
        self.assertEqual(sum(len(f['refs']) for f in dec), 1)
        nov = next(f for f in findings if f['period'] == '2026-11-02')
        self.assertEqual(len(nov['refs']), 1)
        self.assertIn('404', nov['reason'])
        self.assertFalse(result['accepted'])

    def test_unclassified_zip_blocks_network(self):
        r = dict(provider='TPEx', path='2026/TPEx/2026-12/unindexed.zip', name='unindexed.zip')
        self.assertEqual(self.step([r])['held'], 1)
        self.net.assert_not_called()

    def test_live_folder_newer_than_inventory(self):
        store = self.ctx.bronze
        put(store, reserve(store, 'prices__2026-12-21--2026-12-21__' + 'a' * 24 + '.json', b'x'), b'x')
        self.assertIn('LIVE_CANDIDATE', self.step()['tasks'][self.k]['reason'])
        self.net.assert_not_called()

    def test_earlier_intent_blocks_get(self):
        self.b.state['native_pending'] = {self.k: {'id': 'unconfirmed'}}
        self.assertEqual(self.step()['held'], 1)
        self.net.assert_not_called()

    def test_no_post_on_rejected_period(self):
        self.net.return_value = dict(self.answer, body=self.answer['body'].replace(b'20261221', b'20261217'))
        self.assertFalse(self.step()['accepted'])
        self.assertFalse(self.ctx.bronze.children())

    def test_canonical_route_and_recovery_proof_required(self):
        self.b.state['jobs'][self.k]['task']['request_url'] += '&invalid=1'
        self.assertEqual(self.step()['held'], 1)
        self.net.assert_not_called()

    def test_no_attempt_on_quota_or_deadline(self):
        self.end = time.monotonic()
        self.assertTrue(self.step()['retry'])
        self.end = time.monotonic() + 500
        self.b.state['quota'] = [['TPEx', time.time(), bs._RATE['TPEx']]]
        self.assertTrue(self.step()['retry'])
        self.net.assert_not_called()
        self.assertEqual(self.b.state['attempts'][self.k]['lifetime_download'], 2)

    def test_fenced_writer_failure_propagates(self):
        with patch.object(self.b, 'commit', side_effect=StaleWriter('FENCE')):
            with self.assertRaises(StaleWriter):
                self.step()
        self.net.assert_not_called()

    def pilot(self):
        day = bs._PILOT_DAY
        task, = bs.SourceRegistry().plan(dict(provider='TPEx', dataset='prices'), day, day)['tasks']
        k = task_identity(task)
        body = self.answer['body'].replace(b'20261221', b'20261216')
        unit = bs.digest(bs.canonical(['TPEx', 'prices', day, task['request_url'], '']))
        src = self.ctx.legacy
        ref = put(src, reserve(src, unit + '-1.bin', body), body)
        row = dict(bytes=len(body), file=ref['id'], folder=src.folder_id, unit=unit,
                   rows=2, sha256=ref['sha256'], attempt=1)
        entry = dict(old=row, prior_state='REVIEW', task=task, first_finished='2026-12-16T23:49:00Z')
        private = dict(ownedByMe=True, shared=False, trashed=False)
        meta = {('pilot', 'TPEx'): dict(private, id=src.folder_id, parents=['pilot'], mimeType=FOLDER),
                (src.folder_id, ref['name']): dict(private, id=ref['id'], parents=[src.folder_id],
                    sha256Checksum=ref['sha256'], size=str(len(body)))}
        self.ctx.d = SimpleNamespace(children=lambda p, n: [meta[p, n]])
        self.b.state['frozen'] = []
        for mock in (patch.object(bs, '_pilot_index', return_value=({k: entry}, 'pilot')),
                     patch.object(bs, '_store', return_value=self.ctx.bronze)):
            mock.start()
            self.addCleanup(mock.stop)
        return k, ref, meta

    def test_restore_isolated_original_and_readback_once(self):
        k, ref, _ = self.pilot()
        result = self.step()
        self.assertEqual(result['restored'], 1)
        self.assertEqual(result['accepted'][k]['period'], bs._PILOT_DAY)
        self.assertEqual(self.ctx.read(ref), self.ctx.read(result['accepted'][k]['ref']))
        self.assertNotEqual(ref['id'], result['accepted'][k]['ref']['id'])
        self.restart()
        self.assertEqual(self.step()['restored'], 1)
        self.assertEqual(len(self.ctx.bronze.children()), 1)
        self.net.assert_not_called()

    def test_same_bytes_elsewhere_prevent_duplicate_restore(self):
        k, ref, _ = self.pilot()
        # The same bytes might already have a different filename, even outside this provider.
        view = self.step([dict(ref, provider='unknown', path='misc/alias.bin')])
        self.assertEqual(view['tasks'][k]['status'], 'HOLD')
        self.assertFalse(self.ctx.bronze.children())
        self.net.assert_not_called()

    def test_pilot_readback_requires_exact_metadata(self):
        k, ref, meta = self.pilot()
        meta[ref['parent'], ref['name']]['sha256Checksum'] = '0' * 64
        self.assertEqual(self.step()['tasks'][k]['reason'], 'PILOT_METADATA_DRIFT')
        self.assertFalse(self.ctx.bronze.children())
        self.net.assert_not_called()

    def test_pilot_lost_reply_resumes_by_id(self):
        k, ref, _ = self.pilot()
        with patch.object(bs, 'put', side_effect=TimeoutError()):
            view = self.step()
        self.assertEqual(view['pending'], [k])
        self.restart()
        target = view['tasks'][k]['ref']
        put(self.ctx.bronze, target, self.ctx.read(ref))
        self.assertEqual(self.step()['accepted'][k]['ref'], target)
        self.assertEqual(len(self.ctx.bronze.children()), 1)
        self.net.assert_not_called()
