"""Anonymous, in-memory tests only. No credentials or live roots required."""
import gzip
import json
import re
import unittest
from unittest.mock import patch

import audit41
import eligibility
import inventory
import migration
import transfer
from drive import DriveError, FOLDER
from journal import Hold, encode, sha


def folder(fid, name, parent):
    return dict(id=fid, name=name, parents=[parent], mimeType=FOLDER,
                capabilities={'canListChildren': True})


def binary(fid, name, parent, digest='a'*64):
    return dict(id=fid, name=name, parents=[parent], mimeType='application/octet-stream',
                version='2', size='20', modifiedTime='today', sha256Checksum=digest)


class Journal:
    def __init__(self):
        self.cp = dict(revision=3, source_root_id='src', target_root_id='dst',
                       source_snapshot_manifest={'sha256': sha(encode(['manifest']))},
                       total_eligible_original_files=1)
        self.r = dict(scans=dict(source=dict(done=True, parts=['manifest']),
                                 source_final=dict(done=True), target_final=dict(done=True)),
                      audit=dict(counts={'missing': 7}),
                      selection=dict(rule=eligibility.RULE, sha256='qualified'),
                      scope=dict(lanes={'FinMind_Backer': 1}, bytes=20), repair41=dict(round='round', plan_hash='plan'),
                      ledger_pages=[], ledger_tail=['tail'], pilots=[], last_receipt='tail')
        self.info = dict(run_id=1, sha='implementation')
        self.d, self.data, self.calls = self, {}, []
        self.pages = {
            'src': [folder('sy', '1981', 'src')],
            'sy': [folder('sm', 'FinMind_Backer', 'sy')],
            'sm': [binary('a', 'a.gz', 'sm')],
            'dst': [folder('dy', '1981', 'dst'), folder('skip', '00_Shared_Data', 'dst'),
                    folder('skip2', '01_GitHub', 'dst')],
            'dy': [folder('dm', 'FinMind_Backer', 'dy')],
            'dm': [binary('b', 'a.gz', 'dm')]}
        self.interrupt, self.expire = False, False
        self.reset_scope()

    def reset_scope(self):
        source = inventory._row(self.pages['sm'][0], '1981/FinMind_Backer', False)
        self.source = [inventory._row(self.pages['src'][0], '', False),
                       inventory._row(self.pages['sy'][0], '1981', False), source]
        eligibility.qualify(self.source)
        receipt = transfer.make_intent(source, 'dm')
        self.pages['dm'][0]['appProperties'] = dict(r3op=receipt['op'])
        receipt.update(target_id='b', target=self.pages['dm'][0], grade='SHA256_SIZE',
                       reused=False, state='VERIFIED')
        self.latest = {'a': receipt}
        self.count()

    def count(self):
        self.r['counts'], self.r['by_lane'] = migration.summary(self.latest, 1)

    def page(self, q, token=None):
        ids = re.findall(r"'([^']+)' in parents", q)
        self.calls.append((ids, token))
        if ids == ['src']:
            if token and self.expire:
                self.expire, self.interrupt = False, False
                raise DriveError(400, 'invalidPageToken')
            if self.interrupt:
                return ([], None) if token else (self.pages['src'], 'resume')
        return [row for key in ids for row in self.pages[key]], None

    def blob(self, label, obj):
        body = gzip.compress(encode(obj), mtime=0)
        key = str(len(self.data))
        self.data[key] = body
        return dict(id=key, sha256=sha(body), bytes=len(body))

    def load(self, ref):
        data = self.data[ref['id']]
        if sha(data) != ref['sha256']:
            raise Hold('hash')
        return json.loads(gzip.decompress(data))

    def persist41(self, status):
        assert status == 'AUDITING'
        self.cp['revision'] += 1

    def head(self):
        return sha(encode([self.r[k] for k in ('ledger_pages', 'ledger_tail', 'pilots', 'last_receipt')]))

    def run(self, stop=lambda: False):
        return audit41.audit(self, self.source, self.latest, 'plan', self.head(), stop)

    def proof(self):
        return audit41.validate_audit(self, 'plan', self.head())

    @property
    def audit(self):
        return self.r['repair41']['audit']


@patch.object(audit41, 'EXPECTED', (1, 20, 1))
class AuditTest(unittest.TestCase):
    def setUp(self):
        pin = patch.object(audit41.plan41, 'SCOPE', sha(encode(['manifest'])))
        pin.start()
        self.addCleanup(pin.stop)

    def test_resume_new_runner_in_middle_of_page_and_noop(self):
        j = Journal()
        j.interrupt = True
        self.assertEqual(j.run(lambda: len(j.calls) == 1), 'CONTINUE')
        generation = j.audit['generation']
        self.assertFalse(j.audit['scans']['source_final']['done'])
        self.assertEqual(j.load(j.audit['superseded'])['audit'], j.r['audit'])
        with self.assertRaises(Hold):
            j.proof()
        j.r = json.loads(encode(j.r))
        j.info = dict(j.info, run_id=2)
        self.assertEqual(j.run(), 'RECONCILED')
        self.assertEqual(j.calls[1], (['src'], 'resume'))
        self.assertEqual(j.audit['generation'], generation)
        before = (len(j.calls), len(j.data), j.cp['revision'])
        self.assertEqual(j.run(), 'RECONCILED')
        self.assertEqual(before, (len(j.calls), len(j.data), j.cp['revision']))

    def test_expired_partial_query_restarts_without_duplicates(self):
        j = Journal()
        j.interrupt = j.expire = True
        self.assertEqual(j.run(lambda: len(j.calls) == 1), 'CONTINUE')
        self.assertEqual(j.run(), 'RECONCILED')
        self.assertEqual(j.audit['counts']['duplicates'], 0)
        self.assertEqual(j.audit['scans']['source_final']['objects'], 3)

    def test_new_head_supersedes_both_done_scans(self):
        j = Journal()
        self.assertEqual(j.run(), 'RECONCILED')
        generation = j.audit['generation']
        old_head = j.head()
        j.r['ledger_tail'].append('new receipt')
        with self.assertRaises(Hold):
            audit41.validate_audit(j, 'plan', old_head)
        j.pages['dm'].clear()
        self.assertEqual(j.run(), 'PARTIAL_HOLD')
        self.assertNotEqual(generation, j.audit['generation'])
        self.assertEqual(j.load(j.audit['superseded'])['generation'], generation)
        self.assertEqual(j.audit['counts']['missing'], 1)
        self.assertEqual(j.proof(), 'PARTIAL_HOLD')
        self.assertEqual(j.calls.count((['src'], None)), 2)
        self.assertEqual(j.calls.count((['dst'], None)), 2)

    def test_legacy_unknown_keeps_partial_proof(self):
        j = Journal()
        j.latest['a'].update(state='COPY_RESULT_UNKNOWN', target_id=None)
        j.count()
        j.pages['dm'] = []
        self.assertEqual(j.run(), 'PARTIAL_HOLD')
        self.assertEqual(j.audit['totals']['unknown'], 1)
        self.assertEqual(j.audit['counts']['missing'], 1)
        self.assertEqual(j.proof(), 'PARTIAL_HOLD')

    def test_native_source_and_delta(self):
        j = Journal()
        name = ('f' * 64) + '_' + ('a' * 64) + '.raw'
        j.pages['sm'][0]['name'] = j.pages['dm'][0]['name'] = name
        j.reset_scope()
        j.pages['sm'].append(binary('next', 'arrival.zip', 'sm'))
        self.assertEqual(j.run(), 'RECONCILED')
        self.assertEqual(j.audit['counts']['delta'], 1)
        self.assertEqual(j.audit['totals']['verified'], 1)
        self.assertEqual(j.proof(), 'RECONCILED')

    def test_discrepancies_and_parent_filter(self):
        j = Journal()
        j.pages['sm'][0]['version'] = '3'
        j.pages['dm'][0]['appProperties'] = {}
        j.pages['dm'].extend([binary('c', 'other.zip', 'dm'), binary('d', 'other.zip', 'dm')])
        self.assertEqual(j.run(), 'PARTIAL_HOLD')
        for key in ('conflicts', 'source_changed', 'duplicates', 'extra'):
            self.assertTrue(j.audit['counts'][key])
        j = Journal()
        j.pages['dm'][0]['parents'] = ['wrong']
        with self.assertRaises(Hold):
            j.run()

    def test_multi_parent_pages_preserve_folder_ancestry(self):
        j = Journal()
        j.pages['src'].append(folder('sx', '1982', 'src'))
        j.pages['sx'] = [binary('arrival', 'later.gz', 'sx')]
        self.assertEqual(j.run(), 'RECONCILED')
        self.assertIn((['sx', 'sy'], None), j.calls)
        observed = audit41._load_side(j, j.audit, 'source_final')
        added = next(r for r in observed if r['id'] == 'arrival')
        self.assertEqual(added['path'], '1982/later.gz')

    def test_cross_generation_and_tampered_cursor_rejected(self):
        j = Journal()
        self.assertEqual(j.run(), 'RECONCILED')
        prior = j.audit['scans']['source_final']
        j.r['ledger_tail'].append('more')
        self.assertEqual(j.run(lambda: True), 'CONTINUE')
        j.audit['scans']['source_final'] = prior
        with self.assertRaises(Hold):
            j.run()
        j = Journal()
        j.interrupt = True
        self.assertEqual(j.run(lambda: len(j.calls) == 1), 'CONTINUE')
        j.audit['scans']['source_final']['pages'] = 20
        with self.assertRaises(Hold):
            j.run()

    def test_stream_grade_and_pilot_compatibility(self):
        j = Journal()
        j.pages['dm'][0].pop('sha256Checksum')
        proof = dict(j.pages['dm'][0], streamSha256='a'*64)
        j.latest['a'].update(grade='STREAM_SHA256_SIZE', target=proof)
        self.assertEqual(j.run(), 'RECONCILED')
        j = Journal()
        j.pages['dm'][0].pop('appProperties')
        j.latest['a'].update(pilot=True, quality='INHERIT_IF_PROVEN_ELSE_UNKNOWN')
        with self.assertRaises(Hold):
            j.run()
        j.r['pilots'].append(j.latest['a'])
        self.assertEqual(j.run(), 'RECONCILED')

    def test_bad_proof_and_scope_fail_closed(self):
        j = Journal()
        self.assertEqual(j.run(), 'RECONCILED')
        ref = j.audit['scans']['target_final']['parts'][0]
        body = j.data.pop(ref['id'])
        with self.assertRaises(Hold):
            j.proof()
        j.data[ref['id']] = body
        j.audit['counts']['missing'] = 1
        with self.assertRaises(Hold):
            j.proof()
        j = Journal()
        j.r['scope']['bytes'] += 2
        with self.assertRaises(Hold):
            j.run()
        self.assertFalse(j.data)
