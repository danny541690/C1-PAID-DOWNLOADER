"""No-network repair evidence tests. The fake implements no mutation methods."""
import hashlib
import unittest
from copy import deepcopy

from drive import DriveError, FOLDER
from evidence41 import inspect_case, probe_visible
from journal import encode, sha
from transfer import _op


def obj(key, name, parent, mime=FOLDER):
    return dict(id=key, name=name, parents=[parent], mimeType=mime, ownedByMe=True,
                shared=False, trashed=False, version='2', modifiedTime='then',
                capabilities=dict(canListChildren=True, canAddChildren=True, canCopy=True))


class FakeDrive:
    def __init__(self):
        self.calls = []
        self.items = {}
        self.blobs = {}
        self.lazy = False
        self.cursor = None
        self.failed = False
        for prefix in ('s', 't'):
            self.items[prefix] = obj(prefix, 'root', 'top')
            parent = prefix
            for part in ('2001', 'sample', 'month'):
                key = prefix + part
                self.items[key] = obj(key, part, parent)
                parent = key
        self.source = self.items['src'] = obj('src', 'part.gz', 'smonth', 'application/gzip')
        self.source.update(size='4', sha256Checksum=sha(b'demo'),
                           md5Checksum=hashlib.md5(b'demo').hexdigest())

    def get(self, key):
        self.calls.append(('get', key))
        if key not in self.items:
            raise DriveError(404, 'notFound')
        return deepcopy(self.items[key])

    def page(self, query, token):
        self.calls.append(('page', query))
        if 'appProperties' in query:
            if self.cursor == 'repeat':
                return [], 'again'
            if self.cursor == 'invalid' and not self.failed:
                if token:
                    self.failed = True
                    raise DriveError(400, 'invalid')
                return [], 'expired'
            if self.cursor == 'fail':
                raise DriveError(409, 'incompleteSearch')
            if self.cursor == 'denied':
                raise DriveError(403, 'insufficientFilePermissions')
            if not token:
                return [], 'later'
        hits = []
        for item in self.items.values():
            if self.lazy and item['mimeType'] != FOLDER:
                continue
            if 'in parents' in query and not query.startswith("'" + item['parents'][0] + "'"):
                continue
            if 'name =' in query and not query.endswith("'" + item['name'] + "'"):
                continue
            if 'appProperties' in query and item.get('appProperties', {}).get('r3op', '-') not in query:
                continue
            hits.append(deepcopy(item))
        return hits, None

    def read(self, key):
        self.calls.append(('read', key))
        return self.blobs[key]


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.d = FakeDrive()
        self.row = dict(self.d.source, path='2001/sample/month/part.gz')
        self.op = _op(self.row, 'tmonth')
        self.hold = dict(id='src', path=self.row['path'], state='HOLD', attempts=0)
        self.legacy = dict(self.hold, state='COPY_RESULT_UNKNOWN', attempts=1,
                           parent='tmonth', op=self.op)

    def add(self, key='reserved'):
        item = self.d.items[key] = dict(self.d.source, parents=['tmonth'], id=key,
                                         appProperties={'r3op': self.op})
        return item

    def check(self, old=None, **kw):
        return inspect_case(self.d, self.row, 's', 't', old or self.hold, **kw)

    def test_probe_rechecks_existing_marker_and_bytes(self):
        raw = encode(dict(type='marker-probe', origin={'run_id': 1}, fixture=True))
        probe = dict(run={'run_id': 1}, id='a', target_id='b', hash=sha(raw))
        for key in ('a', 'b'):
            self.d.items[key] = obj(key, key, 'evidence', 'application/json')
            self.d.blobs[key] = raw
        self.d.items['b']['appProperties'] = {'r3op': sha(raw)}
        self.assertTrue(probe_visible(self.d, probe))
        self.d.blobs['b'] = b'changed'
        self.assertFalse(probe_visible(self.d, probe))
        self.d.blobs['b'] = raw
        del self.d.items['b']['appProperties']
        self.assertFalse(probe_visible(self.d, probe))

    def test_clear_is_never_an_id_claim(self):
        out = self.check(reserved_id='reserved')
        self.assertEqual(out['decision'], 'CLEAR')
        self.assertNotIn('target_id', out)
        self.assertEqual(out['observations'][0]['http'], 404)
        self.assertEqual(out['source_version'], '2')
        self.assertEqual(out['op'], self.op)
        self.assertEqual(out['parent'], 'tmonth')
        self.assertEqual(len(out['ancestry']['source']), 4)
        self.assertEqual(len(out['ancestry']['target']), 4)

    def test_legacy_never_clear_even_after_repeated_empty_queries(self):
        for known in (None, 'unknown', None):
            out = self.check(self.legacy, known_id=known)
            self.assertEqual(out['decision'], 'BLOCKED')
            self.assertNotIn('target_id', out)
        self.assertEqual(self.check(self.legacy, reserved_id='wrong')['decision'], 'BLOCKED')

    def test_adopt_legacy_and_restart_invalid_token(self):
        self.d.cursor = 'invalid'
        self.add('prior')
        out = self.check(self.legacy)
        self.assertTrue(self.d.failed)
        self.assertEqual(out['decision'], 'VERIFIED')
        self.assertEqual(out['target_id'], 'prior')
        self.assertEqual(out['grade'], 'SHA256_SIZE')
        self.assertEqual(self.check(dict(self.legacy, op='wrong'))['decision'], 'BLOCKED')

    def test_direct_get_before_lists_and_no_op_blind_spot(self):
        self.d.lazy = True
        self.add()
        out = self.check(reserved_id='reserved')
        self.assertEqual(self.d.calls[0], ('get', 'reserved'))
        self.assertEqual(out['decision'], 'VERIFIED')
        self.assertEqual(out['target_id'], 'reserved')
        self.assertIn('parent_op', [e['phase'] for e in out['observations']])
        del self.d.items['reserved']['appProperties']
        self.assertEqual(self.check(reserved_id='reserved')['decision'], 'BLOCKED')

    def test_global_marker_conflict_and_other_id_adoption(self):
        self.add('other')
        out = self.check(reserved_id='reserved')
        self.assertTrue(out['reserved_unused'])
        self.assertEqual(out['target_id'], 'other')
        self.add('stray')['parents'] = ['elsewhere']
        out = self.check(reserved_id='reserved')
        self.assertEqual(out['reason'], 'candidate_conflict')
        self.assertNotIn('target_id', out)

    def test_cursor_and_transport_fail_closed(self):
        for cursor in ('repeat', 'fail', 'denied'):
            self.d.cursor = cursor
            self.assertEqual(self.check()['decision'], 'BLOCKED')
        self.assertEqual(self.check()['http'], 403)
        self.d.get = lambda key: (_ for _ in ()).throw(TimeoutError())
        self.assertEqual(self.check()['decision'], 'BLOCKED')

    def test_fingerprint_parent_and_marker(self):
        for bad in (dict(parents=['wrong']), dict(sha256Checksum='wrong'),
                    dict(md5Checksum='wrong'), dict(shared=True), dict(appProperties={})):
            self.add().update(bad)
            out = self.check(reserved_id='reserved')
            self.assertEqual(out['decision'], 'BLOCKED')
            self.assertNotIn('target_id', out)

    def test_missing_checksum_requires_content_evidence(self):
        del self.add()['md5Checksum']
        self.d.blobs['reserved'] = b'wrong'
        self.assertEqual(self.check()['decision'], 'BLOCKED')
        self.d.blobs['reserved'] = b'demo'
        self.assertEqual(self.check()['grade'], 'STREAM_SHA256_SIZE')

    def test_source_after_and_permissions(self):
        self.add()
        self.d.items['tmonth']['capabilities']['canAddChildren'] = False
        self.assertEqual(self.check()['decision'], 'BLOCKED')
        self.d.items['tmonth']['capabilities']['canAddChildren'] = True
        self.d.source['capabilities']['canCopy'] = False
        self.assertEqual(self.check()['decision'], 'BLOCKED')
        self.d.source['capabilities']['canCopy'] = True
        self.d.calls.clear()
        get = self.d.get

        def changing(key):
            if key == 'src' and ('get', key) in self.d.calls:
                self.d.source['version'] = '3'
            return get(key)

        self.d.get = changing
        out = self.check()
        self.assertEqual(out['reason'], 'SOURCE_CHANGED')
        self.assertNotIn('target_id', out)
