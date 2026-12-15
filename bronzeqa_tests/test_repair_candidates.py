"""Synthetic QA003 and public-response recovery. No network, files, or credentials."""
import io
import json
import unittest
import zipfile
from unittest.mock import Mock, patch

from bronzeqa.inventory import sha, encode, Stop
from bronzeqa.public import PublicUnavailable
from bronzeqa.repair_candidates import recover
from bronzeqa.storage import archive, unbox
from bronzeqa_tests.test_market import DAY, official
from bronzeqa_tests.test_refetch import URL, meta

GOOD = official(venue='TPEx').replace(DAY.encode(), b'2024-06-05')
OTHER = GOOD.replace(b'110000', b'120000')


def context(b=GOOD, **overrides):
    x = dict(meta(b), dataset='prices', file_id='testsource', destination='testdest')
    x.update(overrides)
    r = dict(x, scope='frozen', status='HOLD', issues=['MAPPED_MISSING'])
    return x, r


def saved(x, r, payload=GOOD):
    origin = 'FROZEN_ORIGINAL' if sha(payload) == x['stored_sha256'] else 'UPSTREAM'
    status = 'EXACT_RECOVERED_IN_QUARANTINE' if origin == 'FROZEN_ORIGINAL' else 'CANDIDATE'
    h = sha(payload)
    name = 'fix-' + sha(encode([x['file_id'], origin, h])) + '.zip'
    r['remedy'] = dict(origin=origin, response_sha256=h, archive=name, status=status)
    info = dict(original_source=x['file_id'], original_destination=x['destination'],
                recovery_origin=origin, frozen_sha256=x['stored_sha256'], receipt_name=name, bytes=len(payload),
                sha256=h, status=status, activated=False, admissible=False, raw_conversion=False)
    return unbox(archive(info, {'response.bin': payload})), payload


def broken_zip(url=URL):
    broken = b'{"error":true}'
    member = dict(source='TPEx', category='prices', period='2024-06-05', file='day.json',
                  url=url, sha256=sha(broken), bytes=len(broken))
    manifest = encode({'units': [member]})
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as z:
        z.writestr('day.json', broken)
        z.writestr('manifest.json', manifest)
    blob = stream.getvalue()
    members = [dict(member_name=name, bytes=len(raw), sha256=sha(raw), member_index=i)
               for i, (name, raw) in enumerate([('day.json', broken), ('manifest.json', manifest)])]
    x, r = context(blob, archive_kind='zip', zip_members=members,
                   relative_path='2024/TPEx/2024-06/one.zip')
    r.update(status='ERROR', issues=['API_ERROR'], observed_sha256=sha(blob))
    return x, r, blob


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        network = patch('http.client.HTTPSConnection', side_effect=AssertionError('network disabled'))
        conn = network.start()
        self.addCleanup(network.stop)
        self.addCleanup(conn.assert_not_called)
        self.now = Mock(return_value=None)
        self.orig = Mock(return_value=None)
        self.prior = Mock(return_value=None)
        self.get = Mock(return_value=GOOD)
        self.readers = (self.now, self.orig, self.prior, self.get)

    def call(self, x, r):
        info, raw = recover(x, r, *self.readers)
        self.assertFalse(info['admissible'] or info['activated'] or info['raw_conversion'])
        self.assertNotIn('secret', json.dumps(info))
        if raw:
            self.assertEqual((info['sha256'], info['bytes']), (sha(raw), len(raw)))
        return info, raw

    def test_bound_fix_requires_clean_revalidation(self):
        x, r = context()
        self.prior.return_value = saved(x, r)
        info, raw = self.call(x, r)
        self.assertEqual((info['status'], info['origin'], raw), ('EXACT', 'QA003', GOOD))
        self.assertEqual(info['validation']['status'], 'PASS')
        self.prior.assert_called_once_with()
        for fn in (self.now, self.orig, self.get):
            fn.assert_not_called()

    def test_fix_hash_passes_but_parser_does_not(self):
        for payload in (b'{}', b'{"error":true}', b'not valid json'):
            x, r = context(payload)
            self.prior.return_value = saved(x, r, payload)
            info, raw = self.call(x, r)
            self.assertEqual(info['status'], 'REVIEW')
            self.assertTrue(info['byte_exact'])
            self.assertNotEqual(info['validation']['status'], 'PASS')
            self.assertEqual(raw, b'')
        self.get.assert_not_called()

    def test_fix_cannot_follow_another_file(self):
        for key, value in [('original_source', 'x'), ('original_destination', 'y'), ('status','PASS'),
                           ('frozen_sha256', '0'*64), ('receipt_name', 'other.zip'),
                           ('admissible', True), ('raw_conversion', True), ('attachment_sha256', {})]:
            x, r = context()
            info, blob = saved(x, r)
            info[key] = value
            self.prior.return_value = info, blob
            self.assertEqual(self.call(x, r)[0]['reason'], 'QA003_ARCHIVE_MISMATCH')
        self.get.assert_not_called()

    def test_missing_or_tampered_prior_cannot_trigger_refetch(self):
        x, r = context()
        info, _ = saved(x, r)
        self.assertEqual(self.call(x, r)[0]['reason'], 'QA003_ARCHIVE_MISSING')
        self.prior.return_value = info, OTHER
        self.assertEqual(self.call(x, r)[0]['reason'], 'QA003_ARCHIVE_MISMATCH')
        self.prior.return_value = saved(x, r, OTHER)
        self.assertEqual(self.call(x, r)[0]['reason'], 'QA003_DIFFERENT_VERSION')
        self.get.assert_not_called()

    def test_current_and_source(self):
        x, r = context()
        self.now.return_value = GOOD
        self.assertEqual(self.call(x, r)[0]['origin'], 'CURRENT')
        self.orig.assert_not_called()
        self.now.return_value = b'truncated'
        self.orig.return_value = GOOD
        r.update(status='ERROR', issues=['STORED_SHA256_MISMATCH'], observed_sha256=sha(b'truncated'))
        info, raw = self.call(x, r)
        self.assertEqual((info['status'], info['origin'], raw), ('EXACT', 'FROZEN_ORIGINAL', GOOD))
        self.get.assert_not_called()

    def test_proven_official_route_only(self):
        x, r = context()
        info, raw = self.call(x, r)
        self.assertEqual((info['status'], info['origin'], raw), ('EXACT', 'OFFICIAL', GOOD))
        self.get.assert_called_once_with(URL)
        self.get.return_value = OTHER
        info, raw = self.call(x, r)
        self.assertEqual((info['status'], raw), ('CANDIDATE', OTHER))
        for bad in (GOOD.replace(b'2024-06-05', b'2024-05-05'), b'{"error":true}', b'Token secret'):
            self.get.return_value = bad
            info, raw = self.call(x, r)
            self.assertEqual((info['status'], raw), ('REVIEW', b''))

    def test_no_paid_or_unproven_requests(self):
        for source in ('NDC', 'TDCC', 'TAIFEX', 'FinMind_Backer', 'TWSE', 'MOPS'):
            self.assertEqual(self.call(*context(source=source))[0]['status'], 'REVIEW')
        self.get.assert_not_called()

    def test_unknown_permission_or_unbound(self):
        for issue in ('COPY_RESULT_UNKNOWN', 'LIVE_VERSION_DRIFT', 'NOT_PRIVATE_OR_READABLE',
                      'PATH_CHANGED', 'INCOMPLETE_TREE', 'ZIP_RECEIPT_CONFLICT', 'DATE_INVALID'):
            x, r = context()
            r['issues'] = [issue]
            self.assertEqual(self.call(x, r)[0]['status'], 'REVIEW')
        for key, value in [('file_id', 'swap'), ('scope', 'delta'), ('status', 'PASS'),
                           ('destination', 'another'), ('stored_bytes', 0), ('stored_sha256', '0'*64)]:
            x, r = context()
            r[key] = value
            self.assertEqual(self.call(x, r)[0]['status'], 'REVIEW')
        for fn in self.readers:
            fn.assert_not_called()

    def test_drift(self):
        x, r = context()
        self.now.return_value = OTHER
        r['observed_sha256'] = sha(GOOD)
        self.assertEqual(self.call(x, r)[0]['reason'], 'CURRENT_DRIFT')
        self.now.return_value = None
        self.orig.return_value = OTHER
        self.assertEqual(self.call(x, r)[0]['reason'], 'ORIGINAL_DRIFT')
        self.get.assert_not_called()

    def test_zip_member_never_becomes_a_recovered_archive(self):
        x, r, self.now.return_value = broken_zip()
        info, raw = self.call(x, r)
        self.assertEqual((info['status'], info['scope'], raw), ('CANDIDATE', 'ZIP_MEMBER_ONLY', GOOD))
        self.get.assert_called_once_with(URL)

    def test_zip_route_is_not_supplied_by_untrusted_input(self):
        x, r, self.now.return_value = broken_zip(URL + '&token=secret')
        self.assertEqual(self.call(x, r)[0]['status'], 'REVIEW')
        x, r, self.now.return_value = broken_zip()
        x['zip_members'][0]['sha256'] = 'd'*64
        self.assertEqual(self.call(x, r)[0]['status'], 'REVIEW')
        self.get.assert_not_called()

    def test_public_outage_redaction_and_controller_stop(self):
        for exc in (TimeoutError('secret'), PublicUnavailable('secret')):
            self.get.side_effect = exc
            self.assertEqual(self.call(*context())[0]['status'], 'REVIEW')
        self.get.side_effect = Stop('ACCESS_CHANGED')
        with self.assertRaises(Stop):
            self.call(*context())
