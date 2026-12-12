import json
from unittest import TestCase
from unittest.mock import Mock

from eligibility import bind, qualify
from journal import Hold, sha
from transfer import inherit_evidence


def sample(parent='P'):
    fingerprint = sha(b'example')
    name = sha(b'task') + '_' + fingerprint + '.raw'
    path = '1981/demo/01/' + name
    data = json.dumps(dict(schema='JARVIS_NATIVE_RAW_RECEIPT_V1', full_acceptance=False,
                           raw_sha256=fingerprint, basic_verified=True, pit_verified=False)).encode()
    binary = dict(name=name, id='file', path=path, parents=['P'], size='7', lane='demo',
                  category='unknown', mimeType='image/x-raw', sha256Checksum=fingerprint)
    proof = dict(id='proof', path=path+'.receipt_'+sha(data)+'.json', parents=[parent],
                 category='control', size=str(len(data)), sha256Checksum=sha(data))
    return [binary, proof], data


class Native(TestCase):
    def test_qualified_native_and_control(self):
        rows, data = sample()
        self.assertEqual(len(qualify(rows)), 1)
        self.assertEqual([v['category'] for v in rows], ['original', 'control'])
        intent = {'evidence': rows[0]['evidence']}
        d = Mock()
        d.read.return_value = data
        inherit_evidence(d, rows[0], intent)
        self.assertFalse(intent['inherited_checks']['pit_verified'])
        self.assertFalse(intent['inherited_checks']['full_acceptance'])

    def test_mismatched_and_wrong_parent(self):
        rows, _ = sample('other')
        self.assertFalse(qualify(rows)[0]['evidence'])
        for kw in [dict(sha256Checksum='bad'), dict(unsafe_path=True), dict(name='invalid.raw')]:
            rows, _ = sample()
            rows[0].update(kw)
            self.assertFalse(qualify(rows))
            self.assertEqual(rows[0]['category'], 'unknown')

    def test_frozen_eligibility_survives_restart(self):
        j = Mock(cp=dict(source_snapshot_manifest={'sha256':'pin'}, total_eligible_original_files=0),
                 r=dict(counts={'verified':0}, scope={'categories':{}}))
        bind(j, sample()[0])
        self.assertEqual(j.cp['total_eligible_original_files'], 1)
        bind(j, sample()[0])
        j.save.assert_called_once()
        with self.assertRaises(Hold):
            bind(j, [])
