"""Read only the pinned Test 2 archives, never import/extract archived code.

groups() yields V1.1 order, zero-based group_index. prior means an existing
receipt, not approval or financial acceptance. used = probes + conversion
attempts. Reconcile previous receipts before resuming, including held rows.
"""
from collections import Counter, defaultdict
import gzip
import io
import json
import re
import zipfile
from test1 import layers
from test1.catalog import ADMIN, FOLDER, digest, encode
from test1.frozen import BRONZE_HASH, COUNT, PREFIX, RECEIPT
from test1.workset import label, route

INVENTORY_SHA256 = '11d63c5a89932bebc93eab6c67e320851a78c1d9b44d258c31f76d9b1dbc5705'
HANDOFF_SHA256 = 'db08e23456ad8aec64745d84b4e967dc96309f819338fe9df2a881d4508b29e6'
GROUP_COUNT = 205857
PRIOR_COUNT = 811


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _archive(body, expected):
    _check(digest(body) == expected, 'T2_ARCHIVE_SHA256')
    z = zipfile.ZipFile(io.BytesIO(body))
    listing = {x[66:]: x[:64] for x in z.read('SHA256SUMS').decode().splitlines()}
    _check(set(z.namelist()) == set(listing) | {'SHA256SUMS'}
           and len(z.namelist()) == len(listing) + 1, 'T2_LISTING')
    for name, sha in listing.items():
        _check(digest(z.read(name)) == sha, 'T2_MEMBER_SHA256')
    return z


def _lines(z, name):
    with z.open(name) as f, gzip.GzipFile(fileobj=f) as g:
        yield from map(json.loads, g)


def _prior(z):
    hand = json.loads(z.read('HANDOFF.json'))
    cp = json.loads(z.read('CHECKPOINT-000013443.json'))
    _check(cp['sequence'] == 13443 and cp['state']['sha256'] ==
           digest(z.read('QA007_state.json.gz')) == hand['qa_state_sha256'] and
           cp['events']['sha256'] == digest(z.read('QA007_events.json')) and
           hand['attempt_reset'] is False, 'T2_QA_CHECKPOINT')
    tr = json.loads(z.read('verified-000000034.json'))
    previous = tr['origin']
    names = sorted(k for k in z.namelist() if k.startswith('IV1-E-'))
    rows = list(_lines(z, 'readback-index.jsonl.gz'))
    counts = Counter()
    pos = 0
    for seq, name in enumerate(names, 1):
        body = z.read(name)
        event = json.loads(body)
        _check(event['seq'] == seq and event['previous'] == previous
               and event['scope'] == tr['scope'] and not event['publication'], 'T2_CHAIN')
        if seq % 2:
            _check(event['kind'] == 'INTENT' and event['cursor'] == pos, 'T2_INTENT')
            intent = event
        else:
            ref = event['bundle_ref']
            raw = z.read(ref['name'])
            _check(event['kind'] == 'COMMIT' and ref['id'] == intent['bundle']
                   and digest(raw) == ref['sha256'] and intent['attempt'] == event['attempt'],
                   'T2_COMMIT')
            records = iter(map(json.loads, gzip.decompress(raw).splitlines()))
            header = next(records)
            _check(header['intent'] == previous and header['binding'] == intent['binding'],
                   'T2_BUNDLE_LINK')
            for local_index, entry in enumerate(records):
                old = rows[pos]
                _check(old['seq'] == seq and old['group_index'] == pos and
                       old['bundle_group_index'] == local_index and old['event_id'] == intent['next']
                       and old['bundle_id'] == ref['id'] and old['bundle_sha256'] == ref['sha256']
                       and old['publication'] is False and entry['bronze'] == layers.reference([old]),
                       'T2_PRIOR_BINDING')
                _check(all(entry[k] == old[k] for k in ('status','issues','notes','level',
                       'financial_verified','pit_ready')) and all(len(entry[k]) == old[k]
                       for k in ('raw','silver','gold')), 'T2_PRIOR_COUNTS')
                layers.audit([old], entry)
                old['prior_attempts'] = event['attempt']
                counts[old['status']] += 1
                counts.update(files=1, groups=1, raw_projected=old['raw'],
                              silver_candidates=old['silver'], gold_candidates=old['gold'],
                              issues=len(old['issues']))
                pos += 1
            _check(pos == event['cursor'] == intent['until'], 'T2_CURSOR')
        previous = digest(body)
    _check(len(names) == 34 and pos == len(rows) == PRIOR_COUNT and
           counts == hand['totals'] and previous == hand['ledger_head'] == tr['head'] and
           tr['pending_intent_seq'] is None, 'T2_HANDOFF_HEAD')
    return rows, hand['inventory_sha256']


def _index(z, work_sha):
    data = z.read('receipt.json')
    _check(digest(data) == RECEIPT, 'T1_RECEIPT')
    receipt = json.loads(data)
    _check(receipt['project'] == 'J099-CONVERT-T1' and not receipt['production_commit'],
           'T1_SCOPE')
    registered = {x['name']: x['sha256'] for x in receipt['files']}
    evidence = z.read('evidence.zip')
    _check(registered[PREFIX + 'evidence.zip'] == digest(evidence) and
           registered[PREFIX + 'workset.jsonl.gz'] == work_sha == digest(z.read('workset.jsonl.gz')),
           'T1_REGISTERED')
    with zipfile.ZipFile(io.BytesIO(evidence)) as src:
        index = src.read('receipts/' + PREFIX + 'readback.json')
        _check(digest(index) == receipt['input_revision'], 'T1_INDEX')
        doc = json.loads(index)
        _check(doc['files'] == COUNT and digest(doc['root'].encode()) == BRONZE_HASH
               and doc['scope'] == 'BRONZE_READ_ONLY' and not doc['official_publish'], 'T1_ROOT')
        previous = '0' * 64
        attempts = Counter()
        for event in json.loads(src.read('private_state/master.json')):
            current = event.pop('hash')
            _check(event['previous'] == previous and current == digest(encode(event)), 'T1_CHAIN')
            if event['event'] == 'PROBE_INTENT':
                attempts[event['task'],event['revision']] += 1
            previous = current
        _check(previous == receipt['ledger_head'] and event['workset'] == work_sha, 'T1_HEAD')
        observed = json.loads(src.read('audit/progress.json'))['files_by_probe']
    for part in doc['parts']:
        if not part['name'].startswith(PREFIX + 'pairs-'):
            _check(z.getinfo(part['name']).file_size == part['size'] and
                   digest(z.read(part['name'])) == part['sha256'], 'T1_PART')
    parents = {doc['root']: []}
    folders = list(_lines(z, PREFIX + 'folders.jsonl.gz'))
    for m in folders:
        _check(m['id'] not in parents and m['mimeType'] == FOLDER and not m['trashed'] and
               m['path'][-1] == m['name'] and len(m['parents']) == 1, 'T1_FOLDER')
        parents[m['id']] = m['path']
    _check(len(folders) == doc['folders'] and all(parents[m['parents'][0]] == m['path'][:-1]
           for m in folders), 'T1_PARENT')
    return parents, observed, attempts


def _grouped(z, work_sha):
    parents, observed, attempts = _index(z, work_sha)
    pairs = defaultdict(dict)
    probed = []
    book_count = 0
    files = sorted(n for n in z.namelist() if n.startswith(PREFIX+'files-'))
    records = (m for name in files for m in _lines(z, name))
    last = ''
    for count, (m, row) in enumerate(zip(records, _lines(z, 'workset.jsonl.gz'), strict=True), 1):
        oid, path = m['id'], m['path']
        _check(oid == row['id'] and oid > last and oid not in parents and len(m['parents']) == 1
               and path[0] not in ADMIN and not m['trashed'] and path[-1] == m['name']
               and parents[m['parents'][0]] == path[:-1], 'T1_FILE_BINDING')
        last = oid
        _check((row['provider'],row['dataset_hint']) == label(m) and
               row['task'] == digest(encode(['J099-CONVERT-T1','BRONZE',oid])) and
               row['revision'] == m['sha256Checksum'], 'T1_WORKSET_LINK')
        used = attempts[row['task'],row['revision']]
        row.update(name=m['name'], path=path, parent=m['parents'][0], size=int(m['size']),
                   observed=observed.get(oid,'NOT_PROBED'), probe_used=used, used=used,
                   gate=route(m), prior=False, prior_status=None, prior_attempts=0,
                   prior_bundle_sha256=None, xq_role=None)
        if row['dataset_hint'] == 'X17':
            role, period = re.fullmatch(r'R12_X17_(DATA|RUN)_(.+)\.csv', m['name']).groups()
            _check(role not in pairs[period], 'X17_DUPLICATE')
            row.update(xq_role=role, xq_period=period)
            pairs[period][role] = row
        else:
            if row['provider'] == 'XQ_Manual':
                _check('33項' in m['name'] and m['name'].endswith('.xlsx'), 'XQ_BOOK')
                row['xq_role'] = 'X33_BOOK'
                book_count += 1
            if oid in observed:
                probed.append([row])
            else:
                yield [row]
    _check(count == COUNT and len(observed) == 140 and len(pairs) == 56 and book_count == 1
           and all(set(r) == {'DATA','RUN'} for r in pairs.values()), 'T1_SCOPE_COUNT')
    yield from probed
    for period, roles in sorted(pairs.items()):
        yield [roles['DATA'], roles['RUN']]


def groups(inventory_zip_bytes, handoff_zip_bytes):
    """Validate the pinned archives before dispatch, then stream the sealed V1 order."""
    with _archive(handoff_zip_bytes, HANDOFF_SHA256) as hand:
        prior, work_sha = _prior(hand)
    with _archive(inventory_zip_bytes, INVENTORY_SHA256) as z:
        stream = _grouped(z, work_sha)
        first = []
        for index, old in enumerate(prior):
            group = next(stream)
            _check(layers.reference(group) == layers.reference([old]), 'T2_PRIOR_WORKSET')
            row = group[0]
            row.update(prior=True, prior_status=old['status'], prior_attempts=old['prior_attempts'],
                       used=row['probe_used'] + old['prior_attempts'], prior_level=old['level'],
                       prior_issues=old['issues'], prior_notes=old['notes'],
                       prior_seq=old['seq'], prior_bundle_sha256=old['bundle_sha256'],
                       prior_bundle_group_index=old['bundle_group_index'],
                       prior_counts={k: old[k] for k in ('raw','silver','gold')},
                       group_index=index)
            first.append(group)
        yield from first
        for index, group in enumerate(stream, len(first)):
            for row in group:
                row['group_index'] = index
            yield group
        _check(index + 1 == GROUP_COUNT, 'T2_GROUP_COUNT')


def batches(inventory_zip_bytes, handoff_zip_bytes, *, start=0, size=64):
    """Cursor is a group offset. Never split X17 on a batch boundary."""
    _check(0 <= start <= GROUP_COUNT and 0 < size <= GROUP_COUNT, 'BATCH_LIMIT')
    batch = []
    for group in groups(inventory_zip_bytes, handoff_zip_bytes):
        if group[0]['group_index'] < start:
            continue
        batch.append(group)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch
