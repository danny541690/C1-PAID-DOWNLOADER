"""Read-only bootstrap for the pinned exception set. No journal or ID allocation."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import gzip
import hashlib
import io
import json

import eligibility
import evidence41
import transfer
from journal import TASK, child, encode, require, sha
from migration import TERMINAL, summary

BASE = 'a0f0814c4aae0acf93c43892d6e4eb3a083463435fab7f802abc12b0cf6cfca0'
PREFIX = '720a084edf6b7d7f9c79d0608c442070d66f3c5c6a63102223d7d1261f324837'
SCOPE = '187fe7b20a2680fe177144f1cb21c6891b7e37f75745c8038917fc862d95c181'
HOLD = '211914e50f0d019adde2c82ea04c26dea411d5179114456850a32f36a0932c01'
CASES = 'd919fcb558293069da39dd30bda427b0cb124109100c788ce61f7b15a5df9cf4'
TRACE = '6176bd509e0a5727e7185d2afce5db3eac9cc14b093b08ef51de948df5d3973c'
SPEC = '20cf048fdc661f16baebdff43dede8853c23c0838f7b52fa555584a8e3788f36'
BINDING = 'c90c3cf1da06f7420ff727195ac2d767f5cc46f6ad1471fb105592e8029d27d2'
PROBE = '0cb3e00e4e11185c8afc91498ae5c91f74d8ee445287240fa9da486876226448'
FIRST, ADOPT, LEGACY = ('FIRST_COPY_WITH_RESERVED_ID', 'ADOPT_EXISTING_IF_PROVEN',
                        'RECONCILE_ONLY_LEGACY_UNKNOWN')


def digest(obj):
    return sha(encode(obj))


def head(r):
    return digest([r[k] for k in ('ledger_pages','ledger_tail','pilots','last_receipt')])


def predecessor(ref, index, row):
    return dict(ref=ref, index=index, sha256=digest(row))


class Reader:
    def __init__(self, d, cp, info):
        self.d, self.cp, self.r, self.info = d, cp, cp['r3'], info

    def load(self, ref):
        raw = self.d.read(ref['id'])
        require(len(raw) == ref['bytes'] and sha(raw) == ref['sha256'], 'reference_changed')
        return json.loads(gzip.decompress(raw))


def sidecar(j):
    d = j.d
    entry = child(d, j.cp['task_folder_id'], 'Analysis_41_20261215')
    review = child(d, entry['id'], 'R4_1_Review_20261215')
    trace = child(d, review['id'], 'FD_BRONZE_MIG_001_R4_1_Traceability_41.csv')
    spec = child(d, review['id'], 'CODEX_FD_BRONZE_MIG_001_R4_1_Repair41_20261215.md')
    require(sha('|'.join(m['id'] for m in (entry, review, trace, spec)).encode()) == BINDING,
            'review_binding')
    refs = {}
    for name, item, pin in [('spec', spec, SPEC), ('trace', trace, TRACE)]:
        raw = d.read(item['id'])
        require(sha(raw) == pin and len(raw) == int(item['size']), 'review_changed')
        refs[name] = dict(id=item['id'], sha256=pin, bytes=len(raw))
    rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    by_id = {a['source_id']: a for a in rows}
    require(len(rows) == len(by_id) == 41 and digest(sorted(by_id)) == CASES, 'exception_set')
    return refs, by_id


def snapshot(j):
    c, r = j.cp, j.r
    src = r['scans']['source']
    require(c['source_snapshot_manifest']['sha256'] == SCOPE == digest(src['parts'])
            and src['done'] and r['selection']['rule'] == eligibility.RULE, 'snapshot_scope')
    rows = []
    with ThreadPoolExecutor(10) as pool:
        for part in pool.map(j.load, src['parts']):
            rows.extend(part)
    require(len(rows) == src['objects'] and
            digest([eligibility.RULE, SCOPE, eligibility.qualify(rows)]) == r['selection']['sha256'],
            'eligibility_changed')
    by_id = {v['id']: v for v in rows if v['category'] == 'original'}
    require(len(by_id) == c['total_eligible_original_files'] == 205077
            and sum(int(v['size']) for v in by_id.values()) == r['scope']['bytes'] == 17729259327
            and Counter(v['lane'] for v in by_id.values()) == r['scope']['lanes'], 'scope_count')
    return rows, by_id


def protected(latest, refs, by_id, exceptions):
    """SHA256 of canonical JSON lines in source ID order. Reconstruct from immutable refs."""
    h, targets = hashlib.sha256(), set()
    for key in sorted(latest.keys() - exceptions):
        v, src = latest[key], by_id[key]
        require(v['state'] == 'VERIFIED' and v['target_id'] and v['target_id'] not in targets
                and v['path'] == src['path'] and int(src['size']) == v['bytes']
                and transfer.same_source(v['source'], src), 'protected_identity')
        targets.add(v['target_id'])
        h.update(encode([key, digest(src), v['target_id'], v.get('quality'), refs[key], digest(v)]) + b'\n')
    require(len(targets) == 205036, 'protected_count')
    return h.hexdigest(), targets


def baseline(j, by_id, trace):
    r = j.r
    prefix = dict(ledger_pages=r['ledger_pages'], ledger_tail=r['ledger_tail'][:30], pilots=r['pilots'])
    require(digest(prefix) == PREFIX and digest(r['probe']) == PROBE, 'baseline_changed')
    held, = r['audit']['refs']['hold']
    require(held['sha256'] == HOLD and digest(sorted(j.load(held))) == CASES, 'hold_binding')
    latest, refs, pages = {}, {}, []
    for n, row in enumerate(prefix['pilots']):
        latest[row['id']] = row
        refs[row['id']] = [dict(pilots=digest(prefix['pilots'])), n]
    with ThreadPoolExecutor(14) as pool:
        for page in pool.map(j.load, prefix['ledger_pages']):
            pages.extend(page)
        pages.extend(prefix['ledger_tail'])
        require(len(pages) == len({p['id'] for p in pages}) == 2430, 'receipt_count')
        for order, batch in enumerate(pool.map(j.load, pages)):
            for n, v in enumerate(batch['receipts']):
                key = v['id']
                old = latest.get(key)
                require(0 <= v['attempts'] <= 3 and (not old or
                        old['state'] not in TERMINAL and old['attempts'] <= v['attempts']),
                        'legacy_transition')
                latest[key], refs[key] = v, [pages[order], n]
            if order % 400 == 399:
                print('Canonical receipt batches checked', order+1, flush=True)
    counts, _ = summary(latest, len(by_id))
    require(by_id.keys() == latest.keys() and counts['verified'] == 205036
            and counts['bytes'] == 17728738360 and counts['unknown'] == 1
            and {k for k,v in latest.items() if v['state'] != 'VERIFIED'} == trace.keys(),
            'baseline_census')
    verified, targets = protected(latest, refs, by_id, trace.keys())
    return latest, refs, verified, targets


def original_case(a, row, old, pointer):
    ref, index = pointer
    parent = a['observed_target_parent_id']
    legacy = old['state'] == 'COPY_RESULT_UNKNOWN'
    require(ref == dict(id=a['receipt_id'], sha256=a['receipt_sha256'], bytes=int(a['receipt_bytes']))
            and index == int(a['receipt_row_zero_based']) and old['state'] == a['receipt_state']
            and old['attempts'] == int(a['copy_attempts']) == int(legacy)
            and old['id'] == row['id'] == a['source_id'] and old['path'] == row['path'] == a['source_relative_path']
            and row['name'] == a['source_name'] and row['parents'] == [a['source_parent_id']]
            and row['version'] == a['frozen_version'] and row['size'] == a['source_bytes']
            and row['sha256Checksum'] == a['source_sha256'] and row['md5Checksum'] == a['source_md5']
            and old['bytes'] == int(row['size']) and old['quality'] == 'UNKNOWN'
            and not old.get('target_id') and parent and parent not in row['parents'], 'trace_identity')
    require((legacy and old['op'] == a['receipt_op'] == transfer._op(row, parent)
             and old['parent'] == parent) or
            (not legacy and old['state'] == 'HOLD' and old['reason'] == 'internalError'
             and not old.get('op')), 'trace_predecessor')
    return dict(case_no=int(a['case_no']), source=row, original=old,
                original_predecessor=predecessor(ref, index, old), parent=parent,
                actions=[LEGACY] if legacy else [FIRST, ADOPT], remaining=3-old['attempts'])


def observe(j, case):
    obs = evidence41.inspect_case(j.d, case['source'], j.cp['source_root_id'], j.cp['target_root_id'],
                                  case['original'], case.get('reserved_target_id'))
    if obs['decision'] != 'BLOCKED' and (obs['parent'] != case['parent'] or
            obs['op'] != transfer._op(case['source'], case['parent'])):
        obs.update(decision='BLOCKED', reason='canonical_parent_changed')
    if obs['decision'] == 'BLOCKED':
        for k in ('target_id','grade','target'):
            obs.pop(k, None)
    return obs


def read_base(j):
    r = j.r
    require(not r.get('inflight') and (r.get('repair41') or digest(j.cp) == BASE), 'unknown_ancestor')
    side, trace = sidecar(j)
    for _ in range(6):
        j.d.faster()
    rows, by_id = snapshot(j)
    latest, refs, verified, targets = baseline(j, by_id, trace)
    cases = {k:original_case(a, by_id[k], latest[k], refs[k]) for k,a in trace.items()}
    return dict(source=rows, latest=latest, refs=refs, targets=targets, verified=verified,
                cases=cases, sidecar=side, by_id=by_id)


def preview(j, b):
    visible = evidence41.probe_visible(j.d, j.r['probe'])
    cases = {}
    with ThreadPoolExecutor(8) as pool:
        checks = pool.map(lambda case: observe(j, case), b['cases'].values())
        for (key, case), obs in zip(b['cases'].items(), checks):
            if not visible:
                obs = dict(decision='BLOCKED', reason='marker_not_visible', observed=obs)
            op = case['original'].get('op')
            if obs.get('parent') == case['parent'] and obs.get('op') == transfer._op(case['source'],case['parent']):
                op = obs['op']
            cases[key] = dict(case, preflight=obs, op=op, reserved_target_id=None,
                              current_predecessor=case['original_predecessor'])
    print('Protected receipts checked', len(b['targets']), 'app marker visible', visible,
          'observations', dict(Counter(c['preflight']['reason'] for c in cases.values())), flush=True)
    return dict(schema='R4.1', task=TASK, scope=SCOPE, baseline=BASE, revision=5195, set_hash=CASES,
                sidecar=b['sidecar'], owner=j.r['owner'], implementation=j.info['sha'], probe=visible,
                verified_digest=b['verified'], cases=cases)


def plan(d, data, info):
    j = Reader(d, data[0], info)
    b = read_base(j)
    if j.r.get('repair41'):
        from repair41 import resume_view
        return resume_view(j, b)
    draft = preview(j, b)
    require(draft['probe'] and any(c['preflight']['decision'] in ('CLEAR','VERIFIED')
                                   for c in draft['cases'].values()), 'no_proven_actions')
    require(d.get(data[2]['id'])['sha256Checksum'] == BASE, 'checkpoint_changed')
    print('Read-only draft completed. No private outputs published.', flush=True)
    return draft
