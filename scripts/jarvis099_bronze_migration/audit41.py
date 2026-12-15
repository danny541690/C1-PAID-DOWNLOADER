"""Fresh, generation-bound metadata audit for the fixed Bronze repair.

Only the caller publishes status. Metadata observations are not an atomic
snapshot. Added source IDs live in the delta report, never in the denominator.
"""
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
import time
from uuid import uuid4

import eligibility
import inventory
import plan41
import transfer
from drive import DriveError, _escape
from journal import Hold, encode, now, require, sha

SIDES = ('source_final', 'target_final')
WORKERS = 12
GROUP = 6
CHUNK = 3200
# These are aggregate scope limits, not estimated from the fresh listings.
EXPECTED = (205077, 17729259327, 128901)
DISCREPANCIES = {'missing', 'duplicates', 'conflicts', 'extra', 'failed',
                 'hold', 'source_changed', 'delta', 'unknown'}


def _scope(j, plan_hash, ledger_head):
    c, r = j.cp, j.r
    require(plan_hash and ledger_head and not r.get('inflight')
            and not r['repair41'].get('inflight'), 'audit_not_drained')
    require(ledger_head == plan41.head(r) and r['repair41']['plan_hash'] == plan_hash,
            'audit_receipt_head')
    snapshot = c['source_snapshot_manifest']['sha256']
    require(snapshot == plan41.SCOPE == sha(encode(r['scans']['source']['parts']))
            and r['scans']['source']['done'] and r['selection']['rule'] == eligibility.RULE
            and (c['total_eligible_original_files'], r['scope']['bytes'],
                 r['scope']['lanes']['FinMind_Backer']) == EXPECTED, 'audit_scope')
    return dict(plan_hash=plan_hash, ledger_head=ledger_head, scope=snapshot,
                eligibility=r['selection']['sha256'], sha=j.info['sha'], round=r['repair41']['round'],
                roots=[c['source_root_id'], c['target_root_id']])


def _generation(state):
    return sha(encode([state[k] for k in ('binding', 'run', 'revision', 'started', 'nonce')]))


def _start(j, binding, old):
    # Preserve old terminal counts and both old scan indexes as evidence.
    # Legacy R3 cursors are never considered as candidates for this scan.
    if not old:
        old = dict(audit=j.r.get('audit'), scans={k: j.r['scans'].get(k) for k in SIDES})
    previous = j.blob('audit41-prior', old)
    state = dict(binding=binding, plan_hash=binding['plan_hash'], ledger_head=binding['ledger_head'],
                 started=now(), run=dict(j.info), revision=j.cp['revision'], nonce=uuid4().hex,
                 superseded=previous, scans={}, done=False)
    state['generation'] = _generation(state)
    j.r['repair41']['audit'] = state
    j.persist41('AUDITING')
    return state


def _page(d, task):
    # OR across exact, already enumerated parent IDs. A page may span
    # folders: never infer the parent of a result by position in a page.
    clauses = [f"'{_escape(fid)}' in parents" for fid in sorted(task['folders'])]
    query = '(' + ' or '.join(clauses) + ') and trashed = false'
    try:
        return d.page(query, task['token'])
    except DriveError as exc:
        if (task['token'] and not task['restarted'] and exc.code == 400
                and exc.reason in ('badRequest', 'invalid', 'invalidPageToken', 'httpError')):
            return None
        raise


def _rows(j, refs, generation, label):
    # Bound the number of downloaded and decoded buffers retained at once.
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for start in range(0, len(refs), WORKERS):
            batch = refs[start:start+WORKERS]
            for offset, part in enumerate(pool.map(j.load, batch), start):
                require(part['generation'] == generation and part['label'] == label
                        and part['part'] == offset and 0 < len(part['rows']) <= CHUNK,
                        'audit_chunk_mismatch')
                yield from part['rows']


def _store(j, refs, generation, label, rows):
    for start in range(0, len(rows), CHUNK):
        obj = dict(generation=generation, label=label, part=len(refs),
                   rows=rows[start:start+CHUNK])
        refs.append(j.blob('audit41-' + label, obj))


def _cursor(j, scan, tag):
    cursor = j.load(scan['cursor'])
    require(cursor['tag'] == tag and cursor['pages'] == scan['pages']
            and cursor['objects'] == scan['objects']
            and cursor['parts_sha'] == sha(encode(scan['parts']))
            and scan['done'] == (not cursor['queue'] and not cursor['active']),
            'audit_cursor_mismatch')
    return cursor


def _scan(j, state, kind, stop):
    generation = state['generation']
    root = j.cp[kind.split('_')[0] + '_root_id']
    tag = [generation, kind, root]
    info = state['scans'].get(kind)
    queue, active = deque([(root, ['', False])]), []
    if info:
        require(info['tag'] == tag, 'audit_scan_scope')
        if info['done']:
            return True
        cursor = _cursor(j, info, tag)
        queue, active = deque(cursor['queue']), cursor['active']
    else:
        info = dict(tag=tag, started=now(), pages=0, objects=0, parts=[], done=False)
    pages, rows, last = 0, [], time.monotonic()
    # Do not expose partial parent groups to reconciliation. An expired
    # cursor can restart its own query once without double-counting rows.
    for task in active:
        task['rows'] = list(_rows(j, task.pop('open'), generation, kind + '-open'))

    def flush():
        nonlocal pages, rows, last, info
        refs = list(info['parts'])
        _store(j, refs, generation, kind, rows)
        pending = []
        for task in active:
            partial = []
            _store(j, partial, generation, kind + '-open', task['rows'])
            pending.append(dict({k: v for k, v in task.items() if k != 'rows'}, open=partial))
        cursor = dict(tag=tag, queue=list(queue), active=pending, parts_sha=sha(encode(refs)),
                      pages=info['pages'] + pages, objects=info['objects'] + len(rows))
        ref = j.blob('audit41-cursor', cursor)
        info = dict(info, pages=cursor['pages'], objects=cursor['objects'],
                    parts=refs, cursor=ref, observed_until=now(), done=not queue and not active)
        state['scans'][kind] = info
        j.persist41('AUDITING')
        pages, rows, last = 0, [], time.monotonic()

    draining = False
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        while (queue or active) and not stop():
            while not draining and queue and len(active) < WORKERS:
                group = [queue.popleft() for _ in range(min(GROUP, len(queue)))]
                require(len(dict(group)) == len(group), 'audit_repeated_folder_id')
                active.append(dict(folders=dict(group), token=None, seen=[], restarted=False, rows=[]))
            results = list(pool.map(lambda x: _page(j.d, x), active))
            previous, active = active, []
            for task, result in zip(previous, results):
                pages += 1
                if result is None:
                    task.update(token=None, seen=[], restarted=True, rows=[])
                    active.append(task)
                    continue
                items, token = result
                for item in items:
                    parents = item.get('parents') or []
                    require(len(parents) == 1 and parents[0] in task['folders']
                            and not item.get('trashed'), 'audit_wrong_parent')
                    row = inventory._row(item, *task['folders'][parents[0]])
                    task['rows'].append(row)
                if token is not None:
                    require(isinstance(token, str) and token and len(task['seen']) < 1024,
                            'audit_page_budget')
                    digest = sha(token.encode())
                    require(digest not in task['seen'], 'audit_pagination_loop')
                    task['seen'].append(digest)
                    task['token'] = token
                    active.append(task)
                    continue
                for row in task['rows']:
                    if row['category'] != 'folder':
                        continue
                    if kind == 'target_final' and row['parents'] == [root] and row['name'] in inventory._ADMIN:
                        continue
                    require(row.get('capabilities', {}).get('canListChildren') is not False,
                            'audit_folder_hidden')
                    queue.append((row['id'], [row['path'], row.get('unsafe_path', False)]))
                rows.extend(task['rows'])
            # Prefer closed groups for periodic checkpoints. Store partial
            # pages too if a group is still open at a time boundary.
            draining = draining or len(rows) >= CHUNK * 6 or pages >= 150
            if (draining and not active) or time.monotonic() - last >= 90:
                flush()
                draining = False
        if pages:
            flush()
    return info['done']


def _load_side(j, state, kind, keep=True):
    info = state['scans'][kind]
    tag = [state['generation'], kind, j.cp[kind.split('_')[0] + '_root_id']]
    require(info['done'] and info['tag'] == tag and info['pages'] > 0, 'audit_incomplete')
    _cursor(j, info, tag)
    stream = _rows(j, info['parts'], state['generation'], kind)
    if not keep:
        require(sum(1 for _ in stream) == info['objects'], 'audit_object_count')
        return
    rows = list(stream)
    require(len(rows) == info['objects'], 'audit_object_count')
    return rows


def _totals(j):
    counts = j.r['counts']
    totals = {k: counts[k] for k in ('verified', 'bytes', 'pending', 'hold', 'unknown', 'failed')}
    totals['backer'] = j.r['by_lane']['FinMind_Backer'].get('VERIFIED', 0)
    require(all(type(v) is int and v >= 0 for v in totals.values()), 'audit_counter')
    return totals


def _verify_ledger(j, source, latest):
    originals = {r['id']: r for r in source if r['category'] == 'original'}
    require(len(originals) == EXPECTED[0] and originals.keys() == latest.keys()
            and sum(int(r['size']) for r in originals.values()) == EXPECTED[1]
            and Counter(r['lane'] for r in originals.values()) == j.r['scope']['lanes'],
            'audit_ledger_scope')
    states, lanes = Counter(), Counter()
    pilots = {r['id']: r for r in j.r['pilots']}
    size = 0
    for key, item in latest.items():
        row = originals[key]
        require(item['id'] == key and item['path'] == row['path']
                and item['lane'] == row['lane'] and item['bytes'] == int(row['size'])
                and 0 <= item['attempts'] <= 3, 'audit_ledger_identity')
        states[item['state']] += 1
        if item['state'] == 'VERIFIED':
            require(bool(item.get('pilot')) == (key in pilots)
                    and item.get('quality') == pilots.get(key, row).get('quality', 'UNKNOWN'),
                    'audit_provenance')
            lanes[row['lane']] += 1
            size += item['bytes']
    unknown = states['COPY_RESULT_UNKNOWN'] + states['COPY_INTENT']
    hold = states['HOLD'] + unknown
    pending = len(originals) - states['VERIFIED'] - states['FAILED'] - hold
    expected = dict(verified=states['VERIFIED'], bytes=size, pending=pending, hold=hold,
                    unknown=unknown, failed=states['FAILED'], backer=lanes['FinMind_Backer'])
    require(_totals(j) == expected and all(
        j.r['by_lane'][lane].get('VERIFIED', 0) == lanes[lane]
        for lane in j.r['scope']['lanes']), 'audit_ledger_totals')
    return originals


def _compare(source, originals, latest, fresh, targets):
    eligibility.qualify(fresh)
    report = inventory.reconcile(source, targets, fresh, latest)
    # R3.2 native files, including short-name objects, require the original
    # qualifying source evidence. Their copies do not need a second sidecar.
    changed = set(report['source_changed'])
    for live in fresh:
        row = originals.get(live['id'])
        if row and (live['category'] != 'original' or row['mimeType'] != live['mimeType']
                    or (row.get('requires_proof') and row.get('evidence') != live.get('evidence'))):
            changed.add(row['id'])
    report['source_changed'] = sorted(changed)
    targets_by_id = {r['id']: r for r in targets}
    conflicts = set(report['conflicts'])
    seen = set()
    for sid, item in latest.items():
        if item['state'] != 'VERIFIED':
            continue
        target_id = item.get('target_id')
        obj = targets_by_id.get(target_id)
        if target_id in seen:
            report['duplicates'].append(dict(side='receipts', id=sid, target=target_id))
        seen.add(target_id)
        row = originals[sid]
        marker = (obj.get('appProperties') or {}).get('r3op') if obj else None
        if (not obj or obj['path'] != row['path'] or obj['parents'] != [item.get('parent')]
                or obj['name'] != row['name'] or obj.get('trashed')
                or obj['mimeType'].startswith('application/vnd.google-apps.')
                or item.get('op') != transfer._op(row, item.get('parent'))
                or (marker != item.get('op') and not (item.get('pilot') and not marker))
                or (item.get('target') or {}).get('id') != target_id):
            conflicts.add(sid)
    report['conflicts'] = sorted(conflicts)
    return report


def _status(counts, totals):
    require(set(counts) == DISCREPANCIES and all(type(n) is int and n >= 0
            for n in counts.values()), 'audit_categories')
    if (any(n for name, n in counts.items() if name != 'delta')
            or any(totals[k] for k in ('pending', 'hold', 'unknown', 'failed'))
            or (totals['verified'], totals['bytes'], totals['backer']) != EXPECTED):
        return 'PARTIAL_HOLD'
    return 'RECONCILED'


def audit(j, source, latest, plan_hash, ledger_head, stop):
    """Caller provides the replayed ledger and the already-qualified frozen source."""
    binding = _scope(j, plan_hash, ledger_head)
    originals = _verify_ledger(j, source, latest)
    state = j.r['repair41'].get('audit')
    if not state or state.get('binding') != binding:
        state = _start(j, binding, state)
    require(state['generation'] == _generation(state), 'audit_generation')
    if state.get('done'):
        return validate_audit(j, plan_hash, ledger_head)
    for kind in SIDES:
        if not _scan(j, state, kind, stop):
            return 'CONTINUE'
    if stop():
        return 'CONTINUE'
    fresh, targets = (_load_side(j, state, kind) for kind in SIDES)
    report = _compare(source, originals, latest, fresh, targets)
    refs = {name: [] for name in report}
    for name, rows in report.items():
        _store(j, refs[name], state['generation'], name, rows)
    counts = {name: len(rows) for name, rows in report.items()}
    totals = _totals(j)
    verdict = _status(counts, totals)
    proof = dict(state, checked=now(), checked_by=dict(j.info), status=verdict, counts=counts,
                 refs=refs, totals=totals, done=True, quality='COPY_INTEGRITY_ONLY',
                 raw=False, pit=False)
    # Journal.blob verifies the entire stored object. The caller commits
    # this ref and publication_pending together, before updating summaries.
    state.update(proof, report=j.blob('audit41-proof', proof))
    return verdict


def validate_audit(j, plan_hash, ledger_head):
    """Check the private proof and its immutable dependencies before publish-only."""
    try:
        state = j.r['repair41']['audit']
        binding = _scope(j, plan_hash, ledger_head)
        require(state['done'] is True and state['generation'] == _generation(state)
                and state['binding'] == binding and state['plan_hash'] == plan_hash
                and state['ledger_head'] == ledger_head and state['totals'] == _totals(j)
                and state['quality'] == 'COPY_INTEGRITY_ONLY'
                and state['raw'] is False and state['pit'] is False
                and set(state['scans']) == set(SIDES) and set(state['refs']) == DISCREPANCIES,
                'audit_proof_binding')
        require(j.load(state['report']) == {k: v for k, v in state.items() if k != 'report'},
                'audit_proof_mismatch')
        require(state['status'] == _status(state['counts'], state['totals']), 'audit_status')
        for kind in SIDES:
            _load_side(j, state, kind, keep=False)
        for name, refs in state['refs'].items():
            rows = _rows(j, refs, state['generation'], name)
            require(sum(1 for _ in rows) == state['counts'][name], 'audit_report_count')
        return state['status']
    except (DriveError, KeyError, IndexError, TypeError, ValueError, OSError, AttributeError):
        raise Hold('audit_proof_incomplete') from None
