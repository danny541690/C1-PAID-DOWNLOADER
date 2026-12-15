"""Commit intentions before starting workers; checkpoint immutable receipt batches."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import time

import adaptive
import inventory
import transfer
from drive import DriveError, FOLDER
from journal import Hold, directory, now, require

UNRESOLVED = {'COPY_INTENT', 'COPY_RESULT_UNKNOWN'}
TERMINAL = {'VERIFIED', 'HOLD', 'FAILED'}


class Folders:
    """Only called on the publisher thread. A cache never authorizes a retry."""

    def __init__(self, j, source):
        self.j = j
        self.source = {r['path']: r for r in source if r['category'] == 'folder'}
        self.invalid = {}
        self.known = {'': j.cp['target_root_id']}
        self.blocked = {}

    def reset(self):
        self.known = {'': self.j.cp['target_root_id']}

    def check_sources(self, rows):
        # Revalidate each distinct observed folder once for the wave. The
        # provider's file metadata alone cannot detect renamed ancestors.
        paths = set()
        for row in rows:
            path = row['path'].rpartition('/')[0]
            while path:
                paths.add(path)
                path = path.rpartition('/')[0]

        def check(path):
            expected = self.source.get(path)
            if not expected:
                return path, 'missing_source_folder'
            try:
                item = self.j.d.get(expected['id'])
            except DriveError as e:
                if e.hard:
                    raise
                return path, e.reason
            if (item['mimeType'] != FOLDER or item.get('trashed') or item['name'] != expected['name']
                    or item.get('parents') != expected.get('parents')):
                return path, 'source_changed'
            return path, None

        with ThreadPoolExecutor(max_workers=4) as pool:
            self.invalid = {p: error for p, error in pool.map(check, paths) if error}

    def resolve(self, row, create=True):
        self.j.guard()
        parts = row['path'].split('/')
        require(len(parts) >= 3 and parts[0].isascii() and parts[0].isdigit()
                and len(parts[0]) == 4 and all(p and p not in ('.', '..') for p in parts)
                and parts[-1] == row['name'] and not row.get('unsafe_path'), 'unsafe_path')
        prefix = ''
        for segment in parts[:-1]:
            parent = self.known[prefix]
            prefix = (prefix + '/' + segment).lstrip('/')
            if prefix in self.invalid:
                raise Hold(self.invalid[prefix])
            if prefix in self.blocked:
                raise Hold(self.blocked[prefix])
            if prefix not in self.known:
                try:
                    self.known[prefix] = directory(self.j.d, parent, segment, create)
                except Hold as e:
                    self.blocked[prefix] = str(e)
                    raise
                except DriveError as e:
                    if e.hard:
                        raise
                    self.blocked[prefix] = e.reason
                    raise Hold(e.reason) from None
        return self.known[prefix]


def load_ledger(j):
    if 'repair41' in j.r:
        import plan41
        import repair41
        return repair41.replay(j, plan41.read_base(j)).latest
    # Never reconstruct a copy permission from a missing or corrupt ledger.
    latest = {item['id']: item for item in j.r['pilots']}
    refs = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for page in pool.map(j.load, j.r.get('ledger_pages', [])):
            refs.extend(page)
        refs.extend(j.r.get('ledger_tail', []))
        for batch in pool.map(j.load, refs):
            for record in batch['receipts']:
                key = record['id']
                old = latest.get(key)
                if old:
                    require(old['state'] not in TERMINAL and
                            old['attempts'] <= record['attempts'] <= 3, 'ledger_transition')
                latest[key] = record
    require(sum(v['state'] == 'VERIFIED' for v in latest.values()) ==
            j.r['counts']['verified'], 'ledger_count')
    return latest


def summary(latest, total):
    counts = Counter(dict(verified=0, copied=0, reused=0, failed=0, hold=0, bytes=0,
                          copied_bytes=0, unknown=0, retries=0, recovered=0))
    by_lane = defaultdict(Counter)
    for record in latest.values():
        state = record['state']
        lane = by_lane[record['lane']]
        lane[state] += 1
        counts['retries'] += max(0, record['attempts'] - 1)
        if state == 'VERIFIED':
            counts['verified'] += 1
            counts['bytes'] += record['bytes']
            lane['bytes'] += record['bytes']
            counts['recovered'] += int(record.get('recovered_from_intent', False))
            if record['reused'] and not record.get('recovered_from_intent'):
                counts['reused'] += 1
            else:
                counts['copied'] += 1
                counts['copied_bytes'] += record['bytes']
        elif state == 'FAILED':
            counts['failed'] += 1
        elif state in UNRESOLVED or state == 'HOLD':
            counts['hold'] += 1
            counts['unknown'] += int(state in UNRESOLVED)
    counts['pending'] = total - counts['verified'] - counts['failed'] - counts['hold']
    return dict(counts), dict(by_lane)


def quarantine(row, reason, prior=None):
    return {**(prior or {}), 'id': row['id'], 'path': row['path'], 'lane': row['lane'],
            'state': 'HOLD', 'attempts': (prior or {}).get('attempts', 0), 'reason': reason,
            'bytes': int(row['size']), 'quality': row.get('quality', 'UNKNOWN')}


def commit(j, latest, results, status, **extra):
    """Receipt chunks are immutable. Advance the published cursor only after readback."""
    r = j.r
    require('repair41' not in r and len({x['id'] for x in results}) == len(results), 'receipt_scope')
    for row in results:
        old = latest.get(row['id'])
        require((not old or old['state'] not in TERMINAL) and
                (old or {}).get('attempts', 0) <= row['attempts'] <= 3, 'ledger_transition')
    batch = dict(run=j.info, intent=r.get('inflight'), receipts=results, ended=now(), **extra)
    ref = j.blob('receipts', batch)
    tail = r.get('ledger_tail', []) + [ref]
    if len(tail) >= 100:
        page = j.blob('receipt-index', tail)
        r.setdefault('ledger_pages', []).append(page)
        tail = []
    r['ledger_tail'] = tail
    for item in results:
        latest[item['id']] = item
    r['counts'], r['by_lane'] = summary(latest, j.cp['total_eligible_original_files'])
    for lane, expected in r['scope']['lanes'].items():
        counters = r['by_lane'].setdefault(lane, {})
        counters['expected'] = expected
        counters['outstanding'] = expected - counters.get('VERIFIED', 0)
    r.pop('inflight', None)
    r.pop('heartbeat_partial', None)
    r['last_receipt'] = ref
    if extra.get('sample') and r.get('sample'):
        r['sample']['receipt'] = ref
    r['batches'] = r.get('batches', 0) + 1
    j.save(status)


def workers(j, pairs, slots, recover=False):
    """Stop admitting work on a global hard error. Never kill in-flight writes."""
    pending = iter(pairs)
    finished = []
    active = {}
    stopped = False
    heartbeat = time.monotonic()
    with ThreadPoolExecutor(max_workers=slots) as pool:
        while True:
            while not stopped and len(active) < slots:
                item = next(pending, None)
                if item is None:
                    break
                row, intent = item
                f = pool.submit(transfer.execute, j.d, row, intent, recover)
                active[f] = item
            if not active:
                break
            done, _ = wait(active, timeout=10, return_when=FIRST_COMPLETED)
            for f in done:
                del active[f]
                receipt = f.result()
                stopped |= receipt.get('global_stop', False)
                finished.append(receipt)
            if time.monotonic() - heartbeat >= 100:
                j.r['heartbeat_partial'] = j.blob('progress', finished)
                j.save('DRAINING' if stopped else 'COPYING', public=False)
                heartbeat = time.monotonic()
    for row, intent in pending:
        # Count the reserved attempt conservatively, even though it was not started.
        if recover:
            finished.append(dict(intent, state='COPY_RESULT_UNKNOWN', reason='recovery_interrupted'))
        else:
            finished.append(dict(intent, state='RETRY' if intent['attempts'] < 3 else 'HOLD',
                                 reason='not_dispatched_global_stop'))
    return finished


def recover_batch(j, latest, index, folders):
    if not j.r.get('inflight'):
        return
    intents = j.load(j.r['inflight'])['intents']
    partial = {v['id']: v for v in j.load(j.r['heartbeat_partial'])} if j.r.get('heartbeat_partial') else {}
    pairs, results = [], []
    for intent in intents:
        key = intent['id']
        require(key in index and latest.get(key, {}).get('state') not in TERMINAL,
                'unknown_or_repeated_intent')
        row = index[key]
        if key in partial:
            done = partial[key]
            require(intent['op'] == done['op'] and done['attempts'] == intent['attempts'],
                    'partial_identity')
            if done['state'] in ('RETRY', 'HOLD', 'FAILED'):
                results.append(done)
                continue
            intent = done
        try:
            require(folders.resolve(row, create=False) == intent['parent'], 'target_parent_changed')
        except Hold as e:
            results.append(quarantine(row, str(e), intent))
        else:
            pairs.append((row, intent))
    results += workers(j, pairs, 4, True)
    for rec in results:
        if rec['state'] == 'VERIFIED':
            rec['recovered_from_intent'] = True
    commit(j, latest, results, 'RECOVERED', recovery=True)
    require(not any(v.get('global_stop') for v in results), 'recovery_global_stop')


def recheck_unknown(j, latest, index, folders):
    # One delayed read-only check on a later runner. No fresh copy on an unknown.
    candidates = [r for r in latest.values() if r['state'] == 'COPY_RESULT_UNKNOWN'
                  and not r.get('rechecked') and
                  str((r.get('verification') or {}).get('run_id')) != str(j.info['run_id'])]
    for i in range(0, len(candidates), 25):
        pairs, results = [], []
        for old in candidates[i:i+25]:
            row = index[old['id']]
            try:
                require(folders.resolve(row, False) == old['parent'], 'target_parent_changed')
                pairs.append((row, old))
            except Hold as e:
                results.append(quarantine(row, str(e), old))
        results += workers(j, pairs, 4, True)
        for rec in results:
            rec['rechecked'] = True
            if rec['state'] == 'VERIFIED':
                rec['recovered_from_intent'] = True
        commit(j, latest, results, 'READ_ONLY_RECOVERY', recovery=True)
        require(not any(v.get('global_stop') for v in results), 'recovery_global_stop')


def do_batch(j, folders, latest, rows, bad, tune, queue, sample=False):
    start = getattr(j, '_batch_timer', time.monotonic())
    folders.reset()
    folders.check_sources(rows)
    pairs, results = [], []
    for row in rows:
        prior = latest.get(row['id'])
        try:
            require(not prior or prior['state'] == 'RETRY', 'ineligible')
            require(row['id'] not in bad, 'ambiguous_source')
            parent = folders.resolve(row, create=not prior)
            if prior:
                require(prior['parent'] == parent, 'target_parent_changed')
            pairs.append((row, transfer.make_intent(row, parent, prior)))
        except Hold as exc:
            results.append(quarantine(row, str(exc), prior))
        except ValueError:
            results.append(quarantine(row, 'changed_intent', prior))
    n = min(tune.slots, len(pairs))
    if pairs:
        dispatch = dict(run=j.info, at=now(), slots=n,
                        intents=[item[1] for item in pairs], sample=sample)
        j.r['inflight'] = j.blob('intents', dispatch)
        j.r['active_slots'] = n
        j.r['max_slots_used'] = max(n, j.r.get('max_slots_used', 0))
        j.save('COPY_INTENT', public=False)
        results += workers(j, pairs, n)
    j._batch_timer = time.monotonic()
    elapsed = j._batch_timer - start
    passed = [r for r in results if r['state'] == 'VERIFIED']
    size = sum(r['bytes'] for r in passed)
    metrics = tune.observe(j.d, len(passed), size, elapsed, len(queue), queue.bytes)
    j.r.update(active_slots=0, remaining_shards=queue.shards, batch_slots=n)
    perf = j.r.setdefault('throughput', dict(seconds=0, verified=0, bytes=0))
    perf['seconds'] += elapsed
    perf['verified'] += len(passed)
    perf['bytes'] += size
    perf['files_per_minute'] = 60 * perf['verified'] / max(.001, perf['seconds'])
    perf['MB_per_minute'] = 60 * perf['bytes'] / max(.001, perf['seconds']) / 1e6
    if sample and passed:
        j.r['sample'] = dict(run=j.info, lanes=sorted({r['lane'] for r in passed}),
                             verified=len(passed), bytes=size, slots=n, seconds=elapsed)
    commit(j, latest, results, 'SAMPLE_READBACK' if sample else 'COPYING',
           tuning=metrics, slots=n, seconds=elapsed, verified=len(passed), bytes=size, sample=sample,
           remaining_shards=queue.shards)
    if any(r.get('global_stop') for r in results):
        raise Hold('global_' + next(r['reason'] for r in results if r.get('global_stop')))
    return results


def audit(j, source, latest, stop):
    from controller import scan, load_scan
    for kind in ('source_final', 'target_final'):
        scan(j, kind, stop)
        if not j.r['scans'][kind].get('done'):
            return 'CONTINUE'
    report = inventory.reconcile(source, load_scan(j, 'target_final'),
                                 load_scan(j, 'source_final'), latest)
    refs = {}
    for category, entries in report.items():
        refs[category] = [j.blob(category, entries[i:i+2500]) for i in range(0, len(entries), 2500)]
    j.r['audit'] = dict(checked=now(), counts={k: len(v) for k, v in report.items()}, refs=refs)
    j.r['enabled'] = False
    counts = j.r['counts']
    if (any(v for k, v in report.items() if k != 'delta')
            or counts['verified'] != j.cp['total_eligible_original_files']
            or counts['bytes'] != j.r['scope']['bytes']):
        j.r.update(blockers=['reconciliation_exceptions'], next='review private exception lists')
        return 'PARTIAL_HOLD'
    j.r['next'] = 'preserve evidence; new source arrivals remain a separate delta'
    j.save('AUDIT_PASSED')
    return 'RECONCILED'


def migrate(j, source, stop):
    from controller import capacity
    r = j.r
    require(r.get('probe') and r.get('pilots') and r['scans']['target']['done'], 'preflight')
    latest = load_ledger(j)
    index = {v['id']: v for v in source if v['category'] == 'original'}
    require(index and set(latest) <= set(index), 'receipt_not_in_manifest')
    bad = inventory.ambiguous(source)
    folders = Folders(j, source)
    if r.get('inflight'):
        recover_batch(j, latest, index, folders)
        capacity(j)
    recheck_unknown(j, latest, index, folders)
    tune = adaptive.Adaptive(r.setdefault('adaptive', {}))
    queue = adaptive.Queue(v for k, v in index.items()
                           if k not in latest or latest[k]['state'] == 'RETRY')
    j.d.metrics()
    r['enabled'] = True
    r['next'] = 'continue verified manifest only; no new source enumeration by workers'
    if queue and not r.get('sample'):
        r['sample_run_id'] = j.info['run_id']
        # Persist and re-load a real, bounded, disjoint first wave in a new runner.
        results = do_batch(j, folders, latest, queue.take(25), bad, tune, queue, sample=True)
        require(any(v['state'] == 'VERIFIED' for v in results), 'no_sample_verified')
        r['sample']['receipt'] = r['last_receipt']
        r['next'] = 'verify first-wave receipts in a new runner and continue'
        return 'CONTINUE'
    if r.get('sample') and not r.get('runner_replay'):
        require(r['sample']['verified'] > 0, 'sample_hold')
        require(r['sample']['run']['run_id'] != j.info['run_id'], 'cross_runner_required')
        records = j.load(r['sample'].get('receipt', r['last_receipt']))['receipts']
        for rec in records:
            if rec['state'] != 'VERIFIED':
                continue
            row = index[rec['id']]
            require(folders.resolve(row, create=False) == rec['parent'], 'sample_parent')
            live = transfer.execute(j.d, row, rec, recover=True)
            require(live['state'] == 'VERIFIED' and live['target_id'] == rec['target_id'],
                    'sample_replay')
        r['runner_replay'] = dict(verified=r['sample']['verified'], run=j.info)
        j.save('RUNNER_REPLAY_VERIFIED')
    if queue:
        r.setdefault('formal_run_id', j.info['run_id'])
        j.cp['production_workflow_dispatched'] = True
    last_capacity = time.monotonic()
    retries = []
    while queue or retries:
        if stop():
            return 'CONTINUE'
        if time.monotonic() - last_capacity > 300:
            capacity(j)
            last_capacity = time.monotonic()
        if not queue:
            time.sleep(3)
            queue, retries = adaptive.Queue(retries), []
        results = do_batch(j, folders, latest, queue.take(tune.batch), bad, tune, queue)
        retries.extend(index[v['id']] for v in results if v['state'] == 'RETRY')
    if any(item['state'] == 'COPY_RESULT_UNKNOWN' and not item.get('rechecked')
           for item in latest.values()):
        r['next'] = 'delayed read-only reconciliation of an ambiguous result'
        return 'CONTINUE'
    if r.get('audit') and j.cp.get('production_migration_complete') is not True:
        previous = {key: r['scans'].get(key) for key in ('source_final', 'target_final')}
        r['previous_audit'] = j.blob('prior-audit', dict(report=r['audit'], scans=previous))
        for key in previous:
            r['scans'].pop(key, None)
        del r['audit']
    return audit(j, source, latest, stop)
