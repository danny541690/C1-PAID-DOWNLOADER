"""Bronze-only continuation of proven gaps in the frozen IV2 transport queue.

The caller supplies the *complete* current stock (one pass), never a prefix of
the content scan. File names are positive leads, not acceptance or publication
evidence. No second ledger, inferred attempts, backdated coverage or downstream
updates. All mutations are through the Hub's existing, fenced Book.
"""
import json
import re
import time
from collections import Counter, defaultdict
from pathlib import Path

from bronze_auto.controller import task_identity
from bronze_auto.journal import ExistingDriveStore, StaleWriter, canonical, digest
from bronze_auto.policy import can_attempt, reserve_attempt, source_account
from bronze_auto.sources import HttpClient, SourceRegistry, default_specs
from . import official, recovery21
from .ledger import checked, put, require, reserve, stamp

_RATE = json.loads((Path(__file__).resolve().parents[1] / 'bronze_auto/config.json')
                   .read_bytes())['requests_per_hour']
_MARKET = {(s['provider'], s['dataset']) for s in default_specs()
           if s['provider'] in {'TWSE', 'TPEx', 'TAIFEX'}}
_IV = re.compile(r'(\w+)__(\d{4}-\d\d-\d\d)--(\d{4}-\d\d-\d\d)__[0-9a-f]{24}\.(json|csv)')
_R3 = re.compile(r'R3_(\w+)_(\d{4}-\d\d-\d\d)_[0-9a-f]{16}_[0-9a-f]{64}\.(json|csv)')
_FILING = re.compile(r'R3_(sii|otc)_(\d{4}-\d\d)_[0-9a-f]{16}_[0-9a-f]{64}\.html')
_TRANSIENT = {'READ_OR_FETCH_TimeoutError', 'READ_OR_FETCH_ConnectionResetError'}
_CIRCUIT = {'HTTP_401', 'HTTP_403', 'HTTP_429', 'HTTP_503', 'MAINTENANCE'}
_REF = ('id', 'name', 'parent', 'sha256', 'size')


def _clues():
    # The daily ledger has no flight/attempt closure proof for the isolated
    # November incident; the requested December sweep predates IV2's scope.
    yield 'TPEx', 'foreign_holdings', '2026-11-02', 'R3_RECONCILE_DRIVE_404_UNRESOLVED'
    for p, ds in sorted(_MARKET):
        yield p, ds, '2026-12-16', 'UNCONFIRMED_PRIOR_ATTEMPTS_AND_PUBLICATION'
    for day in range(28, 32):
        for ds in ('opt', 'fut'):
            yield 'TAIFEX', ds, f'2026-12-{day}', 'CHECK_DENIAL_AND_HISTORICAL_CONTRACTS'
    for month in ('09', '10', '11'):
        yield 'NDC', 'business', '2026-' + month, 'BUNDLE_SERIES_VINTAGE_REQUIRED'
    for ds in ('sii', 'otc'):
        yield 'MOPS', ds, '2026-11', 'CHECK_MONTH_AND_ISSUE_DATE_SEPARATELY'


def _span(name):
    m = _IV.fullmatch(name)
    if m and m[2] <= m[3]:
        return m[1], m[2], m[3]
    m = _R3.fullmatch(name)
    if m:
        return m[1], m[2], m[2]


def _match(item, ds, period):
    """Daily names are hints only. Ambiguous in-month containers stop refetch."""
    name = item['name']
    known = _span(name)
    if known and (item['provider'], known[0]) in _MARKET:
        return 'named' if known[0] == ds and known[1] <= period <= known[2] else None
    if item['provider'] == 'MOPS':
        filing = _FILING.fullmatch(name)
        if filing:
            return 'named' if (filing[1], filing[2]) == (ds, period) else None
    path = item['path'].split('/')
    if (period in name or period.replace('-', '') in name or period[:7] in path
            or period[:7] in name or period[:7].replace('-', '') in name):
        return 'ambiguous'


_PILOT_DAY = '2026-12-16'
_PILOT_PINS = {
    '49836129673': '447f7f785e2cbfcc2de04b3c1b8fe540da1a67cc606e77e122fd51e4cc743275',
    '49838028701': '4fbdc29a2161604cd7cd76078a1e87c7adc029810efac30c01a1ecaa7640a683',
}


def _pilot_index(ctx):
    """Resolve both immutable historical receipts under the authorized private root."""
    from bronze_auto.runtime import one, FOLDER
    folder = ctx.bronze
    for part in ('00_Shared_Data', 'Tasks', 'FD-BRONZE-DAILY-001'):
        m = one(ctx.d, folder, part)
        require(m['mimeType'] == FOLDER, 'PILOT_FOLDER')
        folder = m['id']
    require(digest(folder.encode()) == 'ba8a5c0dd8cd95da13ba0b15badfaf9764151b910ee94ccf4c0f82bf3e4ec911',
            'PILOT_ROOT_DRIFT')
    docs = []
    for run_id, pin in _PILOT_PINS.items():
        m = one(ctx.d, folder, 'PILOT-' + run_id + '.json')
        require(m['sha256Checksum'] == pin, 'PILOT_PIN_DRIFT')
        raw = ctx.read(dict(id=m['id'], name=m['name'], parent=folder, size=int(m['size']), sha256=pin))
        require(digest(raw) == pin, 'PILOT_BYTES_DRIFT')
        docs.append(json.loads(raw))
    folder = one(ctx.d, folder, 'PILOT-' + _PILOT_DAY)
    require(folder['mimeType'] == FOLDER, 'PILOT_DATE_FOLDER')
    return _pilot_rows(*docs), folder['id']


def _pilot_rows(first, replay):
    require(first['scope'] == replay['scope'] == _PILOT_DAY and
            first['run'] == replay['parent_run'] == '49836129673' and replay['run'] == '49838028701',
            'PILOT_LINEAGE')
    def index(doc):
        rows = [r for r in doc['rows'] if (r['source'], r['dataset']) in _MARKET]
        result = {(r['source'], r['dataset']): r for r in rows}
        require(len(rows) == len(result) == 16 and set(result) == _MARKET, 'PILOT_KEYS')
        return result
    old, new = index(first), index(replay)
    result = {}
    for (p, ds), r in new.items():
        prior = old[p, ds]
        task, = SourceRegistry().plan(dict(provider=p, dataset=ds), _PILOT_DAY, _PILOT_DAY)['tasks']
        unit = digest(canonical([p, ds, _PILOT_DAY, task['request_url'], task['request']['body'] or '']))
        require(all(prior[x] == r[x] for x in ('unit', 'folder', 'file', 'sha256', 'bytes', 'attempt',
                                              'requested', 'url', 'body'))
                and r['unit'] == unit and prior['calls'] == r['attempt'] and prior['existing'] is False
                and r['replay'] is True and r['existing'] is True and r['calls'] == 0
                and r['state'] == 'STRUCTURE_OK' and r['period'] == r['requested'] == _PILOT_DAY
                and r['url'] == task['request_url'] and r['body'] == (task['request']['body'] or '')
                and 0 < r['bytes'] <= 100000000, 'PILOT_REQUEST_DRIFT')
        result[task_identity(task)] = dict(task=task, old=r, prior_state=prior['state'],
            first_run=first['run'], replay_run=replay['run'], first_finished=first['finished'])
    return result


def _restore(ctx, b, w, k, item, f, pilot_folder):
    """Restore only original bytes. No source API calls, including unblocking probes."""
    from bronze_auto.runtime import one, FOLDER
    row = w['tasks'][k]
    if row['status'] in ('PENDING_WRITE', 'SAVE_INTENT'):
        _verify(ctx, b, w, k)
        return
    t, old = item['task'], item['old']
    try:
        require(k not in b.state['jobs'] and k not in ctx.cp['tasks']
                and k not in b.state['attempts'], 'PRIOR_TASK_REQUIRES_RECONCILIATION')
        require(not f['refs'] and not f['ambiguous'] and not f.get('same_hash'),
                'EXISTING_CANDIDATE_CHECK_IN_CONTENT_AUDIT')
        require(not _restricted(b.state, t), 'RESTRICTED_STOCK_REQUIRES_RECONCILIATION')
        folder = one(ctx.d, pilot_folder, t['provider'])
        require(folder['mimeType'] == FOLDER and folder['id'] == old['folder'], 'PILOT_PARENT_DRIFT')
        name = old['unit'] + '-' + str(old['attempt']) + '.bin'
        m = one(ctx.d, folder['id'], name)
        require(m['id'] == old['file'] and int(m['size']) == old['bytes']
                and m['sha256Checksum'] == old['sha256'], 'PILOT_METADATA_DRIFT')
        source = dict(id=m['id'], parent=folder['id'], name=name, size=old['bytes'], sha256=old['sha256'])
        row.update(source=source, prior_downloads=old['attempt'], prior_state=item['prior_state'],
                   evidence=dict(pins=_PILOT_PINS, unit=old['unit'], receipt_rows=old['rows'],
                                 acquisition_upper_bound=item['first_finished']))
        body = ctx.read(source)
        require(len(body) == old['bytes'] and digest(body) == old['sha256'], 'PILOT_CONTENT_DRIFT')
        # Legacy fetch() returned only on HTTP 200. No new HTTP or publication timestamp.
        response = dict(status=200, request_url=t['request_url'], complete=True, truncated=False,
                        evidence='PINNED_PILOT_FETCH_AND_REPLAY')
        verdict = official.verify(t, dict(response, body=body), body)
        require(verdict['status'] == 'ACCEPTED' and verdict['period'] == t['period']
                and verdict['meta']['observed_first'] == t['period'] and verdict['row_count'] > 0,
                'PILOT_NATIVE_VALIDATION')
        count = verdict['row_count']
        if t['provider'] == 'TWSE' and t['dataset'] == 'lending' and count == old['rows'] - 1:
            parsed, _ = official._parse(t, body, response)
            require(parsed.get('lending_total'), 'PILOT_TOTAL_NOT_BOUND')
            row['evidence']['aggregate_rows'] = 1
            count += 1
        require(count == old['rows'], 'PILOT_ROW_DRIFT')
        row['source_validation'] = verdict
        store = _store(ctx, t)
        require(not _live(store, t), 'LIVE_CANDIDATE_REQUIRES_RECONCILIATION')
        ext = '.csv' if t['provider'] == 'TAIFEX' else '.json'
        name = t['dataset'] + '__' + _PILOT_DAY + '--' + _PILOT_DAY + '__' + old['sha256'][:24] + ext
        ref = reserve(store, name, body)
    except Exception as exc:
        _fail(b, w, k, _error(exc))
        return
    row.update(status='SAVE_INTENT', ref=ref, response=response,
               response_sha256=old['sha256'], reused=False)
    b.commit('BRONZE_RESTORE_INTENT', key=k, source=source, ref=ref)
    try:
        put(store, ref, body)
    except Exception as exc:
        row['write_error'] = _error(exc)
        b.log('BRONZE_NATIVE_WRITE_UNCERTAIN', key=k, reason=row['write_error'], ref=ref)
    _verify(ctx, b, w, k)


def _restricted(s, t):
    for d in s['bronze_audit'].get('restricted', ()):
        parts = d['parts']
        if (parts[:1] == [t['period'][:4]] and
                (len(parts) < 2 or parts[1].lower() == t['provider'].lower())):
            return True
    return False


def _stock(s, inventory, pilots=None):
    reasons = {(p, ds, day): reason for p, ds, day, reason in _clues()}
    for k in s.get('frozen', ()):
        j = s['jobs'][k]
        if not j.get('bronze') and j['provider'] in ('TPEx', 'TAIFEX', 'NDC', 'MOPS'):
            reasons.setdefault((j['provider'], j['dataset'], j['requested']),
                               'RECONCILE_PRIOR_JOB')
    findings, targets = {}, defaultdict(list)
    for (p, ds, day), reason in reasons.items():
        f = dict(provider=p, dataset=ds, period=day, reason=reason,
                 refs=[], ambiguous=[], status='NO_PATH_MATCH')
        findings[p, ds, day] = f
        targets[p].append(f)
    hashes = {x['old']['sha256']: findings[x['task']['provider'], x['task']['dataset'], _PILOT_DAY]
              for x in (pilots or {}).values()}
    for item in inventory:
        if item.get('sha256') in hashes:
            hashes[item['sha256']].setdefault('same_hash', []).append(item['id'])
        p = item['provider']
        if p not in targets:
            continue
        # Include misplaced explicit dated files. A ZIP or unclassified object
        # in the target period remains a reconciliation item, never proof of loss.
        for f in targets[p]:
            match = _match(item, f['dataset'], f['period'])
            if match:
                ref = {a: item.get(a) for a in _REF}
                if match == 'named':
                    f['refs'].append(ref)
                    f['status'] = 'PRESENT_REQUIRES_CONTENT_CHECK'
                else:
                    f['ambiguous'].append(ref)
                    if not f['refs']:
                        f['status'] = 'UNRESOLVED_CONTAINER_OR_ALIAS'
    return findings


def _store(ctx, t):
    if not hasattr(ctx, 'd'):  # Offline test store only.
        return ctx.native(t, t['period'])
    from bronze_auto.runtime import one
    year = one(ctx.d, ctx.bronze, t['period'][:4])['id']
    provider = one(ctx.d, year, t['provider'])['id']
    folder = one(ctx.d, provider, t['period'][:7])['id']
    return ExistingDriveStore(ctx.d, folder, provider, expected_task_name=t['provider'])


def _live(store, t):
    # Re-list the unique actual destination just before GET and again before
    # reserving a write. Do not infer absence from a possibly stale inventory.
    rows = store.drive.children(store.folder_id) if hasattr(store, 'drive') else store.children()
    return [x['id'] for x in rows if _match(
        dict(name=x['name'], path=t['period'][:7], provider=t['provider']),
        t['dataset'], t['period'])]


def _history(ctx, b, k, j, a):
    s = b.state
    route = recovery21._bound_tpex(k, j)
    old = ctx.cp['tasks'][k]
    prior = old['response']
    require(old['status'] == 'EXHAUSTED' and not old.get('accepted_versions')
            and not old.get('native_current') and old.get('last_capture_failed') is True
            and prior['status'] == j['prior_http'] and prior['status'] in (0, 522, 525)
            and old.get('active_attempt_kind') == 'SOURCE_READ', 'RECONCILE_PRIOR_CAPTURE')
    if old.get('pending_ref'):
        ref = old['pending_ref']
        body = ctx.read(ref)
        require(digest(body) == ref['sha256'] and len(body) == int(ref['size'])
                and ref['name'] == 'BLOB--raw--' + ref['sha256'] + '.bin'
                and (prior['status'] != 0 or not body), 'OLD_CAPTURE_UNRESOLVED')
    # A different date may establish the route's availability. It must never
    # supply a price or a coverage credit for the missing date.
    proof, = a['recovery_evidence']
    q = proof['verified_key']
    ref = proof['reference']
    source = s['publish_references'][q]
    info = source['info']
    other = s['jobs'][q]
    require(a['generation'] == 1 and proof['kind'] == 'SOURCE_RECOVERED'
            and proof['independently_verified'] is True and q != k
            and recovery21._bound_tpex(q, other) == route
            and source['ref'] == ref and ref['sha256'] == proof['sha256']
            and info.get('independent_fetch') is True and info['observed_at'] == proof['observed_at']
            and recovery21._instant(info['observed_at']) > recovery21._instant(prior['observed_at'])
            and info['request_url'] == other['task']['request_url'], 'ROUTE_PROOF_MISSING')
    raw = checked(b.store, ref)
    result = official.verify(other['task'], dict(info, body=raw), raw)
    require(result['status'] == 'ACCEPTED' and result['period'] == other['requested']
            and result['row_count'] > 0, 'ROUTE_PROOF_INVALID')
    witnesses = [z for z in s['frozen'] if z != k and s['jobs'][z].get('provider') == 'TPEx'
                 and s['jobs'][z].get('dataset') != j['dataset']
                 and s['jobs'][z].get('bronze', {}).get('period') == j['requested']
                 and s['jobs'][z]['bronze'].get('status') == 'ACCEPTED'
                 and s['jobs'][z]['bronze'].get('meta', {}).get('readback_verified') is True]
    require(witnesses and official.is_trading_day(j['requested']), 'TRADE_DAY_UNCONFIRMED')
    return dict(witness=witnesses[0], recovery=q, recovery_sha256=ref['sha256'],
                failed_capture=old.get('pending_ref'))


def _blocked(s, w, p):
    if p in w['paused']:
        return True
    for q, j in s['jobs'].items():
        if j['provider'] == p:
            if j.get('error', {}).get('reason') in _CIRCUIT:
                return True
            if s.get('publish_attempts', {}).get(q, {}).get('terminal') in _CIRCUIT:
                return True
            if s.get('publish_errors', {}).get(q, {}).get('reason') in _CIRCUIT:
                return True
    return False


def _budget(j, row, attempt):
    """Account for every debit since the prior error, across Hub restarts."""
    prior = j['error']['attempt']
    require(attempt and attempt['contract'] in ('GOV1_NEW_TOTAL_3', 'LEGACY_DAILY_5_PLUS_5')
            and all(attempt[field] == prior[field] for field in (
                'contract', 'generation', 'cycle_start_download', 'cycle_start_repair',
                'incident_repair', 'lifetime_repair', 'limit_download', 'limit_repair',
                'recovery_evidence', 'legacy_unknown'))
            and all(attempt[field] == prior[field] + row.get('calls', 0)
                    for field in ('lifetime_download', 'incident_download'))
            and can_attempt(attempt, 'download'), 'BUDGET_CONSUMED_OR_UNKNOWN')


def _fail(b, w, k, reason, *, retry=False, pause=False, pending=False):
    row = w['tasks'][k]
    attempt = b.state['attempts'].get(k) or {}
    if retry and not can_attempt(attempt, 'download'):
        retry = False
    status = ('PENDING_WRITE' if pending else 'PAUSED' if pause else
              'RETRY' if retry else 'HOLD')
    level = 'L3' if pause else 'L1' if retry else 'L2'
    if pause:
        w['paused'][row['provider']] = dict(reason=reason, at=stamp(), key=k)
    if retry:
        row['after'] = time.time() + 30 * 2 ** min(5, row.get('calls', 0))
    if row.get('status') != status or row.get('reason') != reason:
        detail = dict(reason=reason, level=level, run=b.run, revision=b.rev, at=stamp(),
                      download=attempt.get('lifetime_download'), repair=attempt.get('lifetime_repair'))
        row.setdefault('errors', []).append(detail)
        b.log('BRONZE_SOURCE_ISSUE', key=k, detail=detail)
    row.update(status=status, level=level, reason=reason)


def _error(exc):
    if isinstance(exc, StaleWriter):
        raise exc
    if type(exc) is ValueError and re.fullmatch('[A-Z][A-Z0-9_]{1,64}', str(exc)):
        return str(exc)
    return type(exc).__name__


def _verify(ctx, b, w, k):
    """Reconcile only the reserved ID. A missing receipt never authorizes a POST."""
    row = w['tasks'][k]
    ref = row['ref']
    task = row.get('pilot_task') or b.state['jobs'][k]['task']
    if row.get('read_checks', 0) >= 3:
        return
    row['read_checks'] = row.get('read_checks', 0) + 1
    try:
        if row.get('pilot_task'):
            require(task_identity(task) == k and row['source']['sha256'] == ref['sha256'],
                    'PILOT_BINDING_DRIFT')
        else:
            recovery21._bound_tpex(k, b.state['jobs'][k])
        store = _store(ctx, task)
        require(store.folder_id == ref['parent'], 'PARENT_DRIFT')
        body = ctx.read(ref)
        require(digest(body) == ref['sha256'] == row['response_sha256']
                and len(body) == int(ref['size']), 'CONTENT_DRIFT')
        require(_live(store, task) == [ref['id']], 'AMBIGUOUS_AFTER_WRITE')
        receipt = official.verify(task, dict(row['response'], body=body), body)
        require(receipt['status'] == 'ACCEPTED' and receipt['period'] == task['period']
                and receipt['row_count'] > 0 and receipt['meta']['readback_verified'] is True
                and receipt['meta']['sha256'] == ref['sha256']
                and receipt['meta']['observed_first'] == task['period'], 'NATIVE_NOT_VERIFIED')
    except Exception as exc:
        _fail(b, w, k, 'READBACK_' + _error(exc), pending=True)
        return
    w['accepted'][k] = dict(provider=task['provider'], dataset=task['dataset'],
                            period=task['period'], ref=ref, acceptance=receipt,
                            reused=row['reused'], restored='pilot_task' in row)
    row.update(status='NATIVE_READBACK', level='L0', reason='FINANCIAL_CHECK_REQUIRED')
    b.log('BRONZE_NATIVE_VERIFIED', key=k, ref=ref, rows=receipt['row_count'], financial_pass=False)


def _fetch(ctx, b, w, k, j, f, deadline):
    s = b.state
    row = w['tasks'][k]
    t, p = j['task'], j['provider']
    if row['status'] in ('SAVE_INTENT', 'PENDING_WRITE'):
        _verify(ctx, b, w, k)
        return
    if row['status'] == 'FETCH_INTENT':
        _fail(b, w, k, 'INTERRUPTED_FETCH_RECONCILE_ONLY')
        return
    if row['status'] not in ('READY', 'RETRY'):
        return
    if _restricted(s, t):
        _fail(b, w, k, 'RESTRICTED_STOCK_REQUIRES_RECONCILIATION')
        return
    if (any(k in s.get(field, {}) for field in
            ('pending', 'uncertain', 'native_pending', 'publish_pending', 'publish_references', 'revisions'))
            or s.get('publish_attempts', {}).get(k, {}).get('inflight')
            or j.get('raw_ref') or j.get('bronze') or j.get('replay')):
        _fail(b, w, k, 'PRIOR_BYTES_OR_OPERATION_REQUIRES_RECONCILIATION')
        return
    if f['refs'] or f['ambiguous']:
        _fail(b, w, k, 'EXISTING_CANDIDATE_CHECK_IN_CONTENT_AUDIT')
        return
    if _blocked(s, w, p):
        _fail(b, w, k, 'PROVIDER_RECOVERY_REQUIRED', pause=True)
        return
    now = time.time()
    if max(j.get('after', 0), row.get('after', 0), s.get('source_cooldown', {}).get(p, 0)) > now:
        return
    a = s['attempts'].get(k)
    try:
        require(j['status'] == 'RETRY' and j['error']['stage'] == 'FETCH'
                and j['error']['level'] == 'L1' and j['error']['reason'] in _TRANSIENT,
                'NOT_TRANSIENT_TRANSPORT')
        _budget(j, row, a)
        row['evidence'] = _history(ctx, b, k, j, a)
        store = _store(ctx, t)
        row['live_candidates'] = _live(store, t)
        require(not row['live_candidates'], 'LIVE_CANDIDATE_REQUIRES_RECONCILIATION')
    except Exception as exc:
        _fail(b, w, k, _error(exc))
        return
    if time.monotonic() + 80 >= deadline:
        return
    account = source_account(p)
    now = time.time()
    recent = [q for q in s['quota'] if now - q[1] < 3600]
    if sum(q[2] for q in recent if q[0] == account) + 1 > _RATE[account]:
        row.update(reason='WAIT_FOR_SHARED_QUOTA', after=now + 900)
        return
    attempt = reserve_attempt(a, 'download')
    s['quota'] = recent + [[account, now, 1]]
    row.update(status='FETCH_INTENT', attempt=attempt, calls=row.get('calls', 0) + 1)
    # No Book.commit belongs inside a provider exception handler.
    b.commit('BRONZE_FETCH_INTENT', key=k, attempt=attempt, generation=a['generation'])
    try:
        resp = HttpClient(timeout=28, environment={}).request(t)
    except Exception as exc:
        _fail(b, w, k, 'FETCH_' + _error(exc), retry=isinstance(exc, (TimeoutError, ConnectionError)))
        return
    info = official.inspect(t, resp)
    body = resp.get('body', b'')
    row['response'] = {x: resp.get(x) for x in (
        'request_url', 'observed_at', 'status', 'complete', 'truncated')}
    row['response_sha256'] = digest(body)
    if not resp.get('observed_at') or resp.get('request_url') != t['request_url']:
        _fail(b, w, k, 'SOURCE_OR_ACQUISITION_TIME_UNKNOWN')
        return
    if (info['status'] != 'ACCEPTED' or info['period'] != t['period'] or info['row_count'] <= 0
            or info['meta'].get('observed_first') != t['period']):
        why = info['reason'] if info['status'] != 'ACCEPTED' else 'UNEXPECTED_OBSERVATIONS'
        pause = why in _CIRCUIT or 'MAINTENANCE' in why
        _fail(b, w, k, why, pause=pause, retry=not pause and info['status'] == 'RETRY')
        return
    name = t['dataset'] + '__' + t['period'] + '--' + t['period'] + '__' + digest(body)[:24] + '.json'
    try:
        live = _live(store, t)
        if live:
            require(len(live) == 1, 'MULTIPLE_CONCURRENT_CANDIDATES')
            ref = store.get(live[0])
            require(ref['name'] == name and ref['sha256'] == digest(body)
                    and int(ref['size']) == len(body), 'CONCURRENT_CANDIDATE_CONFLICT')
        else:
            ref = reserve(store, name, body)
    except Exception as exc:
        _fail(b, w, k, _error(exc))
        return
    row.update(status='SAVE_INTENT', ref=ref, reused=bool(live))
    b.commit('BRONZE_NATIVE_SAVE_INTENT', key=k, ref=ref, reuse=bool(live))
    if not live:
        try:
            put(store, ref, body)
        except Exception as exc:
            row['write_error'] = _error(exc)
            b.log('BRONZE_NATIVE_WRITE_UNCERTAIN', key=k, reason=row['write_error'], ref=ref)
    _verify(ctx, b, w, k)


def run(ctx, b, inventory, deadline):
    """Run once per wake, after full inventory, with an absolute monotonic deadline."""
    require(b.scope == 'bronze_audit' and not b.readonly, 'BRONZE_WRITER_REQUIRED')
    s = b.state
    w = s['bronze_audit'].setdefault('source_work',
        dict(tasks={}, accepted={}, paused={}, findings=[], eligible=[]))
    pilots, pilot_folder = {}, None
    if hasattr(ctx, 'd'):
        try:
            pilots, pilot_folder = _pilot_index(ctx)
        except Exception as exc:
            w['pilot_hold'] = _error(exc)
    findings = _stock(s, inventory, pilots)
    w['findings'] = list(findings.values())
    for k in s.get('frozen', ()):
        j = s['jobs'][k]
        if j.get('bronze') or j['provider'] not in ('TPEx', 'MOPS', 'TAIFEX', 'NDC'):
            continue
        p, ds, period = j['provider'], j['dataset'], j['requested']
        f = findings[p, ds, period]
        f.setdefault('keys', []).append(k)
        row = w['tasks'].setdefault(k, dict(provider=p, dataset=ds, period=period,
            status='READY', prior=j['status'], prior_error=j.get('error')))
        if p == 'TPEx' and ds in ('prices', 'institutional') and j['status'] == 'RETRY':
            if k not in w['eligible']:
                w['eligible'].append(k)
        elif row['status'] == 'READY':
            pause = _blocked(s, w, p)
            reason = ('PROVIDER_RECOVERY_REQUIRED' if pause else
                      'FILING_MONTH_OR_SCHEMA_UNPROVEN' if p == 'MOPS' else 'NO_DOWNLOAD_PROOF')
            _fail(b, w, k, reason, pause=pause)
    for k in w['eligible']:
        row = w['tasks'][k]
        if time.monotonic() + 30 >= deadline:
            break
        if row['status'] in ('NATIVE_READBACK', 'HOLD', 'PAUSED') or row.get('read_checks', 0) >= 3:
            continue
        j = s['jobs'][k]
        f = findings[j['provider'], j['dataset'], j['requested']]
        before = (row['status'], row.get('after'), row.get('read_checks'))
        _fetch(ctx, b, w, k, j, f, deadline)
        if before != (row['status'], row.get('after'), row.get('read_checks')):
            b.commit('BRONZE_SOURCE_RESULT', key=k, status=row['status'])
    for k, item in pilots.items():
        t = item['task']
        f = findings[t['provider'], t['dataset'], t['period']]
        f.update(reason='PINNED_ORIGINAL_RECONCILIATION', keys=[k])
        row = w['tasks'].setdefault(k, dict(provider=t['provider'], dataset=t['dataset'],
            period=t['period'], status='READY', pilot_task=t))
        if row['status'] in ('NATIVE_READBACK', 'HOLD') or row.get('read_checks', 0) >= 3:
            continue
        if time.monotonic() + 60 < deadline:
            _restore(ctx, b, w, k, item, f, pilot_folder)
            b.commit('BRONZE_SOURCE_RESULT', key=k, status=row['status'])
    rows = w['tasks']
    counts = Counter(x['status'] for x in rows.values())
    w.update(status_counts=dict(counts), qualified=False,
             restored=sum(r.get('restored', False) for r in w['accepted'].values()),
             new=sum(not r['reused'] for r in w['accepted'].values()),
             reused=sum(r['reused'] for r in w['accepted'].values()),
             held=counts['HOLD'] + counts['PAUSED'],
             pending=[k for k, x in rows.items() if x['status'] in ('PENDING_WRITE', 'SAVE_INTENT')],
             retry=[k for k, x in rows.items() if x['status'] in ('READY', 'RETRY')])
    return w
