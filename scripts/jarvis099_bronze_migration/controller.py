"""R3 controller. Public output contains only fixed codes and aggregate counts."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sys
import time
import traceback
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import continuation
import eligibility
import inventory
import transfer
from drive import Drive, DriveError, FOLDER
from journal import Hold, Journal, REPO, child, encode, locate, now, require, run_info, sha

WORKFLOW = 'jarvis099-bronze-migration.yml'
DEADLINE = 305 * 60


def github(path, body=None):
    req = Request('https://api.github.com/repos/' + REPO + '/' + path,
                  headers={'Authorization': 'Bearer ' + os.environ['GH_TOKEN'],
                           'Accept': 'application/vnd.github+json',
                           'Content-Type': 'application/json'},
                  data=encode(body) if body else None)
    try:
        with urlopen(req, timeout=25) as response:
            return json.loads(response.read() or b'{}')
    except HTTPError as error:
        raise Hold('github_http_' + str(error.code)) from None


def check_owner(previous, info):
    # Fixed Actions concurrency serializes this entry. A heartbeat by itself
    # never grants permission to take over another execution.
    if not previous:
        return
    require(previous['repo'] == REPO and int(previous['run_id']) > 0, 'previous_owner')
    old = github(f"actions/runs/{int(previous['run_id'])}/attempts/{int(previous['attempt'])}")
    require(old['status'] == 'completed' and old['id'] == previous['run_id']
            and old['run_attempt'] == previous['attempt']
            and ('sha' not in previous or old['head_sha'] == previous['sha']), 'previous_owner_unconfirmed')


def review_pilots(j):
    if j.r.get('pilots'):
        return j.r['pilots']
    verified = []
    for old in j.cp['receipts']:
        path = old['path'].split('/')
        src, dst = j.cp['source_root_id'], j.cp['target_root_id']
        for segment in path[:-1]:
            src = child(j.d, src, segment)['id']
            dst = child(j.d, dst, segment)['id']
        obj = child(j.d, src, path[-1])
        row = dict(obj, path=old['path'], lane=old['source'], quality=old['source_quality'])
        receipt = transfer.pilot(j.d, row, dst, old)
        require(receipt['state'] == 'VERIFIED', 'pilot_changed')
        verified.append(receipt)
    require(len({v['id'] for v in verified}) == 2, 'pilot_duplicate')
    j.r['pilots'] = verified
    j.r['counts'] = dict(verified=2, copied=0, reused=2, bytes=sum(v['bytes'] for v in verified),
                         failed=0, hold=0, pending=None)
    return verified


def probe(j):
    # A private synthetic fixture doubles as a permanent preflight receipt.
    # Its copy is outside both the market manifest and the source hierarchy.
    if j.r.get('probe'):
        return
    value = encode(dict(type='marker-probe', origin=j.info, fixture=True))
    op = sha(value)
    ref = j.d.create(j.folder, 'probe-' + uuid4().hex + '.json', value)
    require(j.d.read(ref['id']) == value, 'probe_read')
    dest = j.d.copy(ref['id'], j.folder, 'probe-copy-' + op + '.json', op)
    live = j.d.get(dest['id'])
    require(live['parents'] == [j.folder] and not live['shared']
            and live.get('appProperties', {}).get('r3op') == op
            and j.d.read(dest['id']) == value, 'probe_marker')
    j.r['probe'] = dict(id=ref['id'], target_id=dest['id'], hash=op, run=j.info)


def scan(j, kind, stop):
    info = j.r.setdefault('scans', {}).setdefault(kind, {'started': now(), 'parts': []})
    if info.get('done'):
        return
    state = j.load(info['cursor']) if info.get('cursor') else {}
    root = j.cp[kind.split('_')[0] + '_root_id']

    def save(rows, snapshot):
        refs = []
        for i in range(0, len(rows), 2000):
            refs.append(j.blob(kind, rows[i:i+2000]))
        cursor = j.blob('cursor-' + kind, snapshot)
        info['parts'].extend(refs)
        info.update(cursor=cursor, pages=snapshot['pages'], objects=snapshot['count'],
                    done=snapshot['done'], observed_until=now())
        info['metrics'] = j.d.metrics()
        publish = snapshot['done'] or snapshot['pages'] - info.get('published_pages', 0) >= 90
        if publish:
            info['published_pages'] = snapshot['pages']
        j.save('INVENTORY_' + kind.upper(), publish)
        print('pages', info['pages'], 'objects', info['objects'], flush=True)

    inventory.scan(j.d, root, kind, state, save, stop)


def load_scan(j, kind):
    info = j.r['scans'][kind]
    require(info['done'], 'incomplete_manifest')
    rows = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        for batch in pool.map(j.load, info['parts']):
            rows.extend(batch)
    require(len(rows) == info['objects'], 'manifest_size')
    return rows


def freeze(j, rows):
    if j.cp.get('source_snapshot_manifest'):
        require(j.cp['source_snapshot_manifest']['sha256'] ==
                sha(encode(j.r['scans']['source']['parts'])), 'manifest_pin')
        return
    expected = [r for r in rows if r['category'] == 'original']
    index = {r['id']: r for r in expected}
    for old in j.r['pilots']:
        row = index.get(old['id'])
        require(row and old['path'] == row['path'] and transfer.same_source(old['source'], row),
                'pilot_snapshot_drift')
    manifest = j.r['scans']['source']
    j.cp['source_snapshot_manifest'] = dict(sha256=sha(encode(manifest['parts'])),
        index='r3.scans.source.parts', observed_from=manifest['started'],
        observed_until=manifest['observed_until'], immutable=True)
    j.cp['total_eligible_original_files'] = len(expected)
    j.r['scope'] = dict(categories=dict(Counter(r['category'] for r in rows)),
                        lanes=dict(Counter(r['lane'] for r in expected)),
                        bytes=sum(int(r['size']) for r in expected),
                        duplicate_or_unsafe=len(inventory.ambiguous(rows)))
    j.r['counts']['pending'] = len(expected) - len(j.r['pilots'])
    j.save('BASELINE_FROZEN')


def capacity(j):
    q = j.d.about()
    require(q.get('usage') is not None, 'storage_usage_unknown')
    free = int(q['limit']) - int(q['usage']) if q.get('limit') else None
    needed = j.r['scope']['bytes'] - j.r['counts']['bytes']
    # Drive omits limit for unlimited accounts. Never infer unlimited on missing usage.
    reserve = max(100_000_000, j.cp['total_eligible_original_files'] * 4096)
    gap = 0 if free is None else max(0, needed + reserve - free)
    j.r['capacity'] = dict(checked=now(), free_bytes=free, required_bytes=needed,
                           evidence_reserve=reserve, gap_bytes=gap)
    require(not gap, 'storage_shortfall')


def run(j, mode):
    stop = lambda: time.monotonic() - j.start > DEADLINE
    j.r.pop('continuation', None)
    j.r.update(blockers=[], next='read back pilots and freeze private manifest')
    if mode != 'inspect':
        j.r['enabled'] = True
    j.r['quota_at_start'] = j.d.about()
    review_pilots(j)
    probe(j)
    j.r['history'] = j.blob('run', dict(run=j.info, previous=j.r.get('history'),
                                       prior_revision=j.cp['revision'], probe=j.r['probe'],
                                       previous_status=j.cp['status'], prior_owner=j.r.get('prior_owner'),
                                       previous_failure=j.r.pop('failure', None),
                                       change='R3 sole publisher, page checkpoints, bounded recovery',
                                       tests='isolated regression suite passed before OAuth access'))
    j.save('PREFLIGHT_VERIFIED')
    for kind in ('source', 'target'):
        scan(j, kind, stop)
        if not j.r['scans'][kind].get('done'):
            return 'INVENTORY_PAUSED' if mode == 'inspect' else 'CONTINUE'
    rows = load_scan(j, 'source')
    freeze(j, rows)
    eligibility.bind(j, rows)
    if not j.r.get('inflight'):
        capacity(j)
    if mode == 'inspect':
        j.r['next'] = 'migrate after preflight and integrated regressions'
        return 'INSPECTED'
    from migration import migrate
    return migrate(j, rows, stop)


def main():
    j = None
    phase = 'bootstrap'
    try:
        info = run_info()
        mode = info['mode']
        require(info['branch'] == 'main' and info['workflow_sha'] == info['sha']
                and os.getenv('GITHUB_REPOSITORY') == REPO and os.getenv('GITHUB_EVENT_NAME') ==
                'workflow_dispatch' and mode in ('inspect', 'migrate', 'resume', 'plan-repair41',
                'repair41', 'resume-repair41', 'publish-only'), 'entry')
        if mode != 'inspect':
            require(os.path.isfile('migration.py'), 'migration_code_required')
            require(github('git/ref/heads/main')['object']['sha'] == info['sha'], 'main_changed')
        d = Drive()
        data = locate(d)
        cp = data[0]
        prev = cp.get('r3', {})
        if mode == 'plan-repair41':
            import plan41
            check_owner(prev['owner'], info)
            phase = 'read_only'
            plan41.plan(d, data, info)
            return 0
        if mode in ('repair41', 'resume-repair41', 'publish-only'):
            import repair41
            phase = 'repair41'
            check_owner(prev['owner'],info)
            # Keep j unset here. A failure must never invoke the R3 HOLD writer.
            return repair41.run(d,data,info,github,WORKFLOW,capacity,DEADLINE)
        require('repair41' not in prev and not (prev.get('audit') and cp['status'] == 'PARTIAL_HOLD'),
                'repair_route_required')
        if not continuation.allowed(cp, info):
            print('No eligible work')
            return 0
        if cp.get('production_migration_complete') and data[1].get('checkpoint_revision') == cp['revision'] and (
                data[1].get('production_migration_complete') and data[2]['modifiedTime'] <= data[4]['modifiedTime']):
            print('Already reconciled')
            return 0
        phase = 'owner'
        check_owner(prev.get('owner'), info)
        phase = 'private_journal'
        j = Journal(d, info, data)
        phase = 'execute'
        if cp.get('production_migration_complete'):
            require(prev.get('success_indexes'), 'completion_indexes_missing')
            j.save('RECONCILED')
            return 0
        before = continuation.signature(prev)
        status = run(j, mode)
        if status == 'CONTINUE':
            phase = 'continuation'
            continuation.enqueue(j, github, WORKFLOW, before)
            return 0
        if status == 'RECONCILED':
            phase = 'publish_indexes'
            continuation.index_success(j)
        j.save(status)
        return int(status in ('HOLD', 'PARTIAL_HOLD'))
    except Exception as exc:
        # Neither provider messages, tracebacks, response bodies nor paths go to Actions.
        reason = (exc.reason if isinstance(exc, DriveError) else
                  str(exc) if isinstance(exc, Hold) else type(exc).__name__)
        frames = [(os.path.basename(t.filename), t.lineno) for t in traceback.extract_tb(exc.__traceback__)]
        print('Controller stopped', phase, reason, 'frame', frames[-2:], flush=True)
        if j is not None:
            try:
                j.r.pop('continuation', None)
                j.r.update(active_slots=0, enabled=False, blockers=[reason], next='review HOLD and resume durable checkpoint',
                           failure=dict(phase=phase, reason=reason, frames=frames, run=j.info))
                j.save('HOLD')
            except Exception:
                print('State write not confirmed. Recover from the last verified checkpoint.')
        return 1


if __name__ == '__main__':
    sys.exit(main())
