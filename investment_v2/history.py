"""Private historical partitions. A cursor counts reconciled groups, never passes.

One commit owner, no cross-worker state or Drive writes. A batch has one durable
processing intent, one save reservation and one readback commit. The historical
archive already audited by inventory.groups is referenced, never copied as new
data. The Drive reader owns bounded GET backoff. No second network retry loop.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import io
import json
from itertools import islice
import time

from bronze_auto.journal import canonical, digest
from . import inventory, pipeline
from .ledger import require, checked

BATCH = 24
BYTES = 8 * 1024**2
MAX_ATTEMPTS = 3
PREVIOUS = inventory.HANDOFF_SHA256


def _left(deadline):
    if deadline is None:
        return float('inf')
    return deadline - (time.time() if deadline > 1_000_000_000 else time.monotonic())


def _hash(value):
    return digest(canonical(value))


def _line(value):
    return gzip.compress(canonical(value) + b'\n', compresslevel=3, mtime=0)


def _plan(group, allow, last):
    t = group[0]
    retained = t.get('prior', False)
    if retained and (t['prior_status'] == 'CANDIDATE' or t['task'] not in allow):
        return 'RETAIN', last
    if any(x.get('gate', 'PROBE_BRONZE') != 'PROBE_BRONZE' for x in group):
        return 'HOLD_SCOPE', last
    if last >= MAX_ATTEMPTS:
        return 'HOLD_BUDGET', last
    return 'CONVERT', last + 1


def _record(ctx, group, plan):
    action, used = plan
    t = group[0]
    base = dict(group=group, action=action, used=used)
    if action == 'RETAIN':
        return _line(dict(base, status=t['prior_status'], level=t['prior_level'],
                          issues=t['prior_issues'], handoff=PREVIOUS))
    if action != 'CONVERT':
        return _line(dict(base, status='QUARANTINE', level='L3', issues=[action]))
    phase = 'READ'
    try:
        bodies = [ctx.read(r) for r in group]
        phase = 'CONVERT'
        saved = canonical(pipeline.convert(group, bodies))
        candidate = json.loads(saved)
        del saved
        phase = 'LOCAL_REPLAY'
        verification = pipeline.audit(group, candidate, bodies)
        require(verification['bronze_replayed'], 'REPLAY_MISSING')
        del bodies
        return _line(dict(base, status=candidate['status'], level=candidate['level'],
                          issues=candidate['issues'], candidate=candidate,
                          replay=verification['payload_sha256']))
    except Exception as exc:
        # Do not expose vendor responses, URIs or exception messages in logs.
        code = getattr(exc, 'code', None)
        level = 'L3' if code in (401,403) else ('L1' if isinstance(exc, TimeoutError)
                 or getattr(exc, 'transient', False) else 'L2')
        reason = str(exc) if isinstance(exc,ValueError) and str(exc) in (
            'PARENT_CHANGED','NAME_CHANGED','REVISION_CHANGED','BRONZE_DRIFT',
            'BRONZE_REPLAY_MISMATCH','RECEIPT_DRIFT','X17_ROLE_OR_PERIOD') else type(exc).__name__
        return _line(dict(base,status='QUARANTINE',level=level,issues=[phase+'_'+reason],
                          error=dict(phase=phase, code=code if type(code)==int else None,
                                     reason=reason, attempts=used, cause='OBSERVED_ONLY')))


def _validate(record, expected_index, plan):
    g = record['group']
    require(all(t['group_index'] == expected_index for t in g) and
            [record['action'],record['used']] == list(plan), 'HISTORY_RECORD_ID')
    t = g[0]
    action = record['action']
    if action == 'RETAIN':
        require(len(g) == 1 and t['prior'] and record['status'] == t['prior_status']
                and record['issues'] == t['prior_issues'] and record['level'] == t['prior_level']
                and record['handoff'] == PREVIOUS and t['prior_bundle_sha256']
                and 'candidate' not in record, 'HISTORY_PRIOR')
        return t['prior_counts']
    if 'candidate' not in record:
        require(record['status']=='QUARANTINE' and record['issues'] and
                (action.startswith('HOLD_') or 'error' in record), 'HISTORY_MISSING')
        return {}
    candidate = record['candidate']
    receipt = pipeline.audit(g, candidate)
    require(action == 'CONVERT' and receipt['payload_sha256'] == record['replay']
            and all(record[k] == candidate[k] for k in ('level','issues','status')),
            'HISTORY_CANDIDATE')
    return receipt['counts']


def apply(ctx, b, key, item, data):
    """Book.recover callback. No commit and no second Bronze download on restart."""
    meta = item['metadata']
    intent = b.state['history_intent']
    start = b.state['cursor']
    plans = intent['plans']
    require(key == intent['key'] and meta['intent'] == _hash(intent)
            and intent['start'] == start and digest(data) == item['ref']['sha256']
            and len(data) == item['ref']['size'], 'HISTORY_FENCE')
    tally = Counter()
    lanes = Counter()
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        header = json.loads(next(stream))
        require(header == meta, 'HISTORY_HEADER')
        for offset, plan in enumerate(plans):
            record = json.loads(next(stream))
            require(_hash(record['group']) == intent['inputs'][offset], 'HISTORY_INPUT')
            counts = _validate(record, start+offset, plan)
            lane = record['group'][0]['provider']
            lanes[lane] += 1
            tally['files'] += len(record['group'])
            tally['groups'] += 1
            tally[record['status']] += 1
            tally['issues'] += len(record['issues'])
            tally['held_or_partial'] += int(record['status'] != 'CANDIDATE')
            prefix = 'retained' if record['action'] == 'RETAIN' else 'new'
            tally[prefix] += 1
            for k in ('raw','silver','gold'):
                tally[prefix+'_'+k] += counts.get(k,0)
        require(not stream.read(1), 'HISTORY_EXTRA_ROW')
    end = start + len(plans)
    require(tally['groups'] == sum(lanes.values()) == len(plans)
            and end <= inventory.GROUP_COUNT, 'HISTORY_TOTALS')
    ref = item['ref']
    history = b.state['history']
    require(meta.get('previous') == (history[-1]['ref'] if history else None), 'HISTORY_PARENT')
    history.append(dict(start=start,end=end,ref=ref))
    del history[:-8]  # Older references remain linked from each segment and full checkpoint.
    for k, values in (('history_counts',tally),('history_lanes',lanes)):
        acc = Counter(b.state.get(k,{}))
        acc.update(values)
        b.state[k] = dict(acc)
    b.state['cursor'] = end
    b.state['history_issues'] = b.state['history_counts']['issues']
    b.state['history_segments'] = b.state.get('history_segments',0) + 1
    del b.state['history_intent']
    b.log('HISTORY_APPLY',key=key,start=start,end=end,ref=ref,counts=dict(tally),
          lanes=dict(lanes),financial_coverage=None,research='HOLD')


def _recover(ctx, b):
    is_history = lambda k: k.startswith('history/')
    unresolved = set(b.state.get('uncertain',{})) | set(b.state['pending'])
    if not any(map(is_history, unresolved)):
        return
    if all(map(is_history, unresolved)):
        b.recover(lambda key,item,data: apply(ctx,b,key,item,data))
    else:
        # The Hub owns unrelated uncertain writes. Do not call it with a history callback.
        for key,item in list(b.state['pending'].items()):
            if is_history(key):
                apply(ctx,b,key,item,checked(b.store,item['ref']))
                del b.state['pending'][key]
    b.commit('HISTORY_CHECKPOINT',cursor=b.state['cursor'])


def _chunk(iterator, first, limit, previous, allow):
    batch = [first]
    total = sum(r['size'] for r in first)
    retain_only = first[0].get('prior') and not allow
    upper = min(limit, inventory.PRIOR_COUNT if retain_only else BATCH)
    if previous:
        upper = len(previous['plans'])
    extra = None
    while len(batch) < upper:
        row = next(iterator, None)
        if row is None:
            break
        size = sum(t['size'] for t in row)
        if not previous and ((not retain_only and total+size > BYTES) or
                bool(row[0].get('prior')) != bool(first[0].get('prior'))):
            extra = row
            break
        batch.append(row)
        total += size
    return batch, extra


def run(ctx, b, workers, deadline, limit=None):
    """Dispatch sequential batches. limit counts groups, not Bronze documents."""
    require(1 <= workers <= 8 and (limit is None or limit >= 0), 'HISTORY_LIMIT')
    _recover(ctx,b)
    start = b.state['cursor']
    budget = inventory.GROUP_COUNT-start if limit is None else limit
    def result(reason):
        return dict(status=reason, cursor=b.state['cursor'], groups=b.state['cursor']-start,
                    remaining=inventory.GROUP_COUNT-b.state['cursor'], research='HOLD',
                    financial_coverage=None)
    def blocked():
        return b.state['pending'] or any(k.startswith('history/') for k in b.state.get('uncertain',{}))
    if blocked():
        return result('UNRESOLVED_WRITE')
    if start >= inventory.GROUP_COUNT or budget == 0 or _left(deadline) <= 0:
        return result('RECONCILED' if start == inventory.GROUP_COUNT else 'PAUSED')
    allow = set(b.state.get('history_retry_allow', []))
    iterator = islice(ctx.inventory(), start, None)
    extra = None
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while budget > 0 and b.state['cursor'] < inventory.GROUP_COUNT:
            old = b.state.get('history_intent')
            first = extra if extra is not None else next(iterator, None)
            if first is None:
                return result('INVENTORY_ENDED')
            batch,extra = _chunk(iterator,first,budget,old,allow)
            cursor = b.state['cursor']
            require(all(all(t['group_index'] == cursor+i for t in group)
                        for i,group in enumerate(batch)), 'HISTORY_ORDER')
            if _left(deadline) < (150 if sum(t['size'] for t in first) > BYTES else 45):
                return result('PAUSED')
            inputs = [_hash(group) for group in batch]
            key = 'history/%09d/%s' % (cursor,_hash(inputs))
            if old:
                require(old['key'] == key and old['inputs'] == inputs, 'HISTORY_INTENT_DRIFT')
            plans = []
            for i,group in enumerate(batch):
                prior = max(r.get('used',0) for r in group)
                used = old['plans'][i][1] if old else prior
                require(prior <= used <= max(prior,MAX_ATTEMPTS), 'HISTORY_ATTEMPT_DRIFT')
                plans.append(list(_plan(group,allow,used)))
            intent = dict(key=key,start=cursor,inputs=inputs,plans=plans)
            b.state['history_intent'] = intent
            b.commit('HISTORY_INTENT',key=key,interrupted=bool(old),groups=len(batch))
            previous = b.state['history'][-1]['ref'] if b.state['history'] else None
            meta = dict(intent=_hash(intent),previous=previous,rule=pipeline.RULE,
                        inventory=inventory.INVENTORY_SHA256, handoff=PREVIOUS)
            stream = io.BytesIO()
            stream.write(_line(meta))
            for chunk in pool.map(lambda pair: _record(ctx,*pair), zip(batch,plans)):
                stream.write(chunk)
            name = 'IV2-HISTORY-%09d-%09d.jsonl.gz' % (cursor,cursor+len(batch))
            b.stage({key:(name, stream.getvalue(),meta)})
            _recover(ctx,b)
            if blocked():
                return result('UNRESOLVED_WRITE')
            budget -= len(batch)
    return result('RECONCILED' if b.state['cursor'] == inventory.GROUP_COUNT else 'PAUSED')
