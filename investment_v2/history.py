"""Private historical partitions. The cursor counts scanned groups, never passes.

One commit owner, no cross-worker state or Drive writes. A batch has one durable
processing intent, one save reservation and one readback commit. The historical
archive already audited by inventory.groups is referenced, never copied as new
data. The Drive reader owns bounded GET backoff. No second network retry loop.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import base64
import gzip
import io
import json
import time
import zlib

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


def _paused(state):
    return state.get('backer',{}).get('state') in ('PAUSED','PROBING')


def _queue(state):
    # Fixed storage per sealed group. Zero = absent, otherwise prior attempts + 1.
    # Only the compressed vector, never the workset or inputs, enters checkpoints.
    if not state.get('history_backer_queue'):
        require(not state.get('history_backer_pending'), 'HISTORY_QUEUE_MISSING')
        return bytearray(inventory.GROUP_COUNT)
    decoder = zlib.decompressobj()
    body = decoder.decompress(base64.b64decode(state['history_backer_queue'],validate=True),
                              inventory.GROUP_COUNT+1)
    require(decoder.eof and not decoder.unused_data and len(body)==inventory.GROUP_COUNT
            and len(body)-body.count(0)==state['history_backer_pending']
            and body.count(0,state['cursor'])==len(body)-state['cursor'], 'HISTORY_QUEUE_DRIFT')
    return bytearray(body)


def _save_queue(state, queue):
    n = len(queue)-queue.count(0)
    state['history_backer_pending'] = n
    if n:
        state['history_backer_queue'] = base64.b64encode(zlib.compress(queue,1)).decode('ascii')
    else:
        state.pop('history_backer_queue',None)


def _plan(group, allow, last, paused=False):
    t = group[0]
    retained = t.get('prior', False)
    if retained and (t['prior_status'] == 'CANDIDATE' or t['task'] not in allow):
        return 'RETAIN', last
    if paused and t['provider']=='FinMind_Backer':
        return 'DEFER_BACKER', last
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
    if action == 'DEFER_BACKER':
        return _line(dict(base,status='DEFERRED',level='L3',issues=[]))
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
    if action == 'DEFER_BACKER':
        require(t['provider']=='FinMind_Backer' and len(g)==1 and
                record['status']=='DEFERRED' and not record['issues'] and
                'candidate' not in record, 'HISTORY_DEFER')
        return {}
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
    replay = intent.get('replay',False)
    indexes = intent.get('indexes',list(range(start,start+len(plans))))
    require(len(indexes)==len(plans) and (indexes==sorted(set(indexes)) if replay else
            indexes==list(range(start,start+len(plans)))), 'HISTORY_INDEXES')
    queue = _queue(b.state)
    deferred = 0
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        header = json.loads(next(stream))
        require(header == meta, 'HISTORY_HEADER')
        for offset, plan in enumerate(plans):
            record = json.loads(next(stream))
            require(_hash(record['group']) == intent['inputs'][offset], 'HISTORY_INPUT')
            index = indexes[offset]
            counts = _validate(record, index, plan)
            lane = record['group'][0]['provider']
            if replay:
                require(0 <= index < start and queue[index] and lane=='FinMind_Backer'
                        and record['used']>=queue[index]-1, 'HISTORY_REPLAY_DRIFT')
                queue[index] = 0
            if record['action']=='DEFER_BACKER':
                require(0 <= record['used'] < 255, 'HISTORY_QUEUE_ATTEMPTS')
                queue[index] = record['used']+1
                deferred += 1
                continue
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
    end = start if replay else start + len(plans)
    require(tally['groups'] == sum(lanes.values()) == len(plans)-deferred
            and end <= inventory.GROUP_COUNT, 'HISTORY_TOTALS')
    ref = item['ref']
    history = b.state['history']
    require(meta.get('previous') == (history[-1]['ref'] if history else None), 'HISTORY_PARENT')
    history.append(dict(start=start,end=end,ref=ref,replay=replay))
    del history[:-8]  # Older references remain linked from each segment and full checkpoint.
    for k, values in (('history_counts',tally),('history_lanes',lanes)):
        acc = Counter(b.state.get(k,{}))
        acc.update(values)
        b.state[k] = dict(acc)
    b.state['cursor'] = end
    _save_queue(b.state, queue)
    b.state['history_issues'] = b.state['history_counts'].get('issues',0)
    b.state['history_segments'] = b.state.get('history_segments',0) + 1
    del b.state['history_intent']
    b.log('HISTORY_APPLY',key=key,start=start,end=end,ref=ref,counts=dict(tally),
          lanes=dict(lanes),deferred=deferred,replay=replay,
          financial_coverage=None,research='HOLD')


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


def _chunk(iterator, first, limit, previous, allow, cursor):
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
        if not previous and ((row[0]['group_index'] < cursor) != (first[0]['group_index'] < cursor)
                or (not retain_only and total+size > BYTES) or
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
    paused = _paused(b.state)
    queue = _queue(b.state)
    interrupted = b.state.get('history_intent')
    # Restore a previously reserved batch first. If access has since expired,
    # re-queue its jobs without charging an additional attempt.
    if interrupted:
        retry_count = len(interrupted['plans']) if interrupted.get('replay') else 0
    else:
        retry_count = 0 if paused else b.state.get('history_backer_pending',0)
    budget = inventory.GROUP_COUNT-start+retry_count
    if limit is not None:
        budget = min(limit,budget)
    dispatched = 0
    def result(reason):
        pending = b.state.get('history_backer_pending',0)
        remaining = inventory.GROUP_COUNT-b.state['cursor']+pending
        if reason=='PAUSED':
            if remaining==0:
                reason='RECONCILED'
            elif paused and pending==remaining:
                reason='BACKER_PAUSED'
        return dict(status=reason, cursor=b.state['cursor'], groups=dispatched,
                    remaining=remaining,backer_pending=pending,research='HOLD',
                    financial_coverage=None)
    def blocked():
        return b.state['pending'] or any(k.startswith('history/') for k in b.state.get('uncertain',{}))
    if blocked():
        return result('UNRESOLVED_WRITE')
    if budget == 0 or _left(deadline) <= 0:
        return result('PAUSED')
    allow = set(b.state.get('history_retry_allow', []))
    def eligible():
        remaining = retry_count
        for idx,group in enumerate(ctx.inventory()):
            if idx < start:
                if remaining and queue[idx]:
                    require(group[0]['group_index']==idx and group[0]['provider']=='FinMind_Backer',
                            'HISTORY_QUEUE_SOURCE')
                    remaining -= 1
                    yield group
            else:
                require(not remaining,'HISTORY_QUEUE_ORDER')
                yield group
    iterator = eligible()
    extra = None
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while budget > 0:
            old = b.state.get('history_intent')
            first = extra if extra is not None else next(iterator, None)
            if first is None:
                return result('INVENTORY_ENDED')
            cursor = b.state['cursor']
            batch,extra = _chunk(iterator,first,budget,old,allow,cursor)
            indexes = [group[0]['group_index'] for group in batch]
            replay = indexes[0] < cursor
            require(all(all(t['group_index'] == i for t in group)
                        for i,group in zip(indexes,batch)) and
                    (all(0<=i<start and queue[i] for i in indexes) if replay else
                     indexes==list(range(cursor,cursor+len(batch)))), 'HISTORY_ORDER')
            if _left(deadline) < (150 if sum(t['size'] for t in first) > BYTES else 45):
                return result('PAUSED')
            inputs = [_hash(group) for group in batch]
            prefix = 'history/replay/' if replay else 'history/'
            key = prefix+'%09d/%s' % (cursor,_hash(inputs))
            if old:
                require(old['key'] == key and old['inputs'] == inputs, 'HISTORY_INTENT_DRIFT')
            plans = []
            for i,group in enumerate(batch):
                prior = max(r.get('used',0) for r in group)
                if replay:
                    prior = max(prior,queue[indexes[i]]-1)
                used = old['plans'][i][1] if old else prior
                require(prior <= used <= max(prior,MAX_ATTEMPTS), 'HISTORY_ATTEMPT_DRIFT')
                plans.append(list(_plan(group,allow,used,paused)))
            intent = dict(key=key,start=cursor,inputs=inputs,plans=plans,
                          replay=replay,indexes=indexes)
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
            if replay:
                name = 'IV2-HISTORY-REPLAY-%09d-%s.jsonl.gz' % (indexes[0],_hash(intent)[:20])
            b.stage({key:(name, stream.getvalue(),meta)})
            _recover(ctx,b)
            if blocked():
                return result('UNRESOLVED_WRITE')
            dispatched += len(batch)
            budget -= len(batch)
    return result('PAUSED')
