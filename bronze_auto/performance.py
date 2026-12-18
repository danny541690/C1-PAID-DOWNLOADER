"""R5.2. Read-only work is bounded. All durable effects stay on the caller."""
from collections import Counter
from datetime import datetime, timezone
import time
import gzip
import json
import re
from .scheduler import LANES, lane_for
from .policy import stamp, sha, encode


def controls(value):
    if not isinstance(value, dict) or set(value) - set(LANES):
        raise ValueError('LANE_NAME')
    for opts in value.values():
        if not isinstance(opts, dict) or set(opts)-{'enabled','weight','max_inflight'}:
            raise ValueError('LANE_OPTION')
        if type(opts.get('enabled', True)) is not bool:
            raise ValueError('LANE_ENABLED')
        for k, hi in [('weight',1000),('max_inflight',16)]:
            if type(opts.get(k,1)) is not int or not 1 <= opts.get(k,1) <= hi:
                raise ValueError('LANE_LIMIT')
    return value


def configure(c, config):
    c.lanes = controls(config.get('lanes', {}))
    for k in LANES:
        c.lane_weights[k] = c.lanes.get(k,{}).get('weight',config['lane_weights'][k])
    c.state['active_controls'] = {k:config[k] for k in
        ('lanes','workers','daily_enabled','history_enabled','repair_enabled') if k in config}
    c.state['active_workers'] = c.workers


def snapshot(c):
    out = {}
    now = c.clock()
    for k in LANES:
        opt = getattr(c,'lanes',{}).get(k,{})
        enabled = opt.get('enabled',True)
        if not k.endswith('acceptance'):
            enabled &= c.daily_enabled if k.startswith('latest') else c.history_enabled
            if k.endswith('repair'):
                enabled &= c.repair_enabled
        out[k] = dict(enabled=enabled,weight=c.lane_weights[k],max_inflight=opt.get('max_inflight',16),
                      served=c.state['lane_served'].get(k,0),states=Counter(),next_due=None)
    for row in c.state['tasks'].values():
        entry=out[lane_for(row,now)]
        entry['states'][row['status']]+=1
        due=row.get('next_due')
        if due and row['status'] in ('RETRY','PENDING'):
            entry['next_due']=min(entry['next_due'] or due,due)
    for name,v in out.items():
        counts=v['states']
        v['reason']=('PAUSED' if not v['enabled'] else 'IN_FLIGHT' if counts['IN_FLIGHT'] else
                     'WAIT_DUE' if v['next_due'] and v['next_due']>stamp(now) and not counts['PENDING'] else
                     'QUEUED' if any(counts[x] for x in ('PENDING','CAPTURED','RETRY')) else 'NO_READY_TASK')
    return out


def lending(table):
    """Only the exact official table permits a separately accounted total row."""
    rows=table['data']
    if (table.get('fields') != '代號 名稱 前日餘額 賣出 買進 現券 今日餘額 次一營業日限額 前日餘額 當日賣出 當日還券 當日調整 當日餘額 次一營業日可限額 備註'.split()
        or [(g['title'],g['span']) for g in table.get('groups',[])] !=
        [('股票',2),('融券',6),('借券賣出',6),('',1)]
        or '信用額度總量管制餘額表' not in table.get('title','')
        or table.get('hints')!='單位：股' or table.get('total')!=len(rows)
        or len(rows)<2 or rows[-1][:2]!=['','合計'] or str(rows[-1][-1]).strip()
        or any(len(r)!=15 for r in rows)
        or len({r[0].strip() for r in rows[:-1] if r[0].strip()})!=len(rows)-1):
        raise ValueError('TOTAL_SCHEMA')
    def number(v):
        if not re.fullmatch(r'-?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)',str(v)):
            raise ValueError('TOTAL_VALUE')
        return int(str(v).replace(',',''))
    for j in range(2,14):
        # Next-day limits have a literal summary zero, never infer a sum or replace detail.
        expected=0 if j in (7,13) else sum(number(r[j]) for r in rows[:-1])
        if number(rows[-1][j])!=expected:
            raise ValueError('TOTAL_MISMATCH')
    return dict(summary_sha256=sha(encode(rows[-1])),securities=len(rows)-1,
                nonadditive=[7,13],rule='TWSE_LENDING_TOTAL_V1')


def route_work(c,config):
    """Consume legacy planning evidence once per digest. A route alone gives no entitlement."""
    from .production import default_specs, SourceRegistry, task_identity, OFFICIAL
    ref=c.state.get('historical_planning',{}).get('receipt')
    if not ref or not c.history_enabled:
        return
    rev=sha(encode([ref['sha256'],c.revision]))
    if c.state.get('route_consumer',{}).get('revision')==rev:
        return
    routes=json.loads(gzip.decompress(c._read(ref)))
    specs={(s['provider'],s['dataset']):s for s in default_specs(False) if s.get('entity','all')=='all'}
    todo={}; decisions=[]
    for x in routes:
        label=x.get('prior','DEPENDENCY')
        k=None
        if label=='MISSING' and x.get('provider') in OFFICIAL and not x.get('dependency'):
            try:
                spec=specs[x['provider'],x['dataset']]
                t,=SourceRegistry().plan(spec,x['period'],x['period'])['tasks']
                if (t['request']['url']!=x['route'] or x.get('scope') not in ('','all','ALL')
                    or x.get('body_sha256')!=sha(b'') or t['request'].get('body')
                    or not x.get('based_on') or not x.get('key')
                    or any(type(x.get(y)) is not int or x[y]<0 for y in ('attempts','repairs'))):
                    raise ValueError()
                k=task_identity(t)
                if k in c.state['tasks'] or k in todo:
                    label='EXISTING_TASK'
                else:
                    t.update(window='history',work_kind='gap',attempt_limit=5,
                        inherited_attempts=dict(history_complete=True,download=x['attempts'],repair=x['repairs']),
                        legacy_key=x['key'],gap_basis=ref)
                    todo[k]=t
                    label='ENROLL'
            except (KeyError,TypeError,ValueError):
                label='UNBOUND_GAP'
        decisions.append([x.get('key'),label,k])
    if todo:
        c.enroll(list(todo.values()))
    buf=gzip.compress(encode(decisions),mtime=0)
    receipt=c.journal.put_blob(buf,kind='route-decisions')
    if c._read(receipt)!=buf:
        raise ValueError('ROUTE_READBACK')
    c.state['route_consumer']=dict(revision=rev,receipt=receipt,counts=dict(Counter(r[1]for r in decisions)))
    c.commit([dict(type='ROUTE_DECISIONS',receipt=receipt)], [receipt])


def record_window(c,d,started,history,requests,validated):
    now=time.monotonic()
    stats=d.metrics() if hasattr(d,'metrics') else {}
    backlog=sum(r['status']=='CAPTURED' for r in c.state['tasks'].values())
    win=dict(at=stamp(c.clock()),wall_seconds=round(now-started,3),history=c.state.get('history_cursor',0)-history,
        commit_seconds_stage=round(getattr(c,'commit_seconds',0),3),
        requests=requests,validation_tasks=validated,backlog=backlog,drive=stats,workers=c.workers)
    windows=c.state.setdefault('performance_windows',[])
    windows.append(win)
    del windows[:-12]
    if stats.get('limited') or len(windows)>=3 and (
        windows[-3]['backlog']<windows[-2]['backlog']<backlog or
        all(x['drive'].get('p95',0)>1.5*max(0.01,windows[-3]['drive'].get('p95',0)) for x in windows[-2:])):
        c.workers=max(1,c.workers-2)
        win['reduced_to']=c.workers
    c.state['active_workers']=c.workers
    c.commit([dict(type='WORK_WINDOW',metrics=win)])


def classify_prices(data):
    """Classify, never infer exchange status from vendor zeroes."""
    import io
    from decimal import Decimal
    if data.startswith(b'\x1f\x8b'):
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as f:
            data=f.read(64000001)
    if len(data)>64000000:
        raise ValueError('DECOMPRESS_LIMIT')
    counts=Counter()
    for row in json.loads(data,parse_float=Decimal)['data']:
        try:
            o,h,l,c,v,m,n=(row.get(k) for k in 'open max min close Trading_Volume Trading_money Trading_turnover'.split())
            valid=lambda x:type(x) in (int,Decimal) and x>=0
            if not all(map(valid,(v,m,n))):
                name='ACTIVITY_UNPROVEN'
            elif not all(valid(x) and x>0 for x in (o,h,l,c)):
                name='ZERO_ACTIVITY_PRICE_REVIEW' if v==m==n==0 else 'ACTIVE_PRICE_REVIEW'
            elif not l<=min(o,c)<=max(o,c)<=h:
                name='OHLC_SESSION_REVIEW'
            else:
                name='NO_RANGE_FLAG'
        except (TypeError,ValueError,AttributeError,ArithmeticError):
            name='SHAPE_REVIEW'
        counts[name]+=1
    return dict(counts=counts,accepted=False,requires='OFFICIAL_SECURITY_SESSION_TRADE_STATUS')


def previous_reviews(c,d):
    from .bridge import verified
    if not c.repair_enabled or not c.history_enabled or not c.lanes.get('history_repair',{}).get('enabled',True):
        return
    # One old immutable window at a time. Newly scanned windows carry this rule inline.
    refs=c.state.get('history_batches',[])
    plan=c.state.setdefault('price_review_v1',dict(end=len(refs),cursor=0,receipts=[]))
    if plan['cursor']>=plan['end']:
        return
    ref=refs[plan['cursor']]
    batch=json.loads(gzip.decompress(c._read(ref)))
    reviews=[]
    for row in batch['rows']:
        if not row.get('issues'):
            continue
        item=dict(task_key=row['task_key'],digest=row.get('sha256'),accepted=False,
                  decision='L2_OFFICIAL_EVIDENCE_REQUIRED')
        if (row.get('dataset')=='TaiwanStockPrice' and row.get('source')=='FinMind_Backer'
            and row.get('reference',{}).get('sha256')==row.get('expected_sha')==item['digest'] and item['digest']):
            item['input']=row['reference']
        reviews.append(item)
    def review(x):
        if 'input' in x:
            try:
                x['review']=classify_prices(verified(d,x['input']))
            except Exception as exc:
                x.update(decision='L2_READBACK_REVIEW',error=type(exc).__name__)
        return x
    from concurrent.futures import ThreadPoolExecutor
    width=min(c.workers,c.lanes.get('history_repair',{}).get('max_inflight',16))
    with ThreadPoolExecutor(max_workers=width) as pool:
        checked=list(pool.map(review,reviews))
    raw=gzip.compress(encode(dict(index=ref,rows=checked)),mtime=0)
    saved=c.journal.put_blob(raw,kind='price-review')
    if c._read(saved)!=raw:
        raise ValueError('REVIEW_READBACK')
    plan['receipts'].append(saved)
    plan['cursor']+=1
    c.commit([dict(type='PRICE_REVIEW',lane='history_repair',receipt=saved,reviewed=len(checked),
                   classified=sum('review'in x for x in checked),source_requests=0,accepted=0)], [saved])


def revision_review(c):
    """Track overlap evidence by frequency without probing known-good market data."""
    groups={}
    for ref in c.state.get('published',{}).values():
        scope=ref['pair']['scope']
        key=sha(encode({k:v for k,v in scope.items() if k not in ('period','schema')}))
        groups.setdefault(key,[]).append(ref)
    out=[]
    for key,refs in sorted(groups.items()):
        freq=refs[0]['pair']['scope'].get('frequency')
        size={'DAY':5,'WEEK':3,'MONTH':2,'QUARTER':2,'YEAR':1}.get(freq,2)
        recent=sorted(refs,key=lambda x:x['pair']['scope']['period'],reverse=True)[:size]
        for ref in recent:
            task=c.state['tasks'].get(ref['key'],{})
            native=task.get('native_current') or {}
            out.append([key,ref['key'],freq,ref['sha256'],native.get('sha256'),
                        'MATCH' if native.get('sha256')==ref['sha256'] else 'REVIEW_REVISION'])
    if not out:
        return
    raw=gzip.compress(encode(out),mtime=0)
    if c.state.get('revision_window',{}).get('sha256')==sha(raw):
        return
    receipt=c.journal.put_blob(raw,kind='revision-window')
    if c._read(receipt)!=raw:
        raise ValueError('REVISION_READBACK')
    c.state['revision_window']=receipt
    c.commit([dict(type='REVISION_REVIEW',receipt=receipt,rows=len(out),
                   unresolved=sum(x[-1]!='MATCH' for x in out))],[receipt])
