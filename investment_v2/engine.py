"""Incremental Hub. All network actions are bounded. Only the driver writes."""
from collections import Counter,defaultdict,deque
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import time
from bronze_auto.controller import task_identity
from bronze_auto.policy import can_attempt,new_attempt_state,reserve_attempt,source_account
from bronze_auto.sources import HttpClient
from bronze_auto.journal import digest,canonical,MissingObject,JournalError
from . import finmind,official,pipeline,backer
from .ledger import checked,require,pack,unpack,reserve,put,stamp
from .startup import POLICY
from . import recovery21
from test1 import market21
require(POLICY['market_projection_rule']==market21.RULE,'MARKET_RULE_DRIFT')

RATE=json.loads((Path(__file__).resolve().parents[1]/'bronze_auto/config.json').read_bytes())['requests_per_hour']
RATE['FinMind_shared']=min(RATE['FinMind_shared'],POLICY['shared_limit'])
FM=(finmind.BACK,finmind.FREE)
READY={'READY','RETRY','REDOWNLOAD','INTENT','DEFERRED'}

def planner(ctx,now):
    from . import catalog
    a,u=official.plan(POLICY['begin'],now)
    paid,p=finmind.plan(POLICY['begin'],now)
    free,g=finmind.free_tasks(ctx.cp,ctx.read)
    tasks=a+[t for t in paid if official.is_trading_day(t['period'])]+free
    return tasks,u+p+g+catalog.coverage(ctx.cp)

def register(s,cp,t):
    key=task_identity(t)
    if key in s['jobs']:
        row=s['jobs'][key]
        require(task_identity(row['task'])==key,'TASK_MUTATED')
        if t['provider']=='MOPS':
            row['task']['publication_cutoff']=t.get('publication_cutoff')
        return key
    old=cp['tasks'].get(key,{})
    response=old.get('response') or {}
    raw=old.get('native_current') or (old.get('accepted_versions') or [{}])[-1].get('raw')
    if not raw and response.get('status')==200 and response.get('complete'):
        raw=old.get('pending_ref')
    s['jobs'][key]=dict(provider=t['provider'],dataset=t['dataset'],requested=t['period'],task=t,
                        status='READY',prior=old.get('status'),prior_http=response.get('status'),
                        replay=raw,revision=0)
    a=cp['attempts'].get(key)
    if old and not a:
        s['jobs'][key].update(status='HOLD',error={'level':'L2','reason':'ATTEMPT_UNKNOWN'})
    s['attempts'].setdefault(key,deepcopy(a) if a else new_attempt_state(POLICY['max_attempts']))
    return key

def freeze(ctx,b,tasks,unknown):
    s=b.state
    ids=list(dict.fromkeys(register(s,ctx.cp,t) for t in tasks))
    s['unknown']=unknown
    # Keep a closed-world dispatch list; discovery is linked as a new child.
    for k in list(ids):
        ids.extend(x for x in s['jobs'][k].get('children',[]) if x not in ids)
    s['frozen']=sorted(ids)
    s['basis']=digest(canonical([s['frozen'],unknown]))
    s['targets']={p:sum(1 for k in ids if s['jobs'][k]['provider']==p) for p in POLICY['sources']}
    before=defaultdict(list)
    for r in s['jobs'].values():
        if r.get('bronze'):
            before[r['provider']+'/'+r['dataset']].append(r['period'])
    for old in ctx.cp.get('results',{}).values():
        scope=old.get('scope',{})
        if scope.get('period') and old.get('decision') in ('VERIFIED','SOURCE_VERIFIED'):
            before[scope['provider']+'/'+scope['dataset']].append(scope['period'])
    for k,rec in ctx.cp.get('acceptance',{}).items():
        scope=ctx.cp.get('results',{}).get(k,{}).get('scope',{})
        if rec.get('raw_verified') and scope.get('period'):
            before[scope['provider']+'/'+scope['dataset']].append(scope['period'])
    s['before']={key:max(v) for key,v in before.items()}
    b.commit('FROZEN_PLAN',basis=s['basis'],counts=s['targets'],unknown=len(unknown))
    return ids

def error(b,k,stage,why,level='L2',status='HOLD',**details):
    row=b.state['jobs'][k]
    rec=dict(stage=stage,reason=why,level=level,scope=row['provider'],time=stamp(),
             revision=b.rev,attempt=deepcopy(b.state['attempts'][k]),observed=details)
    row.update(error=rec,status=status)
    b.log('ERROR',key=k,detail=rec)

def safe_result(t,resp):
    if t['provider'] in FM:
        resp=finmind.prepare(t,resp)
        return resp,finmind.inspect(t,resp)
    return resp,official.inspect(t,resp)

def request(ctx,k,row,client):
    t=row['task']
    try:
        if row.get('replay'):
            raw=ctx.read(row['replay'])
            resp=dict(body=raw,status=200,request_url=t['request_url'],complete=True,truncated=False,
                      observed_at=(ctx.cp['tasks'].get(k,{}).get('response') or {}).get('observed_at'))
        else:
            resp=client.request(t)
        return safe_result(t,resp)
    except Exception as e:
        return {},dict(status='RETRY',reason='READ_OR_FETCH_'+type(e).__name__)

def native_name(t,info,body):
    end=info['period']
    start=info.get('meta',{}).get('observed_first') or end
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}(?:-[0-9]{2})?',end):
        raise ValueError('NO_CONTENT_PERIOD')
    ext='zip' if body[:2]==b'PK' else 'json' if body.lstrip()[:1] in (b'{',b'[') else (
        'html' if b'<table' in body[:8000].lower() or b'<html' in body[:400].lower() else 'csv')
    return t['dataset']+'__'+start+'--'+end+'__'+digest(body)[:24]+'.'+ext

def native_ref(ctx,row,resp,info):
    body=resp['body']
    t=row['task']
    name=native_name(t,info,body)
    store=ctx.native(t,info['period'])
    old=row.get('replay')
    if old and old['parent']==store.folder_id and old['sha256']==digest(body):
        return store,old,True
    if hasattr(store,'drive'):
        matches=store.drive.children(store.folder_id,name)
    else:
        matches=[m for m in store.children() if m['name']==name]
    require(len(matches)<=1,'DUPLICATE_CANONICAL_NAME')
    if matches:
        ref=store.get(matches[0]['id'])
        require(ref['sha256']==digest(body),'NATIVE_NAME_COLLISION')
        return store,ref,True
    return store,reserve(store,name,body),False

def install(b,k,ref,resp,readback):
    r=b.state['jobs'][k]
    t=r['task']
    module=finmind if t['provider'] in FM else official
    result=module.verify(t,resp,readback)
    require(result['status']=='ACCEPTED' and result['row_count']>0,'RECHECK_REJECTED')
    if r.get('raw_ref',{}).get('sha256')!=ref['sha256']:
        for field in ('partition','validation','audit_retry'):
            r.pop(field,None)
    r.update(status='BRONZE',raw_ref=ref,period=result['period'],bronze=result,
             revision=r['revision']+1,replay=None,observed_at=resp.get('observed_at'))
    if (r['provider'],r['dataset']) in market21.SUPPORTED:
        r['market_rule']=market21.RULE
    if r.get('prior_replay') is False and r['provider']=='TAIFEX':
        recovery21.resume_taifex(b,k)
    r.pop('error',None)
    b.log('BRONZE_READBACK',key=k,ref=ref,period=r['period'],rows=result['row_count'],
          revision=r['revision'],prior=r['prior'],level='L0' if r.get('prior')=='VERIFIED' else 'L1')

def reconcile_native(ctx,b):
    pending=b.state.setdefault('native_pending',{})
    for k,item in list(pending.items()):
        r=b.state['jobs'][k]
        try:
            raw=ctx.read(item['ref'])
            resp,info=safe_result(r['task'],dict(item['metadata'],body=raw))
            install(b,k,item['ref'],resp,raw)
        except Exception as e:
            error(b,k,'SAVE','UNKNOWN_WRITE_'+type(e).__name__,'L4','UNRESOLVED')
            continue
        del pending[k]

def layer_group(k,r):
    ref=r['raw_ref']
    row=dict(id=ref['id'],parent=ref['parent'],name=ref['name'],size=int(ref['size']),revision=ref['sha256'],
             provider=r['provider'],dataset_hint=r['dataset'],task=k,lane='daily',observed='BRONZE',
             used=0)
    if r.get('market_rule'):
        row['market_rule']=r['market_rule']
    if r['task']['api_mode']=='MARKET_DAY':
        row['expected_day']=r['period']
    return [row]

def apply(ctx,b,k,item,data):
    if k.startswith('history/'):
        from . import history
        return history.apply(ctx,b,k,item,data)
    r=b.state['jobs'][k]
    try:
        doc=unpack(data)
        require(doc['group']==layer_group(k,r),'INPUT_DRIFT')
        readback=ctx.read(r['raw_ref'])
        receipt=pipeline.audit(doc['group'],doc['saved'],[readback])
        r.update(partition=item['ref'],validation=receipt,status=receipt['status'])
        if receipt['status']!='CANDIDATE':
            error(b,k,'LAYERS','PARTIAL_OR_ISOLATED','L2',receipt['status'],issues=doc['saved']['issues'][:12],notes=doc['saved']['notes'][:12],partition=item['ref'])
        else:
            r.pop('error',None)
        b.log('PARTITION_AUDIT',key=k,ref=item['ref'],result=receipt)
    except Exception as e:
        error(b,k,'AUDIT','READBACK_'+type(e).__name__,'L2','AUDIT_HOLD',ref=item['ref'])
        r['audit_retry']=item

def layers(ctx,b,keys):
    values={}
    for k in keys:
        r=b.state['jobs'][k]
        if r['provider']==finmind.BACK and backer.closed(b.state):
            continue
        if r['status']!='BRONZE' or k in b.state.get('uncertain',{}):
            continue
        try:
            group=layer_group(k,r)
            raw=ctx.read(r['raw_ref'])
            saved=pipeline.convert(group,[raw])
            data=pack(dict(group=group,saved=saved))
            values[k]=('IV2-data-'+digest(data)+'.gz',data,dict(source=r['raw_ref']['sha256']))
        except Exception as e:
            error(b,k,'LAYERS','CONVERT_'+type(e).__name__,'L2','CONVERSION_HOLD')
    if values:
        b.stage(values)
        b.recover(lambda *args:apply(ctx,b,*args))
    b.commit('BATCH_CLOSED',keys=keys,partitions=len(values))

def quota(s,account,cost=1):
    now=time.time()
    s['quota']=[v for v in s['quota'] if now-v[1]<3600]
    if sum(q[2] for q in s['quota'] if q[0]==account)+cost>RATE[account]:
        return False
    s['quota'].append([account,now,cost])
    return True

def choose(s,keys,width,stops,now):
    buckets=defaultdict(list)
    for k in keys:
        r=s['jobs'][k]
        if k in s.get('native_pending',{}) or k in s.get('uncertain',{}):
            continue
        if r['status'] not in READY or r.get('after',0)>now:
            continue
        p=r['provider']
        if p==finmind.BACK and backer.closed(s):
            continue
        if not r.get('replay') and (p in stops or source_account(p) in stops or
                s.get('source_cooldown',{}).get(p,0)>now):
            continue
        buckets[source_account(p)].append(k)
    chosen=[]
    # Rotate across accounts. Prior failed blobs are parsed locally first.
    order=sorted(buckets,key=lambda a:s.get('last',{}).get(a,0))
    for account in order:
        tasks=buckets[account]
        tasks.sort(key=lambda k:(s['jobs'][k]['requested'],k),reverse=True)
        tasks.sort(key=lambda k:0 if s['jobs'][k].get('replay') else 1)
        chosen.append(tasks[0])
        if len(chosen)>=width:
            break
    for account in order:
        # Multiple reads are allowed, at most one new HTTP request per account per batch.
        for k in buckets[account][1:]:
            if len(chosen)>=width:
                break
            if s['jobs'][k].get('replay'):
                chosen.append(k)
    return chosen

def daily(ctx,b,keys,workers,deadline,client=None,limit=None,account=finmind.account):
    s=b.state
    client=client or HttpClient(timeout=28)
    width=workers
    stops={'FinMind_shared'} if s.get('fm_wait_until',0)>time.time() else set()
    balance={}
    done=0
    jobs=s['jobs']
    # Read role information before any queued Backer work. Never bill a
    # business attempt for an account check. Positive hints are not a grant.
    waiting=next((k for k in keys if jobs[k]['provider']==finmind.BACK and
                  jobs[k]['status'] in READY|{'BRONZE'}),None)
    if (waiting and not backer.closed(s) and 'FinMind_shared' not in stops
            and quota(s,'FinMind_shared')):
        b.commit('BACKER_USAGE_INTENT',role=finmind.BACK)
        try:
            usage=account(finmind.BACK)
        except Exception:
            usage={'state':'UNKNOWN','reason':'USAGE_UNPROVEN'}
        if usage['state']=='AUTH':
            error(b,waiting,'ACCOUNT',usage['reason'],'L3','DEFERRED')
            backer.pause(b,usage['reason'],task=waiting)
            stops.add(finmind.BACK)
        elif usage['state']=='QUOTA':
            stops.add('FinMind_shared')
            s['fm_wait_until']=time.time()+3600
        elif usage['state']=='OK' and (usage.get('remaining') or 0)>1:
            balance[finmind.BACK]=usage['remaining']-1
        else:
            stops.add(finmind.BACK)
            if not jobs[waiting].get('bronze'):
                error(b,waiting,'ACCOUNT',usage.get('reason','USAGE_UNPROVEN'),'L3','DEFERRED')
                jobs[waiting]['after']=time.time()+900
        b.commit('BACKER_USAGE_CHECKED',outcome=usage['state'])
    for k in list(keys):
        keys.extend(x for x in jobs[k].get('children',[]) if x not in keys)
    while time.monotonic()<deadline and (limit is None or done<limit):
        backlog=[k for k in keys if jobs[k]['status']=='BRONZE' and not (jobs[k]['provider']==finmind.BACK and backer.closed(s)) and k not in s.get('uncertain',{})]
        if backlog:
            layers(ctx,b,backlog[:workers])
            continue
        group=choose(s,keys,min(width,limit-done) if limit is not None else width,stops,time.time())
        if not group:
            break
        selected=[]
        for k in group:
            r=jobs[k]
            p=r['provider']
            acct=source_account(p)
            if not r.get('replay'):
                a=s['attempts'][k]
                if not can_attempt(a,'download'):
                    error(b,k,'FETCH','BUDGET_REACHED','L2','EXHAUSTED')
                    continue
                if p in FM:
                    if p not in balance:
                        if not quota(s,acct):
                            stops.add(acct)
                            continue
                        b.commit('USAGE_INTENT',role=p)
                        try:
                            usage=account(p)
                        except Exception:
                            usage=dict(state='UNKNOWN',reason='USAGE_UNPROVEN')
                        remaining=max(0,(usage.get('remaining') or 0)-1)
                        if usage['state']!='OK' or remaining<=0:
                            stops.add(acct if usage['state']=='QUOTA' else p)
                            error(b,k,'ACCOUNT',usage['reason'],'L3','DEFERRED')
                            if usage['state']=='QUOTA':
                                s['fm_wait_until']=time.time()+3600
                            if p==finmind.BACK and usage['state']=='AUTH':
                                backer.pause(b,usage['reason'],task=k)
                            else:
                                r['after']=time.time()+900
                            continue
                        balance[p]=remaining
                    if min(balance.values(),default=0)<=0:
                        stops.add(acct)
                        continue
                if not quota(s,acct):
                    stops.add(acct)
                    continue
                if p in FM:
                    balance={name:n-1 for name,n in balance.items()}
                reserve_attempt(a,'download')
            selected.append(k)
            r.update(status='INTENT',prior_replay=bool(r.get('replay')))
            s.setdefault('last',{})[acct]=time.time()
        if not selected:
            if b.events:
                b.commit('ISOLATED',blocked=sorted(stops))
            continue
        b.commit('INTENT',keys=selected,workers=width)
        with ThreadPoolExecutor(max_workers=width) as pool:
            futures={k:pool.submit(request,ctx,k,jobs[k],client) for k in selected}
            results={k:v.result() for k,v in futures.items()}
        writes={}
        faults=0
        for k,(resp,info) in results.items():
            r=jobs[k]
            t=r['task']
            status=info['status']
            if status=='DISCOVERY':
                children=[register(s,ctx.cp,t2) for t2 in info['children']]
                s['frozen']=sorted(set(s['frozen'])|set(children))
                s['basis']=digest(canonical([s['frozen'],s.get('unknown',[])]))
                s['targets']={p:sum(jobs[n]['provider']==p for n in s['frozen']) for p in POLICY['sources']}
                r.update(status='DISCOVERED',children=children,catalog=info['meta'])
                r.pop('error',None)
                keys.extend(x for x in children if x not in keys)
                b.log('DISCOVERY',key=k,children=children,sha256=digest(resp['body']))
                continue
            if status!='ACCEPTED':
                faults+=1
                if r.get('replay'):
                    if info['reason'].startswith('READ_OR_FETCH_'):
                        error(b,k,'READ',info['reason'],'L2','READ_HOLD')
                    else:
                        r['replay']=None
                        error(b,k,'REVALIDATE',info['reason'],'L1','REDOWNLOAD')
                    continue
                if status in ('AUTH','QUOTA') or resp.get('status') in (401,403,429):
                    stops.add(source_account(t['provider']) if status=='QUOTA' or resp.get('status')==429 else t['provider'])
                    error(b,k,'FETCH',info['reason'],'L3','DEFERRED',http=resp.get('status'))
                    r['after']=time.time()+(3600 if status=='QUOTA' else 900)
                    if t['provider'] not in FM:
                        cooldown=s.setdefault('source_cooldown',{})
                        cooldown[t['provider']]=max(cooldown.get(t['provider'],0),r['after'],
                            time.time()+POLICY['official_cooldown_seconds'])
                    if t['provider'] in FM and status=='QUOTA':
                        s['fm_wait_until']=time.time()+3600
                    if t['provider']==finmind.BACK and status=='AUTH':
                        backer.pause(b,info['reason'],task=k)
                elif status in ('RETRY','EMPTY') and can_attempt(s['attempts'][k],'download'):
                    error(b,k,'FETCH',info['reason'],'L1','RETRY',http=resp.get('status'))
                    r['after']=time.time()+(21600 if status=='EMPTY' else 30*2**min(5,s['attempts'][k]['incident_download']))
                else:
                    error(b,k,'FETCH',info['reason'],http=resp.get('status'))
                continue
            try:
                store,ref,exists=native_ref(ctx,r,resp,info)
                if exists:
                    install(b,k,ref,resp,checked(store,ref))
                else:
                    s.setdefault('native_pending',{})[k]=dict(ref=ref,metadata={x:resp.get(x) for x in
                        ('status','request_url','observed_at','complete','truncated')})
                    writes[k]=(store,ref,resp)
            except Exception as e:
                error(b,k,'NATIVE','BINDING_'+type(e).__name__)
        if writes:
            b.commit('NATIVE_INTENT',keys=sorted(writes))
            for k,(store,ref,resp) in writes.items():
                try:
                    put(store,ref,resp['body'])
                    install(b,k,ref,resp,checked(store,ref))
                    del s['native_pending'][k]
                except Exception as e:
                    error(b,k,'SAVE','UNKNOWN_WRITE_'+type(e).__name__,'L4','UNRESOLVED')
        b.commit('SOURCE_BATCH',keys=selected,blocked=sorted(stops))
        done+=len(selected)
        layers(ctx,b,selected)
        width=max(1,width//2) if 2*faults>=len(selected) else min(workers,width+1)
    return dict(processed=done,processed_unit='dispatches_including_retries',
                unique_frozen=len(set(keys)),blocked=sorted(stops),statuses=dict(Counter(jobs[k]['status'] for k in keys)))
