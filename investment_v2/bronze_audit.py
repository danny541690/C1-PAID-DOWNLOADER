"""Investment Hub's Bronze-only path. Workers never hold the commit capability."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import time
from bronze_auto.journal import canonical
from . import bronze_census as census, bronze_compare as compare, bronze_content as content
from .ledger import checked, digest, pack, put, require, reserve, stamp, unpack

BASE = '75ce08fe93b460b72c71ef71d69c52b5a6c8f2754b55aa70181603f0e8992df4'
PROTOCOL = 'IV22-BRONZE-1'
HOLD = 'HOLD'
MANIFEST = ('id','name','parent','sha256','size')

def fingerprint(r):
    return digest(canonical([r.get(k) for k in MANIFEST]))

def gate(expected,verified,*,unknown=True,gaps=True,writes=True,errors=True):
    if expected is None or expected<=0 or verified is None:
        return dict(status=HOLD,rate=None,slow=False)
    require(0<=verified<=expected,'INVALID_POPULATION')
    ok=verified==expected and not any((unknown,gaps,writes,errors))
    return dict(status='BRONZE_PASS' if ok else HOLD,rate=verified/expected,
                slow=not unknown and verified/expected>=.99)

def choose(n,metrics,errors,count,backlog,ceiling):
    if metrics.get('limited') or metrics.get('retries') or metrics.get('p95',0)>2 or errors*20>count:
        return max(1,n//2)
    if backlog>count and metrics.get('p95',10)<1 and metrics.get('rps',0)>=n+1:
        return min(ceiling,n+1)
    return min(n,ceiling)

def incr(d,key,n=1):
    d[key]=d.get(key,0)+n

def begin(ctx,b,cutoff,workers):
    s=b.state
    require(not any(s.get(k) for k in ('pending','native_pending','publish_pending','report_pending','uncertain')),
            'RECONCILE_PRIOR_WRITES')
    require(not s['control']['auto'],'LEGACY_AUTO')
    if 'bronze_audit' not in s:
        require(b.seq==1096 and b.head['sha256']==BASE,'RECONCILE_NEW_HEAD')
        require(unpack(checked(b.store,s['report']))['mode']=='repair','PREVIOUS_REPORT')
        s['bronze_audit']=dict(protocol=PROTOCOL,base=b.head,started=stamp(),root=ctx.bronze,
            cutoff=cutoff,workers=workers,files=0,folders=0,excluded=[],restricted=[],census=[],
            content=[],cursor=0,comparisons=[],compared=0,pair_counts={},pair_reasons={},
            lanes={},x17={},x17_pairs={},status='INVENTORY',research=HOLD,release=False)
        b.commit('BRONZE_BEGIN',workers=workers,cutoff=cutoff)
    a=s['bronze_audit']
    require(a['protocol']==PROTOCOL and a['base']['sha256']==BASE and a['root']==ctx.bronze,
            'BRONZE_BINDING')
    return a

def apply(a,ref,doc):
    """Replayable, no I/O. Only after verified storage, before the successor commit."""
    kind=doc['kind']
    p=doc['payload']
    require(doc['protocol']==PROTOCOL and doc['base']==a['base']['sha256'] and
            doc['root']==a['root'] and doc['cutoff']==a['cutoff'],'SEGMENT_IDENTITY')
    if kind=='census':
        require(doc['offset']==a['files'] and not a.get('population'),'CENSUS_FENCE')
        a['files']+=len(p['rows'])
        a['folders']+=len(p['dirs'])
        for d in p['dirs']:
            if d['excluded'] or not d['private']:
                a['excluded' if d['excluded'] else 'restricted'].append(d)
        a['census'].append(ref)
    elif kind=='population':
        require(not a.get('population') and p['inventory_sha']==a['order'],'POPULATION_FENCE')
        a['population']=ref
        a['scope']=p['providers']
        a['status']='AUDITING'
    elif kind=='comparison':
        require(p['offset']==a['compared'] and len({r['key'] for r in p['rows']})==len(p['rows']),'PAIR_FENCE')
        for r in p['rows']:
            incr(a['pair_counts'],r['status'])
            incr(a['pair_reasons'],r['reason'])
            lane=a['lanes'].setdefault(r['provider'],{})
            incr(lane,'pair_'+r['status'])
        a['compared']+=len(p['rows'])
        a['comparisons'].append(ref)
    elif kind=='content':
        require(p['offset']==a['cursor'] and p['order']==a['order'] and
                len(p['rows'])==len({r['id'] for r in p['rows']}) and
                0<len(p['rows'])<=a['files']-a['cursor'],'CONTENT_FENCE')
        for x in p['rows']:
            lane=a['lanes'].setdefault(x['provider'],{})
            incr(lane,'examined')
            incr(lane,x['status'])
            if x.get('metadata_bound'):
                incr(lane,'hash_bound')
            if x.get('last') and x['status']=='REVIEW':
                lane['observed_end']=max(lane.get('observed_end',''),x['last'])
            for issue in x['issues']:
                incr(lane.setdefault('issues',{}),issue)
            if x.get('x17_role') and x.get('x17_period'):
                k=x['x17_period']
                pair=a['x17'].setdefault(k,{})
                if x['x17_role'] in pair:
                    pair['conflict']=True
                pair[x['x17_role']]=x
                if 'DATA' in pair and 'RUN' in pair:
                    a['x17_pairs'][k]=content.compare_x17(pair['DATA'],pair['RUN']) if not pair.get('conflict') else dict(status=HOLD,pair_match=False,issues=['DUPLICATE_PAIR'])
        a['cursor']+=len(p['rows'])
        a['workers']=p['next_workers']
        a['content'].append(ref)
    elif kind=='result':
        require(p['cursor']==a['cursor'] and p['compared']==a['compared'] and
                p['files']==a['files'] and p['release'] is False,'REPORT_FENCE')
        a['report']=ref
        a['status']=p['execution']
    else:
        raise ValueError('UNKNOWN_BRONZE_SEGMENT')

class Journal:
    def __init__(self,ctx,b,a):
        self.ctx,self.b,self.a=ctx,b,a
    def store(self,kind):
        return self.b.store if kind=='result' else self.ctx.audit
    def read(self,ref,kind='census'):
        doc=unpack(checked(self.store(kind),ref))
        require(doc['kind']==kind and doc['root']==self.a['root'] and
                doc['base']==BASE and doc['protocol']==PROTOCOL,'INDEX_DRIFT')
        return doc['payload']
    def finish(self):
        op=self.a['saving']
        ref=op['ref']
        # Missing by reserved ID is unresolved, not permission to POST again.
        doc=unpack(checked(self.store(op['kind']),ref))
        require(doc['kind']==op['kind'] and doc['run']==op['run'] and doc['parent']==op['parent'],
                'RESERVATION_MISMATCH')
        apply(self.a,ref,doc)
        del self.a['saving']
        self.b.commit('BRONZE_ACCEPTED',segment=op['kind'],ref=ref)
    def save(self,kind,payload):
        a,b=self.a,self.b
        require(not a.get('saving'),'UNRESOLVED_SEGMENT')
        doc=dict(protocol=PROTOCOL,kind=kind,run=b.run,rev=b.rev,base=BASE,cutoff=a['cutoff'],
                 root=a['root'],offset=a['files'],parent=b.head['sha256'],at=stamp(),payload=payload)
        body=pack(doc)
        store=self.store(kind)
        ref=reserve(store,'IV22-%s-%s-%09d.json.gz'%(kind,b.run,b.seq+1),body)
        a['saving']=dict(ref=ref,kind=kind,run=b.run,parent=doc['parent'])
        b.commit('BRONZE_INTENT',segment=kind,ref=ref)
        put(store,ref,body)
        self.finish()

def inspect(d,row,tasks):
    base=dict(id=row['id'],name=row['name'],parent=row['parent'],version=row['version'],
              provider=row['provider'],dataset=row['dataset_hint'],expected_sha256=row['sha256'],
              task_key=fingerprint(row),size=row['size'],status=HOLD)
    if not row['private'] or not row['readable']:
        return dict(base,issues=['SCOPE_HOLD'],level='L3')
    if not row['sha256'] or not row['size'] or row['size']>256*1024**2:
        return dict(base,issues=['MISSING_BINDING_OR_SIZE_LIMIT'],level='L2')
    try:
        task=tasks.get(base['task_key'])
        item=content.inspect_item(dict(row,task=task) if task else row,d.read(row['id']))
        if row.get('duplicate_path'):
            item['issues'].append('DUPLICATE_PATH')
            if item['status']!='ERROR':
                item['status']=HOLD
        base.update(item)
        base['level']='L0' if item['status']=='REVIEW' and not set(item['issues'])-{'INDEPENDENT_REFERENCE_REQUIRED'} else 'L2'
        return base
    except Exception as exc:
        # Drive client already limits safe GET attempts to three, including the first.
        code=getattr(exc,'code',None)
        return dict(base,issues=['READ_'+(str(code) if isinstance(code,int) else type(exc).__name__)],
                    level='L3' if code in (401,403,429) else 'L2',resume='EVIDENCE_REQUIRED')

def revisions(s,stock):
    # CP1096 reserved a read before a possible native write. Neither an
    # exhausted read nor a differing market definition authorizes resending it.
    rows=[]
    for k,versions in sorted(s.get('revisions',{}).items()):
        job=s['jobs'][k]
        for sha,v in sorted(versions.items()):
            if v.get('status')=='VERIFIED':
                continue
            prev=v['previous']
            proof=s.get('publish_references',{}).get(k,{}).get('ref',{})
            attempts=s['attempts'][k]
            rows.append(dict(key=k,provider=job['provider'],dataset=job['dataset'],
                period=job['requested'],status=v['status'],prior=v.get('reason'),
                changed=v.get('changed'),original=prev,source_sha=sha,
                original_live=fingerprint(prev) in stock,reference_bound=proof.get('sha256')==sha,
                candidate_live=sorted(stock.get(sha,[])),
                reserved=v.get('replacement') or s.get('native_pending',{}).get(k),
                attempts=attempts.get('lifetime_repair'),incident=attempts.get('incident_repair'),
                limit=attempts.get('limit_repair'),action='RECONCILE_ONLY',resubmitted=False))
    return rows

def reconcile(ctx,s,key,stock):
    out=compare.compare_existing(ctx,s,key)
    ref=s['jobs'][key].get('raw_ref')
    out['original_live']=bool(ref and fingerprint(ref) in stock)
    if not out['original_live'] and out['status'] in ('VERIFIED','L1'):
        out.update(status='HOLD',reason='OUTSIDE_LIVE_INVENTORY',level='L2')
    return out

def report(a,b,repair,started):
    require(sum(x.get('examined',0) for x in a['lanes'].values())==a['cursor'] and
            sum(a['pair_counts'].values())==a['compared'],'COUNT_DRIFT')
    progress=a['cursor']<a['files'] or a['compared']<a['pair_total'] or repair.get('retry')
    lanes={}
    for p in sorted(set(census.LANES)|set(a['scope'])|set(a['lanes'])):
        scope=a['scope'].get(p,{})
        lane=a['lanes'].get(p,{})
        additions=[x for x in repair.get('accepted',{}).values() if x['provider']==p]
        dates=[x['period'] for x in additions if not x['reused']]
        before=scope.get('last_observed')
        lanes[p]=dict(scope=scope,content=lane,before=before,
            after=max([before or '']+dates) or None,new=len(dates),
            restored=sum(bool(x.get('restored')) for x in additions),reused=len(additions)-len(dates),
            continuous_verified=None,financial_verified=None,unknown='INDEPENDENT_POPULATION_REQUIRED')
    return dict(project='J099-IV2',mode='bronze_audit',rev=b.rev,run=b.run,cutoff=a['cutoff'],
        hub_event=a.get('event'),elapsed_seconds=round(time.monotonic()-started,2),
        execution='CONTINUE' if progress else 'REVIEW_HOLD',gate=gate(None,None),
        files=a['files'],folders=a['folders'],restricted=a['restricted'],excluded=a['excluded'],
        cursor=a['cursor'],remaining=a['files']-a['cursor'],workers=a['workers'],
        compared=a['compared'],pair_counts=a['pair_counts'],pair_reasons=a['pair_reasons'],
        inventory_sha=a['order'],inventory=a['census'],population=a['population'],base=a['base'],
        by_source=lanes,comparisons=a['comparisons'],content=a['content'],x17=a['x17_pairs'],
        source_reconciliation=repair,prior_cooldown=b.state.get('source_cooldown',{}),
        open_revisions=a.get('open_revisions',[]),previous_report=a.get('report'),
        release=False,downstream=HOLD,checkpoint_before_report=b.head)

def run(ctx,b,workers,now,deadline,policy):
    import os
    from . import bronze_population,bronze_sources
    started=time.monotonic()
    a=begin(ctx,b,now.date().isoformat(),workers)
    journal=Journal(ctx,b,a)
    if a.get('saving'):
        journal.finish()
    if a['status']=='REVIEW_HOLD':
        return {'execution':'IDLE'}
    a['event']=os.environ.get('GITHUB_EVENT_NAME')
    data=census.observe(ctx,a,journal.save,journal.read,deadline)
    if data is None:
        return {'execution':'CENSUS_CONTINUE'}
    s=b.state
    keys=compare.eligible(s)
    a['pair_total']=len(keys)
    stock={}
    if not a.get('population') or a['compared']<len(keys):
        watches={sha for versions in s.get('revisions',{}).values() for sha in versions}
        originals={j['raw_ref']['id'] for j in s['jobs'].values() if j.get('raw_ref')}
        for r in data:
            if not r['private'] or r.get('duplicate_path'):
                continue
            if r['id'] in originals:
                stock[fingerprint(r)]=True
            if r['sha256'] in watches:
                stock.setdefault(r['sha256'],[]).append(r['id'])
    if not a.get('population'):
        a['open_revisions']=revisions(s,stock)
        population=bronze_population.build(ctx,s,data,a['cutoff'])
        population['inventory_sha']=a['order']
        population['reused_hints']=sum(r['matched_register'] for r in data)
        population['duplicate_paths']=sum(bool(r.get('duplicate_path')) for r in data)
        journal.save('population',population)
    if time.monotonic()>=deadline:
        return {'execution':'CENSUS_SEALED'}
    repair=a.get('source_work',{})
    if (not a.get('sources_committed') or repair.get('retry') or repair.get('pending')
        or any(v.get('status') in ('FETCH_INTENT','SAVE_INTENT','READY','RETRY','PENDING_WRITE')
               for v in repair.get('tasks',{}).values())):
        repair=bronze_sources.run(ctx,b,data,deadline)
        a['sources_committed']=True
        b.commit('BRONZE_SOURCES',new=repair.get('new',0))
        print('BRONZE native additions',repair.get('new',0),'restored',repair.get('restored',0),flush=True)
    while a['compared']<len(keys) and time.monotonic()<deadline:
        begin_at=a['compared']
        batch=keys[begin_at:begin_at+96]
        with ThreadPoolExecutor(a['workers']) as pool:
            rows=list(pool.map(lambda k:reconcile(ctx,s,k,stock),batch))
        require([r['key'] for r in rows]==batch,'PAIR_KEYS')
        journal.save('comparison',dict(offset=begin_at,rows=rows))
        print('BRONZE pairs',a['compared'],a['pair_counts'],flush=True)
    tasks={fingerprint(j['raw_ref']):j['task'] for j in s['jobs'].values() if j.get('raw_ref')}
    ctx.d.metrics()
    batches=0
    while a['cursor']<len(data) and time.monotonic()<deadline:
        start=a['cursor']
        n=a['workers']
        part=data[start:start+min(policy['batch'],n*90)]
        big=next((i for i,r in enumerate(part) if r['size']>12*1024**2),len(part))
        if big:
            part=part[:big]
        else:
            n=min(n,2)
            part=part[:12]
        t=time.monotonic()
        with ThreadPoolExecutor(n) as pool:
            rows=list(pool.map(lambda r:inspect(ctx.d,r,tasks),part))
        stats=ctx.d.metrics()
        require([r['task_key'] for r in rows]==[fingerprint(r) for r in part],'BATCH_DRIFT')
        errors=sum(r['status'] in ('ERROR',HOLD) for r in rows)
        nxt=choose(n,stats,errors,len(rows),len(data)-start-len(rows),policy['max_workers'])
        journal.save('content',dict(offset=start,order=a['order'],rows=rows,workers=n,
                     next_workers=nxt,metrics=stats,seconds=round(time.monotonic()-t,3)))
        batches+=1
        print('BRONZE examined',a['cursor'],'of',a['files'],'workers',n,'next',nxt,flush=True)
        if a['event']=='workflow_dispatch' and batches>=policy['pilot_batches']:
            break
    result=report(a,b,repair,started)
    journal.save('result',result)
    return result
