"""One ordered Test1 continuation, even when runners and worker counts change.

An intent preallocates the bundle and successor IDs. Only a checked, independently
read bundle can advance the cursor. Envelopes are private immutable Drive objects.
"""
import gzip
import io
import json
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import islice
from bronze_auto.journal import MissingObject
from .catalog import encode,digest
from .jarvis.verify import require
from .layers import convert, audit, isolate

LINK=re.compile(r'IV1-E-(\d{9})-([0-9a-f]{64})-([\w-]+)\.json')
CAP=48*1024**2


def get_if_present(store,slot):
    try:
        return store.get(slot)
    except MissingObject:
        return None


def open_head(store,scope,basis):
    """Check continuity with fresh service identity metadata, read newest envelope."""
    rows=store.children()
    entries=[]
    for meta in rows:
        if meta['name'].startswith('IV1-E-'):
            m=LINK.fullmatch(meta['name'])
            require(m and meta['parent']==store.folder_id,'EVENT_NAME')
            entries.append((int(m[1]),m[2],m[3],meta))
    entries.sort(key=lambda x:x[0])
    parent=basis
    slot=None
    for seq,(n,prev,nxt,meta) in enumerate(entries,1):
        require(n==seq and prev==parent and (not slot or slot==meta['id']),'STALE_OR_BROKEN_PREFIX')
        parent=meta['sha256']
        slot=nxt
    if not entries:
        require(not any(m['name'].startswith('IV1-D-') for m in rows),'ORPHAN_CONTINUATION')
        return dict(seq=0,sha=basis,cursor=0,kind='ORIGIN',scope=scope,counts={},epoch=0)
    n,prev,nxt,meta=entries[-1]
    raw=store.read(meta['id'],meta)
    h=json.loads(raw)
    require(digest(raw)==parent and h['scope']==scope and h['previous']==prev and
            h['next']==nxt and h['seq']==n,'HEAD_BINDING')
    if h['kind']=='COMMIT':
        require(h['counts']['groups']==h['cursor'] and h['bundle_ref']['name']=='IV1-D-'+prev+'.jsonl.gz',
                'HEAD_BUNDLE')
        fresh=store.get(h['bundle_ref']['id'])
        require(all(fresh[k]==h['bundle_ref'][k] for k in ('sha256','size','name','parent')),'HEAD_BUNDLE_DRIFT')
    # A partial Drive list cannot turn an occupied slot into a new reservation.
    require(get_if_present(store,nxt) is None,'INCOMPLETE_LIST')
    return dict(h,sha=parent)


def append(store,h,kind,identity,**fields):
    require(identity['epoch']>=h['epoch'],'STALE_WRITER')
    slot=h.get('next') or store.generate_id()
    nxt=store.generate_id()
    n=h['seq']+1
    e=dict(seq=n,scope=h['scope'],previous=h['sha'],next=nxt,kind=kind,
           utc=datetime.now(timezone.utc).isoformat(),research='HOLD',
           financial_coverage=None,publication=False,**identity,**fields)
    name=f"IV1-E-{n:09d}-{h['sha']}-{nxt}.json"
    raw=encode(e)
    meta=store.write_once(slot,name,raw)
    require(meta['sha256']==digest(raw) and meta['id']==slot,'WRITE_FENCE')
    if n==1:
        # Creation only inside the existing Hub concurrency group or a local lease.
        require(open_head(store,e['scope'],h['sha'])['sha']==digest(raw),'ORIGIN_CONFLICT')
    return dict(e,sha=meta['sha256'])


def binding(sets):
    return digest(encode([[[t['task'],t['revision']] for t in group] for group in sets]))


def size_window(groups,start,limit):
    total=0
    end=start
    for g in islice(groups,start,start+limit):
        weight=sum(t['size'] for t in g)
        if end>start and (total+weight>3*1024**2 or len(g)==2):
            break
        end+=1
        total+=weight
        if len(g)==2:
            break
    return end


def execute(group,reader,attempt):
    if any(t['used']+attempt>3 for t in group):
        return isolate(group,'ATTEMPT_LIMIT')
    if any(t['gate']!='PROBE_BRONZE' for t in group):
        return isolate(group,'SCOPE_OR_IDENTITY')
    if any(t['size']>CAP for t in group):
        return isolate(group,'LARGE_FILE_REQUIRES_STREAMING')
    try:
        return convert(group,[reader(t) for t in group])
    except Exception as exc:
        # Keep private diagnostics bounded: no URLs, raw rows, or credentials.
        code=getattr(exc,'code',None)
        reason=str(exc) if type(exc) is ValueError and re.fullmatch('[A-Z0-9_]{2,90}',str(exc)) else type(exc).__name__
        if type(code) is int:
            reason='HTTP_'+str(code)
        return isolate(group,reason,'L3' if code in (401,403,429) else 'L2')


def pack(groups,reader,workers,h):
    stream=io.BytesIO()
    with gzip.GzipFile(fileobj=stream,mode='wb',compresslevel=4,mtime=0) as z:
        z.write(encode(dict(intent=h['sha'],binding=h['binding'],format=1))+b'\n')
        # Bound the future count and release a completed partition immediately.
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for off in range(0,len(groups),workers):
                jobs=[pool.submit(execute,g,reader,4 if h.get('exhausted') else h['attempt'])
                      for g in groups[off:off+workers]]
                for job in jobs:
                    z.write(encode(job.result())+b'\n')
                del jobs,job
    return stream.getvalue()


def verify(bundle,h,groups):
    totals=Counter()
    by_source=Counter()
    levels=Counter()
    with gzip.GzipFile(fileobj=io.BytesIO(bundle)) as z:
        require(json.loads(z.readline()) == dict(intent=h['sha'],binding=binding(groups),format=1),'UNBOUND_BUNDLE')
        for g in groups:
            x=json.loads(z.readline())
            audit(g,x)
            totals['files']+=len(g)
            totals['groups']+=1
            totals[x['status']]+=len(g)
            totals['raw_projected']+=len(x['raw'])
            totals['silver_candidates']+=len(x['silver'])
            totals['gold_candidates']+=len(x['gold'])
            by_source[g[0]['provider']]+=len(g)
            totals['issues']+=len(x['issues'])
            levels[x['level']]+=len(g)
        require(not z.read(1),'EXTRA_PARTITION')
    return dict(totals),dict(by_source),dict(levels)


def run(store,groups,info,identity,scope,reader,workers=3,seconds=480,limit=192,stop_after=None):
    require(1<=workers<=4 and 1<=limit<=256 and seconds>=1,'WINDOW')
    end=time.monotonic()+seconds
    h=open_head(store,scope,info['ledger'])
    require(identity['epoch']>=h['epoch'],'STALE_WRITER')
    resumed=h['cursor']
    segments=0
    while h['cursor']<len(groups) and (not segments or time.monotonic()<end):
        a=h['cursor']
        check=getattr(reader,'check_capacity',None)
        if check and h['kind']!='INTENT':
            check()
        if h['kind']!='INTENT':
            b=size_window(groups,a,limit)
            h=append(store,h,'INTENT',identity,cursor=a,until=b,counts=h['counts'],
                     binding=binding(groups[a:b]),bundle=store.generate_id(),attempt=1,
                     origin=info['predecessor'],steps=['scope','rules_plan','execute'])
            recovered=False
        else:
            recovered=True
        b=h['until']
        batch=groups[a:b]
        require(0<=a<b<=len(groups) and binding(batch)==h['binding'],'OVERLAPPING_WINDOW')
        meta=get_if_present(store,h['bundle'])
        if not meta:
            if recovered:
                if check:
                    check()
                # Preserve the reserved ID. An exhausted receipt isolates without a source read.
                h=append(store,h,'INTENT',identity,cursor=a,until=b,counts=h['counts'],
                         binding=h['binding'],bundle=h['bundle'],attempt=min(3,h['attempt']+1),
                         exhausted=h['attempt']>=3,
                         prior_unconfirmed=h['bundle'],origin=info['predecessor'],
                         steps=['scope','rules_plan','reconciled_missing_bundle'])
            body=pack(batch,reader,workers,h)
            require(body and h['binding']==binding(batch),'PRESAVE')
            meta=store.write_once(h['bundle'],'IV1-D-'+h['sha']+'.jsonl.gz',body)
            require(meta['sha256']==digest(body),'BUNDLE_DIGEST')
            del body
        require(meta['name']=='IV1-D-'+h['sha']+'.jsonl.gz' and meta['parent']==store.folder_id,'BUNDLE_BINDING')
        stored=store.read(meta['id'],meta)
        require(digest(stored)==meta['sha256'],'READBACK_DIGEST')
        counts,lanes,levels=verify(stored,h,batch)
        del stored
        totals=Counter(h['counts'])
        totals.update(counts)
        require(totals['groups']==b,'CURSOR')
        h=append(store,h,'COMMIT',identity,cursor=b,counts=dict(totals),scope_count=len(groups),
                 bundle_ref=meta,lanes=lanes,acceptance=counts,error_levels=levels,attempt=min(3,h['attempt']),
                 steps=['accept','save','knowledge'],next_action='REVIEW' if b==len(groups) else 'RESUME')
        segments+=1
        if stop_after and segments>=stop_after:
            break
    require(h['cursor']!=len(groups) or h['counts'].get('files')==info['files'],'FILE_TOTAL')
    return dict(cursor=h['cursor'],remaining=len(groups)-h['cursor'],groups_this_run=h['cursor']-resumed,
                sealed_segments=segments,counts=h['counts'],head=h['sha'],research='HOLD',
                publication=False,financial_coverage=None,execution='REVIEW' if h['cursor']==len(groups) else 'CONTINUE')
