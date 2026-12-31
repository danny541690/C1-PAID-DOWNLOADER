"""Bounded Test1 local queue on the same ledger. No remote downloads or releases."""
from contextlib import closing
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
import json
import sqlite3
from .jarvis import hub
from .jarvis.verify import digest,sha,require
from .contracts import probe,MAX_RAW
from .workset import route,label
from bronze_auto import scheduler
from bronze_auto.policy import source_account


def local_batch(files, cache, state, run, mode, limit=32, workers=4):
    cfg=hub.policy()
    require(0<limit<=128 and 1<=workers<=cfg['max_workers'] and
            mode in ('bootstrap','maintain','repair'),'BUDGET')
    cache,state=Path(cache).resolve(),Path(state).resolve()
    require(not state.is_relative_to(cache) and not cache.is_relative_to(state),'OVERLAP')
    rule=digest([sha(Path(__file__).with_name('contracts.py')),sha(Path(__file__)), 'drive-import-v2'])
    now=datetime.now(timezone.utc)
    # Selection is limited to immutable objects present in this local input cache.
    pool={}; work={}; seen=set()
    with hub.lease(state),closing(sqlite3.connect(state/'ledger.sqlite')) as db:
        events=hub.history(db)
        require(any(e['event']=='INDEX' and e['run']==run for e in events),'REGISTER_INDEX_FIRST')
        past={}
        for e in events:
            if e['event'] in ('PROBE_INTENT','PROBED','QUARANTINE','PROBE_ERROR'):
                past.setdefault(e['task'],[]).append(e)
        for i,m in files.items():
            h=m['sha256Checksum']
            if route(m)!='PROBE_BRONZE' or int(m['size'])>MAX_RAW:
                continue
            path=cache/h
            if path.is_symlink() or not path.is_file():
                continue
            provider,ds=label(m)
            task=digest([cfg['project'],'BRONZE',i])
            key=digest([task,h,rule,provider,ds,m['parents']])
            prior=past.get(task,[])
            if any(e['key']==key and e['event'] in ('PROBED','QUARANTINE') for e in prior):
                continue
            count=sum(e['event']=='PROBE_INTENT' and e['revision']==h for e in prior)
            if count>=cfg['attempts_per_incident'] or (provider,ds,h) in seen:
                continue
            seen.add((provider,ds,h))
            pool[key]=dict(task=dict(provider=provider,window='latest' if mode=='maintain' else 'history'))
            work[key]=(path,m,dict(key=key,task=task,id=i,revision=h,implementation=rule,
                      attempt=count+1,mode=mode,run=run,lane=scheduler.lane_for(pool[key],now,acceptance=True)))
            if len(pool)>=limit:
                break
        selected=scheduler.select(list(pool),pool,now,{},scheduler.weights(),source_account,{},{},
                                  limit=limit,acceptance=True)
        def execute(key):
            path,m,meta=work[key]
            try:
                require(path.stat().st_size==int(m['size']),'CACHE_SIZE')
                receipt=probe(m,path.read_bytes())
                require(receipt['sha256']==meta['revision'],'CACHE_DRIFT')
                return ('PROBED' if receipt['status']=='STRUCTURE_ONLY' else 'QUARANTINE'),receipt
            except Exception as exc:
                return 'PROBE_ERROR',dict(issues=[type(exc).__name__],status='HOLD')
        n=min(workers,len(selected),max(1,128*1024**2//max([int(work[k][1]['size']) for k in selected]+[1])))
        results=[]
        if n:
            with ThreadPoolExecutor(n) as executor:
                for offset in range(0,len(selected),n):
                    batch=selected[offset:offset+n]
                    for key in batch:
                        hub.append(db,events,'PROBE_INTENT',work[key][2])
                    for key,(event,receipt) in zip(batch,executor.map(execute,batch)):
                        hub.append(db,events,event,work[key][2]|dict(receipt=receipt,receipt_digest=digest(receipt)))
                        results.append(event)
        require(hub.history(db)==events,'EVENT_READBACK')
        hub.views(state,events)
        hub.put(state/'latest.json',dict(ledger_head=events[-1]['hash'],research='HOLD',run=run,
                                         production_commit=False))
        return dict(workers=n,processed=len(results),isolated=results.count('QUARANTINE'),
                    errors=results.count('PROBE_ERROR'),ledger_head=events[-1]['hash'],research='HOLD')
