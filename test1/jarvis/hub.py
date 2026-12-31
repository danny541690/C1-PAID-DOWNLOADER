"""Isolated, single-machine test orchestrator. No production output or remote writes."""
import sqlite3,uuid,json,os,re,datetime,threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor,as_completed
from contextlib import contextmanager,closing
from .verify import check,require,digest,sha,canonical
from . import finance

HOME=Path(__file__).resolve().parent.parent

def policy():
    data=json.loads((HOME/'policy.json').read_text(encoding='utf8'))
    require(data['official_publish'] is False and data['hold_pit'] is True and data['attempts_per_incident']==3,'SAFETY_POLICY')
    for name in ('AGENTS.md','00_START_HERE.md'):
        require((HOME/name).read_text(encoding='utf8').strip(),'MISSING_CONTEXT')
    return data

def put(path,value):
    tmp=path.with_name('.'+path.name+'.tmp')
    with tmp.open('w',encoding='utf8') as f:
        f.write(canonical(value)+'\n');f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)

@contextmanager
def lease(folder):
    folder.mkdir(exist_ok=True,parents=True)
    with (folder/'writer.lock').open('a+b') as lock:
        if os.name=='nt':
            import msvcrt
            lock.seek(0)
            msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield

def history(db):
    prev='0'*64; events=[]
    for s,h in db.execute('select record,hash from event order by seq'):
        r=json.loads(s)
        require(digest(r)==h and r['previous']==prev,'BROKEN_LEDGER')
        prev=h;events.append(r|{'hash':h})
    return events

def append(db,events,event,meta):
    r=meta|{'event':event,'utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'previous':events[-1]['hash'] if events else '0'*64}
    h=digest(r)
    with db: db.execute('insert into event(record,hash) values(?,?)',(canonical(r),h))
    events.append(r|{'hash':h})

def frozen(job,folder):
    require(set(job['files'])=={'twse','tpex','xq_run','xq_data'},'FOUR_FILES_REQUIRED')
    day=job['day']
    require(re.fullmatch('[0-9]{8}',day) is not None,'BAD_DAY')
    datetime.datetime.strptime(day,'%Y%m%d')
    paths={}
    for role,x in job['files'].items():
        path=(folder/x['name']).resolve()
        require(path.is_relative_to(folder) and path.is_file(),'INPUT_NOT_IN_LOCAL_SNAPSHOT')
        require(sha(path)==x['sha256'],'CHANGED_INPUT_'+role)
        paths[role]=str(path)
    return paths

def recover(dest,job):
    receipt=json.loads((dest/'receipt.json').read_text(encoding='utf8'))
    bound=json.loads((dest/'intent.json').read_text(encoding='utf8'))
    require(bound==job,'INTENT_MISMATCH')
    verified=check(dest,job['day'],job['files'],job.get('expected'))
    require(verified==receipt,'RECEIPT_MISMATCH')
    return receipt

class PairCache:
    """Bounded batch. One full DATA/RUN parse for multiple days per source revision."""
    def __init__(self,jobs):
        self.days={}
        self.cache={}
        self.lock=threading.Lock()
        self.scans=0
        for j in jobs:
            pair=tuple('sha256:'+j['files'][k]['sha256'] for k in ('xq_data','xq_run'))
            self.days.setdefault(pair,set()).add(j['day'])
    def get(self,blobs,parents,day,issue):
        pair=tuple(parents)
        with self.lock:
            if pair not in self.cache:
                self.scans+=1
                rows={d:[] for d in self.days[pair]}
                issues=[]
                def record(*args,**kw):issues.append((args,kw))
                for r in finance._batch(blobs['xq_data'],blobs['xq_run'],self.days[pair],parents,record):
                    rows[r['day']].append(r)
                self.cache[pair]=(rows,issues)
            group,issues=self.cache[pair]
        for args,kw in issues:issue(*args,**kw)
        return group[day]

def work(job,folder,dest,cache):
    paths=frozen(job,folder)
    # A private workspace snapshot avoids read/modify races during long reads.
    dest.mkdir()
    put(dest/'intent.json',job)
    report=finance.process(paths,job['day'],str(dest),cache=cache)
    require(report['input_hashes']=={k:'sha256:'+f['sha256'] for k,f in job['files'].items()},'INPUT_DRIFT')
    rc=check(dest,job['day'],job['files'],job.get('expected'))
    require(all(report[k]==v for k,v in rc['counts'].items()),'WRITER_REPORT_DISAGREES')
    put(dest/'receipt.json',rc)
    return rc

def run(manifest,folder,state,mode='bootstrap',workers=2,day_filter=None,crash=False):
    cfg=policy()
    require(1<=workers<=cfg['max_workers'],'WORKER_LIMIT')
    require(mode in ('bootstrap','maintain','repair'),'MODE')
    require(mode!='repair' or day_filter,'SPECIFY_REPAIR_DAY')
    folder=Path(folder).resolve();state=Path(state).resolve()
    require(not state.is_relative_to(folder),'OUTPUT_MUST_BE_SEPARATE')
    jobs=[j for j in manifest['jobs'] if not day_filter or j['day']==day_filter]
    require(jobs and len(jobs)==len({j['day'] for j in jobs}),'EMPTY_OR_CONFLICTING_DAYS')
    require(len(jobs)<=8,'USE_EIGHT_DAY_CHUNKS')
    cache=PairCache(jobs)
    impl=digest([cfg]+[sha(HOME/'jarvis'/n) for n in ('finance.py','verify.py','hub.py')])
    results=[];runid=uuid.uuid4().hex
    with lease(state),closing(sqlite3.connect(state/'ledger.sqlite')) as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('create table if not exists event(seq integer primary key,record text not null,hash text unique not null)')
        events=history(db)
        with ThreadPoolExecutor(workers) as pool:
            futures={}
            for j in jobs:
                task=cfg['project']+'/TSE_OTC/X17_PRICE/'+j['day']
                rev=digest({k:f.get('sha256') for k,f in j['files'].items()})
                key=digest([task,rev,impl,j.get('expected')])
                past=[e for e in events if e['task']==task]
                successful={e['candidate'] for e in past if e['event']=='CANDIDATE'}
                attempts=sum(e['event']=='INTENT' and e['revision']==rev and e['candidate'] not in successful for e in past)
                old=next((r for r in reversed(past) if r['key']==key and r['event'] in ('CANDIDATE','INTENT','ERROR')),None)
                meta=dict(task=task,key=key,revision=rev,attempt=attempts,mode=mode,run=runid,implementation=impl)
                try:
                    # A refreshed pinned descriptor is needed before processing an upstream revision.
                    frozen(j,folder)
                    if old and old['event'] in ('INTENT','CANDIDATE'):
                        prior=state/old['candidate']
                        if (prior/'receipt.json').is_file():
                            stored=json.loads((prior/'intent.json').read_text(encoding='utf8'))
                            require({k:v['sha256'] for k,v in stored['files'].items()}=={k:v['sha256'] for k,v in j['files'].items()}
                                    and stored['day']==j['day'] and stored.get('expected')==j.get('expected'),'STORED_MANIFEST_DRIFT')
                            require(all(stored['files'][k].get('drive_id')==j['files'][k].get('drive_id')
                                        for k in stored['files']),'SOURCE_ID_REBIND_REQUIRED')
                            if old['event']=='CANDIDATE':
                                require(digest(stored)==old['input_digest'] and digest(json.loads((prior/'receipt.json').read_text(encoding='utf8')))==old['receipt_digest'],'COMMITTED_ARTIFACT_CHANGED')
                                rc=old['receipt']
                                require(all(sha(prior/(k+'.jsonl'))==h for k,h in rc['sha256'].items()),'COMMITTED_OUTPUT_CHANGED')
                                results.append(dict(day=j['day'],action='REUSE',candidate=prior.name,receipt=rc))
                                continue
                            rc=recover(prior,stored)
                            require(digest(stored)==old['input_digest'],'RECOVERY_DRIFT')
                            append(db,events,'CANDIDATE',meta|{'candidate':prior.name,'input_digest':digest(stored),'receipt':rc,'receipt_digest':digest(rc),'recovered':True})
                            results.append(dict(day=j['day'],action='RECOVERED',candidate=prior.name,receipt=rc))
                            continue
                        if old['event']=='CANDIDATE': raise ValueError('COMMITTED_RECEIPT_LOST')
                        append(db,events,'INTERRUPTED',meta|{'candidate':prior.name})
                    if attempts>=cfg['attempts_per_incident']:raise ValueError('ATTEMPT_LIMIT')
                    dest=state/(j['day']+'-'+key[:12]+'-'+runid)
                    meta.update(candidate=dest.name,input_digest=digest(j),attempt=attempts+1)
                    append(db,events,'INTENT',meta)
                    futures[pool.submit(work,j,folder,dest,cache)]=(j,dest,meta)
                except (KeyError,ValueError,OSError,TypeError) as exc:
                    code=str(exc)[:112] if isinstance(exc,ValueError) else type(exc).__name__
                    append(db,events,'HOLD',meta|{'reason':code})
                    results.append(dict(day=j['day'],action='HOLD',reason=code))
            for fut in as_completed(futures):
                j,dest,meta=futures[fut]
                try:
                    rc=fut.result()
                    if crash:raise KeyboardInterrupt
                    require(recover(dest,j)==rc,'READBACK_FAILED')
                    frozen(j,folder)
                except Exception as exc:
                    code=str(exc)[:112] if isinstance(exc,ValueError) else type(exc).__name__
                    append(db,events,'ERROR',meta|{'reason':code})
                    results.append(dict(day=j['day'],action='HOLD',reason=code));continue
                append(db,events,'CANDIDATE',meta|{'receipt':rc,'receipt_digest':digest(rc)})
                results.append(dict(day=j['day'],action='STAGED',candidate=dest.name,receipt=rc))
        # Replaceable views derived from the same immutable sequence, never a second master.
        views(state,events)
        summary={'pair_scans':cache.scans,'production_commit':False,'research':'HOLD','run':runid,'mode':mode,'ledger_head':events[-1]['hash'] if events else None,
                 'results':sorted(results,key=lambda r:r['day'])}
        put(state/'latest.json',summary)
        return summary

def verified_trace(candidate,key):
    from .verify import trace
    dest=Path(candidate).resolve()
    state=dest.parent
    require((state/'ledger.sqlite').is_file(),'NO_LEDGER')
    with lease(state),closing(sqlite3.connect(state/'ledger.sqlite')) as db:
        records=[e for e in history(db) if e.get('candidate')==dest.name and e['event']=='CANDIDATE']
        require(len(records)==1,'UNSEALED_CANDIDATE')
        event=records[0]
        intent=json.loads((dest/'intent.json').read_text(encoding='utf8'))
        require(digest(intent)==event['input_digest'],'MANIFEST_CHANGED')
        require(digest(recover(dest,intent))==event['receipt_digest'],'TRACE_RECEIPT_CHANGED')
        return trace(dest,key)


def views(state,events):
    for file,kinds in [('master',None),('lane',{'INTENT','INTERRUPTED','SCAN_INTENT','PROBE_INTENT'}),('acceptance',{'CANDIDATE','INDEX','PROBED'}),('errors',{'HOLD','ERROR','INTERRUPTED','QUARANTINE','PROBE_ERROR'})]:
        put(state/(file+'.json'),[e for e in events if kinds is None or e['event'] in kinds])
