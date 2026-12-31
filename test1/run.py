"""Test1 entry point. No autonomous downloads. Do not point outputs at Bronze."""
from pathlib import Path
import argparse,sys,json,datetime,os,tempfile,subprocess
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from jarvis import hub
from jarvis.verify import sha,require,trace,canonical
from jarvis.plan import impact

def pull(manifest,dest,drive):
    """Existing C1 runtime only. Read bytes by preapproved ID and verify before reuse."""
    dest=Path(dest).resolve();dest.mkdir(exist_ok=True,parents=True)
    for j in manifest['jobs']:
        for role,entry in j['files'].items():
            p=(dest/entry['name']).resolve()
            require(p.parent==dest,'UNSAFE_NAME')
            if p.exists():
                require(sha(p)==entry['sha256'],'LOCAL_VERSION_CONFLICT')
                continue
            data=drive.read(entry['drive_id'])
            import hashlib
            require(hashlib.sha256(data).hexdigest()==entry['sha256'],'REMOTE_VERSION_CONFLICT')
            with p.open('xb') as stream:stream.write(data)
    return {'status':'FROZEN_SAMPLE_ONLY','writes_to_drive':0}

def inventory(root,out,workers):
    root=Path(root).resolve();out=Path(out).resolve()
    require(root.is_dir() and not out.is_relative_to(root) and 1<=workers<=4,'BAD_SCAN_ROOT')
    def one(p):
        try:
            require(not p.is_symlink() and p.resolve().is_relative_to(root),'OUTSIDE_ROOT')
            a=p.stat();h=sha(p);b=p.stat()
            require((a.st_size,a.st_mtime_ns,a.st_ino)==(b.st_size,b.st_mtime_ns,b.st_ino),'CHANGED_WHILE_READING')
            return dict(path=p.relative_to(root).as_posix(),sha256=h,bytes=a.st_size,
                        status='INVENTORY_ONLY' if a.st_size else 'HOLD_EMPTY')
        except (OSError,ValueError) as exc:return dict(path=str(p.relative_to(root)),status='HOLD',reason=type(exc).__name__)
    def files():
        def fail(exc):raise exc
        for d,dirs,names in os.walk(root,onerror=fail,followlinks=False):
            for sub in sorted(dirs):
                if (Path(d)/sub).is_symlink():yield Path(d)/sub
            if Path(d)==root:dirs[:]=[n for n in dirs if n not in ('00_Shared_Data','01_GitHub')]
            dirs.sort()
            for n in sorted(names):yield Path(d)/n
    import itertools
    it=files();n=held=0
    with out.open('x',encoding='utf8') as f,ThreadPoolExecutor(workers) as pool:
        while batch:=list(itertools.islice(it,100)):
            for r in pool.map(one,batch):
                n+=1;held+=int(r['status']!='INVENTORY_ONLY');f.write(canonical(r)+'\n')
        summary={'files':n,'hold':held,'financial_quality':'UNKNOWN','scan_end':True}
        f.write(canonical(summary)+'\n')
    return summary

def main():
    cfg=hub.policy()
    ap=argparse.ArgumentParser();sub=ap.add_subparsers(dest='op',required=True)
    sub.add_parser('selftest')
    for mode in ('bootstrap','maintain','repair','pull-sample'):
        cmd=sub.add_parser(mode)
        cmd.add_argument('--manifest',required=True);cmd.add_argument('--folder',required=True)
        if mode=='pull-sample':continue
        cmd.add_argument('--state',required=True);cmd.add_argument('--workers',type=int,default=1)
        cmd.add_argument('--day',required=mode=='repair')
    cmd=sub.add_parser('scan')
    cmd.add_argument('--bronze',required=True);cmd.add_argument('--output',required=True);cmd.add_argument('--workers',type=int,default=2)
    cmd=sub.add_parser('trace');cmd.add_argument('candidate');cmd.add_argument('key')
    cmd=sub.add_parser('impact');cmd.add_argument('calendar');cmd.add_argument('day');cmd.add_argument('window',type=int)
    cmd.add_argument('--kind',choices=['rolling','rank','recursive'],default='rolling')
    cmd=sub.add_parser('request')
    cmd.add_argument('source',choices=['TWSE','TPEx','NDC','MOPS','TDCC','TAIFEX','FinMind_Free','FinMind_Backer','XQ','OTHER33'])
    for k in ('dataset','day','reason','output'):cmd.add_argument(k)
    args=ap.parse_args()
    if args.op=='selftest':
        return subprocess.call([sys.executable,'-B','-m','unittest','discover','-v'],cwd=hub.HOME)
    if args.op=='scan':results=inventory(args.bronze,args.output,args.workers)
    elif args.op=='trace':results=hub.verified_trace(args.candidate,args.key)
    elif args.op=='impact':
        results=impact(json.loads(Path(args.calendar).read_text(encoding='utf8')),args.day,args.window,args.kind)
    elif args.op=='request':
        datetime.datetime.strptime(args.day,'%Y%m%d')
        results={'task':[cfg['project'],args.source,args.dataset,args.day],'reason':args.reason,
                 'requires':'PROVE_EXPECTATION_AND_RECONCILE','sent':False,
                 'route':'WAIT_MANUAL' if args.source in ('XQ','OTHER33') else 'QA007_REVIEW'}
        with Path(args.output).open('x',encoding='utf8') as f:f.write(canonical(results)+'\n')
    else:
        m=json.loads(Path(args.manifest).read_text(encoding='utf8'))
        if args.op=='pull-sample':
            from bronze_auto.runtime import existing_drive
            results=pull(m,args.folder,existing_drive())
        else:results=hub.run(m,args.folder,args.state,args.op,args.workers,args.day)
    print(json.dumps(results,ensure_ascii=False,indent=2))
    if isinstance(results,dict) and any(x['action']=='HOLD' or x.get('receipt',{}).get('source_status')=='PARTIAL' for x in results.get('results',[])):return 2
    return 0
if __name__=='__main__':sys.exit(main())
