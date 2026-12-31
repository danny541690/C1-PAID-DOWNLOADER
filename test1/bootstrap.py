"""Investment V1, on the pinned Hub. Public output is aggregate-only."""
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import time
from bronze_auto import runtime
from bronze_auto.journal import LocalStore,ExistingDriveStore
from .catalog import sink, encode, digest
from .jarvis import hub
from .jarvis.verify import require,sha
from .frozen import plan, RECEIPT, PREFIX
from . import segments


def rule():
    home=Path(__file__).parent
    return digest(encode([sha(home/f) for f in ('bootstrap.py','frozen.py','segments.py',
          'layers.py','native_contracts.py','r12book.py','jarvis/finance.py','jarvis/profiles.py','policy.json')]))


def cached(folder,groups):
    folder=Path(folder).resolve()
    files={p.name:p for p in folder.iterdir() if p.is_file() and not p.is_symlink() and len(p.name)==64}
    subset=[g for g in groups if all(t['revision'] in files for t in g)]
    require(subset,'EMPTY_PRIVATE_SAMPLE')
    return subset,lambda t:files[t['revision']].read_bytes()


def live_reader(d,root):
    @lru_cache(maxsize=4096)
    def parent(oid,path):
        if not path:
            require(oid==root,'SOURCE_ROOT_CHANGED')
            return
        m=runtime.private(d.get(oid))
        require(m['id']==oid and m['mimeType']==runtime.FOLDER and m['name']==path[-1]
                and len(m['parents'])==1,'PARENT_DRIFT')
        parent(m['parents'][0],path[:-1])

    def read(t):
        parent(t['parent'],tuple(t['path'][:-1]))
        m=runtime.private(d.get(t['id']))
        require(m['id']==t['id'] and m['parents']==[t['parent']] and
                int(m['size'])==t['size'] and m['sha256Checksum']==t['revision'],'BRONZE_DRIFT')
        require(m['name']==t['name'],'NAME_DRIFT')
        body=d.read(t['id'])
        after=runtime.private(d.get(t['id']))
        require(all(after[k]==m[k] for k in ('id','parents','sha256Checksum','size','name')),'READ_DRIFT')
        return body
    def check_capacity():
        q=d.about()
        if q.get('limit') and int(q['limit'])>0:
            require(int(q['limit'])-int(q['usage'])>256*1024**2,'DRIVE_CAPACITY')
    read.check_capacity=check_capacity
    return read


def driver(args):
    cfg=hub.policy()
    require(cfg['continuation']['receipt_sha256']==RECEIPT and
            cfg['continuation']['official_publish'] is False,'POLICY')
    workers=args.workers
    if args.mode=='plan':
        return plan(args.snapshot)[1]
    if args.mode=='sample':
        require(args.cache and args.state and args.snapshot,'LOCAL_PATHS')
        groups,info=plan(args.snapshot)
        subset,reader=cached(args.cache,groups)
        sample=dict(info,files=sum(map(len,subset)))
        identity=dict(epoch=1,writer='local',commit=rule())
        scope=digest(encode([rule(),segments.binding(subset)]))
        p=Path(args.state).resolve()
        for src in (args.cache,args.snapshot):
            require(not p.is_relative_to(Path(src).resolve()),'STATE_OVERLAP')
        with hub.lease(p):
            return dict(scope='LOCAL_SAMPLE_ONLY',inventory=info,selected=sample['files'],
                        result=segments.run(LocalStore(p/'private'),subset,sample,identity,
                        scope,reader,workers,seconds=args.seconds))
    require(args.mode=='continue' and os.getenv('GITHUB_EVENT_NAME') in ('schedule','workflow_dispatch'),
            'HUB_ONLY')
    who,epoch,commit=runtime.writer_identity(1)
    d=runtime.existing_drive()
    dst,meta=sink(d)
    root,_,project=runtime.locations(d)
    require(meta['source_folder_id']==root,'REGISTERED_BRONZE')
    # Always reread the shared policy and predecessor, even if no work remains.
    for name in ('00_文件保存規則_20261231.md',):
        require(runtime.read_verified(d,runtime.one(d,meta['folder_id'],name)), 'RULES')
    receipt=runtime.read_verified(d,runtime.one(d,dst,PREFIX+'receipt.json'))
    require(digest(receipt)==RECEIPT,'HANDOFF_RECEIPT')
    prior=json.loads(receipt)
    store=ExistingDriveStore(d,dst,meta['folder_id'],expected_task_name='測試1_2026_1231')
    scope=digest(encode([RECEIPT,rule()]))
    head=segments.open_head(store,scope,prior['ledger_head'])
    if head['kind']=='COMMIT' and head['cursor']==head['scope_count']:
        return dict(execution='REVIEW',counts=head['counts'],research='HOLD',publication=False,
                    groups_this_run=0,financial_coverage=None)
    with TemporaryDirectory() as temp:
        groups,info=plan(temp,(d,dst))
        identity=dict(epoch=epoch,writer=who,commit=commit)
        return segments.run(store,groups,info,identity,scope,live_reader(d,root),
                            workers,seconds=min(args.seconds,600),limit=cfg['continuation']['batch_limit'])
