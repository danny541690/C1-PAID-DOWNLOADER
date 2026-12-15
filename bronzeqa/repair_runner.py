"""QA004 controller. One immutable correction stream, read-only QA003 and Bronze."""
import os,sys,time,json,re,gzip,io,zipfile
from pathlib import Path
from collections import Counter,defaultdict
from .inventory import PIN,need,Stop,sha,encode,pinned,inventory,batches,private
from .storage import Store,one,bind_inputs,TASK,utc
from .runner import REPO,PROJECT_PIN,human
from .baseline import get_mapping
from .repair_engine import Repairs,Deadline,known
from .repair_ledger import prove_index,identity,unit_name
from .repair_range import market_index
from .repair_official import bind_official

PARENT='0dbbe86ca5eadb96b14ad3731df20be21ab7ab19'
BRANCH='codex/bronze-qa-004'
INPUT='2f9a7fbaaf2431d0008d7bbccb91c41f16ae956d1f5d9519d5ec3b6fc1cf21f9'
PROJECT='FD-BRONZE-QA-004'
PROJECT_HASH='9682d9d745ed0e23ff1445b01d00a4d7b5fe06ac6802d0595daeda957d4a701b'
FILES=205077
RECEIPT=re.compile(r'(?:check-(?:quotes|other)-[a-f0-9]{24}|(?:history|daily)-[0-9]{5})[.]zip')
POLL=150
IDLE=2700
MAX_HOPS=24
BUDGET=4*3600

def dispatch(e):
    need(e.get('GITHUB_REPOSITORY')==REPO and e.get('GITHUB_REF')=='refs/heads/'+BRANCH and
         e.get('GITHUB_EVENT_NAME')=='workflow_dispatch' and e.get('QA_MODE') in ('repair-only','next-round'),
         'FORBIDDEN_DISPATCH')
    commit=e['GITHUB_SHA'];rid=e['GITHUB_RUN_ID']+'-'+e['GITHUB_RUN_ATTEMPT']
    need(re.fullmatch(r'[a-f0-9]{40}',commit) and e['WORKFLOW_SHA']==commit and re.fullmatch(r'[0-9]+-[0-9]+',rid),
         'WORKFLOW_ID')
    return commit,rid,e['QA_MODE']

def refresh(src):
    src.guard()
    found={}
    for m in src.d.children(src.root):
        src.check(m);name=m['name']
        need(name not in found,'DUPLICATE_FILENAME')
        found[name]=m
    prove_index(type('View',(),{'files':found}),{n:identity(m)for n,m in src.files.items()})
    src.files=found
    need(src.files['INPUT.json']['sha256Checksum']==INPUT,'INPUT_DRIFT')

def source_done(a):
    src=a.src
    if 'FINAL.zip' not in src.files or 'RESULT.md' not in src.files:return False
    blob=src.read('FINAL.zip')
    final=known(blob,src,'FINAL.zip')
    need(final['commit']==PARENT and final['checked_occurrences']==FILES and
         final['raw_admission']=='HOLD' and not final['converted'] and not final['tree_changed'] and
         not final['blocked_folders'] and not final['release_authorized'] and src.read('RESULT.md')==human(final),
         'INVALID_QA003_FINAL')
    with zipfile.ZipFile(io.BytesIO(blob))as z:
        entries=json.loads(gzip.decompress(z.read('batch_index.json.gz')))
    names={e['name']:{k:e[k]for k in ('id','bytes','sha256')}for e in entries}
    need(len(entries)==len(names) and names==a.inputs and
         {k for k in names if k.startswith('check-')}==set(a.expected) and
         a.by_source==final['by_source'] and final['history']['groups']==7106 and
         sum(1 for x in a.tickets.values()if x['kind']=='history')==7106 and
         sum(1 for x in a.tickets.values()if x['kind']=='daily')==final['daily_public']['targets'],
         'FINAL_LEDGER_DISAGREEMENT')
    prove_index(src,names)
    return True

def one_wave(a,cutoff=None):
    """Take one immutable set of retry tickets. Never retry semantic or permission holds."""
    targets=defaultdict(set)
    for batch,level,k in a.retry_plan():
        if cutoff is None or level==cutoff:targets[batch,level].add(k)
    for (batch,level),keys in sorted(targets.items()):
        need(unit_name(batch,level) not in a.out.files,'RETRY_STEP_CONFLICT')
        a.process(batch,level,keys)

def manual_wave(a,request):
    """Resume only the exact set requested, including interrupted third attempts."""
    active=[k for k in a.out.files if re.fullmatch(r'wave-[0-9]+-[0-9]+[.]zip',k)
            and 'done-'+k not in a.out.files]
    need(len(active)<=1,'AMBIGUOUS_WAVE')
    if active:
        name=active[0];job=a.out.resume(name)
    elif request:
        todo=defaultdict(list)
        for batch,level,key in a.retry_plan():todo[(batch,level)].append(key)
        if not todo:return
        name='wave-'+a.run+'.zip'
        job=a.out.save(name,dict(commit=a.commit,plan=[[b,n,sha(encode(sorted(keys)))]
            for (b,n),keys in sorted(todo.items())]))
    else:return
    need(job['commit']==a.commit,'WAVE_COMMIT')
    current=defaultdict(list)
    for batch,level,key in a.retry_plan():current[(batch,level)].append(key)
    for batch,level,digest in job['plan']:
        if unit_name(batch,level) in a.steps:continue
        keys=current[batch,level]
        need(keys and sha(encode(sorted(keys)))==digest,'RETRY_WAVE_DRIFT')
        a.process(batch,level,set(keys))
    a.out.save('done-'+name,dict(commit=a.commit,run=a.run,wave=name))

def handover(a,done,reason):
    s,blobs=a.export(done,FILES)
    s.update(exit_reason=reason,qa003_commit=PARENT,source_input_sha256=INPUT)
    blobs['summary.json']=encode(s)
    sname='HANDOVER-'+a.run+'.zip'
    report=(
         '# QA004 ｜ Bronze 補正與下一輪交接\n\n'
         +('QA003 最終清冊已對帳。' if done else 'QA003 尚未完成最終對帳。本報告只涵蓋已接收的批次。')
         +'本版沒有寫回正式資料，RAW 維持 HOLD。\n\n'
         +f"目前已承接 {s['files_in_receipts']:,}／{FILES:,} 件。已複驗隔離補件 {s['closed_files_in_isolation']:,} 件。"
         +f"未結檔案 {s['open_by_type'].get('file',0):,} 件，另列行情批次、官方日報及歷史月份案件，合計 {s['queue_count']:,} 張待辦。\n\n"
         +'| 來源 | 原通過 | 待複核 | 錯誤 | 隔離 |\n|---|---:|---:|---:|---:|\n'
         +''.join('| '+k+' | '+' | '.join(str(c.get(t,0))for t in ('PASS','REVIEW','ERROR','HOLD'))+' |\n'
                  for k,c in sorted(a.by_source.items()))
         +f"\n本次狀態為 {reason}。下輪佇列見 {sname} 內的 next_round.jsonl.gz，補件見 verified_replacements.jsonl.gz。"
         +'行情明細須依批次 ID 回查 market_exceptions.csv.gz。隔離複驗只核准補件，不證明全市場、交易身分、公告日或指標正確。\n')
    blobs['RESULT.md']=report.encode()
    a.out.save(sname,dict(run=a.run,commit=a.commit,final_source=done,queue_size=s['queue_count'],
                         raw_admission='HOLD',reason=reason),blobs)
    a.out.put('RESULT-'+a.run+'.md',report.encode(),'text/markdown')
    return s

def reconcile_previous(a):
    """Fail if a formerly exported input, step or patch vanished. Resume additional unexported steps."""
    names=sorted((n for n in a.out.files if re.fullmatch(r'HANDOVER-[0-9]+-[0-9]+[.]zip',n)),
                 key=lambda n:tuple(map(int,n[9:-4].split('-'))))
    if not names:return
    name=names[-1];blob=a.out.read(name);meta=known(blob,a.out,name)
    need(meta['commit']==a.commit and meta['raw_admission']=='HOLD','PRIOR_HANDOVER')
    with zipfile.ZipFile(io.BytesIO(blob))as z:
        idx=json.loads(gzip.decompress(z.read('index.json.gz')))
        prove_index(a.src,idx['inputs']);prove_index(a.out,idx['steps']);prove_index(a.out,idx['bundles'])
        for section,live in [('inputs',a.inputs),('steps',a.steps),('bundles',a.attachments)]:
            need(all(live.get(k)==v for k,v in idx[section].items()),'MISSING_STEP')
        # Each open ticket is either carried, or covered by a strictly later attempt.
        n=0
        with gzip.GzipFile(fileobj=z.open('next_round.jsonl.gz')) as stream:
            for line in stream:
                item=json.loads(line);now=a.tickets.get(item['ticket']);n+=1
                need(now and (item==now or now['attempts']>item['attempts']),'LOST_TICKET')
        need(n==meta['queue_size'],'CARRYOVER_TOTAL')
        text_name='RESULT-'+meta['run']+'.md'
        if text_name not in a.out.files:a.out.put(text_name,z.read('RESULT.md'),'text/markdown')
        else:need(a.out.read(text_name)==z.read('RESULT.md'),'SUMMARY_DRIFT')

def execute(a,mode,started):
    a.load();reconcile_previous(a)
    for n in a.out.files:
        if n.startswith('pause-'):a.paused.add(a.out.resume(n)['host'])
    reason='WAITING_FOR_QA003';done=False;last=time.monotonic()
    try:
        manual_wave(a,mode=='next-round')
        while True:
            refresh(a.src)
            new=sorted((n for n in a.src.files if RECEIPT.fullmatch(n) and n not in a.inputs),
                       key=lambda n:(0 if n.startswith('check-')else 1, n))
            for batch in new:
                a.process(batch)
                last=time.monotonic()
                if len(a.inputs)%25==0:print('QA003 receipts linked:',len(a.inputs),flush=True)
            done=source_done(a)
            if done:
                reason='COMPLETE_WITH_QUEUE'
                # One automatic follow-up for initial transient failures only.
                if mode=='repair-only':one_wave(a,2)
                break
            if mode=='next-round' or time.monotonic()-last>=IDLE:break
            a.check_time()
            time.sleep(POLL)
    except Deadline:
        reason='TIME_BOUNDARY'
    refresh(a.src);a.out.guard()
    # Never label a partial snapshot as having a verified final source.
    if done and reason=='TIME_BOUNDARY':done=False
    resumed=sum(n.startswith('continue-')for n in a.out.files)
    resume=reason=='TIME_BOUNDARY' and a.progress>0 and resumed<MAX_HOPS
    if reason=='TIME_BOUNDARY' and not resume:reason='NO_PROGRESS_OR_BUDGET'
    handover(a,done,reason)
    print('QA004 private checkpoint:',reason,'Batches:',len(a.inputs),'New steps:',a.progress,flush=True)
    if resume:
        a.out.save('continue-'+a.run+'.zip',dict(run=a.run,commit=a.commit,progress=a.progress))
        with open(os.environ['GITHUB_OUTPUT'],'a')as f:f.write('continue=yes\n')
    if reason=='NO_PROGRESS_OR_BUDGET':raise Stop(reason)
    return reason

def run():
    start=time.monotonic()
    commit,rid,mode=dispatch(os.environ)
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts/jarvis099_bronze_migration'))
    from drive import Drive
    from journal import locate,directory
    d=Drive();cp,state,cfile,sfile,_,_=locate(d)
    pinned(encode(cp),'checkpoint');pinned(encode(state),'state')
    tasks,inputs=bind_inputs(d,cp)
    parent=one(d,tasks,TASK,True);project=one(d,tasks,PROJECT,True)
    need(sha(parent.encode())==PROJECT_PIN and sha(project.encode())==PROJECT_HASH,'TASK_SCOPE')
    srcroot=one(d,parent,'audit-'+PARENT,True)
    src=Store(d,srcroot,tasks,parent,cfile['id'],sfile['id'],INPUT)
    need(sha(src.read('INPUT.json'))==INPUT,'WRONG_SOURCE_INPUT')
    quota=d.about()
    need(not quota.get('limit') or int(quota['limit'])-int(quota['usage'])>500_000_000,'DRIVE_SPACE')
    bind_official(inputs['round2'],inputs['queue'])
    index=inventory(inputs['manifest'],state,cp)
    del inputs
    mapping=get_mapping(state,cp,d.read)
    for fid,row in index.items():row['destination']=mapping.get(fid)
    days=market_index(index)
    expected={'check-'+k+'.zip':[r['file_id']for r in subset] for k,_,_,subset in batches(index.values())}
    need(len(expected)==973 and len(index)==FILES and len(days)==6911,'INVENTORY_DRIFT')
    root=directory(d,project,'repairs-'+commit)
    config=dict(task=PROJECT,version=1,commit=commit,parent=PARENT,qa003_input=INPUT,raw_admission='HOLD')
    out=Store(d,root,tasks,project,cfile['id'],sfile['id'],sha(encode(config)))
    if 'CONFIG.json'in out.files:need(out.read('CONFIG.json')==encode(config),'CONFIG_DRIFT')
    else:
        need(not out.files,'UNBOUND_OUTPUT')
        out.put('CONFIG.json',encode(config),'application/json')
    a=Repairs(src,out,rid,commit,index,days,expected,PARENT,start+BUDGET)
    try:execute(a,mode,start)
    except Exception as exc:
        # Preserved as a separate controller failure. Never label a failed run complete.
        try:
            out.save('error-'+rid+'.zip',dict(run=rid,commit=commit,code=str(exc) if isinstance(exc,Stop)
                else type(exc).__name__,steps_committed=a.progress,resume_from='VERIFIED_STEP_JOURNAL',
                raw_admission='HOLD'))
        except Exception:pass
        raise

if __name__=='__main__':
    try:run()
    except Exception as exc:
        print('QA004 stopped safely:',str(exc)if isinstance(exc,Stop)else type(exc).__name__,flush=True)
        sys.exit(1)
