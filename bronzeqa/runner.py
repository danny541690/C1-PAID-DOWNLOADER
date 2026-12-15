"""JARVIS QA003: metadata, private evidence and verified recovery candidates only."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from collections import Counter,defaultdict
import gzip,io,json,os,sys,re,time,tempfile
from .inventory import PIN,Stop,LANES,sha,need,pinned,encode,plan,batches,live_tree,inventory,fingerprint
from .storage import TASK,Store,utc,one,bind_inputs
from .engine import scan_batch,historical_batch,check_history,verify_queue
from .history import groups
from .baseline import get_mapping
from .public import Public
from .coverage import assess
from .readiness import gates
REPO='danny541690/C1-PAID-DOWNLOADER'
BRANCH='codex/bronze-qa-003'
PROJECT_PIN='4d728a2289ac05a1e8a482a83bf5a508a2285153e8ce18244982d0f89b5a0f55'
SOFT=4*3600
HARD=295*60
MAX_HOPS=24
class Pause(Exception):pass

class Audit:
    def __init__(self,store,run,commit,started):
        self.store=store;self.run=run;self.commit=commit;self.start=started;self.progress=0
        self.counts=defaultdict(Counter);self.scopes=defaultdict(Counter)
        self.faults=Counter(); self.fix=Counter();self.cross=Counter();self.flags=Counter()
        self.compact=[];self.indices=[];self.hstats=Counter();self.hissues=Counter()
        self.net=Public();self.observed={};self.daystats=Counter()
    def deadline(self):
        if time.monotonic()-self.start > HARD:raise Pause()
    def more(self):
        if time.monotonic()-self.start > SOFT:raise Pause()
    def link(self,name):
        item=self.store.files[name]
        return dict(name=name,id=item['id'],bytes=int(item['size']),sha256=item['sha256Checksum'])
    def record(self,name,packet,expected):
        records=packet['receipts']
        need([r['file_id']for r in records]==[r['file_id']for r in expected],'SOURCE_COUNT')
        for x,r in zip(expected,records):
            need(r['scope']==x['scope'] and r['destination']==x['destination']and r['source']==x['source']
                and r['stored_sha256']==x['stored_sha256'] and r['live']==x['live'],'RECEIPT_VERSION')
            status=r['status'];need(status in ('PASS','REVIEW','ERROR','HOLD'),'CLASSIFICATION')
            self.counts[r['source']][status]+=1;self.scopes[r['scope']][status]+=1
            self.faults.update(set(r['issues']))
            recovery={}
            if 'remedy'in r:
                fix=r['remedy']
                self.fix[fix['status']]+=1
                recovery=dict(remedy_status=fix['status'],reason=fix.get('reason',fix.get('issues',[])))
                if fix.get('archive'):
                    info=self.store.resume(fix['archive'])
                    need(info['original_source']==x['file_id'] and info['original_destination']==x['destination']
                        and info['frozen_sha256']==x['stored_sha256'] and not info['activated'] and not info['admissible']
                        and info['sha256']==fix['response_sha256']==info['attachment_sha256']['response.bin'],'FIX_LINK')
                    recovery.update(fix_archive=fix['archive'],replacement_sha256=info['sha256'],
                        exact_restore=(info['sha256']==x['stored_sha256'] and info.get('validation',{}).get('status')=='PASS'))
            self.compact.append(dict({k:r.get(k)for k in ('file_id','relative_path','scope','source','dataset','folder_period',
                                 'destination','observed_sha256','stored_sha256','status','issues','market_days','records','date_min','date_max')},
                                 receipt=name,**recovery))
        for m,i,d,fid in packet['found_earlier']:
            self.observed.setdefault((m,i,d),fid)
        self.cross.update(packet['market'].get('counts',{}));self.flags.update(packet['market'].get('issues',{}))
        self.indices.append(self.link(name))
    def scan(self,items,targets):
        for tag,period,market,subset in batches(items):
            self.more();n='check-'+tag+'.zip'
            if n in self.store.files: packet=self.store.resume(n)
            else:
                p,data=scan_batch(self.store.d,self.store,self.net,subset,period,market,targets,self.deadline)
                packet=self.store.save(n,dict(p,run=self.run,commit=self.commit,public_paused=sorted(self.net.blocked)),data)
                self.progress+=1
            self.net.blocked.update(packet.get('public_paused',[]))
            self.record(n,packet,subset)
            if len(self.indices)%25==0:print('Audited batches:',len(self.indices),flush=True)
        need(len(self.compact)==len(items) and len({x['file_id']for x in self.compact})==len(items),'LOST_OCCURRENCE')
    def daily(self,round2):
        from .daily import pending,probe
        queue=pending(self.compact,round2)
        self.daystats['targets']=len(queue)
        for n in range(0,len(queue),10):
            self.more()
            name='daily-%05d.zip'%n
            chunk=queue[n:n+10]
            if name in self.store.files:
                packet=self.store.resume(name)
            else:
                reports=[];blobs={}
                for g in chunk:
                    self.deadline()
                    result,raw=probe(g,self.net)
                    if raw:
                        need(result['status']=='CANDIDATE' and result['sha256']==sha(raw),'DAY_HASH')
                        result['attachment']=g['key']+'.bin'
                        blobs[result['attachment']]=raw
                    reports.append(result)
                packet=self.store.save(name,dict(daily=reports,run=self.run,public_paused=sorted(self.net.blocked)),blobs)
                self.progress+=1
            self.net.blocked.update(packet.get('public_paused',[]))
            need([r['key']for r in packet['daily']]==[g['key']for g in chunk],'DAY_COUNT')
            for r in packet['daily']:
                need(not r['admissible'],'DAY_UNAUTHORIZED')
                if r['status']=='CANDIDATE':
                    need(packet['attachment_sha256'][r['attachment']]==r['sha256'],'DAY_ATTACHMENT')
                self.daystats[r['status']]+=1
            self.indices.append(self.link(name))
    def history(self,queue):
        for n in range(0,len(queue),20):
            self.more()
            chunk=queue[n:n+20]
            name='history-%05d.zip'%n
            if name in self.store.files:packet=self.store.resume(name)
            else:
                p,blobs=historical_batch(chunk,self.observed,self.net,self.deadline)
                packet=self.store.save(name,dict(p,run=self.run,public_paused=sorted(self.net.blocked)),blobs)
                self.progress+=1
            self.net.blocked.update(packet.get('public_paused',[]))
            check_history(packet,chunk)
            for rec in packet['history']:
                h=self.hstats;h['groups']+=1;h[rec['status']]+=1
                h['existing_candidates']+=len(rec['prior_refs']);h['new_close_evidence']+=len(rec.get('covered_dates',[]))
                h['pending_dates']+=len(rec.get('pending_dates',[]));self.hissues.update(rec['issues'])
            self.indices.append(self.link(name))
            if n%500==0:print('History groups checked:',self.hstats['groups'],flush=True)
        need(self.hstats['groups']==len(queue) and sum(self.hstats[k] for k in ('pending_dates','new_close_evidence','existing_candidates'))==sum(len(g['dates'])for g in queue),'HISTORY_COUNT')
    def report(self,round2,blocked,drift):
        with tempfile.TemporaryDirectory()as t:
            cov=assess(self.compact,round2,Path(t))
            blobs={f.name:f.read_bytes() for f in Path(t).iterdir()if f.is_file()}
        blobs['batch_index.json.gz']=gzip.compress(encode(self.indices),mtime=0)
        readiness,blobs['file_gate.jsonl.gz']=gates(self.compact,drift or bool(blocked))
        blobs['dependencies.json']=encode(readiness['uses'])
        # An open migration exception and incomplete historical denominators prohibit global approval.
        total=len(self.compact);base=self.scopes['frozen']
        need(sum(base.values())==205077 and total==205077+sum(self.scopes['delta'].values()),'FINAL_ACCOUNTING')
        summary=dict(id=TASK,completed_utc=utc(),run=self.run,commit=self.commit,checked_occurrences=total,
            input_scope=self.scopes,by_source=self.counts,issues=self.faults,repairs=self.fix,
            market_counts_by_partition=self.cross,market_issues=self.flags,history=self.hstats,
            history_issues=self.hissues,daily_public=self.daystats,coverage=cov,blocked_folders=blocked,tree_changed=drift,
            file_gate_counts=readiness['counts'],halted_hosts=sorted(self.net.blocked),
            scan_status='HOLD_INPUT_DRIFT' if drift else 'FINISHED_WITH_EXCEPTIONS',
            limits=['COPY_RESULT_UNKNOWN','HISTORICAL_UNIVERSE_NOT_CERTIFIED','CHECK_CONTRACT_AND_AS_OF_TIME'],
            raw_admission='HOLD',converted=False,source_modified=False,release_authorized=False,
            true_market_missing_rate=None,silver_gold_tested=False)
        blobs['summary.json']=encode(summary)
        return summary,blobs

def human(summary):
    s=summary; rows=[]
    for k,v in sorted(s['by_source'].items()):
        rows.append('| '+k+' | '+' | '.join(str(v.get(t,0))for t in ['PASS','REVIEW','ERROR','HOLD'])+' |')
    h=s['history']
    return ('# JARVIS 0.99 ｜Bronze 全庫檢查結果\n\n'
      +f"本次固定清冊與新增件共列帳 {s['checked_occurrences']:,} 件。檔案通過只代表已執行的檢查。正式 RAW 准入為 HOLD，沒有轉換或發布。\n\n"
      +'| 來源 | 檔案通過 | 待釐清 | 硬錯誤 | 無法確認 |\n|---|---:|---:|---:|---:|\n'+'\n'.join(rows)
      +f"\n\n歷史候選共 {h['groups']:,} 組，既有證據 {h['existing_candidates']:,} 日，新查得收盤 {h['new_close_evidence']:,} 日，待查 {h['pending_dates']:,} 日。均須再核歷史身分。\n\n"
      +f"另查官方日報 {s['daily_public'].get('targets',0):,} 份，取得候選 {s['daily_public'].get('CANDIDATE',0):,} 份。隔離區原件完全相同且檔案檢查通過 {s['file_gate_counts'].get('RESTORED_COPY_VERIFIED_ISOLATED',0):,} 件。\n\n"
      +f"盤點期間資料樹是否變動為 {s['tree_changed']}，未能列出子目錄 {len(s['blocked_folders'])} 個。未知副本未重送。\n\n"
      +'請讀 FINAL.zip 的 summary.json、file_gate.jsonl.gz、dependencies.json、各項 coverage 表與 batch_index.json.gz，依索引查各批例外與補件。市場完整分母未確認，真缺漏率未定。\n').encode()

def run():
    started=time.monotonic();e=os.environ
    need(e.get('GITHUB_REPOSITORY')==REPO and e.get('GITHUB_REF')=='refs/heads/'+BRANCH and
         e.get('GITHUB_EVENT_NAME')=='workflow_dispatch' and e.get('QA_MODE')=='bronze-only','UNAPPROVED_EXECUTION')
    commit=e['GITHUB_SHA'];rid=e['GITHUB_RUN_ID']+'-'+e['GITHUB_RUN_ATTEMPT']
    need(re.fullmatch(r'[a-f0-9]{40}',commit)and e['WORKFLOW_SHA']==commit and re.fullmatch(r'\d+-\d+',rid),'WORKFLOW_ID')
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts/jarvis099_bronze_migration'))
    from drive import Drive
    from journal import locate,directory
    from .finmind import bind_fm_index
    d=Drive(); cp,state,cfile,sfile,_,gh=locate(d)
    pinned(encode(cp),'checkpoint');pinned(encode(state),'state')
    tasks,inputs=bind_inputs(d,cp)
    project=one(d,tasks,TASK,True)
    need(sha(project.encode())==PROJECT_PIN,'PROJECT_SCOPE')
    quota=d.about()
    need(not quota.get('limit') or int(quota['limit'])-int(quota['usage'])>=1_500_000_000,'DRIVE_SPACE')
    mapping=get_mapping(state,cp,d.read)
    index=inventory(inputs.pop('manifest'),state,cp)
    bind_fm_index(index)
    queue=groups(inputs.pop('queue'));targets=verify_queue(queue)
    need(len(targets)==130747,'HISTORY_DEDUP')
    def snapshot():
        return live_tree(d,cp['target_root_id'],cp['shared_folder_id'],gh['id'])
    live,blocked=snapshot();finger=fingerprint(live,blocked)
    bound=plan(index,mapping,live);del index,mapping,live
    if blocked:
        for row in bound:
            if 'MAPPED_MISSING' in row['pre']:row['pre'].append('INCOMPLETE_TREE')
    info=dict(sha=commit,tree=finger,source=PIN,expected=len(bound),unreadable_dirs=blocked)
    epoch=sha(encode(info))
    out=directory(d,project,'audit-'+commit)
    store=Store(d,out,tasks,project,cfile['id'],sfile['id'],epoch)
    if 'INPUT.json' in store.files:need(store.read('INPUT.json')==encode(info),'INPUT_CHANGED_NEW_REVIEW')
    else:
        need(not store.files,'UNKNOWN_EXISTING_OUTPUT')
        store.put('INPUT.json',encode(info),'application/json')
    if 'FINAL.zip' in store.files:
        s=store.resume('FINAL.zip')
        report=human(s)
        if 'RESULT.md' not in store.files:store.put('RESULT.md',report,'text/markdown')
        else:need(store.read('RESULT.md')==report,'FINAL_TEXT_DRIFT')
        need(not s.get('tree_changed'),'FINAL_TREE_DRIFT')
        print('Existing Bronze-only report verified. No downstream release.');return
    audit=Audit(store,rid,commit,started)
    try:
        audit.scan(bound,targets)
        audit.daily(inputs['round2'])
        audit.history(queue)
        audit.more()
    except Pause:
        prior=sum(1 for n in store.files if n.startswith('progress-'))
        need(audit.progress>0 and prior<MAX_HOPS,'PROGRESS_HOLD')
        store.save('progress-'+rid+'.zip',dict(run=rid,new_batches=audit.progress,commit=commit,
               completed_receipts=len(audit.compact),history=audit.hstats,public_paused=sorted(audit.net.blocked)))
        store.guard()
        with open(e['GITHUB_OUTPUT'],'a')as f:f.write('continue=yes\n')
        print('Private checkpoint verified. Request continuation.');return
    del bound
    last,unread=snapshot();drift=fingerprint(last,unread)!=finger
    store.guard()
    summary,blobs=audit.report(inputs['round2'],blocked,drift)
    result=store.save('FINAL.zip',summary,blobs)
    store.put('RESULT.md',human(result),'text/markdown')
    print('Bronze-only audit finished. Open the private report. RAW and publication are on HOLD.')
    if drift:raise Stop('FINAL_TREE_DRIFT')

if __name__=='__main__':
    try:run()
    except Exception as exc:
        print('Stopped safely:',str(exc) if isinstance(exc,Stop) else type(exc).__name__,flush=True)
        sys.exit(1)
