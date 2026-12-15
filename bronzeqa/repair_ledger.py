"""QA004. An immutable per-source-batch journal and a replayable next-round queue."""
from collections import Counter,defaultdict
import gzip,io,json,re,zipfile
from .inventory import need,encode,sha
from .storage import utc
MAX_ATTEMPTS=3
CLOSED={'CORRECTED','EXACT'}
TRANSIENT={'TRANSIENT_READ','EXHAUSTED','PUBLIC_TRANSPORT_FAILURE','DAILY_UNAVAILABLE',
           'PUBLIC_UNAVAILABLE','DRIVE_TEMPORARY','RETRY_DRIVE_LATER'}
def lines(rows):
    b=io.BytesIO()
    with gzip.GzipFile(fileobj=b,mode='wb',mtime=0,compresslevel=3)as f:
        for row in rows:f.write(encode(row)+b'\n')
    return b.getvalue()

def ticket_id(batch,kind,key):
    return sha(encode(['qa004',batch,kind,key]))

def task(batch,kind,key,source,scope,issues,**other):
    return dict(ticket=ticket_id(batch,kind,key),batch=batch,kind=kind,key=key,source=source,
                period=scope,issues=sorted(set(issues)),**other)

def decide(row,detail,prior=None):
    """No semantic issue silently disappears after three failed attempts."""
    if prior:
        need(prior['ticket']==row['ticket'] and prior['action']=='RETRY' and
             prior['attempts']<MAX_ATTEMPTS,'RETRY_INELIGIBLE')
    attempts=(prior or {}).get('attempts',0)+1
    state,reason=detail['status'],detail['reason']
    if state in CLOSED:
        need(row['kind']=='file' and detail.get('validation',{}).get('status')=='PASS'
             and detail.get('activated') is False and detail.get('admissible') is False,'FALSE_REPAIR')
        action='RESOLVED_ISOLATED'
    elif state=='CANDIDATE':action='VERIFY_NEW_VERSION'
    elif reason in TRANSIENT: action='RETRY' if attempts<MAX_ATTEMPTS else 'RETRY_LIMIT'
    elif reason in {'COPY_RESULT_UNKNOWN','REQUEST_RESULT_UNKNOWN','ORIGINAL_DRIFT','CURRENT_DRIFT',
                    'INPUT_MOVED','PRIVACY_OR_ACCESS','OUT_OF_SCOPE','BLOCKED_BY_SOURCE'}:action='HOLD'
    elif row['kind']=='market':action='CHECK_MARKET_KEYS'
    elif row['kind'] in ('daily','history'):action='PROVE_MARKET_SCOPE'
    elif detail.get('partition_corrected'):action='VERIFY_HISTORICAL_IDENTITY'
    else: action='RULE_REQUIRED'
    now=utc()
    return dict(row,status=state,reason=reason,action=action,attempts=attempts,first_seen=(prior or {}).get('first_seen',now),
                last_checked=now,previous_reason=(prior or {}).get('reason'),activated=False,raw_authorized=False)

def identity(m):
    return dict(id=m['id'],bytes=int(m['size']),sha256=m['sha256Checksum'])

def prove_index(src,records):
    for name,ref in records.items():
        need(name in src.files and identity(src.files[name])==ref,'LEDGER_ARTIFACT_CHANGED')

def unit_name(batch,level):
    return 'step-'+str(level)+'-'+batch

class Ledger:
    def __init__(self,src,out,run,commit):
        self.src=src;self.out=out;self.run=run;self.commit=commit
        self.tickets={};self.inputs={};self.steps={};self.stats=Counter()
        self.by_source=defaultdict(Counter);self.attachments={};self.stages=Counter()
        self.paused=set();self.progress=0
    def load(self):
        for name in sorted(self.out.files):
            if name.startswith('step-'):
                self.apply(name,self.out.resume(name))
        prove_index(self.src,self.inputs);prove_index(self.out,self.attachments)
    def apply(self,name,p):
        batch=p['batch'];level=p['level']
        need(name not in self.steps and name==unit_name(batch,level) and level in (1,2,3)
             and p['commit']==self.commit,'STEP_BINDING')
        need(identity(self.src.files[batch])==p['input'],'BATCH_CHANGED')
        if level==1:
            need(batch not in self.inputs,'BATCH_DUPLICATED')
            self.inputs[batch]=p['input']
            self.stages[batch.split('-')[0]]+=1
            for lane,c in p['counts'].items():
                self.by_source[lane].update(c);self.stats.update(c)
            need(sum(1 for e in p['events'] if e['kind']=='file')==
                 sum(sum(n for k,n in v.items()if k!='PASS')for v in p['counts'].values()),'ISSUE_LOSS')
        else:need(batch in self.inputs and p['events'],'ORPHAN_RETRY')
        prove_index(self.out,p['proofs'])
        self.attachments.update(p['proofs']);self.paused.update(p.get('blocked_hosts',[]))
        for row in p['events']:
            k=row['ticket'];prior=self.tickets.get(k)
            need(k==ticket_id(batch,row['kind'],row['key']) and row['batch']==batch and
                 row['attempts']==level and not row['activated'] and not row['raw_authorized'],'TICKET_ID')
            if level==1:need(not prior,'REPEATED_TICKET')
            else:
                need(prior and prior['action']=='RETRY' and prior['attempts']+1==level
                     and prior['reason']==row['previous_reason'],'INVALID_RETRY')
            if row['status'] in CLOSED or row['status']=='CANDIDATE':
                need(row.get('bundle') in p['proofs'] and row.get('replacement_sha256')
                     and row.get('member'),'UNPROVEN_PATCH')
            need((row['status'] in CLOSED)==(row['action']=='RESOLVED_ISOLATED'),'FALSE_CLOSE')
            self.tickets[k]=dict(row,step=name)
        self.steps[name]=identity(self.out.files[name])
    def commit_step(self,batch,level,counts,events,details,proofs,blocked):
        name=unit_name(batch,level)
        packet=dict(batch=batch,level=level,run=self.run,commit=self.commit,input=identity(self.src.files[batch]),
                    counts=counts,events=events,details=details,proofs=proofs,blocked_hosts=sorted(blocked))
        self.apply(name,self.out.save(name,packet))
        self.progress+=1
    def retry_plan(self):
        return sorted((r['batch'],r['attempts']+1,k) for k,r in self.tickets.items() if r['action']=='RETRY')
    def summary(self,final,base_files):
        new=Counter();actions=Counter();why=Counter();kinds=Counter();pending=Counter()
        for r in self.tickets.values():
            new[r['status']]+=1;actions[r['action']]+=1;kinds[r['kind']]+=1
            if r['status'] not in CLOSED:
                why[r['reason']]+=1;pending[r['kind']]+=1
        total=sum(self.stats.values());resolved=actions['RESOLVED_ISOLATED']
        need(total<=base_files and (not final or total==base_files) and
             kinds['file']==total-self.stats['PASS'] and
             len(self.tickets)==resolved+sum(pending.values()),'QUEUE_BALANCE')
        return dict(task='FD-BRONZE-QA-004',run=self.run,commit=self.commit,as_of=utc(),
                    qa003_final_seen=final,base_files=base_files,files_in_receipts=total,
                    qa003_classification=self.stats,by_source=self.by_source,input_batches=self.stages,
                    status=new,action=actions,issue_unit_types=kinds,open_by_type=pending,open_reasons=why,
                    closed_files_in_isolation=resolved,not_yet_reported=base_files-total,
                    queue_count=sum(pending.values()),queue_unit='ticket_not_unique_security_day',
                    raw_admission='HOLD',source_modified=False,released=False,
                    scope='QA003_COMPLETE_RECONCILED' if final else 'QA003_PARTIAL_ONLY')
    def export(self,final,base_files):
        prove_index(self.src,self.inputs);prove_index(self.out,self.steps);prove_index(self.out,self.attachments)
        s=self.summary(final,base_files)
        idx=dict(inputs=self.inputs,steps=self.steps,bundles=self.attachments)
        blobs={'index.json.gz':gzip.compress(encode(idx),mtime=0),
               'next_round.jsonl.gz':lines(r for r in self.tickets.values() if r['status'] not in CLOSED),
               'verified_replacements.jsonl.gz':lines(r for r in self.tickets.values() if r['status'] in CLOSED),
               'summary.json':encode(s)}
        return s,blobs
