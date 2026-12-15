"""Private, append-only repairs. Never modify the QA003 controller or input data."""
from collections import Counter, defaultdict
from urllib.parse import urlsplit
import io,zipfile,re,time
from .inventory import encode,need,sha,private,Stop
from .storage import unbox
from .public import Public,PublicUnavailable
from .repair_ledger import Ledger,task,decide,identity,unit_name
from .repair_zip import repair_zip
from .repair_range import repair_range
from .repair_candidates import recover
from .repair_official import official_retry
from . import refetch,history

def known(blob,source,name):
    rec=unbox(blob)
    need(rec['epoch']==source.epoch and rec['receipt_name']==name,'QA003_SCOPE_MISMATCH')
    return rec

class LocalProblem(Exception):pass
class Deadline(Exception):pass

class Repairs(Ledger):
    def __init__(self,src,out,run,commit,manifest,days,batch_ids,qa3,deadline=float('inf')):
        super().__init__(src,out,run,commit)
        self.manifest=manifest;self.days=days;self.expected=batch_ids;self.qa3=qa3
        self.net=Public();self.deadline=deadline
    def check_time(self):
        if time.monotonic()>self.deadline:raise Deadline()
    def read_source(self,x,r,original=False):
        fid=x['file_id'] if original else x['destination']
        d=self.src.d
        if not fid:raise LocalProblem('COPY_RESULT_UNKNOWN')
        try:
            f=d.get(fid)
            if f.get('trashed'):return None
            if not private(f) or not f.get('capabilities',{}).get('canDownload'):
                raise LocalProblem('PRIVACY_OR_ACCESS')
            if f.get('id')!=fid or f['name']!=x['relative_path'].split('/')[-1]:
                raise LocalProblem('INPUT_MOVED')
            if not original:
                live=r.get('live') or {}
                if not live or f['parents']!=[live.get('parent')] or f.get('version')!=live.get('version') or f.get('sha256Checksum')!=live.get('sha'):
                    raise LocalProblem('CURRENT_DRIFT')
            if original and f.get('sha256Checksum')!=x['stored_sha256']:raise LocalProblem('ORIGINAL_DRIFT')
            if not f.get('sha256Checksum') or int(f.get('size',-1)) not in range(268435457):
                raise LocalProblem('SIZE_OR_HASH_UNPROVEN')
            b=d.read(fid)
            if len(b)!=int(f['size']) or sha(b)!=f['sha256Checksum']:raise LocalProblem('CURRENT_DRIFT')
            return b
        except Exception as exc:
            code=getattr(exc,'code',None)
            if code==404:return None
            if code in (401,429) or getattr(exc,'hard',False) or getattr(exc,'limited',False):
                raise Stop('DRIVE_AUTH_OR_QUOTA') from None
            if code==403:raise LocalProblem('PRIVACY_OR_ACCESS') from None
            if getattr(exc,'transient',False) or isinstance(exc,(OSError,TimeoutError)):
                raise LocalProblem('TRANSIENT_READ') from None
            raise
    def candidate(self,r):
        key=r['remedy']['archive']
        if key not in self.src.files:return None
        data=self.src.read(key);meta=known(data,self.src,key)
        with zipfile.ZipFile(io.BytesIO(data))as z:return meta,z.read('response.bin')
    def fetch(self,key,level,url,exact=''):
        # One durable intent per official URL and attempt. Never send an ambiguous request twice.
        need((exact==url and history.is_allowed_url(url)) or refetch.is_allowed_url(url),'ROUTE_BLOCKED')
        host=urlsplit(url).hostname
        if host in self.net.blocked:raise PublicUnavailable('CIRCUIT_OPEN')
        digest=sha(encode([url,level]))
        name='request-'+digest+'.zip'
        if name in self.out.files:raise LocalProblem('REQUEST_RESULT_UNKNOWN')
        self.check_time()
        self.out.save(name,dict(ticket=key,request_hash=sha(url.encode()),level=level,run=self.run,host=host))
        try:return self.net.get(url,exact)
        finally:
            for h in self.net.blocked:
                pause='pause-'+sha(h.encode())+'.zip'
                if pause not in self.out.files:self.out.save(pause,dict(host=h,run=self.run))
    def sources(self,batch,packet):
        if batch.startswith('check-'):
            need(batch in self.expected and packet['commit']==self.qa3,'UNEXPECTED_INPUT_BATCH')
            records=packet['receipts']
            need([r['file_id']for r in records]==self.expected[batch],'WRONG_ID_LIST')
            for r in records:
                x=self.manifest[r['file_id']]
                need(r['scope']=='frozen' and r['status']in ('PASS','REVIEW','ERROR','HOLD')
                     and all(x[k]==r[k]for k in ('destination','source','relative_path','dataset',
                     'folder_period','stored_bytes','stored_sha256')),'FILE_BINDING_CHANGED')
                if r['status']=='PASS':
                    need(not r['issues'] and r['observed_sha256']==x['stored_sha256'],'BAD_PASS')
                    continue
                yield task(batch,'file',x['file_id'],x['source'],x['folder_period'],r['issues'],
                           dataset=x['dataset'],destination=x['destination'],sha256=x['stored_sha256'],
                           observed=r.get('observed_sha256'),prior_status=r['status'],
                           previous_evidence=r.get('remedy',{}).get('archive')),r
            # Keep exceptions for price keys even when the corresponding file passed.
            market=packet['market'];count=market.get('counts',{}).get('review_keys',0)
            if count:
                ref='market_exceptions.csv.gz'
                need(market['exceptions_sha256']==packet['attachment_sha256'][ref],'MISSING_MARKET_DETAILS')
                yield task(batch,'market',ref,'MULTI',packet['period'],list(market['issues']),
                           member=ref,row_count=count,exception_sha256=market['exceptions_sha256']),market
        else:
            kind=batch.split('-')[0]
            need(kind in ('daily','history'),'UNKNOWN_BATCH')
            for r in packet[kind]:
                need(r.get('admissible') is False,'FORBIDDEN_RELEASE')
                if r.get('attachment'):need(packet['attachment_sha256'][r['attachment']]==r['sha256'],'DAY_EVIDENCE')
                yield task(batch,kind,r['key'],r['key'].split('_')[0],r['key'].split('_')[1],r.get('issues',[]),
                           pending_dates=r.get('pending_dates',[]),prior_status=r['status'],
                           previous_evidence=r.get('attachment')),r

    def recover_one(self,row,r,level):
        key=row['ticket'];kind=row['kind']
        get=lambda url,exact='':self.fetch(key,level,url,exact)
        def hold(code):return dict(status='REVIEW',reason=code),b''
        if kind=='market':return hold('KEY_DETAIL_IN_QA003')
        if kind in ('daily','history'):
            if r.get('attachment') or r['status'] in ('ALREADY_OBSERVED','VERIFIED','PARTIAL','CANDIDATE'):
                return hold('REVIEW_OFFICIAL_IDENTITY_AND_COVERAGE')
            return official_retry(kind,r,get)
        x=dict(self.manifest[r['file_id']],scope='frozen',pre=r.get('pre',[]))
        flags=set(row['issues'])
        if not x['destination'] or 'COPY_RESULT_UNKNOWN' in flags:return hold('COPY_RESULT_UNKNOWN')
        if set(x['pre'])-{'METADATA_MISMATCH','MAPPED_MISSING'}:return hold('INPUT_MOVED')
        cur=lambda:self.read_source(x,r)
        if flags=={'ZIP_RECEIPT_CONFLICT'} and x['source']=='TWSE':
            if r.get('observed_sha256')!=x['stored_sha256']:return hold('CURRENT_DRIFT')
            b=cur()
            return repair_zip(b,x) if b else hold('CURRENT_DRIFT')
        if 'FM_ENTITY_CROSS_PARTITION_UNMATCHED' in flags and x['source']=='FinMind_Backer':
            b=cur()
            if not b:return hold('CURRENT_DRIFT')
            result=repair_range(b,x,self.days)
            return result,b''
        if r['status']=='REVIEW':return hold('NEED_DATASET_RULE_OR_OFFICIAL_EVIDENCE')
        return recover(x,r,cur,lambda:self.read_source(x,r,True),lambda:self.candidate(r),get)

    def process(self,batch,level=1,wanted=None):
        self.check_time()
        p=self.src.resume(batch)
        self.net.blocked.update(self.paused);self.net.blocked.update(p.get('public_paused',[]))
        counts=defaultdict(Counter)
        if level==1:
            for r in p.get('receipts',[]):counts[r['source']][r['status']]+=1
        events=[];details={};proofs={};blobs={};waiting=[];total=0
        def flush():
            nonlocal total
            if not blobs:return
            links={k:sha(v)for k,v in blobs.items()}
            name='bundle-'+sha(encode([batch,level,links]))+'.zip'
            if name in self.out.files:result=self.out.resume(name)
            else:result=self.out.save(name,dict(batch=batch,level=level,run=self.run,
                                  activated=False,raw_conversion=False),blobs)
            need(result['batch']==batch and not result['activated'] and result['attachment_sha256']==links,'BUNDLE_DRIFT')
            proofs[name]=identity(self.out.files[name])
            for e in waiting:e['bundle']=name
            waiting.clear();blobs.clear();total=0
        for row,r in self.sources(batch,p):
            key=row['ticket']
            if wanted is not None and key not in wanted:continue
            self.check_time()
            prior=self.tickets.get(key)
            need((level==1 and not prior) or
                 (level>1 and prior and prior['attempts']==level-1 and prior['action']=='RETRY'),'INVALID_ATTEMPT')
            try:
                result,data=self.recover_one(row,r,level)
            except LocalProblem as exc:
                result,data=dict(status='REVIEW',reason=str(exc)),b''
            except (Stop,Deadline):raise
            except Exception as exc:
                # A receipt write must never be retried automatically after an ambiguous outcome.
                if getattr(exc,'code',None) is not None or isinstance(exc,OSError):raise
                result,data=dict(status='REVIEW',reason='RULE_EXCEPTION',exception_type=type(exc).__name__),b''
            event=decide(row,result,prior)
            if len(result)>2:details[key]=result
            if result.get('partition_corrected'):
                event.update(partition_corrected=True,partition_sha256=result['partition_sha256'],
                             outside_research_window=result['outside_research_window'])
            if data:
                need(result['status'] in ('CANDIDATE','CORRECTED','EXACT') and sha(data)==
                     (result.get('stored_sha256') or result.get('sha256')),'REPLACEMENT_MISMATCH')
                if total+len(data)>24_000_000:flush()
                part=key+('.zip' if result['status']=='CORRECTED' else '.bin')
                event.update(member=part,replacement_sha256=sha(data),bytes=len(data))
                blobs[part]=data;total+=len(data);waiting.append(event)
            else:need(result['status'] not in ('CANDIDATE','CORRECTED','EXACT'),'MISSING_BINARY')
            events.append(event)
        if wanted is not None:need({e['ticket'] for e in events}==wanted,'RETRY_TARGET_CHANGED')
        flush()
        self.commit_step(batch,level,counts,events,details,proofs,self.net.blocked)
