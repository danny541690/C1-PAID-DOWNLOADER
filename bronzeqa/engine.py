"""Bronze verification only. Keep exceptions and checks, never output normalized market rows."""
import os, tempfile
from collections import Counter,deque,defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from .inventory import sha,encode,need,Stop,quote,private
from .storage import utc
from . import inspect_file,market,history,refetch
from .public import PublicUnavailable

def bounded(fn,rows,max_tasks=6):
    """Bound in-flight memory. Avoid holding a batch of 200 MB documents."""
    with ThreadPoolExecutor(max_workers=max_tasks) as pool:
        waiting=deque();budget=0
        for row in rows:
            size=max(int(row.get('stored_bytes') or 0),int(row.get('one_level_expanded_bytes')or 0))
            while waiting and (len(waiting)>=max_tasks or budget+size>192*1024**2):
                c,f=waiting.popleft();budget-=c
                yield f.result()
            waiting.append((size,pool.submit(fn,row)));budget+=size
        while waiting:yield waiting.popleft()[1].result()

def read_one(d,x):
    f=x['live']
    if not x.get('destination'):return x,None,'COPY_RESULT_UNKNOWN'
    if not f:return x,None,'MAPPED_MISSING'
    if not f.get('accessible') or not f.get('sha') or not str(f.get('size')).isdigit():return x,None,'NO_VERIFIED_ACCESS'
    if int(f['size'])>300_000_000:return x,None,'SIZE_LIMIT'
    try: b=d.read(x['destination'])
    except Exception as e:
        if getattr(e,'code',0) in (401,403,429) or getattr(e,'limited',False):raise Stop('DRIVE_READ_HOLD')from None
        return x,None,'READ_FAILED'
    if len(b)!=int(f['size']) or sha(b)!=f['sha']:return x,None,'LIVE_VERSION_DRIFT'
    return x,b,''

def report_base(x):
    return {k:x.get(k)for k in ('file_id','destination','source','relative_path','dataset','folder_period',
       'scope','stored_sha256','stored_bytes','live','pre')}

def assess_one(x,b,reason,is_market):
    r=report_base(x);r.update(status='ERROR',records=0,members=0,issues=[],market_days=[],checked_utc=utc())
    ds=None
    if reason:
        r.update(issues=[reason],status='HOLD')
    else:
        r.update(inspect_file.inspect_blob(b,x))
        if is_market and r['status']!='ERROR':
            ds=market.inspect_market(b,dict(x,file_id=x['destination']))
            r['market_days']=sorted({v[0]for v in ds['rows'] if v[8] and float(v[8])>0})
            r['market_issue_codes']=ds['issues']; r['issues'].extend(ds['issues'])
        r['observed_sha256']=sha(b)
    r['issues']=sorted(set(r['issues']+x['pre']))
    if r['issues'] and r['status']=='PASS': r['status']='REVIEW'
    return r,ds

def save_candidate(store,x,b,origin,detail):
    h=sha(b); logical=sha(encode([x['file_id'],origin,h]))
    name='fix-'+logical+'.zip'
    detail=dict(detail,original_source=x['file_id'],original_destination=x.get('destination'),
                frozen_sha256=x['stored_sha256'],recovery_origin=origin,sha256=h,
                activated=False,admissible=False,raw_conversion=False)
    if name in store.files:
        old=store.resume(name)
        need(old['sha256']==h and old['attachment_sha256']['response.bin']==h,'REPLAY_MISMATCH')
    else:store.save(name,detail,{'response.bin':b})
    return {'archive':name,'response_sha256':h,'origin':origin,'status':detail['status']}

def paid_candidate(store,x):
    """Commit the request intent first. Losing the response can never cause a paid retry."""
    from . import finmind
    if x['dataset']!='TaiwanStockPrice' or not x['relative_path'].split('/')[-1].startswith('TaiwanStockPrice__MARKET_DAY__'):
        return {'status':'REVIEW','reason':'NO_PROVEN_PAID_ROUTE'}
    k=sha(encode([x['file_id'],x['stored_sha256']]))
    intent='intent-'+k+'.zip'
    answer='answer-'+k+'.zip'
    if intent in store.files:
        need(store.resume(intent)['key']==k,'PAID_INTENT_DRIFT')
        if answer in store.files:
            out=store.resume(answer)
            need(out['key']==k,'PAID_RESULT_DRIFT')
            return out['remedy']
        return {'status':'HOLD','reason':'PAID_RESULT_UNKNOWN'}
    need(answer not in store.files,'ORPHAN_PAID_ANSWER')
    if not os.getenv('FINMIND_BACKER_TOKEN'):return {'status':'REVIEW','reason':'FINMIND_AUTH_REQUIRED'}
    outstanding=[n[7:]for n in store.files if n.startswith('intent-')]
    if finmind._paused or 'paid-pause.zip' in store.files or len(outstanding)>=30 or any('answer-'+n not in store.files for n in outstanding):
        return {'status':'REVIEW','reason':'FINMIND_PAUSED_OR_BUDGET'}
    store.save(intent,dict(key=k,source=x['file_id'],retry=False))
    detail,raw=finmind.refetch_fm(x)
    if finmind._paused:store.save('paid-pause.zip',dict(key=k,reason='ACCESS_OR_RESPONSE_UNCERTAIN'))
    result=save_candidate(store,x,raw,'UPSTREAM',detail) if raw else detail
    store.save(answer,dict(key=k,remedy=result))
    return result

def fix(d,store,net,x,b,r):
    # Scope and permission failures cannot be solved by copying a different object.
    if x['scope']!='frozen' or not x['destination'] or 'NOT_PRIVATE_OR_READABLE' in x['pre']:
        return {'status':'HOLD','reason':'NO_IMPLICIT_REPLACEMENT'}
    why=set(r['issues'])
    if why & {'LIVE_VERSION_DRIFT','NO_VERIFIED_ACCESS','SIZE_LIMIT','READ_FAILED','PATH_CHANGED','INCOMPLETE_TREE'}:
        return {'status':'HOLD','reason':'TOCTOU_OR_PERMISSION'}
    # Re-acquire the already bound original across all seven sources, only on broken transport/hash.
    if b is None or r.get('observed_sha256')!=x['stored_sha256']:
        try:
            orig=d.get(x['file_id'])
            safe=(private(orig) and orig['id']==x['file_id'] and orig.get('sha256Checksum')==x['stored_sha256']
                and int(orig.get('size',-1))==int(x['stored_bytes']) and orig['name']==x['relative_path'].split('/')[-1])
            if safe:
                acquired=d.read(x['file_id'])
                if sha(acquired)==x['stored_sha256'] and len(acquired)==int(x['stored_bytes']):
                    check=inspect_file.inspect_blob(acquired,x)
                    if check['status']!='ERROR':
                        return save_candidate(store,x,acquired,'FROZEN_ORIGINAL',
                           {'status':'EXACT_RECOVERED_IN_QUARANTINE','validation':check})
                    b=acquired
        except (KeyError,TypeError,ValueError):
            return {'status':'HOLD','reason':'INVALID_SOURCE_METADATA'}
        except Exception as e:
            if getattr(e,'code',0)!=404:raise
    # Parse layout changes require review; do not refetch a valid object for a parser limitation.
    if b is not None and sha(b)==x['stored_sha256'] and not (why & {
        'CONTAINER_CORRUPT','EMPTY_BLOB','EMPTY_ZIP','ZIP_TRUNCATED','FINMIND_API_RESPONSE','FINMIND_NOT_JSON','UPSTREAM_BLOCK_OR_ERROR','MEMBER_PARSE_ERROR','ZIP_MEMBER_CORRUPT','EMPTY_PAYLOAD','ERROR_PAGE','API_ERROR','API_STATUS_ERROR',
        'HTTP_ERROR_BODY','ERROR_RESPONSE','GZIP_INVALID','ZIP_MEMBER_HASH_MISMATCH','FINMIND_STATUS_ERROR',
        'ERROR_PAGE_OR_BLOCK','ZERO_BYTES','PAYLOAD_PARSE_ERROR','STORED_SHA256_MISMATCH'}):
        return {'status':'REVIEW','reason':'PARSER_OR_SEMANTICS'}
    if x['source']=='FinMind_Backer':
        return paid_candidate(store,x)
    else:
        detail,raw=refetch.refetch(x,net.get,evidence=b if b and sha(b)==x['stored_sha256'] else b'')
    if not raw:return detail
    if detail['status']=='EXACT':
        detail['validation']=inspect_file.inspect_blob(raw,x)
        if detail['validation']['status']=='ERROR':detail['status']='REPEATED_SOURCE_ERROR'
    if sha(raw)==r.get('observed_sha256'):return {'status':'REVIEW','reason':'SAME_RESPONSE'}
    return save_candidate(store,x,raw,'UPSTREAM',detail)

def scan_batch(d,store,net,rows,period,is_market,targets,deadline=None):
    reports=[]; observed=set();m_summary={};attachments={}
    def feed():
        def fetch(x):
            if deadline:deadline()
            return read_one(d,x)
        for x,b,why in bounded(fetch,rows):
            r,ds=assess_one(x,b,why,is_market)
            if r['status'] in ('HOLD','ERROR'):
                r['remedy']=fix(d,store,net,x,b,r)
            reports.append(r)
            if ds is not None:
                if x['source'] in ('TWSE','TPEx') and r['status']=='PASS' and not r['pre'] and not ds['issues']:
                    for a in ds['rows']:
                        if a[8] and float(a[8])>0 and (a[2],a[1],a[0]) in targets:
                            observed.add((a[2],a[1],a[0],x['destination']))
                yield ds
    if is_market:
        with tempfile.TemporaryDirectory()as t:
            md=Path(t)
            m_summary=market.reconcile(feed(),md)
            attachments={p.name:p.read_bytes()for p in md.iterdir() if p.is_file()}
    else:
        for _ in feed():pass
    need([r['file_id']for r in reports]==[x['file_id']for x in rows],'SILENT_LOSS')
    return dict(period=period,receipts=reports,market=m_summary,found_earlier=sorted(observed)),attachments

def historical_batch(chunk,observed,net,deadline):
    reports=[];blobs={}
    for g in chunk:
        deadline()
        support={dt:observed[g['market'],g['stock_id'],dt] for dt in g['dates']
                 if (g['market'],g['stock_id'],dt) in observed}
        left=[dt for dt in g['dates']if dt not in support]
        info=dict(key=g['key'],original_dates=g['dates'],tier=g['tier'],prior_refs=support,utc=utc(),
                  admissible=False,identity_verified=False)
        if not left:
            info.update(status='ALREADY_OBSERVED',pending_dates=[],issues=[],covered_dates=[])
        else:
            req=dict(g,dates=left,priority_dates=[dt for dt in g['priority_dates']if dt in left])
            try:
                result,b=history.fetch_one(req,lambda url:net.get(url,exact=history.url_for(req)))
                info.update(result)
                if b and result['status']!='ERROR':
                    name=g['key']+'.bin'
                    need(sha(b)==info['sha256'],'HISTORY_HASH')
                    blobs[name]=b
                    info['attachment']=name
                if set(result['issues']) & {'HTML_OR_XML_RESPONSE','EMPTY_OR_OVERSIZE_RESPONSE'}:
                    net.mark_invalid(history.url_for(req))
                else:net.mark_valid(history.url_for(req))
            except PublicUnavailable as e:
                info.update(status='HOLD',issues=[str(e)],pending_dates=left,covered_dates=[])
        reports.append(info)
    return dict(history=reports),blobs

def check_history(packet,chunk):
    need([x['key'] for x in packet['history']]==[g['key']for g in chunk],'WRONG_HISTORY_CHUNK')
    for info,g in zip(packet['history'],chunk):
        need(not info['admissible']and not info['identity_verified'],'HISTORY_RELEASE')
        keys=list(info['prior_refs'])+info.get('covered_dates',[])+info.get('pending_dates',[])
        need(sorted(keys)==sorted(g['dates']),'HISTORY_DATE_COUNT')
        if 'attachment'in info:
            need(info['sha256']==packet['attachment_sha256'][info['attachment']],'HISTORY_ATTACHMENT')

def verify_queue(glist):
    need(len(glist)==7106 and sum(len(g['dates'])for g in glist)==130747,'QUEUE_SCOPE')
    return {(g['market'],g['stock_id'],dt)for g in glist for dt in g['dates']}
