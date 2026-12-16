"""QA005: read-only frozen inputs, private correction overlays. No downstream authorization."""
import csv,gzip,io,json,os,re,stat,sys,zipfile,hashlib,copy,datetime,collections
from decimal import Decimal
from pathlib import Path,PurePosixPath
from collections import Counter,defaultdict
from .inventory import need,sha,encode,private,pinned
from .storage import one,descend,PREV,unbox
from . import history
from .engine import check_history,verify_queue
from .public import Public,PublicUnavailable
BASE='f648e4ae31302c7310ed2617e65a81da13c6698d'
PRIOR='0dbbe86ca5eadb96b14ad3731df20be21ab7ab19'
REPO='danny541690/C1-PAID-DOWNLOADER'
PROJECT_HASH='a080670df3921ae9f124f28a9ab074fcbca969e6000f12286089dafffd373d7e'
A='ad7bacab13b788effa82eb1df7c457a6a99185c3402e5110b944ebedfec6e6f5'
B='0c995aa8a17b2d8939732a51758a19efadcfe67c40276b40d8742b0bc274d119'
ROWS={
'05_Rows_2000_2001.zip':('5c133285c51ac57ca4551777ed4d086f37a232a9b5c98804dada44b2a7da94da',[2000]),
'07_Rows_2004_2005.zip':('9fc835bf587b5427348caf14ebc3cd2ad991b3266501c2bcbc4180625ac13171',[2005]),
'08_Rows_2010_2015.zip':('7c4a0023b3196d0f72f12969fc778087dfd8ddc85ff1dff20027582987ae30bb',[2010,2015]),
'09_Rows_2020_2025.zip':('0570d5c87b470eac158f629331a909c323bc7ad97ad84fc9062386eddcac144c',[2020,2025])}
def verified(b,d):
    need(sha(b)==d,'digest_mismatch')
    return b
def reject(v):
    raise ValueError('nonfinite')
def unique(pairs):
    d=dict(pairs)
    need(len(d)==len(pairs),'duplicate_json_keys')
    return d
def strict(b):
    return json.loads(b,parse_float=Decimal,parse_constant=reject,object_pairs_hook=unique)
def unzip(b):
    return zipfile.ZipFile(io.BytesIO(b))
def zipped(files):
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w') as z:
        for n,b in sorted(files.items()):
            z.writestr(zipfile.ZipInfo(n,(2026,12,16,0,0,0)),b,compress_type=zipfile.ZIP_DEFLATED)
    return buf.getvalue()
def stream(z,n):
    f=z.open(n)
    return gzip.GzipFile(fileobj=f) if n.endswith('.gz') else f
def rows(z,n):
    with io.TextIOWrapper(stream(z,n),encoding='utf-8-sig',newline='') as f:yield from csv.DictReader(f)
def lines(z,n):
    with stream(z,n) as f:
        for l in f:yield json.loads(l)
def table(items):
    b=io.StringIO(newline='')
    w=csv.DictWriter(b,list(items[0]),lineterminator='\n')
    w.writeheader();w.writerows(items)
    return b.getvalue().encode('utf-8-sig')
def pack(items):
    return gzip.compress(b''.join(encode(i)+b'\n' for i in items),mtime=0)
def safe(n):
    p=PurePosixPath(n)
    need(n and str(p)==n and not p.is_absolute() and '..' not in p.parts and not set('\\:\0')&set(n),'unsafe_member')
    return p
def bind(r,src,mo,byname):
    f=r.get('file')
    if not f:return 'NO_PAYLOAD_CLAIM',''
    p=safe(f)
    need(r['source']==src,'lane')
    if f.startswith('00_INBOX/quarantine/'+src+'/'):
        need(r.get('state') in ('HOLD','RECEIVED_FINANCIAL_PERIOD_PENDING','HTTP_OR_PARSE_HOLD','ALTERNATE_HOLD'),'bad_quarantine')
        return 'QUARANTINE_REVIEW',''
    need(p.parts[:-1]==('01_RAW',mo[:4],src,mo) and r['state'] in
         ('CAPTURED_DATE_STRUCTURE','CAPTURED_PERIOD_STRUCTURE','CAPTURED_EXPLICIT_FINANCIAL_PERIOD'),'unexpected_scope')
    options=[n for n in byname if safe(n).name==p.name]
    need(len(options)==1 and options[0] in (f,p.name),'ambiguous_path')
    k=options[0]
    need(type(r['bytes']) is int and byname[k]==(r['sha256'],r['bytes']),'unbound')
    return ('EXACT' if k==f else 'PATH_REBOUND'),k
LAYOUT={
('TWSE','margin'):'ced6d60d70c6de729f37fd395de594a8534ea1d77e3bda1f09a08cabf18359f3',
('TPEx','margin'):'a61169dc2361c9d3c840562fea1d86fae3e3a8398ff2cf8f0c6a33f5a9c2f231',
('TPEx','lending'):'e062c35d173fb6924734803705736dd94675f9da469043d1ef93705b8223a9dd',
('TWSE','foreign_holdings'):'3cdcb5a868b89c56c98cdeb7d0d5faed1f79cb74f9d312569c55a9dc74ba167c'}
def size_fix(x,m,files,control):
    u=m['units'][0];name=u['file'];b=files[name];s=x['source'];mo=x['period']
    need(len(files)==2 and len(m['units'])==1 and u['source']==s and
         u['sha256']==sha(b) and u['bytes']!=len(b) and name==u['unit_id']+'.raw','not_size_only')
    doc=strict(b);day=datetime.date.fromisoformat(u['period'])
    need(doc['stat'].lower()=='ok' and doc['date']==day.strftime('%Y%m%d') and mo==u['month']==u['period'][:7],'wrong_report')
    tabs=doc.get('tables',[doc]);t=tabs[-1];kind=u['category']
    need(sha(encode(t['fields']))==LAYOUT[s,kind] and sum(len(a['data'])for a in tabs)==u['rows'] and
         len({a[0] for a in t['data']})==len(t['data'])>0 and all(len(a)==len(t['fields'])for a in t['data']),'bad_layout')
    for a in t['data']:
        def n(i):return int(a[i].replace(',',''))
        if s=='TPEx':
            need(n(2)+n(3)-n(4)-n(5)==n(6),'balance_first')
            if kind=='lending':need(n(8)+n(9)-n(10)+n(11)==n(12),'balance_second')
            else:need(n(10)+n(11)-n(12)-n(13)==n(14),'balance_second')
        elif kind=='margin':
            need(n(5)+n(2)-n(3)-n(4)==n(6) and n(11)+n(9)-n(8)-n(10)==n(12),'balance_tw')
    old=u['bytes']
    patch,count=re.subn(rb'("bytes"\s*:\s*)'+str(old).encode()+rb'(?=\s*[,}])',lambda a:a[1]+str(len(b)).encode(),files[control])
    target=copy.deepcopy(m);target['units'][0]['bytes']=len(b)
    need(count==1 and strict(patch)==target,'other_changes')
    out=zipped({control:patch,name:b});z=unzip(out)
    need(z.read(name)==b and strict(z.read(control))==target,'roundtrip')
    return out,dict(member=name,old_bytes=old,new_bytes=len(b),payload_sha256=sha(b),candidate=sha(out))
def archive_fix(b,x,catalog,out):
    z=unzip(verified(b,x['sha256']))
    need(0<len(catalog)==len(z.infolist())<5000 and sum(t.file_size for t in z.infolist())<=600_000_000,'zip_limits')
    files={};byname={};controls=[]
    for i,t in enumerate(z.infolist()):
        n=t.filename;safe(n)
        need(n not in files and not t.is_dir() and not t.flag_bits&1 and t.orig_filename==n and
             stat.S_IFMT(t.external_attr>>16) in (0,stat.S_IFREG),'unsafe_zip')
        raw=z.read(t);files[n]=raw;byname[n]=(sha(raw),len(raw))
        need(catalog[i]==(n,sha(raw),len(raw)),'member_binding')
        if n in ('manifest.json','unit_manifest.json'):controls.append(n)
    need(len(controls)==1,'control')
    control=controls[0];m=strict(files[control]);counter=Counter();links=[];used=set();change={}
    if 'ZIP_RECEIPT_CONFLICT' in x['issues']:
        fix,change=size_fix(x,m,files,control)
        out['isolated_'+change['candidate']+'.zip']=fix
        cat='BYTES_ONLY';used.add(change['member'])
    else:
        cat='LIST_ADAPTER' if type(m)==list else 'PATH_ADAPTER'
        if cat=='LIST_ADAPTER':need(x['source']=='TPEx' and x['period']=='2025-09','unknown_list')
        units=m if type(m)==list else m.get('units') or m.get('receipts')
        need(isinstance(units,list) and units,'manifest')
        for i,r in enumerate(units):
            status,k=bind(r,x['source'],x['period'],byname);counter[status]+=1
            if k:
                if k in used:counter['DUPLICATE_REFERENCE']+=1
                used.add(k)
            links.append(dict(i=i,state=r.get('state'),declared=r.get('file'),actual=k,sha256=r.get('sha256'),bytes=r.get('bytes'),status=status))
    need(used,'empty')
    extra=sorted(set(files)-used-{control})
    report=dict(ticket=x['ticket'],file=x['key'],source=x['source'],month=x['period'],original_sha256=x['sha256'],rule=cat,
                verified_members=len(used),paths=counter['PATH_REBOUND'],quarantine=counter['QUARANTINE_REVIEW'],
                no_file=counter['NO_PAYLOAD_CLAIM'],duplicate_refs=counter['DUPLICATE_REFERENCE'],unmapped=len(extra),
                corrected_sha256=change.get('candidate',''),release='HOLD')
    return report,dict(report=report,control=control,change=change,links=links,unmapped=extra)
def reconcile(qa,ex,fetch,live,out,june,gap):
    early=unzip(verified(fetch('02_Historical.zip'),'bd6839226201803bb466d2e0198777a3b11a496c69d02f0634200fce275b0a2d'))
    early_files={}
    exday='2005-12-01'
    ref=next(i for i in rows(gap,'gap/lineage.csv') if i['date']==exday and i['market']=='TPEx')
    verified(gap.read('gap/'+ref['file']),ref['sha256'])
    alt={}
    for source,n,d,loc in [(gap,'gap/official.csv',exday,'gap_20051201'),(june,'y2000/extra_20050620.csv','2005-06-20','y2000/extra_20050620.csv')]:
        for r in rows(source,n):
            if r['date']==d and r['market']=='TPEx' and r.get('kind','common4')=='common4' and r['close']:
                key=d,r['stock_id'],loc
                need(key not in alt,'duplicate_extra')
                alt[key]=Decimal(r['close'])
    days={(r['date'],r['market']):r for r in rows(qa,'coverage_days.csv.gz') if int(r['date'][:4]) in (2000,2005,2010,2015,2020,2025)}
    need(len(days)==1592,'day_scope')
    stats=defaultdict(Counter);origin=defaultdict(set);fills=[];yearly=[];details=[];proof=[]
    for file,(digest,years) in ROWS.items():
        z=unzip(verified(fetch(file),digest))
        for year in years:
            seen=set();refs={}
            for m in list(rows(ex,f'parsed/{year}/manifest.csv'))+list(rows(june,'data/manifest.csv')):
                lane=m['market'];key=(m['date'],lane,m['capture']+(':'+m['member'] if lane!='FinMind' else ''))
                ident=m['Drive_id'];src='FinMind_Backer' if lane=='FinMind' else lane
                if live.get(ident)==(src,m['sha256']):
                    refs[key]=(ident,m['sha256'],m['raw_sha256'])
            member=f'results/{year}/rows.csv.gz'
            for num,r in enumerate(rows(z,member),2):
                if r['tier']!='P':continue
                day=r['date'];lane=r['market'];code=r['stock_id'];k=day,lane
                need(k in days and day.startswith(str(year)) and code and (k,code) not in seen,'scope_or_duplicate')
                seen.add((k,code));c=stats[k]
                v=Decimal(r['official_close']);need(v.is_finite() and v>0 and r['official_ref'],'bad_close')
                c['positive']+=1
                official=(day,lane,r['official_ref']);vendor=(day,'FinMind',r['fm_ref'])
                if year==2000:
                    original=r['official_ref']
                    if original not in early_files:
                        location=original.removeprefix('base/')
                        if re.fullmatch(r'y2000/twse/\d{4}',location):location+='_200006.csv'
                        archive=early if original in early.NameToInfo else june
                        n=original if archive is early else location
                        early_files[original]=dict(ref=original,archive='02_Historical.zip' if archive is early else 'JARVIS_099_QA002_Evidence.zip',
                                                   member=n,sha256=sha(archive.read(n)))
                    c['early_ref']+=1
                if 'X' in r['field_status']:c['nonclose_conflict_rows']+=1
                if r['field_status']=='BBBBBBB':c['seven_same']+=1
                if r['precision']=='KSH_KTWD':c['thousand_units']+=1
                if official in refs:c['linked_official']+=1
                elif lane=='TPEx' and (day,code,r['official_ref']) in alt:
                    need(alt[day,code,r['official_ref']]==v,'extra_disagreement')
                    c['secondary']+=1
                for key in (official,vendor):
                    if key in refs:origin[k].add(key)
                if not r['fm_ref'] and not r['fm_close']:
                    c['official_only']+=1
                    fills.append(dict(date=day,market=lane,stock=code,official_ref=r['official_ref'],archive=file,member=member,
                                      line=num,unit=r['precision'],decision='CLOSE_EVIDENCE_ONLY',raw='HOLD'))
                elif r['fm_close'] and Decimal(r['fm_close'])==v and r['fm_ref']:
                    c['match']+=1
                    if official in refs and vendor in refs:c['dual_linked']+=1
                else:c['conflict']+=1
            y=Counter()
            for k,a in sorted(days.items()):
                if k[0][:4]!=str(year):continue
                c=stats[k];y['days']+=1
                need(c['positive']==int(a['prior_priced_candidate_count'] or 0),'prior_disagreement')
                for key in sorted(origin[k]):
                    ident,outer,raw=refs[key]
                    proof.append(dict(date=k[0],market=k[1],source=key[1],capture=key[2],destination=ident,outer=outer,member_sha=raw))
                before=a['disposition'];gap=before=='BOTH_DAY_STREAMS_UNVERIFIED'
                y['flagged']+=gap;y['evidence']+=bool(gap and c['positive']);y['linked_days']+=bool(gap and c['dual_linked'])
                y['flagged_rows']+=c['positive'] if gap else 0
                y['flagged_dual']+=c['dual_linked'] if gap else 0
                y.update(c)
                level=('CONFLICT' if c['conflict'] else 'MATCH_WITH_BOTH_FILE_HASHES' if c['dual_linked'] else
                       'PRIOR_ROW_EVIDENCE' if c['positive'] else 'NO_PRIOR_OFFICIAL_POSITIVE')
                details.append(dict(date=k[0],market=k[1],qa003=before,official_review=a['official_review'],fm_review=a['fm_review'],
                                    evidence=level,positive=c['positive'],match=c['match'],official_only=c['official_only'],
                                    conflict=c['conflict'],supplement=c['secondary'],dual_linked=c['dual_linked'],raw='HOLD'))
            yearly.append(dict(year=year,**{i:y[i] for i in 'days flagged evidence linked_days flagged_rows flagged_dual positive match official_only conflict linked_official dual_linked secondary early_ref nonclose_conflict_rows seven_same thousand_units'.split()}))
    out['early_links.csv']=table(list(early_files.values()))
    out['six_years.csv']=table(yearly);out['market_days.csv']=table(details)
    out['coverage_links.csv.gz']=gzip.compress(table(proof),mtime=0) if proof else gzip.compress(b'',mtime=0)
    out['official_only.csv']=table(fills)
    return yearly
def classify_history(r):
    left=set(r['pending_dates'])
    if r['status']=='ERROR':
        need(r['issues']==['TWSE_WIDTH'],'new_history_error')
        return {d:'RECHECK_WIDTH' for d in left}
    result={}
    for name,label in [('no_price_dates','NO_POSITIVE_CLOSE'),('no_row_dates','NO_ROW'),('range_hold_dates','RANGE_REVIEW')]:
        for d in r.get(name,[]):
            need(d not in result,'duplicate_date')
            result[d]=label
    need(set(result)==left,'missing_date')
    return result
def record_history(h,idx,get,groups,out):
    errors=[];counts=Counter();seen=set();refetch=[]
    for name,tickets in sorted(h.items()):
        rec=idx[name]
        packet=unbox(verified(get(name,rec['id']),rec['sha256']))
        start=int(name[8:13]);check_history(packet,groups[start:start+20])
        for r in packet['history']:
            if r['key'] not in tickets:continue
            t=tickets[r['key']]
            need(r['key'] not in seen and r['pending_dates']==t['pending_dates'] and r['status']==t['prior_status'],'ticket_history')
            seen.add(r['key'])
            for d,code in sorted(classify_history(r).items()):
                counts[code]+=1
                errors.append(dict(key=r['key'],date=d,reason=code,receipt=name,ticket=t['ticket'],raw='HOLD'))
            if r['status']=='ERROR':refetch.append((r['key'],t['pending_dates'],r.get('sha256')))
    need(len(seen)==sum(map(len,h.values())) and len(errors)==4060 and len(refetch)==8,'history_scope')
    out['pending_history.csv']=table(errors)
    return counts,refetch
def check8(key,dates,b):
    # Retain original strict CSV validator. Never drop an unknown column.
    src,mo,code=key.split('_')
    g=dict(market=src,month=mo,stock_id=code,key=key,dates=dates,priority_dates=[])
    r=history.verify(g,b)
    return dict(status=r['status'],issues=r['issues'],covered_dates=r.get('covered_dates',[]),
                pending_dates=r.get('pending_dates',dates),admissible=False)
def replay(a,b,catalog,ex,june,gap,prior,fetch,get):
    verified(a,A);unbox(a)
    from .repair_handoff import verified_backlog
    queue=verified_backlog(b,B,BASE)
    qa=unzip(a);hb=unzip(b);out={}
    s=json.loads(qa.read('summary.json'));sb=json.loads(hb.read('summary.json'))
    need(sb['qa003_final_seen'] and s['checked_occurrences']==sb['files_in_receipts']==205077 and
         not s['tree_changed'] and not s['blocked_folders'] and len(queue)==149351,'not_final')
    kind=Counter();hard={};h=defaultdict(dict);labels=Counter();fm=Counter();wanted=set()
    for r in queue:
        k=r['kind'];kind[k]+=1;g=r['key']
        if k=='file':
            if r.get('prior_status')=='ERROR':hard[g]=r
            wanted.add(g)
            if r['source']=='FinMind_Backer':
                fm[(r['dataset'],r['reason'],'|'.join(r.get('issues',[])))]+=1
        if k=='history' and r['pending_dates']:h[r['batch']][g]=r
    need(len(hard)==49 and len(wanted)==kind['file']==141902 and dict(kind)==sb['open_by_type'],'wrong_backlog')
    live={};allfiles=set()
    for x in lines(qa,'file_gate.jsonl.gz'):
        key=x['file_id'];need(key not in allfiles,'duplicate_gate');allfiles.add(key)
        if x['destination'] and x['observed_sha256']==x['stored_sha256']:
            need(x['destination'] not in live,'duplicate_destination')
            live[x['destination']]=(x['source'],x['stored_sha256'])
        if key in hard:
            t=hard[key]
            need(x['destination']==t['destination'] and x['source']==t['source'] and x['status']=='ERROR'
                 and x['stored_sha256']==t['sha256']==x['observed_sha256'],'file_drift')
    need(wanted<=allfiles and len(allfiles)==205077,'gate_scope')
    z=unzip(pinned(catalog,'manifest'));mem=defaultdict(dict)
    for row in rows(z,'containers/zip_members_inventory.csv.gz'):
        fid=row['archive_file_id']
        if fid in hard:
            mem[fid][int(row['member_index'])]=(row['member_name'],row['sha256'],int(row['bytes']))
    fixes=[];overlays=[];decisions={}
    for key,x in sorted(hard.items()):
        content=get(x['sha256']+'.zip',x['destination'])
        report,link=archive_fix(content,x,mem[key],out)
        fixes.append(report);overlays.append(link);decisions[key]=report['rule'];labels[report['rule']]+=1
    need(labels==Counter(PATH_ADAPTER=44,LIST_ADAPTER=1,BYTES_ONLY=4),'unexpected_replay')
    out['zip49.csv']=table(fixes);out['zip_bindings.jsonl.gz']=pack(overlays)
    out['finmind_review.csv']=table([dict(dataset=k[0],reason=k[1],issues=k[2],files=v)for k,v in sorted(fm.items())])
    idx={x['name']:x for x in json.loads(gzip.decompress(qa.read('batch_index.json.gz')))}
    bundles=json.loads(gzip.decompress(hb.read('index.json.gz')))['bundles'];found=Counter()
    corrections=list(lines(hb,'verified_replacements.jsonl.gz'))
    for name,info in bundles.items():
        data=verified(get(name,info['id']),info['sha256']);unbox(data);z=unzip(data)
        for x in corrections:
            if x['bundle']!=name:continue
            fixed=verified(z.read(x['member']),x['replacement_sha256'])
            need(unzip(fixed).testzip() is None and live.get(x['destination'])==(x['source'],x['sha256']),'prior_fix')
            found[x['key']]+=1
    need(len(found)==len(corrections)==148 and not set(found)&wanted,'prior_corrections')
    out['prior148.jsonl.gz']=pack(corrections)
    groups=history.groups(pinned(prior,'queue'));need(len(verify_queue(groups))==130747,'scope')
    counts,targets=record_history(h,idx,get,groups,out)
    yearly=reconcile(qa,unzip(pinned(ex,'round2')),fetch,live,out,
      unzip(verified(june,'8bdb826eccf8116dd3a6eeea163a6009675a5beadaeae7bb152f1028937708e4')),
      unzip(verified(gap,'de4b898ec255605aa77ac37848478a209d7d4dce65c2d3850657b7f11107d59c')))
    def route(x):
        if x['kind']=='file' and x['key'] in decisions:return decisions[x['key']]+'_SEMANTIC_REVIEW'
        if x['kind']=='history' and x['prior_status']=='ERROR':return 'WIDTH_REFETCH'
        if x['reason']=='COPY_RESULT_UNKNOWN':return 'HOLD_NO_RESEND'
        if x['kind']=='file' and x['source']=='FinMind_Backer' and x['issues']==['FINMIND_DATASET_SEMANTICS_UNVERIFIED']:return 'DATASET_CONTRACT'
        return x['action']
    # Immutable parent + compact ticket delta. Join to the original queue using ticket.
    out['next_round.jsonl.gz']=pack(dict(ticket=x['ticket'],action=route(x),origin=B,attempts=x['attempts'],
       prior_reason=x['reason'],kind=x['kind'],key=x['key'],batch=x['batch'],raw_authorized=False)for x in queue)
    need(sum(t['flagged']for t in yearly)==sum(t['evidence'] for t in yearly)==884 and
         sum(t['linked_days']for t in yearly)==882 and sum(t['official_only']for t in yearly)==4899 and
         sum(t['conflict']for t in yearly)==0 and counts==Counter(RECHECK_WIDTH=163,NO_ROW=1219,NO_POSITIVE_CLOSE=2678),'replay_drift')
    info=dict(base=BASE,qa003=A,qa004=B,scope=205077,open=kind,zip_rules=labels,
              prior_isolated=len(found),pending=counts,years=yearly,actions=Counter(route(x)for x in queue),
              queue_size=len(queue),source_modified=False,raw_admission='HOLD',converted=False)
    return out,info,targets

def json_avg(key,dates,b):
    """Accept the explicit two-field TWSE monthly layout only. Reuse strict ROC parser."""
    src,mo,code=key.split('_');j=strict(b)
    need(src=='TWSE' and j['stat']=='OK' and j['fields']==['日期','收盤價'] and
         j['date']==mo.replace('-','')+'01' and type(j['title'])==str and type(j['data'])==list and
         0<len(j['data'])<=32 and all(type(row)==list and len(row)==2 and all(type(v)==str for v in row) for row in j['data']),'json_layout')
    f=io.StringIO(newline='');w=csv.writer(f);w.writerow([j['title']]);w.writerow(j['fields']);w.writerows(j['data'])
    return check8(key,dates,f.getvalue().encode())
def query_json(key):
    import http.client
    src,mo,code=key.split('_')
    need(src=='TWSE' and re.fullmatch('200[0-4]-(0[1-9]|1[0-2])',mo) and re.fullmatch('[1-9][0-9]{3}',code),'query_scope')
    path='/rwd/zh/afterTrading/STOCK_DAY_AVG?date='+mo.replace('-','')+'01&stockNo='+code+'&response=json'
    c=http.client.HTTPSConnection('www.twse.com.tw',timeout=25)
    try:
        c.request('GET',path,headers={'User-Agent':'JARVIS-BronzeQuality/1.0'})
        with c.getresponse() as r:
            if r.status!=200:raise PublicUnavailable('HTTP_STOP')
            body=r.read(500001)
            if len(body)>500000 or not body.lstrip().startswith(b'{'):raise PublicUnavailable('CONTENT_STOP')
            return body
    finally:c.close()
def resolve_width(targets,out):
    import time
    client=Public();stopped=False;results=[]
    for key,dates,digest in targets:
        src,mo,code=key.split('_');g=dict(key=key,market=src,month=mo,stock_id=code,dates=dates,priority_dates=[])
        item=dict(key=key,previous_sha=digest,admissible=False,status='HOLD',pending_dates=dates,attempts=[])
        for fmt in ('csv','json'):
            if stopped:break
            try:
                url=history.url_for(g);time.sleep(2)
                b=client.get(url,exact=url) if fmt=='csv' else query_json(key)
            except Exception:
                stopped=True;item['reason']='TRANSPORT_OR_ACCESS_STOP';break
            path='responses_'+key+'.'+fmt
            out[path]=b;item['attempts'].append(dict(file=path,sha=sha(b),bytes=len(b)))
            try:
                result=check8(key,dates,b) if fmt=='csv' else json_avg(key,dates,b)
                if result['status']=='ERROR':
                    item['attempts'][-1]['issues']=result['issues']
                    if fmt=='csv' and result['issues']==['TWSE_WIDTH']:continue
                    break
                item.update(result);break
            except Exception:
                item['attempts'][-1]['reason']='FORMAT_OR_IDENTITY_HOLD';break
        results.append(item)
    out['width_recheck.json']=encode(results)
    return dict(targets=len(results),new_close_candidates=sum(len(r.get('covered_dates',[]))for r in results),
       pending=sum(len(r['pending_dates']) for r in results),access_stop=stopped)

def live():
    from .storage import bind_inputs
    env=os.environ
    commit=env['GITHUB_SHA']
    need(env.get('GITHUB_REF')=='refs/heads/codex/bronze-qa-005' and env.get('GITHUB_EVENT_NAME')=='workflow_dispatch' and
         env.get('GITHUB_REPOSITORY')==REPO and re.fullmatch('[0-9a-f]{40}',commit) and commit==env.get('WORKFLOW_SHA'),'dispatch')
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts/jarvis099_bronze_migration'))
    from drive import Drive
    from journal import locate
    d=Drive();cp,state,cf,sf,_,_=locate(d)
    pinned(encode(cp),'checkpoint');pinned(encode(state),'state')
    tasks,inputs=bind_inputs(d,cp)
    def guard():
        p=one(d,tasks,'FD-BRONZE-QA-005',True)
        need(sha(p.encode())==PROJECT_HASH and d.get(cf['id'])['sha256Checksum']==sha(encode(cp)) and
             d.get(sf['id'])['sha256Checksum']==sha(encode(state)),'drift')
        return p
    project=guard();output='QA005_RUN_'+commit+'.zip'
    def private_read(fid):
        m=d.get(fid);need(private(m) and m.get('sha256Checksum'),'drive_policy')
        return verified(d.read(fid),m['sha256Checksum'])
    existing=d.children(project,output)
    if existing:
        need(len(existing)==1 and existing[0]['parents']==[project],'output_collision')
        prior=unbox(private_read(existing[0]['id']))
        need(prior['commit']==commit and prior['A']==A and prior['B']==B and prior['raw']=='HOLD','old_run')
        print('QA005 verified existing result. No duplicate dispatch required.');return
    au=descend(d,tasks,'FD-BRONZE-QA-003','audit-'+PRIOR)
    rep=descend(d,tasks,'FD-BRONZE-QA-004','repairs-'+BASE)
    r2=one(d,tasks,PREV,True);sub=one(d,r2,'Round2_CrossSource_20261215_1953_TW',True)
    def read(folder,n):return private_read(one(d,folder,n))
    def fetch(n):return read(r2 if n.startswith('09_') else sub,n)
    a=read(au,'FINAL.zip');b=read(rep,'HANDOVER-49713512418-1.zip')
    out,info,targets=replay(a,b,inputs['manifest'],inputs['round2'],read(r2,'JARVIS_099_QA002_Evidence.zip'),
             fetch('03_Official_Supplements.zip'),inputs['queue'],fetch,lambda name,fid:private_read(fid))
    from .storage import archive
    info['online']=resolve_width(targets,out)
    need(len(targets)==8 and info['online']['pending']+info['online']['new_close_candidates']==163,'unbalanced_width')
    out['summary.json']=encode(info);out['width_targets.json']=encode(targets)
    data=archive(dict(commit=commit,A=A,B=B,raw='HOLD',run=env['GITHUB_RUN_ID']),out)
    unbox(data)
    need(guard()==project and not d.children(project,output),'duplicate')
    meta=d.create(project,output,data,'application/zip')
    need(meta['parents']==[project] and meta['name']==output and private_read(meta['id'])==data,'write_check')
    unbox(data);print('QA005 receipt verified. RAW HOLD. See private Tasks/FD-BRONZE-QA-005.')
if __name__=='__main__':
    try:live()
    except Exception as e:
        from .inventory import Stop
        print('QA005 stopped safely:',str(e) if isinstance(e,Stop) and re.fullmatch('[A-Za-z0-9_]{1,64}',str(e)) else type(e).__name__)
        sys.exit(1)
