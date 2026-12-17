"""Collector for approved, published gaps only. No legacy updates, no conversion methods."""
import datetime as dt,sys,os,json,collections,re,time
from .access import BACK,FREE,Drive,TZ,one,locate,sha,put,require,readback,private,account,identity,encode,stamp,safe
from .evidence import read_plan
from .report import summarize
from .pilot import Journal,folder
from .catalog import catalog
from .adapters import SETS,validate
SOURCES=tuple(dict.fromkeys(s for s,k,f in catalog()))
RULES={(s,k):f for s,k,f in catalog()}
def check_unit(row,today):
    s,k,d,scope=[row[q] for q in ('source','dataset','period','scope')]
    require(all(isinstance(x,str)for x in (s,k,d,scope)),'UNIT_TYPE')
    if s==FREE:
        require(re.fullmatch('price_[1-9][0-9]{3}',k)and row.get('official_gap') is True,'NOT_FREE_GAP')
        require(0<row.get('daily_gap_count',0)<=50,'MASS_GAP')
        rule='TRADING_DAY'
    else:rule=RULES.get((s,k))
    require(rule and rule not in ('CATALOG_ONLY','FORM_ALIAS'),'NO_ROUTE')
    require(row['state'] in ('VERIFIED','PUBLISHED_GAP','REUSE_PILOT'),'UNCONFIRMED')
    require(row['legacy_checked'] is True and row['version_checked'] is True,'PENDING_INDEX')
    require(dt.date.fromisoformat(row['published'])<=today,'NOT_RELEASED')
    require(re.fullmatch(r'[a-f0-9]{64}',row['publication_sha256']),'NO_PROOF')
    require(re.fullmatch(r'20\d\d(?:-\d\d(?:-\d\d(?:~20\d\d-\d\d-\d\d)?)?|[1-4])?',d),'PERIOD')
    end=d.split('~')[-1]
    if len(end)==10:require('2026-09-01'<=d[:10]<=end<=str(today),'DAY_RANGE')
    elif len(end)==7:require('2026-08'<=end<str(today)[:7] and 1<=int(end[-2:])<=12,'MONTH')
    elif len(end)==5:require(rule=='FILING_BY_COMPANY' and '20263'<=end and end[:4]+'-'+str(int(end[4])*3).zfill(2)<str(today)[:7],'QUARTER')
    else:require(rule=='ANNUAL_ARCHIVE' and 2026<=int(end)<today.year,'YEAR')
    if rule=='OBSERVED_SNAPSHOT':require(d==str(today),'SNAPSHOT_IS_NOT_HISTORY')
    if rule in ('TRADING_DAY','FUTURES_SESSION'):require(row['market_open'] is True,'CLOSED')
    return (s,k,d,scope)

def admission(record,day):
    require(record['raw']=='HOLD' and record['as_of']==str(day),'STALE_ADMISSION')
    require(record['history_count']==205077 and record['gate']=='PASS','NOT_ADMITTED')
    require(set(record['sources'])==set(SOURCES) and all(v=='PASS'for v in record['sources'].values()),'PILOT_INCOMPLETE')
    for k in ('calendar','archive','replay','oauth','isolation','coverage','schedule'):
        require(record.get(k) is True,'GATE_'+k.upper())
    allowed=set();seen=set()
    for row in record['units']:
        t=(row['source'],row['dataset'],row['period'],row['scope'])
        require(t not in seen,'DUPLICATE_PLAN');seen.add(t)
        if t[0]==FREE:allowed.add(t[1])
        require(t[0] in SOURCES and isinstance(row.get('target_period'),str),'SCOPE')
    require(len(allowed)<=50,'MASS_GAP')
    return record['units']

def existing(d,row,task,root):
    f=private(d.get(row['file']))
    require(f['sha256Checksum']==row['sha256'] and int(f['size'])==row['bytes'],'SOURCE_DRIFT')
    m=f;names=[]
    for _ in range(7):
        require(len(m['parents'])==1,'ANCESTRY')
        if m['parents'][0] in (root,task):break
        m=private(d.get(m['parents'][0]));names.append(m['name'])
    else:raise ValueError('ANCESTRY')
    require(row['source'] in names,'TIER_MISMATCH')
    if row['state']=='VERIFIED':
        require(m['parents']==[root]and len(names)>=3 and names[-2]==row['source'],'BAD_SOURCE_PATH')
    else:
        require(m['parents']==[task]and names==[row['source'],'PILOT-'+row['period']],'PILOT_PATH')
    return f

def collect_unit(d,journal,row,today,task,root,remaining):
    s,k,date,scope=check_unit(row,today)
    req=(s,k,date,scope)
    if row['state'] in ('VERIFIED','REUSE_PILOT'):
        f=existing(d,row,task,root)
        if row['state']=='VERIFIED':return dict(status='EXISTING',file=f['id'],sha256=f['sha256Checksum'],bytes=int(f['size']),calls=0)
        b=readback(d,f)
        evidence=dict(validate(s,k,date,b,scope),file=f['id'],calls=0,sha256=sha(b),bytes=len(b),state='STRUCTURE_OK')
    else:
        require(remaining>=3,'BUDGET')
        evidence=journal.work(req)
        if evidence['state']!='STRUCTURE_OK':return dict(evidence,status='REVIEW')
        b=readback(d,d.get(evidence['file']))
    period=evidence['period']
    require(period==row['target_period'],'UNEXPECTED_PERIOD')
    ym=period[:7]
    if len(period)==5:ym=period[:4]+'-'+str(int(period[-1])*3).zfill(2)
    if len(period)==4:ym=period+'-12'
    check=dt.date.fromisoformat(ym+'-01');require('2026-08'<=ym<=str(today)[:7],'OUT_OF_RANGE')
    p=root
    for comp in (ym[:4],s,ym):p=folder(d,p,comp)
    ext={'MOPS':'html','NDC':'zip','TAIFEX':'csv'}.get(s,'json')
    if b.startswith(b'PK'):ext='zip'
    if b.lstrip().startswith((b'[',b'{')):ext='json'
    prefix='D1_'+k+'_'+period+('_'+sha(scope.encode()) if scope else '')+'_'
    name=prefix+sha(b)+'.'+ext
    files=[m for m in d.children(p) if m['name'].startswith(prefix)]
    require(not files or len(files)==1 and files[0]['name']==name,'PERIOD_CONFLICT')
    fid=put(d,p,name,b,'application/octet-stream')
    return dict(evidence,status='EXISTING' if files else 'NEW',file=fid,origin=evidence['file'],folder=p)

def run():
    info=identity()
    require(os.environ.get('ENABLED')=='YES' and os.environ.get('GITHUB_REF')=='refs/heads/main','INACTIVE')
    today=dt.datetime.now(TZ).date();d=Drive();root,p=locate(d)
    data,inputs=read_plan(d,p,today);work=admission(data,today)
    plan=encode(data);put(d,p,'PLAN-'+info['run']+'.json',plan)
    info.update(plan_sha256=sha(plan),inputs=inputs,review=data['review'],rows=[])
    tickets=folder(d,p,'DAILY-CHECKPOINT');pending=collections.defaultdict(collections.deque)
    for row in work:pending[row['source']].append(row)
    journals={};limit={};blocked={};until=time.monotonic()+80*60
    for s in SOURCES:
        if s in (BACK,FREE):
            a=account(s)
            if a['state']!='READY':blocked[s]=a['state']
            else:limit[s]=a['limit']-a['used']-5
        else:limit[s]=100000
    while any(pending.values()) and time.monotonic()<until:
        for s in list(pending):
            if not pending[s]:continue
            row=pending[s].popleft();start=time.monotonic()
            rec=dict(source=s,dataset=row['dataset'],requested=row['period'],scope=row['scope'],run=info['run'],target_period=row['target_period'],repair=row.get('repair',False))
            try:
                require(s in SOURCES,'SOURCE')
                if s in blocked:raise ValueError(blocked[s])
                if s not in journals:journals[s]=Journal(d,folder(d,tickets,s),info.copy()|{'rows':[]})
                out=collect_unit(d,journals[s],row,today,p,root,limit[s])
                limit[s]-=out['calls'];rec.update(out)
                if out.get('reason')in ('HTTP_401','HTTP_403','HTTP_429','FM_402','FM_403','FM_429'):blocked[s]=out['reason']
            except Exception as e:
                rec.update(status='HOLD',reason=safe(e))
                if s in limit:limit[s]-=3
            rec.update(seconds=round(time.monotonic()-start,3))
            info['rows'].append(rec)
            if len(info['rows'])%25==0:
                put(d,tickets,info['run']+'-'+str(len(info['rows']))+'.json',encode(info['rows'][-25:]))
    info.update(finished=stamp(),deferred=sum(map(len,pending.values())),expected=len(work))
    require(info['deferred']+len(info['rows'])==len(work),'TOTAL')
    info['counts']=dict(collections.Counter(x['status'] for x in info['rows']))
    links={s:'https://drive.google.com/drive/folders/'+(journals[s].p if s in journals else p) for s in SOURCES}
    info['datasets']=summarize(work,info['rows'],info['url'],links)
    put(d,p,'DAILY-'+info['run']+'.json',encode(info))
    return 2 if info['review'] or info['deferred'] or any(x['status'] not in ('EXISTING','NEW')for x in info['rows']) else 0
if __name__=='__main__':
    try:
        from .stock import cache_scan
        require(os.environ.get('GITHUB_REF')=='refs/heads/codex/bronze-daily-001-r2','BRANCH')
        sys.exit(cache_scan(identity()))
    except Exception as e:print('DAILY Inventory',safe(e));sys.exit(2)
