"""Read-only historical join. Candidates are separate from released and verified units."""
import datetime as dt,re,json,csv,gzip,collections,html
from pathlib import Path
from .catalog import catalog,FM,OFF,ALIAS
from .adapters import SETS
from .access import require,BACK,FREE
FLOOR=dt.date(2026,9,1)
def sessions(end,calendars):
    open_dates=set();closed=set()
    for year in range(FLOOR.year,end.year+1):
        o=calendars[year]
        require(o.get('stat')=='ok' and o.get('queryYear')==year and o['total']==len(o['data'])>0,'CALENDAR_UNVERIFIED')
        for d,name,note in o['data']:
            date=dt.date.fromisoformat(d);require(date.year==year,'CALENDAR_YEAR')
            msg=name+' '+note
            if any(v in msg for v in ['開始交易','最後交易','補行交易','照常交易']):open_dates.add(date)
            elif any(v in msg for v in ['放假','補假','休市','無交易','停止交易','不交易']):closed.add(date)
            else:raise ValueError('UNKNOWN_CALENDAR_EVENT')
    require(not open_dates&closed,'CALENDAR_CONFLICT')
    dates=[FLOOR+dt.timedelta(days=i)for i in range((end-FLOOR).days+1)]
    return [x.isoformat()for x in dates if x in open_dates or (x.weekday()<5 and x not in closed)]
def monthly(end):
    point=dt.date(2026,8,1);out=[]
    while point<end.replace(day=1):
        out.append(str(point)[:7]);point=(point+dt.timedelta(days=32)).replace(day=1)
    return out
def releases(page,asof):
    out={}
    for tr in re.findall(r'<tr\b[^>]*>(.*?)</tr>',page.decode('utf-8-sig'),re.S|re.I):
        txt=html.unescape(re.sub('<[^>]+>',' ',tr))
        m=re.search(r'(\d{3})-(\d\d)-(\d\d)\s+(\d{3})年(\d{1,2})月份景氣概況新聞稿',txt)
        if not m:continue
        y,m,d,yr,month=map(int,m.groups())
        day=dt.date(1911+y,m,d);period=str(dt.date(1911+yr,month,1))[:7]
        if day<=asof:out[period]=max(out.get(period,''),str(day))
    require(out,'NO_RELEASE');return out
def historical(root):
    path=Path(root);evidence=collections.defaultdict(set);unknown=collections.Counter()
    def read(k):
        with gzip.open(path/(k+'.csv.gz'),'rt',encoding='utf-8-sig') as f:yield from csv.DictReader(f)
    for r in read('Reconciled'):
        s,k=r['source'],r['dataset'];p=r['path'].split('/')[-1];d=''
        if s==BACK:
            m=re.search(r'__MARKET_DAY__(20\d\d-\d\d-\d\d)__\1__',p)
            if m:d=m[1]
        if s=='TDCC'and k=='distribution':
            m=re.match(r'distribution_(20\d\d)(\d\d)(\d\d)_',p)
            if m:d='-'.join(m.groups())
        if s=='TAIFEX'and k.startswith('API_'):
            k='api_'+k[4:];d=p[4:14]
        if s=='TAIFEX'and k.startswith('TICK_'):
            k='tick_'+k[5:];m=re.search(r'(20\d\d)_?(\d\d)_?(\d\d)',p)
            if m:d='-'.join(m.groups())
        if s=='TAIFEX'and k.startswith(('HISTORY_','MARKET_')):
            k={'MARKET_futures':'fut','MARKET_options':'opt'}.get(k,'form_'+k[8:])
            if r['through_date']>='2026-09-01':
                a,b=map(dt.date.fromisoformat,[r['from_date'],r['through_date']])
                if 0<=(b-a).days<=366:
                    for i in range((b-a).days+1):evidence[s,k,str(a+dt.timedelta(days=i))].add('RANGE_ONLY')
        if s=='MOPS' and k.startswith('revenue_'):k=k[-3:];d=r['folder']
        if s=='NDC':k='business';d=r['folder']
        if d>='2026-08':evidence[s,k,d].add('HISTORICAL_'+r['gate'])
        if not d and r['folder']>='2026-08':unknown[s]+=1
    for r in read('Members'):
        s,k,p=r['source'],r['family'],r['member'].split('/')[-1]
        if s not in ('TWSE','TPEx','MOPS') or k=='UNCLASSIFIED':continue
        m=re.search(r'(2026)[_-]?(0[89]|1[012])(?:[_-]?([0-3]\d))?(?!\d)',p)
        if m:
            d='-'.join(x for x in m.groups()if x)
            if k.startswith('revenue_'):k=k[-3:];d=d[:7]
            evidence[s,k,d].add('ZIP_PATH_ONLY' if not r['patch_rule']else 'PATCH_INDEX_ONLY')
    return evidence,unknown

def build(asof,days,news,seen,pilot):
    dates=monthly(asof)
    observed={(r['source'],r['dataset']):r for r in pilot if r['state']=='STRUCTURE_OK' and r.get('replay')}
    for s,k,rule in catalog():
        r=observed.get((s,k),{});latest=r.get('period','')
        if rule in ('TRADING_DAY','FUTURES_SESSION','FORM_DISCOVERY','PUBLISHED_LINK'):periods=days
        elif rule in ('MONTHLY','EVENT_MONTH','MONTHLY_REPORT','MONTHLY_REVISION'):
            periods=[d for d in dates if s!='NDC' or d in news]
        elif rule in ('FILING','FILING_BY_COMPANY'):periods=[d for d in dates if d[-2:]in ('03','06','09','12')]
        elif rule=='WEEKLY_OFFICIAL':periods=sorted({d for src,key,d in seen if (src,key)==(s,k)}|({latest} if latest else set()))
        elif rule in ('FORM_ALIAS','ANNUAL_ARCHIVE','CATALOG_ONLY'):periods=[]
        elif rule=='OBSERVED_SNAPSHOT':periods=[str(asof)]
        else:periods=[]
        units=[]
        for d in periods:
            refs=sorted(seen.get((s,k,d),[]))
            state='PILOT_ONLY' if latest==d else 'INDEX_REVIEW' if refs else 'RELEASE_UNPROVEN'
            if s=='NDC' and latest and d in news and d<latest:state='CHECK_SERIES_IN_EXISTING_BUNDLE'
            units.append([s,k,d,state,'|'.join(refs),news.get(d,'') if s=='NDC' else ''])
        reason={'CATALOG_ONLY':'NO_HISTORICAL_SCOPE','FORM_ALIAS':'USE_CANONICAL_ROUTE','EVENT':'NEED_EVENT_WINDOW','OBSERVED_SNAPSHOT':'NO_HISTORICAL_SNAPSHOT_INFERENCE','GAPS_ONLY':'FREE_AUTH_AND_SCOPE','FILING_BY_COMPANY':'NEED_IDENTITY_AND_FILING','FUTURES_SESSION':'VERIFY_SESSION','FORM_DISCOVERY':'VERIFY_FORM_AND_SESSION','PUBLISHED_LINK':'VERIFY_LINK_AND_SESSION','ANNUAL_ARCHIVE':'ARCHIVE_RELEASE_ONLY','WEEKLY_OFFICIAL':'VERIFY_DATE_OPTIONS'}.get(rule,'PUBLISHED_SCOPE_AND_LEGACY_CHECK')
        if s==BACK and FM[k][1]=='ENTITY_RANGE' and k not in SETS:reason='NEED_ENTITY_COHORT'
        yield [s,k,rule,latest or '待驗',len(units),sum(x[3]=='INDEX_REVIEW' for x in units),sum(x[3]=='PILOT_ONLY' for x in units),reason,'HOLD'],units
