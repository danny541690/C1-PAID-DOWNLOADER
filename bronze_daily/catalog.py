"""Dataset catalogue and bounded request builders. Historical names never supply a URL."""
import json, re, calendar, datetime as dt, html, io, csv, zipfile
from pathlib import Path
from urllib.parse import urlencode
from .access import require,BACK,FREE
from .adapters import DAILY,EVENTS,SETS,decode,ndc
BASE=Path(__file__).parent
FM=json.loads((BASE/'fm_contracts.json').read_bytes())
OFF=json.loads((BASE/'official_contracts.json').read_bytes())
REPORT={'IncomeStatement':'綜合損益表(累計)','BalanceSheet':'資產負債表','CashflowStatement':'現金流量表(累計)'}
ALIAS={k:'dl'+k[0].upper()+k[1:] for k in ['bargainOrderDown','largeTraderFutDown','largeTraderOptDown','productOrderDown','singleOrderDown','combinationOrderDown']}
def catalog():
    for s,defs in DAILY.items():
        for k,_,_ in defs:yield s,k,'TRADING_DAY'
        for k,_ in EVENTS[s]:yield s,k,'EVENT_MONTH'
    for k in ('fut','opt'):yield 'TAIFEX',k,'FUTURES_SESSION'
    for k in ('sii','otc'):yield 'MOPS',k,'MONTHLY_REPORT'
    for k in REPORT:yield 'MOPS',k,'FILING_BY_COMPANY'
    yield 'NDC','business','MONTHLY_REVISION'
    yield 'TDCC','distribution','WEEKLY_OFFICIAL'
    for k in OFF['tdcc']:
        if k!='1-5':yield 'TDCC','api_'+k,'OBSERVED_SNAPSHOT' if k in OFF['tdcc_history'] else 'CATALOG_ONLY'
    for k in OFF['taifex']:yield 'TAIFEX','api_'+k,'OBSERVED_SNAPSHOT'
    for k in OFF['forms']:yield 'TAIFEX','form_'+k,'FORM_ALIAS' if k in ALIAS else 'FORM_DISCOVERY'
    for k in OFF['ticks']:yield 'TAIFEX','tick_'+k,'PUBLISHED_LINK'
    for k in ('futures','options'):yield 'TAIFEX','annual_'+k,'ANNUAL_ARCHIVE'
    for k,(family,scope,_) in FM.items():
        group={'monthly':'MONTHLY','monthly_filing':'MONTHLY_REPORT','monthly_vintage':'MONTHLY_REVISION','weekly':'WEEKLY','filing':'FILING','interval':'EVENT','event':'EVENT','settlement':'EVENT','macro':'SERIES','calendar':'CALENDAR'}.get(family)
        if scope=='SNAPSHOT':group='OBSERVED_SNAPSHOT'
        if k in SETS:group='TRADING_DAY'
        yield BACK,k,group or ('FUTURES_SESSION' if family in ('positions','dealer','derivatives','institutional') else 'TRADING_DAY')
    yield FREE,'TaiwanStockPrice','GAPS_ONLY'

def request(s,k,period,scope=''):
    """Build a request only for a known contract. Explicit scope is controlled separately."""
    if s==BACK and k in FM:
        family,mode,_=FM[k];params={'dataset':k}
        if mode!='SNAPSHOT':
            a,_,b=period.partition('~');b=b or a
            lo,hi=map(dt.date.fromisoformat,[a,b])
            require(0<=(hi-lo).days<=31,'RANGE')
            if mode=='MARKET_DAY':require(lo==hi,'ONE_DAY')
            params.update(start_date=a,end_date=b)
        if mode=='ENTITY_RANGE':
            require(re.fullmatch('[A-Za-z0-9_. /+-]{1,60}',scope),'ENTITY_COHORT_REQUIRED')
            params['data_id']=scope
        else:require(not scope,'SCOPE')
        return 'https://api.finmindtrade.com/api/v4/data?'+urlencode(params),None
    if s in EVENTS and k in dict(EVENTS[s]):
        y,m=map(int,period.split('-'));a=dt.date(y,m,1);b=a.replace(day=calendar.monthrange(y,m)[1])
        fmt='%Y%m%d' if s=='TWSE' else '%Y/%m/%d'
        return dict(EVENTS[s])[k]+'?'+urlencode(dict(startDate=a.strftime(fmt),endDate=b.strftime(fmt),response='json')),None
    if s=='MOPS' and k in REPORT:
        codes=scope.split(',')
        require(1<=len(codes)<=20 and len(set(codes))==len(codes) and all(re.fullmatch('[1-9][0-9]{3}',c) for c in codes),'HISTORICAL_COHORT')
        require(re.fullmatch(r'20\d{2}[1-4]',period),'QUARTER')
        pairs=[('compareItem',k),('quarter','false'),('ylabel',REPORT[k]),('ys',period),('revenue','false'),('bcodeAvg','false'),('companyAvg','false'),('qnumber','')]+[('companyId',x)for x in codes]
        return 'https://mopsfin.twse.com.tw/compare/report',urlencode(pairs).encode()
    if k.startswith('api_') and s in ('TAIFEX','TDCC'):
        path=k[4:];require(path in OFF[s.lower()] and (s!='TDCC' or (path in OFF['tdcc_history'] and path!='1-5')),'UNAPPROVED_ENDPOINT')
        return ('https://openapi.taifex.com.tw/v1/' if s=='TAIFEX' else 'https://openapi.tdcc.com.tw/v1/opendata/')+path,None
    if s=='TAIFEX' and k in ('annual_futures','annual_options'):
        require(re.fullmatch(r'20\d\d',period),'YEAR')
        return 'https://www.taifex.com.tw/cht/3/'+('fut' if k.endswith('futures') else 'opt')+'DataDown',urlencode({'down_type':'2','his_year':period}).encode()
    if s=='TAIFEX' and k.startswith('tick_'):
        require(k[5:] in OFF['ticks'] and re.fullmatch(r'/file/taifex/Dailydownload/[A-Za-z0-9/_-]+\.(zip|csv)',scope),'TICK_PATH')
        mo=re.search(r'(20\d{2})_?(\d{2})_?(\d{2})(?:_[A-Z])?\.(?:zip|csv)$',scope)
        require(mo and '-'.join(mo.groups())==period,'TICK_DAY')
        require(scope.split('Dailydownload/')[1].rsplit('/',1)[0].replace('/','_')==k[5:],'TICK_KIND')
        return 'https://www.taifex.com.tw'+scope,None
    if s=='TAIFEX' and k.startswith('form_'):
        path=k[5:];require(path in OFF['forms'] and path not in ALIAS,'FORM_NOT_APPROVED')
        fields=json.loads(scope);day=dt.date.fromisoformat(period).strftime('%Y/%m/%d')
        require(isinstance(fields,dict)and all(re.fullmatch('[A-Za-z0-9_]{1,50}',n)and v in ('all','ALL','','1') for n,v in fields.items()),'FORM_PARAMETERS')
        return 'https://www.taifex.com.tw/cht/3/'+path,urlencode(dict(fields,queryStartDate=day,queryEndDate=day)).encode()
    raise ValueError('NO_CONTRACT')

def validate_extra(s,k,period,scope,b):
    if s==BACK:
        obj=json.loads(b);rows=obj['data'];family,mode,keys=FM[k]
        require(obj.get('status')==200 and isinstance(rows,list) and rows,'FM_EMPTY_OR_ERROR')
        require(all(isinstance(r,dict) and all(r.get(key) not in (None,'') for key in keys)for r in rows),'NATIVE_KEY')
        require(len({tuple(str(r[x])for x in keys)for r in rows})==len(rows),'KEY_REVIEW')
        if mode=='ENTITY_RANGE':
            key=next((x for x in ('stock_id','futures_id','option_id','name') if x in keys),None)
            require(key and all(str(r[key])==scope for r in rows),'IDENTITY')
        if mode!='SNAPSHOT':
            require('date' in keys,'WEEK_MONTH_LABEL_REVIEW')
            a,_,e=period.partition('~')
            require(all(a<=str(r['date'])<=(e or a)for r in rows),'PERIOD')
        return dict(period=period,rows=len(rows),fields=sorted(rows[0]))
    if k.startswith('api_'):
        rows=json.loads(b);fields=set(OFF[s.lower()][k[4:]])
        require(fields and isinstance(rows,list)and rows,'EMPTY_OR_SCHEMA')
        require(all(isinstance(r,dict) and {f.lstrip('\ufeff')for f in r}==fields and len(r)==len(fields) for r in rows),'CATALOG_DRIFT')
        return dict(period=period,rows=len(rows),snapshot=True)
    if s in EVENTS:
        x=json.loads(b);tables=x.get('tables')or[x];rows=[]
        for t in tables:
            h=t.get('fields',[]);i=next((i for i,f in enumerate(h) if '日期' in str(f) or '基準日' in str(f)),None)
            if i is None:continue
            for r in t.get('data')or[]:
                require(len(h)==len(r),'WIDTH')
                m=re.fullmatch(r'(\d{3,4})[/.-](\d{1,2})[/.-](\d{1,2})',str(r[i]).strip())
                require(m,'EVENT_DATE')
                y,mo,day=map(int,m.groups());date=dt.date(y+1911 if y<1911 else y,mo,day)
                require(str(date)[:7]==period,'EVENT_PERIOD');rows.append(r)
        require(rows,'EVENT_EMPTY_UNPROVEN')
        return dict(period=period,rows=len(rows))
    if s=='MOPS':
        t=b.decode('utf-8-sig')
        ns=re.findall(r'name="reportName"\s+value="([^"]*)"',t)
        qs=re.findall(r'name="yearseason"\s+value="([^"]*)"',t)
        require(qs and {q.replace('Q','') for q in qs}=={period} and len(ns)==len(scope.split(',')) and {n.split(' ')[0] for n in ns}==set(scope.split(',')),'FILING_SCOPE')
        require(REPORT[k].split('(')[0] in t and 'id="bodyTable"' in t,'REPORT_KIND')
        body=t.split('id="bodyTable"',1)[1].split('<tbody>',1)[-1].split('</tbody>',1)[0]
        rows=[[html.unescape(re.sub('<[^>]*>','',x)).strip()for x in re.findall(r'<td\b[^>]*>(.*?)</td>',tr,re.S)]for tr in re.findall(r'<tr\b[^>]*>(.*?)</tr>',body,re.S)]
        require(rows and all(len(x)==len(ns) for x in rows)and all(any(re.fullmatch(r'[-+]?[0-9,]+(?:\.[0-9]+)?',x[i])for x in rows)for i in range(len(ns))),'FILING_TABLE')
        return dict(period=period,rows=len(rows))
    if s=='TAIFEX':
        if b.startswith(b'PK'):
            with ndc.bounded_zip(b)as z:
                members=[n for n in z.namelist()if not n.endswith('/')]
                require(members and len(members)==len(set(members)),'ARCHIVE')
                for n in members:
                    raw=z.read(n)
                    require(period.replace('-','') in re.sub(r'[/_-]','',decode(raw)[:8192]),'TICK_CONTENT_PERIOD')
                return dict(period=period,rows=len(members),count_unit='members')
        rows=[x for x in csv.reader(io.StringIO(decode(b)))if any(x)]
        require(len(rows)>1 and len(rows[0])>=2 and all(len(r)==len(rows[0])for r in rows[1:]),'CSV_TABLE')
        require(all(period.replace('-','') in re.sub(r'[/_-]','',' '.join(r)) for r in rows[1:]),'CSV_PERIOD')
        return dict(period=period,rows=len(rows)-1)
    raise ValueError('NO_VALIDATOR')
