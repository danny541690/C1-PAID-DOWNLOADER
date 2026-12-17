"""Request contracts from the daily package and v093 official repair. No writes."""
import calendar,csv,datetime as dt,io,json,re,html,http.client,urllib.parse
from . import ndc
from .access import require as check, BACK, FREE, credentials
DAILY = {
 'TWSE': [('prices_indices','rwd/zh/afterTrading/MI_INDEX',{'type':'ALLBUT0999'}),
 ('institutional','rwd/zh/fund/T86',{'selectType':'ALLBUT0999'}),
 ('margin','rwd/zh/marginTrading/MI_MARGN',{'selectType':'ALL'}),
 ('valuation','rwd/zh/afterTrading/BWIBBU_d',{'selectType':'ALL'}),
 ('lending','rwd/zh/marginTrading/TWT93U',{}),
 ('foreign_holdings','rwd/zh/fund/MI_QFIIS',{'selectType':'ALLBUT0999'})],
 'TPEx': [('prices','afterTrading/dailyQuotes',{}),
 ('institutional','insti/dailyTrade',{'type':'Daily','sect':'AL'}),
 ('margin','margin/balance',{}),('lending','margin/sbl',{}),
 ('foreign_holdings','insti/qfii',{}),('marketcap','afterTrading/dailyMarktVal',{}),
 ('valuation','afterTrading/peQryDate',{'cate':''}),('indices','afterTrading/indexSummary',{})]}
EVENTS = {'TWSE':[('ex_dividend','https://www.twse.com.tw/rwd/zh/exRight/TWT49U'),
 ('capital_reduction','https://www.twse.com.tw/exchangeReport/TWTAUU')],
 'TPEx':[(n,'https://www.tpex.org.tw/www/zh-tw/bulletin/'+p) for n,p in
 [('ex_dividend','exDailyQ'),('capital_reduction','revivt'),('par_value_change','pvChgRslt')]]}

def date8(v):
    s=re.sub(r'[/.-]','',str(v).strip())
    if len(s)==7: s=str(int(s[:3])+1911)+s[3:]
    return dt.datetime.strptime(s,'%Y%m%d').date().isoformat()
SETS="""TaiwanStockPrice TaiwanStockPriceAdj TaiwanStockMarketValue
TaiwanStockInstitutionalInvestorsBuySellWide TaiwanStockMarginPurchaseShortSale
TaiwanStockDayTrading TaiwanStockShareholding TaiwanStockPER""".split()

ENC=urllib.parse.urlencode
HOSTS={'www.twse.com.tw','www.tpex.org.tw','www.taifex.com.tw','mopsov.twse.com.tw',
       'openapi.tdcc.com.tw','openapi.taifex.com.tw','mopsfin.twse.com.tw','ws.ndc.gov.tw','api.finmindtrade.com'}
CUES={'prices_indices':'收盤','prices':'收盤','indices':'指數','institutional':'買賣超','margin':'融資',
      'lending':'借券','foreign_holdings':'持有股數|持股比率','marketcap':'市值','valuation':'本益比'}
def jobs(day):
    date=dt.date.fromisoformat(day)
    for s,defs in DAILY.items():
        for k,_,_ in defs:yield s,k,day
    for k in ('fut','opt'):yield 'TAIFEX',k,day
    for k in ('sii','otc'):yield 'MOPS',k,str(date.replace(day=1)-dt.timedelta(days=1))[:7]
    yield 'TDCC','distribution',day
    yield 'NDC','business',day
    for k in SETS:yield BACK,k,day
    yield FREE,'price_2330',day

def route(s,k,d,scope=''):
    from .catalog import request,REPORT
    if ((s in EVENTS and k in dict(EVENTS[s])) or (s=='MOPS' and k in REPORT)
        or (s==BACK and k not in SETS) or (s in ('TDCC','TAIFEX') and k.startswith(('api_','form_','annual_','tick_')))):
        return request(s,k,d,scope)
    if s=='TPEx' and scope in ('EW','EW_EX_FIXED'):
        check((k,scope) in [('prices','EW_EX_FIXED'),('institutional','EW')],'UNEXPECTED_SCOPE')
        date=d.replace('-','/')
        path,args=('insti/dailyTrade',dict(type='Daily',sect='EW')) if k=='institutional' else ('afterTrading/otc',dict(type='EW'))
        return 'https://www.tpex.org.tw/www/zh-tw/'+path+'?'+ENC(dict(date=date,response='json',**args)),None
    check(not scope or (s=='MOPS' and k in ('sii','otc') and scope=='1'),'UNEXPECTED_SCOPE')
    slash=d.replace('-','/')
    if s in DAILY:
        _,path,args=next(t for t in DAILY[s] if t[0]==k)
        root='https://www.twse.com.tw/' if s=='TWSE' else 'https://www.tpex.org.tw/www/zh-tw/'
        return root+path+'?'+ENC(dict(date=d.replace('-','') if s=='TWSE' else slash,response='json',**args)),None
    if s=='TAIFEX' and k in ('fut','opt'):
        return 'https://www.taifex.com.tw/cht/3/'+k+'DataDown',ENC(dict(down_type='1',queryStartDate=slash,queryEndDate=slash,commodity_id='all',commodity_id2='')).encode()
    if s=='MOPS' and k in ('sii','otc'):
        y,m=map(int,d.split('-'))
        return f'https://mopsov.twse.com.tw/nas/t21/{k}/t21sc03_{y-1911}_{m}_{scope or 0}.html',None
    if s=='TDCC' and k=='distribution':return 'https://openapi.tdcc.com.tw/v1/opendata/1-5',None
    if s=='NDC' and k=='business':return ndc.ZIP_URL,None
    check((s==BACK and k in SETS) or (s==FREE and re.fullmatch('price_[0-9]{4,6}',k)),'BAD_SOURCE')
    args=dict(dataset=k if s==BACK else SETS[0],start_date=d,end_date=d)
    if s==FREE:args.update(data_id=k[6:])
    return 'https://api.finmindtrade.com/api/v4/data?'+ENC(args),None

def fetch(s,k,d,scope=""):
    url,data=route(s,k,d,scope)
    u=urllib.parse.urlsplit(url)
    check(u.scheme=='https' and u.netloc in HOSTS,'BAD_HOST')
    h={'User-Agent':'Mozilla/5.0 (compatible; BronzeDaily/1.0)','Accept-Encoding':'identity'}
    if u.netloc=="mopsfin.twse.com.tw":h["Referer"]="https://mopsfin.twse.com.tw/"
    if data:h['Content-Type']='application/x-www-form-urlencoded'
    if s in (FREE,BACK):
        check(u.netloc=='api.finmindtrade.com' and credentials(s),'TOKEN_MISSING')
        h['Authorization']='Bearer '+credentials(s)
    c=http.client.HTTPSConnection(u.netloc,timeout=40)
    try:
        c.request('POST' if data else 'GET',u.path+('?' + u.query if u.query else ''),body=data,headers=h)
        r=c.getresponse()
        check(r.status==200,'HTTP_'+str(r.status))
        b=r.read(100000001)
        check(0<len(b)<=100000000,'SIZE')
        if s in (BACK,FREE):
            check(credentials(s).encode() not in b,'UNSAFE_RESPONSE')
            j=json.loads(b);check(j.get('status')==200,'FM_'+str(j.get('status')) if type(j.get('status'))==int else 'FM_API')
        return b
    finally:c.close()

def decode(b):
    for enc in ('utf-8-sig','cp950','big5hkscs'):
        try:return b.decode(enc)
        except UnicodeDecodeError:pass
    raise ValueError('ENCODING')

def market(b,k,d):
    j=json.loads(b)
    check(j.get('stat') in (None,'ok','OK'),'NO_DATA_OR_CLOSED')
    for t in j.get('tables') or [j]:
        if not isinstance(t,dict):continue
        h=t.get('fields') or []
        groups=t.get('groups') or []
        group_names=' '.join(str(g.get('title','')) for g in groups if isinstance(g,dict))
        signature=' '.join(map(str,h))
        if k in ('margin','lending'):
            if not re.search(CUES[k],signature+' '+group_names+' '+str(t.get('title',''))):continue
            if not re.search('代號|代碼',signature) or '餘額' not in signature:continue
            if groups:check(sum(int(g['span']) for g in groups)==len(h),'COLUMN_GROUPS')
        elif not re.search(CUES[k],signature):continue
        rows=t.get('data') or []
        if len(rows)<(100 if k in ('prices_indices','prices','institutional') else 1):continue
        check(all(isinstance(r,list) and len(r)==len(h) for r in rows),'WIDTH')
        v=t.get('date') or j.get('date')
        if v:check(date8(v)==d,'DATE')
        else:
            a=dt.date.fromisoformat(d)
            title=str(t.get('title',''))+str(j.get('title',''))
            check(any(re.search(fr'{y}[年/.-]0?{a.month}[月/.-]0?{a.day}(?!\d)',title) for y in (a.year,a.year-1911)),'NO_DATE_PROOF')
        return dict(period=d,rows=len(rows),fields=h)
    raise ValueError('SCHEMA_OR_UNPUBLISHED')

def validate(s,k,d,b,scope=''):
    from .catalog import validate_extra,REPORT
    if ((s in EVENTS and k in dict(EVENTS[s])) or (s=='MOPS' and k in REPORT)
        or (s==BACK and k not in SETS) or (s in ('TDCC','TAIFEX') and k.startswith(('api_','form_','annual_','tick_')))):
        return validate_extra(s,k,d,scope,b)
    if s in DAILY:return market(b,k,d)
    if s=='TAIFEX':
        rows=[r for r in csv.reader(io.StringIO(decode(b))) if any(r)]
        check(len(rows)>2 and '日期' in rows[0][0] and '契約' in ''.join(rows[0]) and all(len(r)>=8 and date8(r[0])==d for r in rows[1:]),'CSV_DATE_SCHEMA')
        check(('履約價' in ''.join(rows[0]))==(k=='opt'),'CONTRACT')
        return dict(period=d,rows=len(rows)-1,fields=rows[0])
    if s=='MOPS':
        from .revenue import monthly
        return monthly(k,d,decode(b),scope)
    if s=='TDCC':
        a=json.loads(b);check(isinstance(a,list) and len(a)>100,'TDCC_SCOPE')
        for r in a:
            if '\ufeff資料日期' in r:
                check('資料日期' not in r,'DUPLICATE_DATE_HEADER')
                r['資料日期']=r.pop('\ufeff資料日期')
            r['證券代號']=r['證券代號'].strip()
        dates={date8(r['資料日期']) for r in a}
        check(len(dates)==1 and max(dates)<=d,'TDCC_DATES')
        ok=all(r['證券代號'].strip() and str(r['持股分級']).strip() and all(str(r[c]).replace(',','').isdigit() for c in ('人數','股數')) for r in a)
        check(ok,'TDCC_SCHEMA')
        check(len({(r['證券代號'],r['持股分級']) for r in a})==len(a),'DUPLICATE')
        period=max(dates)
        check((dt.date.fromisoformat(d)-dt.date.fromisoformat(period)).days<=12,'STALE_SNAPSHOT')
        codes={}
        for r in a:
            g=int(r['持股分級'])
            values=codes.setdefault(r['證券代號'],{})
            check(g not in values,'DUPLICATE_LEVEL')
            values[g]=tuple(int(str(r[c]).replace(',','')) for c in ('人數','股數'))
        for v in codes.values():
            check(set(v)==set(range(1,18)),'INCOMPLETE_LEVELS')
            check(sum(v[i][0] for i in range(1,16))==v[17][0],'TDCC_PEOPLE')
            check(sum(v[i][1] for i in range(1,16))-v[16][1]==v[17][1],'TDCC_SHARES')
        return dict(period=period,rows=len(a),securities=len(codes),
                    adjustment_rows=sum(bool(x[16][1]) for x in codes.values()))
    if s=='NDC':
        a=ndc.availability(ndc.parse_bundle(b))
        latest=max(x['last'] for x in a['series'] if x['last'])
        first=dt.date.fromisoformat(latest+'-01')
        end=first.replace(day=calendar.monthrange(first.year,first.month)[1])
        age=(dt.date.fromisoformat(d)-end).days
        check(0<=age<=75,'STALE_SNAPSHOT')
        return dict(period=latest,rows=len(a['series']),series=a['series'])
    j=json.loads(b);check(j['status']==200,'FM_API');a=j['data']
    check(a and all(r['date']==d and r['stock_id'] and (k not in SETS[:2] and s!=FREE or 'close' in r) for r in a),'FM_SCOPE')
    codes={str(r['stock_id']) for r in a}
    check(len(codes)==len(a),'DUPLICATE')
    if s==BACK:check(len(codes)>=100,'BACKER_SCOPE')
    else:check(s==FREE and codes=={k[6:]},'CODE')
    return dict(period=d,rows=len(a),fields=sorted(a[0]))
