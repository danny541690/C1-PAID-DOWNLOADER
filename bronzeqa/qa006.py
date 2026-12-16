"""JARVIS QA006. Pinned, offline-replayable assessment, never a conversion or promotion."""
from collections import Counter,defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
import csv,gzip,io,json,os,re,sys
from . import history,qa005 as old
from .inventory import inventory,need,pinned,private,sha,encode,LANES,Stop
from .engine import assess_one
from .storage import one,descend,PREV,unbox,archive,bind_inputs
from .qa005 import verified,strict,unzip,rows,lines,table,pack
from .readiness import USES
BASE='4714ab43b794cf7b357f788cc9f38adf05c79d8a'
C='1ff26a9b209ff89e12642dc3ca464d8b0a7d694d8ac901f95a80d5334bd4c08b'
PROJECT_HASH='e0cde547c2783ff1584d5944348cb61cee87bc9ab55d33f13de12dc85738eafc'
FM='FinMind_Backer'
S='TaiwanStock'
REV=S+'MonthRevenue'
PRICE=S+'Price'
FILINGS={S+t for t in ['FinancialStatements','CashFlowsStatement','BalanceSheet']}
# Within-payload candidate keys only. Market and issuer lifetime must be bound separately.
KEYS={}
def spec(group,cols,names):
    for name in names.split():
        key=S+name[2:] if name.startswith('S.') else name
        need(key not in KEYS,'registry_duplicate')
        KEYS[key]=group,cols.split()
spec('macro','date','CnnFearGreedIndex TaiwanTotalExchangeMarginMaintenance')
spec('macro','date name','CrudeOilPrices GovernmentBondsYield')
spec('event','date country','InterestRate')
spec('monthly_vintage','date','TaiwanBusinessIndicator')
spec('fx','date currency','TaiwanExchangeRate')
spec('daily','date stock_id','''TaiwanAssetSwapFixedIncomeDaily TaiwanAssetSwapOptionDaily TaiwanDailyShortSaleBalances
 S.10Year S.DayTrading S.DayTradingBorrowingFeeRate S.InstitutionalInvestorsBuySellWide S.MarginPurchaseShortSale
 S.MarketValue S.PER S.Price S.PriceLimit S.Shareholding S.TotalReturnIndex''')
spec('adjusted','date stock_id','S.PriceAdj')
spec('session','date stock_id market','S.AfterHoursFixedPriceTrading')
spec('snapshot','code type','TaiwanFutOptDailyInfo')
spec('derivatives','date futures_id contract_date trading_session','TaiwanFuturesDaily TaiwanFuturesSpreadTrading')
spec('derivatives','date option_id contract_date strike_price call_put trading_session','TaiwanOptionDaily')
for side,ident in [('Futures','futures_id'),('Option','option_id')]:
    prefix='Taiwan'+side
    spec('dealer','date dealer_code '+ident+' is_after_hour',prefix+'DealerTradingVolumeDaily')
    spec('settlement','date '+ident+' contract_month',prefix+'FinalSettlementPrice')
    spec('institutional','date '+ident+' institutional_investors'+(' call_put' if side=='Option' else ''),
         prefix+'InstitutionalInvestors '+prefix+'InstitutionalInvestorsAfterHours')
    spec('positions','date '+ident+' contract_type'+(' put_call' if side=='Option' else ''),prefix+'OpenInterestLargeTraders')
spec('snapshot','securities_trader_id','TaiwanSecuritiesTraderInfo')
spec('snapshot','stock_id type category','S.ActiveETFInfo')
spec('filing','date stock_id type','S.BalanceSheet S.CashFlowsStatement S.FinancialStatements')
spec('event','date stock_id','S.CapitalReductionReferencePrice S.Delisting S.Dividend S.DividendResult S.ParValueChange S.SplitPrice')
spec('interval','date stock_id end_date reason','S.DayTradingSuspension S.MarginShortSaleSuspension')
spec('interval','date stock_id disposition_cnt period_start period_end','S.DispositionSecuritiesPeriod')
spec('interval','date stock_id suspension_time','S.Suspended')
spec('bond','date cb_id transaction_type','S.ConvertibleBondDaily')
spec('bond','date cb_id','S.ConvertibleBondDailyOverview S.ConvertibleBondInstitutionalInvestors')
spec('snapshot','cb_id','S.ConvertibleBondInfo')
spec('monthly','date cb_id','S.ConvertibleBondMonthlyAnalysis')
spec('event','date cb_id','S.ConvertibleBondPutProvision')
spec('weekly','date stock_id HoldingSharesLevel','S.HoldingSharesPer')
spec('snapshot','stock_id industry sub_industry','S.IndustryChain')
spec('snapshot','stock_id type industry_category','S.Info')
spec('daily','date stock_id name','S.InstitutionalInvestorsBuySell')
spec('daily','date type stock_id','S.MarketValueWeight')
spec('monthly','stock_id ymonth','S.MonthPrice')
spec('monthly_filing','date stock_id revenue_year revenue_month','S.MonthRevenue')
spec('multiple_per_key','date stock_id transaction_type','S.SecuritiesLending')
spec('daily','date name','S.TotalInstitutionalInvestors S.TotalMarginPurchaseShortSale')
spec('calendar','date','S.TradingDate')
spec('weekly','stock_id yweek','S.WeekPrice')
need(len(KEYS)==70,'registry_scope')
def pick(index):
    best={}
    for r in index.values():
        fm=r['source']==FM
        t=r['dataset'] if fm else r['source']
        n=int(r['stored_bytes']);mo=r['folder_period']
        if not t or n>8000000 or (not fm and n<=512):continue
        score=(n>250,mo.startswith('2025'),n>(5000 if fm else 12000),mo,-n)
        if t not in best or score>best[t][0]:best[t]=score,r
    need(set(best)==set(KEYS)|(set(LANES)-{FM}),'sample_scope')
    return {t:r for t,(_,r) in sorted(best.items())}
def valid_date(v):
    try:return isinstance(v,str) and date.fromisoformat(v).isoformat()==v
    except ValueError:return False
def number(v):return type(v) in (int,Decimal) and Decimal(v).is_finite()
def profile(t,meta,blob):
    with gzip.GzipFile(fileobj=io.BytesIO(blob))as f:b=f.read(64000001)
    need(len(b)<=64000000 and len(b)==int(meta['one_level_expanded_bytes']) and sha(b)==meta['expanded_sha256'],'expanded')
    j=strict(b)
    need(j['status']==200 and j['msg']=='success' and isinstance(j['data'],list),'bad_envelope')
    group,cols=KEYS[t]
    ds,mode,start,end=meta['relative_path'].split('/')[-1].split('__')[:4]
    need(ds==t and valid_date(start) and valid_date(end) and start<=end,'window')
    checks=Counter();keys=set();schemas=set();dates=set();fields=set()
    data=j['data']
    if not data:checks['empty']=1
    for r in data:
        need(isinstance(r,dict),'row_type')
        schemas.add(tuple(sorted(r)));fields.update(r)
        key=tuple(r.get(k) for k in cols)
        if any(v is None or (isinstance(v,str) and not v.strip()) for v in key):
            checks['incomplete_key']+=1
        elif key in keys:checks['repeat_key']+=1
        else:keys.add(key)
        if 'date' in cols or 'date' in r:
            d=r.get('date')
            if not valid_date(d):checks['date_invalid']+=1
            else:
                dates.add(d)
                if mode!='SNAPSHOT' and not start<=d<=end:checks['outside_request']+=1
                if t==S+'TradingDate' and d>end:checks['future_calendar']+=1
        if t in (PRICE,PRICE+'Adj'):
            values=[r.get(n) for n in ('min','open','close','max')]
            qty=[r.get(n) for n in ('Trading_Volume','Trading_money','Trading_turnover')]
            if not all(number(v) and v>=0 for v in qty):checks['qty_check']+=1
            if not all(number(v) for v in values):checks['price_missing']+=1
            else:
                low,o,c,hi=values
                if c<=0:checks['no_positive_close']+=1
                if not low<=min(o,c)<=max(o,c)<=hi:checks['ohlc_order']+=1
        if t==REV:
            if not r.get('create_time'):checks['vendor_time_blank']+=1
            if not (type(r.get('revenue_month'))==int and 1<=r['revenue_month']<=12 and
                    type(r.get('revenue_year'))==int and number(r.get('revenue'))):checks['revenue_invalid']+=1
        if t in FILINGS and not number(r.get('value')):checks['value_invalid']+=1
        if t==S+'InstitutionalInvestorsBuySell' and not all(number(r.get(n)) and r[n]>=0 for n in ('buy','sell')):checks['flow_check']+=1
    if len(schemas)>1:checks['multiple_layouts']=len(schemas)
    return dict(family=group,candidate_key='|'.join(cols),mode=mode,start=start,end=end,records=len(data),
        observed_dates=len(dates),first=min(dates,default=''),last=max(dates,default=''),distinct_keys=len(keys),
        diagnostics=json.dumps(checks,sort_keys=True),layouts=len(schemas),fields='|'.join(sorted(fields)),
        disposition='REVIEW' if checks else 'SAMPLE_ONLY',raw='HOLD')
def dual(key,days,raw,js):
    """Strictly limited to paired historical TWSE reports without an average footer."""
    market,mo,code=key.split('_')
    j=strict(js)
    a=list(csv.reader(io.StringIO(raw.decode('cp950'),newline=''),strict=True))
    need(market=='TWSE' and re.fullmatch('[0-9]{4}',code) and j['stat']=='OK' and
         j['date']==mo.replace('-','')+'01' and j['fields']==['日期','收盤價'] and
         a[0]==[j['title']] and a[1]==j['fields']+[''],'paired_identity')
    m=re.fullmatch(r'(\d{2,3})年(\d{1,2})月\s+(\d{4})\s+.+?\s+日收盤價及月平均收盤價',j['title'])
    need(m and f'{int(m[1])+1911}-{int(m[2]):02}'==mo and m[3]==code,'paired_title')
    vals=j['data'];got={}
    need(type(vals)==list and 1<=len(vals)<=31 and a[2+len(vals):]==[['說明:'],
      ['以上成交資料採市場交易時間之資料計算。'],['權證證券代號可重複使用，權證顯示之名稱係目前存續權證之簡稱。'],[]],'paired_footer')
    for i,r in enumerate(vals,2):
        need(isinstance(r,list) and len(r)==2 and all(type(v)==str for v in r) and a[i]==r+[''],'paired_row')
        d=history._day(r[0],mo)
        need(d not in got and re.fullmatch(r'\d+\.\d{2}',r[1]),'paired_number')
        got[d]=Decimal(r[1])
    need(list(got)==sorted(got) and len(days)==len(set(days)) and days and set(days)<=got.keys(),'paired_dates')
    # This adapter cannot promote a positive observation or infer a suspension.
    need(all(got[d]==0 for d in days),'new_price_needs_review')
    return len(got)
def reconcile_history(z,out):
    move={};report=[]
    for k,days,checksum in strict(z.read('width_targets.json')):
        left='responses_'+k
        raw=verified(z.read(left+'.csv'),checksum);js=z.read(left+'.json')
        n=dual(k,days,raw,js)
        need(k not in move,'duplicate_target')
        move[k]=set(days)
        report.append(dict(key=k,report_days=n,target_days=len(days),zero_close=len(days),
           csv_sha256=sha(raw),json_sha256=sha(js),finding='ZERO_CLOSE_NOT_SUSPENSION_PROOF',raw='HOLD'))
    pending=list(rows(z,'pending_history.csv'));seen=set();counts=Counter();by_ticket=defaultdict(set)
    for r in pending:
        k,d=r['key'],r['date']
        need((k,d) not in seen and r['raw']=='HOLD','pending_collision')
        seen.add((k,d));by_ticket[r['ticket']].add(d)
        r['qa006_reason']=r['reason']
        if r['reason']=='RECHECK_WIDTH':
            move[k].remove(d);r['qa006_reason']='NO_POSITIVE_CLOSE'
        counts[r['qa006_reason']]+=1
    need(len(move)==8 and not any(move.values()) and sum(r['target_days']for r in report)==163 and
         counts=={'NO_POSITIVE_CLOSE':2841,'NO_ROW':1219},'pending_unbalanced')
    out['width_review.csv']=table(report)
    out['history_4060.csv']=table(pending)
    return set(move),counts,by_ticket

FIELDS=('open','high','low','close','volume','amount','trades')
NATIVE=('open','max','min','close','Trading_Volume','Trading_money','Trading_turnover')
def equity(fetch,out):
    totals=[];exceptions=[];linked={};only=Counter()
    for name,(h,years) in old.ROWS.items():
        z=unzip(verified(fetch(name),h))
        for y in years:
            stats=Counter();seen=set();nonpos=Counter()
            for n,r in enumerate(rows(z,f'results/{y}/rows.csv.gz'),2):
                d,m,s=r['date'],r['market'],r['stock_id']
                k=d,m,s
                if d in ('2025-12-04','2025-12-05'):
                    need((d,s) not in linked,'ambiguous_probe')
                    linked[d,s]=r
                if r['tier']!='P':
                    nonpos[r['tier']]+=1
                    continue
                need(d[:4]==str(y) and m in ('TWSE','TPEx') and s and k not in seen and r['official_ref'] and
                     Decimal(r['official_close'])>0,'price_scope')
                seen.add(k);stats['positive']+=1
                if not r['fm_close'] and not r['fm_ref']:stats['official_only']+=1
                else:
                    need(r['fm_ref'] and Decimal(r['fm_close'])==Decimal(r['official_close']),'close_disagreement')
                    stats['matched_close']+=1
                flags=r['field_status']
                need(len(flags)==7,'flags')
                if flags=='BBBBBBB':
                    need(all(Decimal(r['fm_'+f])==Decimal(r['official_'+f]) for f in FIELDS),'field_disagreement')
                    stats['seven_equal']+=1
                if 'X' in flags:stats['rows_with_x']+=1
                for f,c in zip(FIELDS,flags):
                    if c!='X':continue
                    diff=Decimal(r['fm_'+f])-Decimal(r['official_'+f])
                    need(diff!=0,'false_conflict')
                    only[f]+=1
                    exceptions.append(dict(date=d,market=m,stock_id=s,field=f,fm_minus_official=str(diff),
                         unit=r['precision'],archive=name,line=n,action='CHECK_UNIT_AND_ROUNDING',raw='HOLD'))
            totals.append(dict(year=y,positive=stats['positive'],same_close=stats['matched_close'],
                official_only=stats['official_only'],seven_equal=stats['seven_equal'],conflicts=stats['rows_with_x'],
                other_tiers=json.dumps(nonpos,sort_keys=True),raw='HOLD'))
    oldyears={int(r['year']):r for r in rows(out['z5'],'six_years.csv')}
    for t in totals:
        r=oldyears[t['year']]
        need(all(t[k]==int(r[f]) for k,f in zip(('positive','same_close','official_only','seven_equal','conflicts'),
              ('positive','match','official_only','seven_same','nonclose_conflict_rows'))),'years_drift')
    need(len(totals)==6 and only=={'amount':107,'volume':3},'conflicts')
    out['field_conflicts.csv']=table(exceptions);out['six_years.csv']=table(totals)
    return linked,totals
def cross(t,b,linked):
    data=strict(gzip.decompress(b))['data']
    d=data[0]['date'];scope={s:r for (day,s),r in linked.items() if day==d}
    need(scope,'empty_scope')
    seen=set();cnt=Counter()
    for row in data:
        s=row['stock_id']
        need(s not in seen and row['date']==d,'duplicate_entity')
        seen.add(s)
        inside=s in scope
        key='linked' if inside else 'unlinked'
        cnt[key]+=1
        if not row['min']<=min(row['open'],row['close'])<=max(row['open'],row['close'])<=row['max']:
            cnt[key+'_range']+=1
        if row['close']<=0:
            cnt[key+'_nonpositive']+=1
            if row['Trading_Volume']>0:cnt[key+'_activity_no_close']+=1
        if inside and t==PRICE:
            rr=scope[s]
            if rr['tier']=='P':
                ok=all(Decimal(rr['official_'+f])==row[n] for f,n in zip(FIELDS,NATIVE))
                cnt['seven_equal' if ok else 'seven_review']+=1
            else:cnt['other_tier']+=1
    return dict(dataset=t,date=d,scope=len(scope),missing=len(scope.keys()-seen),
       basis='UNADJUSTED_7' if t==PRICE else 'ID_ONLY_NEVER_MERGE_ADJUSTED',**cnt)
def carry(z4,z5,out,move,pending,expected):
    ids=set(); old_counts=Counter(); new_counts=Counter(); issues=Counter()
    kinds=Counter(); contracts=Counter(); assigned=set()
    def iterator():
        for x,r in __import__('itertools').zip_longest(lines(z4,'next_round.jsonl.gz'),lines(z5,'next_round.jsonl.gz')):
            need(x and r and all(x[k]==r[k] for k in ['key','ticket','kind','attempts','batch']) and
                x['reason']==r['prior_reason'] and r['origin']==old.B and
                r['raw_authorized'] is False and x['raw_authorized'] is False and r['ticket'] not in ids,'ticket_drift')
            ids.add(r['ticket']);k=r['key'];a=r['action'];old_counts[a]+=1;kinds[r['kind']]+=1
            if r['kind']=='file':
                need(expected.pop(k)==(x['source'],x['sha256']),'file_link')
                issues[x['source'],a,'|'.join(x['issues']) or x['reason']]+=1
                if a=='DATASET_CONTRACT':
                    need(x['dataset'] in KEYS and x['issues']==['FINMIND_DATASET_SEMANTICS_UNVERIFIED'],'contract_ticket')
                    contracts[x['dataset']]+=1
            if r['kind']=='history':
                need(set(x['pending_dates'])==pending.pop(r['ticket'],set()),'history_ticket')
            if a=='WIDTH_REFETCH':
                need(k in move and r['kind']=='history' and k not in assigned,'unknown_width')
                assigned.add(k);a='PROVE_IDENTITY_AND_ZERO_CLOSE'
            r['previous_action']=r['action'];r['action']=a;r['qa005_sha256']=C
            r['outcome']='CARRY_HOLD';new_counts[a]+=1
            yield r
    out['next_round.jsonl.gz']=pack(iterator())
    need(len(ids)==149351 and not pending and assigned==move and not expected and
         old_counts==strict(z5.read('summary.json'))['actions'] and
         new_counts['HOLD_NO_RESEND']==1 and new_counts['PROVE_IDENTITY_AND_ZERO_CLOSE']==8,'carry_balance')
    out['file_issues.csv']=table([dict(source=s,action=a,combination=i,files=n)for (s,a,i),n in issues.most_common()])
    return kinds,new_counts,contracts
def catalogue(z3,z4,z5,index,sel,out):
    counters=defaultdict(Counter);per_dataset=Counter()
    repairs={r['key']:r['replacement_sha256']for r in lines(z4,'verified_replacements.jsonl.gz')}
    need(len(repairs)==148 and repairs=={r['key']:r['replacement_sha256'] for r in lines(z5,'prior148.jsonl.gz')},'repair_link')
    aliases={r['file'] for r in rows(z5,'zip49.csv')}
    need(len(aliases)==49 and not aliases&repairs.keys(),'alias_scope')
    chosen={r['file_id']:r for r in sel.values()};expected={}
    for x in lines(z3,'file_gate.jsonl.gz'):
        k=x['file_id'];m=index.pop(k);s=x['source'];st=x['status']
        need(x['scope']=='frozen' and x['conversion_authorized'] is False and
             s==m['source'] and x['stored_sha256']==m['stored_sha256'],'file_binding')
        counters[s][st]+=1
        if s==FM:per_dataset[x['dataset']]+=1
        if k in chosen:
            need(x['observed_sha256']==m['stored_sha256'] and x['destination'] and
                 (s!=FM or x['dataset']==m['dataset']),'sample_binding')
            m.update(destination=x['destination'],prior=st,prior_issues=x['issues'])
        if st=='ERROR':
            if k in repairs:
                repairs.pop(k);counters[s]['isolated']+=1;continue
            aliases.remove(k);counters[s]['adapter']+=1
        if st!='PASS':expected[k]=(s,m['stored_sha256'])
    need(not index and not repairs and not aliases and len(expected)==141902 and len(chosen)==76,'catalogue_scope')
    result=[dict(source=s,files=sum(counters[s][k]for k in ('PASS','REVIEW','ERROR','HOLD')),
        **{k:counters[s][k]for k in ('PASS','REVIEW','ERROR','HOLD','isolated','adapter')},raw='HOLD')for s in LANES]
    out['sources.csv']=table(result)
    return result,expected,per_dataset
def recheck(z5,sample,linked,sel,out):
    from .market import exchange,_canon
    dates=('2025-12-04','2025-12-05')
    refs=[r for r in rows(z5,'coverage_links.csv.gz')if r['date'] in dates]
    need(len(refs)==8 and len({r['outer'] for r in refs})==5 and
         len({r['outer']for r in refs}&{r['stored_sha256']for r in sel.values()})==1,'trace_scope')
    cache={};counts=[];bydate={};evidence=[]
    for r in refs:
        h=r['outer'];day=r['date'];market=r['market']
        if h not in cache:
            cache[h]=verified(sample(dict(destination=r['destination'],stored_sha256=h)),h)
        b=cache[h]
        if r['source']=='FinMind':
            raw=verified(gzip.decompress(b),r['member_sha'])
            if day not in bydate:
                obs=strict(raw)
                need(obs['status']==200 and len(obs['data']) and all(x['date']==day for x in obs['data']),'vendor_date')
                bydate[day]={x['stock_id']:x for x in obs['data']}
                need(len(bydate[day])==len(obs['data']),'vendor_dup')
    for r in refs:
        if r['source']=='FinMind':continue
        market=r['market'];d=r['date'];h=r['outer']
        need(r['source']==market,'bad_lane')
        z=unzip(cache[h]);member=r['capture'].split(':',1)[1]
        need(z.namelist().count(member)==1,'bad_member')
        raw=verified(z.read(member),r['member_sha'])
        scope={s:x for (day,s),x in linked.items()if day==d and x['market']==market}
        stats=Counter();seen=set()
        for day,_,s,_,values in exchange(raw,market):
            need(day==d,'day_drift')
            if s not in scope:continue
            need(s not in seen and len(values)==7,'official_dup')
            seen.add(s);x=scope[s]
            need(x['official_ref']==r['capture'] and s in bydate[d],'trace_key')
            v=bydate[d][s]
            if x['tier']=='P':
                need(all(Decimal(_canon(val))==Decimal(x['official_'+f])==v[col]
                       for f,col,val in zip(FIELDS,NATIVE,values)),'recheck_mismatch')
                stats['same7']+=1
            else:
                stats['other']+=1
                if not x['official_close'] and v['close']<=0:stats['no_close']+=1
                if v['Trading_Volume']>0:stats['with_volume']+=1
                if all(_canon(val) and Decimal(_canon(val))==v[col]for col,val in zip(NATIVE[4:],values[4:])):stats['same_activity']+=1
        need(seen==scope.keys() and len(seen)>0,'day_scope')
        counts.append(dict(date=d,market=market,keys=len(seen),same7=stats['same7'],other=stats['other'],
                  no_close=stats['no_close'],volume_positive_other=stats['with_volume'],same_activity_other=stats['same_activity'],raw='HOLD'))
        if market=='TPEx' and d==dates[0]:
            base=sel[market];oldzip=unzip(verified(sample(base),base['stored_sha256']))
            prior=strict(oldzip.read('unit_manifest.json'))['receipts'];new=strict(z.read('manifest.json'))['receipts']
            for cat in ['prices','institutional']:
                a,=[i for i in prior if i['dataset']==cat and i['date']==d]
                f,=[i for i in new if i['dataset']==cat and i['date']==d]
                need(a['source']==f['source']==market and not a.get('file') and f['state']=='CAPTURED_DATE_STRUCTURE'
                     and z.namelist().count(f['file'])==1,'supplement_identity')
                extra=verified(z.read(f['file']),f['sha256'])
                if cat=='institutional':
                    tab=strict(extra)['tables'][0]
                    need(tab['title']=='三大法人買賣明細資訊' and tab['date']=='114/12/04' and
                         tab['fields']==['代號','名稱']+['買進股數','賣出股數','買賣超股數']*7+['三大法人買賣超股數合計']
                         and len(tab['data'])==tab['totalCount']==4859,'flow_layout')
                    for row in tab['data']:
                        v=[int(i.replace(',',''))for i in row[2:]]
                        need(len(v)==22 and all(v[i]-v[i+1]==v[i+2] for i in range(0,21,3)),'net_arithmetic')
                    test='4859x7_BUY_MINUS_SELL_ONLY'
                else:
                    need(f['file']==member and extra==raw,'price_trace')
                    test='LINKED_PRICES'
                evidence.append(dict(date=d,dataset=cat,old_state=a['state'],old_package=base['stored_sha256'],
                    recovery_package=h,member_sha=f['sha256'],check=test,action='REUSE_EVIDENCE_NO_RESEND',raw='HOLD'))
    need(len(counts)==4 and len(evidence)==2,'recheck_scope')
    out['recovery_trace.csv']=table(evidence);out['two_days.csv']=table(counts);out['trace_links.csv']=table(refs)
    return counts

def evaluate(a,b,c,manifest,cp,state,fetch,sample):
    for inp,h in [(a,old.A),(b,old.B),(c,C)]:unbox(verified(inp,h))
    pinned(encode(cp),'checkpoint');pinned(encode(state),'state')
    z3,z4,z5=map(unzip,(a,b,c))
    need(strict(z5.read('receipt.json'))['commit']==BASE,'wrong_parent')
    out={'z5':z5}
    index=inventory(manifest,state,cp);sel=pick(index)
    src,expected,per=catalogue(z3,z4,z5,index,sel,out)
    move,counts,pending=reconcile_history(z5,out)
    kinds,actions,contracts=carry(z4,z5,out,move,pending,expected)
    linked,tot=equity(fetch,out);del out['z5']
    two=recheck(z5,sample,linked,sel,out)
    profiles=[];official=[];compare=[];exceptions=[];bindings=[]
    for t,r in sel.items():
        blob=verified(sample(r),r['stored_sha256'])
        need(len(blob)==int(r['stored_bytes']),'sample_length')
        bindings.append(dict(dataset=t,file_id=r['file_id'],destination=r['destination'],sha256=sha(blob),
            bytes=len(blob),archive=r['relative_path'],original_status=r['prior'],issues=r['prior_issues']))
        if r['source']==FM:
            p=profile(t,r,blob)
            profiles.append(dict(dataset=t,all_files=per[t],contract_only=contracts[t],prior=r['prior'],sha256=sha(blob),**p))
            if t in (PRICE,PRICE+'Adj'):
                compare.append(cross(t,blob,linked))
                if t==PRICE:
                    for row in strict(gzip.decompress(blob))['data']:
                        x=linked.get((row['date'],row['stock_id']))
                        if x and x['tier']!='P':
                            same=all(x['official_'+f] and Decimal(x['official_'+f])==row[n] for f,n in zip(FIELDS[4:],NATIVE[4:]))
                            exceptions.append(dict(date=x['date'],market=x['market'],stock_id=x['stock_id'],tier=x['tier'],
                                flags=x['flags'],volume_positive=row['Trading_Volume']>0,activity_fields_equal=same,
                                official_close_blank=not x['official_close'],action='CHECK_TRADE_SCOPE',raw='HOLD'))
        else:
            v,_=assess_one(dict(r,pre=[]),blob,'',t in ('TWSE','TPEx'))
            official.append(dict(source=t,month=r['folder_period'],sha256=sha(blob),previous=r['prior'],scan=v['status'],
                records=v['records'],members=v['members'],formats=json.dumps(v['formats'],sort_keys=True),
                issues='|'.join(v['issues']),same_result=v['status']==r['prior'] and v['issues']==r['prior_issues'],raw='HOLD'))
    need(sum(per.values())==128901 and set(per)==set(KEYS) and sum(contracts.values())==114308,'dataset_totals')
    need(len(compare)==2 and len(exceptions)==30 and len(profiles)==70 and len(official)==6,'pilot_drift')
    out['bindings.json']=encode(bindings);out['contracts70.csv']=table(profiles)
    out['official6.csv']=table(official);out['price_links.json']=encode(compare);out['check30.csv']=table(exceptions)
    out['gate_by_use.csv']=table([dict(use=u,official='|'.join(officials),supplement='|'.join(fm),
          proofs_needed='|'.join(conditions),decision='HOLD',authorized=False)for u,(officials,fm,conditions) in USES.items()])
    info=dict(parent=BASE,qa003=old.A,qa004=old.B,qa005=C,frozen_files=205077,source_summary=src,queue=kinds,
       carry_actions=actions,history_unresolved=counts,history_width_reclassified=163,history_closed=0,
       six_years=tot,new_sample_files=len(sel)+4,two_day_trace=two,finmind_sample_rows=sum(x['records']for x in profiles),
       sample_review=sum(x['disposition']=='REVIEW'for x in profiles),price_compare=compare,
       official_replay_same=sum(x['same_result']for x in official),
       source_modified=False,paid_requests=0,full_content_complete=False,converted=False,release_authorized=False,raw_admission='HOLD')
    out['summary.json']=encode(info)
    return out,info

def confirm(blob,commit):
    rec=unbox(blob)
    need(rec['commit']==commit and rec['qa005']==C and rec['raw']=='HOLD','receipt_lineage')
    z=unzip(blob);s=strict(z.read('summary.json'))
    need(s['raw_admission']=='HOLD' and s['converted'] is False and s['release_authorized'] is False and
         s['parent']==BASE and s['qa005']==C and s['new_sample_files']==80 and sum(s['queue'].values())==149351,
         'receipt_outcome')
    need('next_round.jsonl.gz' in rec['attachment_sha256'] and 'two_days.csv' in rec['attachment_sha256'],'receipt_scope')
    return rec
def live():
    env=os.environ;commit=env['GITHUB_SHA']
    need(env.get('GITHUB_REF')=='refs/heads/codex/bronze-qa-006' and env.get('GITHUB_EVENT_NAME')=='workflow_dispatch'
      and env.get('QA_MODE')=='assessment-only' and env.get('GITHUB_REPOSITORY')==old.REPO
      and re.fullmatch('[a-f0-9]{40}',commit) and env.get('WORKFLOW_SHA')==commit,'dispatch')
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts/jarvis099_bronze_migration'))
    from drive import Drive
    from journal import locate
    d=Drive();cp,state,cf,sf,_,_=locate(d)
    pinned(encode(cp),'checkpoint');pinned(encode(state),'state')
    tasks,inputs=bind_inputs(d,cp)
    def guard():
        p=one(d,tasks,'FD-BRONZE-QA-006',True)
        need(sha(p.encode())==PROJECT_HASH and d.get(cf['id'])['sha256Checksum']==sha(encode(cp)) and
             d.get(sf['id'])['sha256Checksum']==sha(encode(state)),'drift')
        return p
    def private_read(fid):
        m=d.get(fid);need(private(m) and m.get('sha256Checksum'),'drive_policy')
        return verified(d.read(fid),m['sha256Checksum'])
    def read(folder,n):return private_read(one(d,folder,n))
    project=guard();name='QA006_RUN_'+commit+'.zip'
    if d.children(project,name):
        confirm(read(project,name),commit)
        print('QA006 prior receipt verified. RAW HOLD.');return
    au=descend(d,tasks,'FD-BRONZE-QA-003','audit-'+old.PRIOR)
    rep=descend(d,tasks,'FD-BRONZE-QA-004','repairs-'+old.BASE)
    prior=descend(d,tasks,'FD-BRONZE-QA-005')
    r2=one(d,tasks,PREV,True);sub=one(d,r2,'Round2_CrossSource_20261215_1953_TW',True)
    def fetch(n):return read(r2 if n.startswith('09_') else sub,n)
    def sample(r):
        h=r['stored_sha256']
        if h not in cache:cache[h]=verified(private_read(r['destination']),h)
        return cache[h]
    cache={}
    out,info=evaluate(read(au,'FINAL.zip'),read(rep,'HANDOVER-49713512418-1.zip'),
        read(prior,'QA005_RUN_'+BASE+'.zip'),inputs['manifest'],cp,state,fetch,sample)
    data=archive(dict(commit=commit,qa005=C,raw='HOLD',run=env['GITHUB_RUN_ID'],mode='assessment-only'),out)
    confirm(data,commit)
    need(guard()==project and not d.children(project,name),'duplicate')
    meta=d.create(project,name,data,'application/zip')
    need(meta['parents']==[project] and meta['name']==name and one(d,project,name)==meta['id'],'target')
    again=private_read(meta['id']);need(again==data,'readback');confirm(again,commit)
    print('QA006 assessment recorded privately. RAW HOLD. No conversions.')
if __name__=='__main__':
    try:live()
    except Exception as e:
        print('QA006 stopped safely:',str(e) if isinstance(e,Stop) and re.fullmatch('[A-Za-z0-9_]{1,64}',str(e)) else type(e).__name__)
        sys.exit(1)
