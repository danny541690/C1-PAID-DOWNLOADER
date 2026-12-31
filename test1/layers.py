"""Compact private candidate format. Row offsets are local to an immutable partition.
Bronze references include task and revision. RAW retains native positions + projected
values, not another copy of each original. No implied security or PIT equivalence.
"""
from collections import Counter
from decimal import Decimal, localcontext
from .jarvis import finance
from .jarvis.verify import require
from .catalog import digest, encode

FORMULAS = {'INTRADAY_RETURN':'CLOSE / OPEN - 1', 'NET_LOTS':'X01 - X02',
            'HOLDING_SHARE':'tier / sum(tiers 1..15)'}


def reference(group):
    return [{k:t[k] for k in ('task','revision','id','provider','dataset_hint','lane','parent','size',
                               'observed','used')} for t in group]


def shell(group):
    return dict(bronze=reference(group),raw=[],silver=[],gold=[],issues=[],notes=[],
                research='HOLD',pit_ready=False,financial_verified=False,raw_rows=0)


def isolate(group, reason, level='L2'):
    return dict(shell(group),status='QUARANTINE',issues=[reason],level=level)


def from_market(group, native):
    s=shell(group)
    s['raw_rows']=native['raw_rows']
    s['notes']=list(native.get('notes',[]))
    if native.get('unconverted_members'):
        s['notes'].append({'held_members':native['unconverted_members']})
    if native['status']!='VERIFIED' or not native.get('silver'):
        return dict(s,status='QUARANTINE',issues=[native.get('reason') or 'MISSING_CONTRACT'],level='L2')
    groups={}
    for r in native['silver']:
        day,key=r['day'],r['key']
        finance._date(day)
        locator=(r.get('member',''),r.get('table',0),r['row'],day,key)
        values=groups.setdefault(locator,{})
        require(r['metric'] not in values and Decimal(r['value']).is_finite()
                and key and r['unit'],'COLLISION_OR_NONFINITE')
        values[r['metric']]=[r['value'],r['unit']]
    for loc,values in groups.items():
        s['raw'].append(list(loc)+[values])
        s['silver'].append([len(s['raw'])-1,loc[3],loc[4],values])
    return s


def from_xq(group,bodies):
    s=shell(group)
    data,run=bodies
    bad=set()
    class ObserveOnly:
        def __iter__(self):
            yield next(finance._csv(run,finance.RUN_HEADER))[1][2]
        def __contains__(self,_):
            return False
    def issue(code,symbol,**detail):
        bad.add(symbol)
        s['issues'].append([code,symbol,detail])
    def take(line,row):
        s['raw'].append(['',0,line,row[1],finance._symbol(row[0]),row[2:]])
    # Validate every RUN declaration before allowing even one row through.
    for _ in finance._batch(data,run,ObserveOnly(),[],issue,take):
        raise ValueError('UNEXPECTED_XQ_SLICE')
    s['raw_rows']=len(s['raw'])
    units=['LOT','LOT','BRANCH','BRANCH','NATIVE_PRICE','RATIO','BRANCH','LOT','LOT',
           'LOT','LOT','BRANCH','BRANCH','NATIVE_AMOUNT','NATIVE_AMOUNT','NATIVE_AMOUNT','NATIVE_AMOUNT']
    s['xq_units']=units
    missing=Counter()
    for i,(_,_,_,day,symbol,raw) in enumerate(s['raw']):
        if symbol in bad:
            continue
        v=[]
        for j,x in enumerate(raw):
            metric='X%02d'%(j+1)
            value,reason=finance._number(x,metric)
            if reason:
                missing[metric+'/'+reason]+=1
            v.append(value)
        if any(x is not None for x in v):
            s['silver'].append([i,day,'XQ:'+symbol,v])
    if missing:
        s['notes'].append(dict(missing_or_invalid=dict(missing)))
    return s


def derive(s):
    """Only facts complete inside one source/partition can generate an indicator."""
    gold=[]
    buckets={}
    with localcontext() as ctx:
        ctx.prec=40
        for i,(_,day,key,v) in enumerate(s['silver']):
            if key.startswith('XQ:'):
                if v[0] is not None and v[1] is not None:
                    gold.append([[i],'NET_LOTS',format(Decimal(v[0])-Decimal(v[1]),'f'),'LOT'])
                continue
            if 'OPEN' in v and 'CLOSE' in v and key.startswith(('TSE:','OTC:')):
                o,unit=v['OPEN']
                c,u=v['CLOSE']
                if u==unit=='NATIVE_PER_SHARE' and Decimal(o)>0 and Decimal(c)>0:
                    gold.append([[i],'INTRADAY_RETURN',format(Decimal(c)/Decimal(o)-1,'.12f'),'RATIO'])
            if 'TDCC_HOLDING' in v and key.startswith('TDCC:'):
                _,sym,tier=key.split(':')
                b=buckets.setdefault((day,sym),{})
                require(int(tier) not in b,'DUPLICATE_TIER')
                b[int(tier)]=(i,Decimal(v['TDCC_HOLDING'][0]),v['TDCC_HOLDING'][1])
        for b in buckets.values():
            if set(b)!=set(range(1,16)) or len({x[2] for x in b.values()})!=1:
                continue
            total=sum(x[1] for x in b.values())
            if total<=0 or any(v[1]<0 for v in b.values()):
                continue
            for i,value,_ in b.values():
                gold.append([[i]+[x[0] for x in b.values() if x[0]!=i],
                             'HOLDING_SHARE',format(value/total,'.12f'),'RATIO'])
    return gold


def audit(group,s):
    """Read-back validator. Reconstruct raw↔silver↔gold edges and recompute formulas."""
    require(s['bronze']==reference(group) and s['pit_ready'] is False and s['financial_verified'] is False
            and s['research']=='HOLD', 'PARTITION_SCOPE')
    if s['status']=='QUARANTINE':
        require(s['issues'] and not s['silver'] and not s['gold'],'QUARANTINE_LEAK')
        return
    require(s['silver'] and s['status'] in ('CANDIDATE','PARTIAL_CANDIDATE'),'EMPTY_SILVER')
    unique=set()
    reverse={}
    for j,(i,day,key,v) in enumerate(s['silver']):
        require(type(i)==int and 0<=i<len(s['raw']) and i not in reverse,'RAW_REFERENCE')
        member,table,row,rday,rkey,original=s['raw'][i]
        require(day==rday and row>=1 and v, 'KEY_COLLISION')
        # XQ carries exactly one wide record per symbol and day.
        for metric in (('XQ17',) if len(group)==2 else v):
            require((day,key,metric) not in unique, 'DUPLICATE_FACT')
            unique.add((day,key,metric))
        reverse[i]=j
        if len(group)==2:
            require(key=='XQ:'+rkey and len(original)==17,'XQ_KEY')
            require(s['xq_units'][:2]==['LOT','LOT'] and len(v)==17,'XQ_UNIT')
            expected=[finance._number(text,'X%02d'%k)[0] for k,text in enumerate(original,1)]
            require(expected==v,'XQ_VALUE')
        else:
            require(rkey==key and v==original,'NATIVE_VALUE')
    require(derive(s)==s['gold'],'GOLD_FORMULA')
    # Each child must be reachable from all its parents, with no foreign edges.
    for indices,metric,value,unit in s['gold']:
        require(indices and len(set(indices))==len(indices) and metric in FORMULAS
                and Decimal(value).is_finite(),'GOLD_KEY')
        for i in indices:
            require(reverse[s['silver'][i][0]]==i,'REVERSE_EDGE')


def convert(group,bodies):
    require(len(group)==len(bodies) and len(group) in (1,2),'PAIR_INPUT')
    for t,b in zip(group,bodies):
        require(len(b)==t['size'] and digest(b)==t['revision'],'BRONZE_DRIFT')
    if len(group)==2:
        s=from_xq(group,bodies)
    elif group[0]['provider']=='XQ_Manual':
        from .r12book import inspect_book
        s=from_market(group,inspect_book(bodies[0]))
    else:
        from .native_contracts import inspect_native
        s=from_market(group,inspect_native(group[0],bodies[0]))
    if s.get('status')=='QUARANTINE':
        return s
    if not s['silver']:
        return isolate(group,'NO_VALID_KEYS')
    s['gold']=derive(s)
    if not s['gold']:
        s['issues'].append('NO_BOUND_GOLD_FORMULA')
    s['status']='PARTIAL_CANDIDATE' if s['issues'] or s['notes'] else 'CANDIDATE'
    s['level']='L2' if s['issues'] or s['notes'] else 'L0'
    audit(group,s)
    return s


def trace(s,raw=None,gold=None):
    """Both directions within a saved partition. Indices are zero-based."""
    require((raw is None)!=(gold is None),'ONE_DIRECTION')
    if raw is not None:
        require(0<=raw<len(s['raw']),'UNKNOWN_RAW')
        sil={i for i,r in enumerate(s['silver']) if r[0]==raw}
        results=[j for j,g in enumerate(s['gold']) if sil.intersection(g[0])]
        return dict(silver=sorted(sil),gold=results)
    require(0<=gold<len(s['gold']),'UNKNOWN_GOLD')
    sil=s['gold'][gold][0]
    return dict(silver=sil,raw=[s['silver'][i][0] for i in sil],bronze=s['bronze'])
