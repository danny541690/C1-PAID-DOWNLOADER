"""Independent consumer. Verify persisted rows, ancestry and formulas before any receipt."""
import json, hashlib
from decimal import Decimal, localcontext
from collections import Counter, defaultdict, deque
from pathlib import Path

def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)

def digest(obj):
    return hashlib.sha256(canonical(obj).encode()).hexdigest()

def sha(path):
    with open(path,"rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()

def require(test,why):
    if not test: raise ValueError(why)

def data(folder,layer):
    with open(Path(folder)/(layer+'.jsonl'),encoding='utf8') as f:
        for line in f: yield json.loads(line)

def check(folder,day,inputs,expected=None):
    links={'sha256:'+x['sha256']:dict(source=k) for k,x in inputs.items()}
    counts=Counter({k:0 for k in ('raw','silver','gold','issues','twse_matches','tpex_matches','xq_rows','net_rows','ratio_rows','joint_rows','pit_rows')})
    seen=set()
    raws=defaultdict(list)
    target=set()
    for layer in ('raw','silver','gold'):
        for row in data(folder,layer):
            rid=row.pop('id')
            sym=row['symbol']
            require(rid==layer+':'+digest(row) and rid not in links and row['day']==day,'BAD_ROW_ID_OR_DATE')
            p=row['parents']
            require(p and all(t in links for t in p),'DANGLING_LINK')
            if layer=='raw':
                src=row['source']
                names=['xq_data','xq_run'] if src=='xq_data' else [src]
                require([links[t]['source'] for t in p]==names and row['locator'],'WRONG_RAW_PARENT')
                raws[sym].append((rid,src,row.get('run_valid',True)))
                counts['xq_rows']+=int(src=='xq_data')
            else:
                require(row['pit_ready'] is False and row['status']=='CANDIDATE_ONLY'
                        and row['known_at'] is None,'PIT_UNSUPPORTED')
                require(all(links[t].get('symbol')==sym for t in p) and (layer,sym) not in seen,'WRONG_OR_DUPLICATE_KEY')
                seen.add((layer,sym))
                if layer=='silver':
                    require(len(p)==2 and all(t.startswith('raw:') for t in p),'SILVER_PARENTS')
                    x,m=map(links.get,p)
                    require(x['run_valid'] and x['source']=='xq_data' and m['source'] in ('twse','tpex')
                            and m['market']==row['market'] and (x['values']|m['values'])==row['values'],'JOIN_FAILURE')
                    counts[m['source']+'_matches']+=1
                    if x['values']['X01'] is not None and x['values']['X02'] is not None: target.add(sym)
                else:
                    require(len(p)==1 and p[0].startswith('silver:') and row['market']==links[p[0]]['market'],'GOLD_PARENT')
                    v=links[p[0]]['values']
                    with localcontext() as ctx:
                        ctx.prec=40
                        delta=Decimal(v['X01'])-Decimal(v['X02'])
                        volume=Decimal(v['P05']) if v['P05'] is not None else None
                        ratio=format(delta*1000/volume,'.12f') if volume is not None and volume>0 else None
                        require(row['shares_per_lot_assumed']==1000 and Decimal(row['net_lots'])==delta
                                and row['net_volume_ratio']==ratio,'FORMULA_MISMATCH')
                        counts['net_rows']+=1
                        counts['ratio_rows']+=int(ratio is not None)
                        counts['joint_rows']+=int(ratio is not None and v['P04'] is not None)
            links[rid]=row
            counts[layer]+=1
    valid={s for s,v in raws.items() if len(v)==2 and sum(r[1]=='xq_data' for r in v)==1 and all(r[2] for r in v)}
    require(valid=={s for l,s in seen if l=='silver'},'SILVER_COVERAGE')
    require(target=={s for l,s in seen if l=='gold'},'GOLD_COVERAGE')
    reasons=Counter()
    for issue in data(folder,'issues'):
        require(issue['day']==day and issue['reason'] and all(i in links for i in issue.get('parents',[])),'ISSUE_ORPHAN')
        reasons[issue['reason']]+=1
        counts['issues']+=1
    require(counts['silver']>0 and counts['gold']>0,'NO_LINKABLE_CANDIDATE')
    for k,v in (expected or {}).items():require(k in counts and counts[k]==v,'EXPECTED_'+k)
    partial=bool(set(reasons)&{'MARKET_INVALID','XQ_INVALID','INPUT_MISSING','NO_MARKET_MATCH','AMBIGUOUS_MARKET','XQ_QUARANTINED','RUN_MISMATCH_OR_WRONG_DAY'})
    return dict(source_status='PARTIAL' if partial else 'CANDIDATE_ONLY',counts=dict(counts),issues=dict(reasons),sha256={k:sha(Path(folder)/(k+'.jsonl')) for k in ('raw','silver','gold','issues')},research='HOLD',financial_coverage=None)

def trace(folder,key):
    nodes={}
    for layer in ('raw','silver','gold'):
        for row in data(folder,layer): nodes[row['id']]=row
    for name,x in json.loads((Path(folder)/'intent.json').read_text(encoding='utf8'))['files'].items():
        nodes['sha256:'+x['sha256']]={'source':name, **x}
    if key not in nodes:
        matches=[k for k,x in nodes.items() if k.startswith('gold:') and x.get('symbol')==key]
        require(len(matches)==1,'UNKNOWN_OR_AMBIGUOUS_ID')
        key=matches[0]
    kids=defaultdict(list)
    for k,v in nodes.items():
        for p in v.get('parents',[]):kids[p].append(k)
    def walk(nexts):
        q=deque([key]); visited=set()
        while q:
            for nxt in nexts(q.popleft()):
                if nxt not in visited:visited.add(nxt);q.append(nxt)
        return {k:nodes[k] for k in sorted(visited)}
    return {'selected':nodes[key],'ancestors':walk(lambda k:nodes[k].get('parents',[])),
            'descendants':walk(lambda k:kids[k])}
