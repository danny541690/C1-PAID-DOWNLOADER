"""Freeze live Drive originals. The legacy register supplies hints, never membership."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import time
from bronze_auto.runtime import FOLDER
from test1.catalog import children, ADMIN
from test1.workset import label
from .ledger import require, unpack, stamp, digest
from bronze_auto.journal import canonical

REGISTER_SHA = 'e8a8dd9c2badf484b81930a0f793a7e27b1604bcf5473ea03a2cb050d8af70ef'
LANES = ('TWSE','TPEx','MOPS','TAIFEX','TDCC','NDC','FinMind_Free','FinMind_Backer','XQ_Manual')
DATES = ('2026-11-02','2026-12-16','2026-12-21','2026-12-28','2026-12-29',
         '2026-12-30','2026-12-31','2026-12-18','2026-12-22','2026-12-23','2026-12-24')

def hints(ctx):
    ref=ctx.cp['imports']['legacy']['ordered_register']
    require(ref['sha256']==REGISTER_SHA,'LEGACY_HINT_CHANGED')
    by_id={}
    for item in unpack(ctx.read(ref)):
        live=item.get('live') or {}
        key=item.get('destination')
        if key:
            by_id[key]=(live.get('parent'),live.get('path'),live.get('sha'),item.get('dataset'),item.get('zip_members'))
    return by_id

def describe(m,parts,lookup):
    path='/'.join(parts)
    provider,ds=label(dict(path=parts,name=m['name']))
    if any(p.upper()=='XQ_MANUAL' for p in parts[:-1]):
        provider='XQ_Manual'
        ds='X17' if 'R12_X17_' in m['name'] else 'X33' if m['name'].lower().endswith('.xlsx') else 'manual_other'
    parent=m['parents'][0]
    sha=m.get('sha256Checksum')
    prior=lookup.get(m['id'])
    reuse=bool(sha and prior and prior[:3]==(parent,path,sha) and prior[3])
    out=dict(id=m['id'],parent=parent,name=m['name'],path=path,provider=provider,
                dataset_hint=prior[3] if reuse else ds,matched_register=reuse,
                sha256=sha,size=int(m.get('size') or 0),version=m.get('version'),
                modified=m.get('modifiedTime'),mime=m.get('mimeType'),
                private=m.get('shared') is False and m.get('ownedByMe') is True,
                readable=m.get('capabilities',{}).get('canDownload',True))

    if reuse and prior[4]:
        out['zip_members']=prior[4]
    return out

def order(r):
    name=r['name']
    p=r['provider']
    key=0 if any(d in name or d.replace('-','') in name for d in DATES) else (
        1 if p=='MOPS' and '2026-11' in name or p=='NDC' and '2026' in r['path'] else
        2 if p=='XQ_Manual' else 3 if p=='TDCC' else 4)
    return key,r['path'],r['id']

def observe(ctx,a,save,load,deadline):
    """Immutable segments also checkpoint completed parents. No rescan on resume."""
    with ThreadPoolExecutor(min(4,a['workers'])) as readers:
        docs=list(readers.map(load,a['census']))
    todo={ctx.bronze:[]}
    seen={ctx.bronze}
    rows=[]
    def absorb(doc):
        for p in doc['parents']:
            del todo[p]
        for d in doc['dirs']:
            require(d['id'] not in seen,'TREE_FORK')
            seen.add(d['id'])
            if not d['excluded'] and d['private']:
                todo[d['id']]=d['parts']
        for r in doc['rows']:
            require(r['id'] not in seen,'DUPLICATE_ID')
            seen.add(r['id'])
            rows.append(r)
    for doc in docs:
        absorb(doc)
    if todo:
        lookup=hints(ctx)
        with ThreadPoolExecutor(a['workers']) as pool:
            while todo:
                if time.monotonic()>=deadline:
                    return None
                ids=sorted(todo,key=lambda p:(len(todo[p]),todo[p],p))[:256]
                groups=[ids[i:i+24] for i in range(0,len(ids),24)]
                doc=dict(parents=[],dirs=[],rows=[],observed=stamp())
                for group,items in zip(groups,pool.map(lambda group:children(ctx.d,group),groups)):
                    doc['parents'].extend(group)
                    for m in sorted(items,key=lambda x:x['id']):
                        parent,=m['parents']
                        require(parent in group and not m['trashed'],'TREE_PARENT_DRIFT')
                        parts=todo[parent]+[m['name']]
                        if m['mimeType']==FOLDER:
                            doc['dirs'].append(dict(id=m['id'],parts=parts,
                                excluded=len(parts)==1 and parts[0] in ADMIN,
                                private=m.get('ownedByMe') is True and m.get('shared') is False
                                    and m.get('capabilities',{}).get('canListChildren',True)))
                        else:
                            doc['rows'].append(describe(m,parts,lookup))
                    if len(doc['rows'])>=12000:
                        absorb(doc)
                        save('census',doc)
                        doc=dict(parents=[],dirs=[],rows=[],observed=stamp())
                if not doc['parents']:
                    continue
                absorb(doc)
                save('census',doc)
                print('BRONZE census',len(rows),'folders left',len(todo),flush=True)
    require(rows and len(rows)==a['files'],'INVENTORY_DRIFT')
    names=Counter(r['path'] for r in rows)
    for r in rows:
        if names[r['path']]>1:
            r['duplicate_path']=True
    rows.sort(key=order)
    fingerprint=digest(canonical([(r['id'],r['sha256']) for r in rows]))
    require(a.get('order',fingerprint)==fingerprint,'ORDER_DRIFT')
    a['order']=fingerprint
    return rows
