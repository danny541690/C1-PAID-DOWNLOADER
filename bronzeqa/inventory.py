"""Read-only inventory. An occurrence is not deduplicated by content."""
import csv, gzip, hashlib, io, json, re, zipfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import PurePosixPath

FOLDER = "application/vnd.google-apps.folder"
LANES = ("TWSE","TPEx","FinMind_Backer","MOPS","NDC","TAIFEX","TDCC")
PIN = {
 "manifest":"f5f682a5abfa98a1e1c25cb24008f9975ee546db00275990a917776ae6157073",
 "queue":"d92ed11c45e2447cc88a85612cf6913246bd2256b6169fe186181b3bb2e7a497",
 "checkpoint":"2de3076c635d9c6c8ec4327908b85d0f71638eb9cfdb9165b54a05ff4e5b1138",
 "state":"c6551b35d77aa5273d9797f6d1cb5c9420bb6aed2c70a860eb101deedd397568",
 "round2":"9e9f5a625c6defd5a8b2ade09d5c41ddcb49dd49c43083870edff288d49329b8",
 "snapshot":"187fe7b20a2680fe177144f1cb21c6891b7e37f75745c8038917fc862d95c181"}
class Stop(Exception):
    """Public-safe reason code, never a source value."""
def need(x,code):
    if not x: raise Stop(code)
def sha(b): return hashlib.sha256(b).hexdigest()
def encode(d): return json.dumps(d,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
def pinned(b,tag):
    need(sha(b)==PIN[tag],"PIN_CHANGED_"+tag.upper())
    return b
def private(f):
    return f.get("ownedByMe") is True and f.get("trashed") is False and f.get("shared") is False
def inventory(archive, state, cp):
    pinned(archive,'manifest')
    need(cp['source_snapshot_manifest']['sha256']==PIN['snapshot'] and cp['revision']==state['checkpoint_revision']==5232,'SCOPE_DRIFT')
    index={}; mcount=Counter(); links=set()
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        def rows(path):
            with z.open(path) as f, gzip.open(f,'rt',encoding='utf-8-sig',newline='') as g:
                yield from csv.DictReader(g)
        snap=json.loads(z.read('inventory/migration_checkpoint_20261214.json'))['source_snapshot_manifest']
        need(snap==cp['source_snapshot_manifest'],'FOREIGN_INDEX')
        for r in rows('inventory/bronze_source_destination_manifest.csv.gz'):
            rid=r['file_id']; lane=r['source']
            item={k:r[k] for k in ('source','dataset','file_id','relative_path','folder_period','folder_year','archive_kind',
                'stored_sha256','stored_bytes','expanded_sha256','one_level_expanded_bytes')}
            need(lane in LANES and rid not in index and re.fullmatch('[0-9a-f]{64}',r['stored_sha256'])
                 and r['relative_path'].split('/')[1]==lane,'INDEX_INVALID')
            if item['archive_kind']=='zip': item['zip_members']=[]
            mcount[lane]+=1
            index[rid]=item
        for r in rows('containers/zip_members_inventory.csv.gz'):
            i=r['archive_file_id']; row=index[i]
            key=(i,r['member_index'])
            need(key not in links and row['source']==r['source'] and row['archive_kind']=='zip','MEMBER_FOREIGN')
            links.add(key)
            row['zip_members'].append({k:r[k]for k in ('member_index','member_name','bytes','sha256')})
    need(len(index)==205077 and len(links)==101486 and sum(int(x['stored_bytes'])for x in index.values())==17729259327,'BASE_SIZE')
    need(all(mcount[k]==state['by_lane'][k]['expected']for k in LANES),'LANE_SIZE')
    for x in index.values():
        if 'zip_members' in x:
            need(sum(int(m['bytes'])for m in x['zip_members'])==int(x['one_level_expanded_bytes']),'MEMBER_SIZE')
    return index

def _fetch_parents(d,batch):
    ids=set(batch); result=[]; tok=None; seen=set()
    need(all(re.fullmatch(r'[a-zA-Z0-9_-]+',i)for i in ids),'INVALID_PARENT')
    q='trashed = false and ('+' or '.join("'"+i+"' in parents" for i in batch)+')'
    while True:
        children,tok=d.page(q,tok)
        for x in children:
            pp=x.get('parents',[])
            need(len(pp)==1 and pp[0] in ids and not x.get('trashed'),"BAD_PARENT")
            result.append((pp[0],x))
        if not tok:return result
        need(tok not in seen,'PAGE_LOOP');seen.add(tok)

def live_tree(d,root,shared,github):
    """Include deltas outside year folders, isolating unrecognised material. Skip control trees by exact ID only."""
    folders={root:''};seen={root}; live={}; outside=[]; level=0
    while folders:
        need(level<=24,'FOLDER_DEPTH')
        next_level={}; ids=sorted(folders)
        with ThreadPoolExecutor(max_workers=5) as pool:
            for page in pool.map(lambda g:_fetch_parents(d,g),(ids[i:i+15] for i in range(0,len(ids),15))):
                for parent,item in page:
                    fid=item['id']
                    need(fid not in seen,'MULTIPLE_PARENTS_OR_DRIFT');seen.add(fid)
                    if fid in (shared,github):
                        need(parent==root and item['mimeType']==FOLDER,'CONTROL_MOVED');continue
                    name=item['name']; path=folders[parent]+name
                    if item['mimeType']==FOLDER:
                        if private(item) and item.get('capabilities',{}).get('canListChildren'):
                            next_level[fid]=path+'/'
                        else: outside.append([fid,path,'UNREADABLE_FOLDER'])
                    else:
                        live[fid]={'path':path,'parent':parent,'version':item.get('version'),'size':item.get('size'),
                          'sha':item.get('sha256Checksum'),'mime':item['mimeType'],'accessible':bool(private(item) and
                            item.get('capabilities',{}).get('canDownload') and not item['mimeType'].startswith('application/vnd.google-apps.'))}
        folders=next_level;level+=1
    need(shared in seen and github in seen,'CONTROL_ABSENT')
    return live,sorted(outside)
def fingerprint(live,outside):
    h=hashlib.sha256(encode(outside))
    for key in sorted(live):h.update(encode([key,live[key]]))
    return h.hexdigest()

def plan(index,mapping,live):
    need(mapping.keys() <= index.keys() and len(mapping)==len(set(mapping.values())) and all(mapping.values()),'MAPPING_INTEGRITY')
    taken=set(mapping.values()); out=[]
    for fid,x in index.items():
        dest=mapping.get(fid); f=live.get(dest)
        issues=[]
        if not dest:issues.append('COPY_RESULT_UNKNOWN')
        elif not f:issues.append('MAPPED_MISSING')
        else:
            if f['path']!=x['relative_path']:issues.append('PATH_CHANGED')
            if f.get('sha')!=x['stored_sha256'] or str(f.get('size'))!=str(x['stored_bytes']):issues.append('METADATA_MISMATCH')
            if not f['accessible']:issues.append('NOT_PRIVATE_OR_READABLE')
        out.append(dict(x,destination=dest,live=f,pre=issues,scope='frozen'))
    for fid in sorted(live.keys()-taken):
        f=live[fid]; parts=f['path'].split('/')
        year,lane,period=parts[:3] if len(parts)>=4 else ('','OTHER','')
        ok=lane in LANES and re.fullmatch(r'\d{4}',year)
        out.append(dict(scope='delta',pre=['NOT_IN_FROZEN_INDEX'],destination=fid,live=f,source=lane if ok else 'OTHER',
            file_id='delta:'+fid,folder_year=year,folder_period=period if ok else 'unclassified',relative_path=f['path'],
            stored_bytes=f['size'] or 0,stored_sha256=f['sha']or '',archive_kind='zip' if f['path'].endswith('.zip')
            else 'gzip' if f['path'].endswith('.gz') else 'plain',dataset=PurePosixPath(f['path']).name.split('__')[0]))
    return out

def quote(x):
    return x['source'] in ('TWSE','TPEx') or (x['source']=='FinMind_Backer' and x['dataset']=='TaiwanStockPrice')
def batches(items):
    grouped=defaultdict(list)
    for x in items: grouped[(x['folder_period'],quote(x))].append(x)
    for (period,market),rows in sorted(grouped.items(),key=lambda t:(not t[0][1],t[0][0]!='2025-06',t[0][0])):
        rows.sort(key=lambda x:x['file_id'])
        step=len(rows) if market else 500
        for start in range(0,len(rows),step):
            subset=rows[start:start+step]
            name=('quotes' if market else 'other')+'-'+sha(encode([x['file_id']for x in subset]))[:24]
            yield name,period,market,subset
