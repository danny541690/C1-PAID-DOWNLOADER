"""Scope-bound, read-only market input capture. Only writes fresh private evidence."""
import sys,os,io,re,json,traceback,zipfile,concurrent.futures as ft
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent/'jarvis099_bronze_migration'))
from drive import Drive,DriveError,FOLDER
from journal import locate,one,now,sha,child,require,encode,Hold
BATCH = '61c2b6b889ede89464cd7ae51bbf7541dbe862ab247c96ecb6fabcb7304e58b0'
TASK = '3df35d6925422e8e3cd0c0224cbfb1dab99b2da49ea731860f52d814bcc613b7'
SAMPLED = ['195fcf3fb1b7582c7625a276cd7e89363f94a8c33d125c0d8cdecfd4e1ab14f9', '257ef422d282d09d028f3fe61d955ae356647e93735905b8a3a0b9ad50377240', '28c9bcc5e0fe1fe8f3f5506f0c30b02cdf29cfb2ff01a58d26554de3c0fe164b', '693de25e568495bdace47f18094ae729d4c25bfb48ed4f7784eaf0a2c7d130e4', '9d259f30ca1f4a1c880f5811456f28267776160036ec8d7c6ec433c6084dc5d5', 'bfdf864cae6432024166e34e0bf2288e1912ca2e20aedd35dd6e24b72210ac02', 'd8ff4304e647e52d48686c298b4617510db840b34ce5c5365aad869873a0ecf4', 'e0e357f197a38e2a0009f4b97a3872fe2b08ebb3358ddac7328ef5d9a61930e3']
CONTROL = '2de3076c635d9c6c8ec4327908b85d0f71638eb9cfdb9165b54a05ff4e5b1138'
def folder(d,root,pin):
    item=one([x for x in d.children(root) if sha(x['id'].encode())==pin])
    require(item['mimeType']==FOLDER and item['parents']==[root] and not item['shared'] and item['ownedByMe'] and not item['trashed'],'scope')
    return item['id']
def inputs(d,root,y):
    yr=child(d,root,str(y))
    require(yr['mimeType']==FOLDER,'year')
    entries=[]
    for source in d.children(yr['id']):
        s=source['name']
        if s not in ('TWSE','TPEx','FinMind_Backer'):continue
        require(source['parents']==[yr['id']] and source['mimeType']==FOLDER,'source')
        for month in d.children(source['id']):
            if not re.fullmatch(str(y)+r'-(0[1-9]|1[0-2])',month['name']):continue
            if y==2000 and s=='FinMind_Backer' and month['name']=='2000-06':continue
            if y>=2005 and month['name'][-2:] not in ('01','03','09','12'):continue
            require(month['parents']==[source['id']] and month['mimeType']==FOLDER,'month')
            entries.append((s,month))
    return entries
def listing(d,item):
    s,m=item
    rows=[]
    for f in d.children(m['id']):
        title=f['name']
        if s=='FinMind_Backer':
            if not title.startswith('TaiwanStockPrice__MARKET_DAY__'+m['name']+'-') or not title.endswith('.json.gz'):continue
        elif not title.endswith(('.raw','.zip')) or '_events_' in title or ('THREE_YEAR_OFFICIAL_GAPS' in title and '_prices_' not in title):continue
        require(f['parents']==[m['id']] and not f['trashed'] and not f['shared'] and f['ownedByMe'] and int(f['size'])<=32000000,'market_scope')
        rows.append(dict(id=f['id'],title=title,market='FinMind' if s=='FinMind_Backer' else s,
                     month=m['name'],parent=m['id'],size=f['size'],version=f['version'],sha256=f['sha256Checksum'],modified=f['modifiedTime']))
    return rows
def fetch(d,pair):
    k,f=pair
    if sha(f['id'].encode()) in SAMPLED:return k,f,None,'local_sample'
    try:
        b=d.read(f['id'])
        if len(b)!=int(f['size']) or sha(b)!=f['sha256']:return k,f,None,'hash_conflict'
        if f['title'].endswith('.zip'):
            with zipfile.ZipFile(io.BytesIO(b)) as z:
                path=next((n for n in ('manifest.json','unit_manifest.json') if n in z.namelist()),None)
                if path and z.getinfo(path).file_size<5000000:
                    doc=json.loads(z.read(path))
                    units=doc.get('units',doc.get('receipts',[]))
                    if units:
                        tags=sorted({str(x.get('category') or x.get('dataset') or 'unknown') for x in units})
                        f['tags']=tags
                        if not any('price' in t.lower() or 'stock' in t.lower() or t=='unknown' for t in tags) and not any('price' in n.lower() for n in z.namelist()):
                            return k,f,None,'non_quote_manifest'
        return k,f,b,'sha256_checked'
    except DriveError as e:return k,f,None,'drive_'+str(e.code)+'_'+e.reason
    except Exception as e:return k,f,None,type(e).__name__
def main():
    d=Drive()
    cp,st,cfile,*_=locate(d)
    require(sha(encode(cp))==cfile['sha256Checksum']==CONTROL and st['checkpoint_revision']==5232,'control_changed')
    root=cp['target_root_id']
    tasks=child(d,cp['shared_folder_id'],'Tasks')['id']
    out=folder(d,folder(d,tasks,TASK),BATCH)
    require(not d.children(out),'nonempty_batch')
    q=d.about()
    require('limit' not in q or int(q['limit'])-int(q['usage'])>1000000000,'space')
    run=os.environ['GITHUB_RUN_ID']
    stats=dict(started=now(),run=run,sha=os.environ['GITHUB_SHA'],control=CONTROL,bundles=[])
    def save(n,b,mime):
        require(d.get(cfile['id'])['sha256Checksum']==CONTROL,'control_drift')
        require(not d.children(out,n),'collision')
        meta=d.create(out,n,b,mime)
        require(meta['parents']==[out] and not meta['shared'] and meta['ownedByMe'] and meta['sha256Checksum']==sha(b) and d.read(meta['id'])==b,'readback')
        return dict(id=meta['id'],title=n,size=len(b),sha256=sha(b),created=now())
    with ft.ThreadPoolExecutor(10) as pool:
        for y in [2000,2001,2002,2003,2004,2005,2010,2015,2020,2025]:
            rows=sorted([f for batch in pool.map(lambda x:listing(d,x),inputs(d,root,y)) for f in batch],key=lambda f:(f['month'],f['market'],f['title']))
            require(len({f['id'] for f in rows})==len(rows)>0,'inventory')
            pairs=[(('FM' if f['market']=='FinMind' else f['market'])+f['month'].replace('-','')+'_'+str(i),f) for i,f in enumerate(rows)]
            seq=0
            index={}
            storage=io.BytesIO()
            arch=zipfile.ZipFile(storage,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=4)
            for i,(k,f,b,reason) in enumerate(pool.map(lambda p:fetch(d,p),pairs)):
                index[k]=dict(f,disposition=reason,read_utc=now())
                if b is not None:arch.writestr(k,b)
                if storage.tell()>=18000000 or i==len(rows)-1:
                    seq+=1
                    arch.writestr('index.json',encode(index))
                    arch.close()
                    name='Batch-'+run+'-'+str(y)+'-'+str(seq)+'.zip'
                    rec=save(name,storage.getvalue(),'application/zip')
                    stats['bundles'].append(dict(rec,records=len(index),metrics=d.metrics()))
                    print('Verified source batch',y,seq,flush=True)
                    storage=io.BytesIO()
                    arch=zipfile.ZipFile(storage,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=4)
                    index={}
            arch.close()
            d.faster()
    stats['finished']=now()
    save('Extract-'+run+'.json',encode(stats),'application/json')
    print('All batches persisted',flush=True)
if __name__=='__main__':
    try:main()
    except Exception as e:
        print('Stopped',e.reason if isinstance(e,DriveError) else str(e) if isinstance(e,Hold)
              else type(e).__name__, [f.lineno for f in traceback.extract_tb(e.__traceback__)[-3:]])
        sys.exit(1)
