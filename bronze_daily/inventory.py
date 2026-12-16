"""Read-only Bronze metadata reconciliation. Writes two immutable receipts only to the task."""
import os,io,csv,json,zipfile,sys,gzip,collections,datetime as dt
from .access import Drive,identity,one,private,readback,locate,put,encode,require,sha,safe,TZ,FOLDER,FREE,BACK,stamp
from .adapters import jobs
SOURCES=('TWSE','TPEx','TAIFEX','MOPS','NDC','TDCC',FREE,BACK)
NAME='Daily001_Inventory_20261216.zip'
HASH='7907b2b93408ade44d0640c379e41eff4cc73a043c2284201ec3dce39f7e7b44'
def walk(d,p):
    rows=d.children(p);names=set();ids=set()
    for r in rows:
        private(r);require(r['parents']==[p] and r['name'] not in names and r['id'] not in ids,'FOLDER_CONFLICT')
        names.add(r['name']);ids.add(r['id'])
        if r['mimeType']==FOLDER:yield from walk(d,r['id'])
        else:yield r
def scan(d,root,p,info):
    meta=one(d,p,NAME);require(meta.get('sha256Checksum')==HASH,'INDEX_CHANGED')
    z=zipfile.ZipFile(io.BytesIO(readback(d,meta)))
    name='delivery/Reconciled.csv.gz';x=z.read(name)
    require(sha(x)==json.loads(z.read('receipt.json'))['sha256'][name],'INDEX_HASH')
    expected=collections.defaultdict(dict)
    count=0
    for r in csv.DictReader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(x)),encoding='utf-8-sig')):
        count+=1
        if r['folder']>='2026-08':
            m=expected[r['source'],r['folder']]
            require(r['destination_id'] and r['destination_id'] not in m,'DESTINATION_NOT_UNIQUE')
            m[r['destination_id']]=r
    require(count==205077,'DENOMINATOR')
    begin=dt.date(2026,8,1);end=dt.datetime.now(TZ).date().replace(day=1);months=[]
    while begin<=end:
        months.append(str(begin)[:7]);begin=(begin+dt.timedelta(days=32)).replace(day=1)
    require(set(expected)<={(s,m) for s in SOURCES for m in months},'OUTSIDE_WINDOW')
    errors=[];summary={};body=io.StringIO();w=csv.writer(body)
    w.writerow(['source','month','id','name','sha256','size','version','status','parent'])
    for s in SOURCES:
        totals=collections.Counter()
        for month in months:
            exp=dict(expected.get((s,month),{}))
            try:
                path=root;rows=[]
                for component in [month[:4],s,month]:
                    a=d.children(path,component)
                    if not a:break
                    require(len(a)==1 and private(a[0])['parents']==[path] and a[0]['mimeType']==FOLDER,'DUPLICATE_FOLDER')
                    path=a[0]['id']
                else:rows=list(walk(d,path))
                for r in rows:
                    old=exp.pop(r['id'],None)
                    gate='NEW_REVIEW' if old is None else ('SAME' if old['sha256']==r.get('sha256Checksum') and int(old['size'])==int(r['size']) and old['path'].split('/')[-1]==r['name'] else 'CHANGED')
                    totals[gate]+=1;w.writerow([s,month,r['id'],r['name'],r.get('sha256Checksum'),r.get('size'),r.get('version'),gate,r['parents'][0]])
                for i in exp:
                    totals['NOT_IN_PARTITION']+=1;w.writerow([s,month,i,'','','','','NOT_IN_PARTITION',''])
            except Exception as e:errors.append([s,month,safe(e)])
        summary[s]=dict(totals)
        print('DAILY',s,'INDEX_READ' if not any(a[0]==s for a in errors) else 'INDEX_REVIEW',flush=True)
    b=gzip.compress(body.getvalue().encode('utf-8-sig'),mtime=0)
    info.update(finished=stamp(),totals=summary,errors=errors,baseline=HASH,months=months,denominator=sum(map(len,expected.values())),sha256=sha(b))
    n='INDEX-'+info['run'];info['file']=put(d,p,n+'.csv.gz',b,'application/gzip')
    put(d,p,n+'.json',encode(info))
    return 2 if errors or any(set(c)-{'SAME'}for c in summary.values())else 0
if __name__=='__main__':
    try:
        info=identity();d=Drive();root,p=locate(d);sys.exit(scan(d,root,p,info))
    except Exception as e:print('DAILY Index',safe(e));sys.exit(3)
