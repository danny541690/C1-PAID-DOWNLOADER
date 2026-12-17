"""FD-BRONZE-DAILY-001. Read-only account tests and private, append-only evidence."""
import datetime as dt, os, sys, hashlib, json, http.client, re
from pathlib import Path
from zoneinfo import ZoneInfo
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts/jarvis099_bronze_migration'))
from drive import Drive, DriveError, FOLDER
ROOT_HASH='16e60f96fd42291cf4d5cb2fe089e43638d1a57cdee807408dec7dca84d50a75'
TASK_HASH='ba8a5c0dd8cd95da13ba0b15badfaf9764151b910ee94ccf4c0f82bf3e4ec911'
TASK='FD-BRONZE-DAILY-001'
FREE='FinMind_Free'
BACK='FinMind_Backer'
REPO='danny541690/C1-PAID-DOWNLOADER'
TZ=ZoneInfo('Asia/Taipei')
def sha(b):return hashlib.sha256(b).hexdigest()
def encode(x):return json.dumps(x,sort_keys=True,allow_nan=False,ensure_ascii=False,separators=(',',':')).encode()
def require(cond,why):
    if not cond:raise ValueError(why)
def stamp():return dt.datetime.now(TZ).isoformat(timespec='seconds')
def safe(e):
    if isinstance(e,DriveError):return 'DRIVE_'+str(e.code)+'_'+e.reason
    if type(e) is ValueError and re.fullmatch('[A-Z_0-9]{1,55}',str(e)):return str(e)
    return type(e).__name__
def private(m):
    require(m.get('ownedByMe') is True and m.get('shared') is False and m.get('trashed') is False,'NOT_PRIVATE')
    return m
def one(d,p,n):
    a=d.children(p,n)
    require(len(a)==1 and a[0]['parents']==[p],'NOT_UNIQUE')
    return private(a[0])
def locate(d):
    token=None;items=[]
    while True:
        page,token=d.page("trashed=false and 'me' in owners and mimeType='"+FOLDER+"' and name='01_Bronze'",token)
        items.extend(x for x in page if sha(x['id'].encode())==ROOT_HASH)
        if not token:break
    require(len(items)==1,'ROOT_DRIFT')
    m=private(items[0]);root=m['id']
    require(m['capabilities']['canAddChildren'] and os.environ.get('BRONZE_ID','') in ('',root),'ROOT_MISMATCH')
    p=root
    for n in ['00_Shared_Data','Tasks',TASK]:
        m=one(d,p,n);require(m['mimeType']==FOLDER,'NOT_FOLDER');p=m['id']
    require(sha(p.encode())==TASK_HASH and m['capabilities']['canAddChildren'],'TASK_DRIFT')
    return root,p
def readback(d,m):
    private(m);b=d.read(m['id'])
    require(sha(b)==m['sha256Checksum'] and len(b)==int(m['size']),'DRIVE_READBACK')
    return b
def put(d,p,n,b,mime='application/json'):
    a=d.children(p,n)
    if not a:
        try:d.create(p,n,b,mime)
        except DriveError:pass
    m=one(d,p,n)
    require(m.get('sha256Checksum')==sha(b) and readback(d,m)==b,'CONFLICT_OR_UNCERTAIN_WRITE')
    return m['id']
def credentials(s):
    return os.environ.get('FINMIND_'+('BACKER' if s==BACK else 'FREE')+'_TOKEN','').strip()
def account(s):
    token=credentials(s)
    if not token:return {'state':'TOKEN_MISSING'}
    if credentials(FREE)==credentials(BACK):return {'state':'TOKEN_COLLISION'}
    c=http.client.HTTPSConnection('api.web.finmindtrade.com',timeout=20)
    try:
        c.request('GET','/v2/user_info',headers={'Authorization':'Bearer '+token})
        r=c.getresponse()
        if r.status!=200:return {'state':'HTTP_'+str(r.status)}
        x=json.loads(r.read(200000));lim=x.get('api_request_limit');u=x.get('user_count')
        if type(lim)!=int or type(u)!=int or not 0<=u<=lim:return {'state':'NO_QUOTA_PROOF'}
        ok=lim>=1600 if s==BACK else 0<lim<1600
        return dict(state='QUOTA_TIER_REVIEW' if not ok else 'READY' if lim-u>=10 else 'LOW_QUOTA',limit=lim,used=u)
    except Exception as e:return {'state':safe(e)}
    finally:c.close()
def identity():
    h=os.environ
    require(h['GITHUB_REPOSITORY']==REPO and h['GITHUB_SHA']==h['WORKFLOW_SHA'] and int(h['GITHUB_RUN_ATTEMPT'])>=1,'RUN_SCOPE')
    return dict(commit=h['GITHUB_SHA'],run=h['GITHUB_RUN_ID'],attempt=int(h['GITHUB_RUN_ATTEMPT']),time=stamp(),raw='HOLD',url='https://github.com/'+REPO+'/actions/runs/'+h['GITHUB_RUN_ID'])
def preflight():
    info=identity();accounts={s:account(s)for s in (FREE,BACK)}
    try:
        d=Drive();root,p=locate(d)
        usage=d.about();free=int(usage.get('limit',0))-int(usage.get('usage',0)) if 'limit'in usage else None
        info.update(accounts=accounts,drive_free=free,root_from_secret=bool(os.environ.get('BRONZE_ID')),enabled_flag=os.environ.get('ENABLED')=='YES')
        name='access-'+info['run']+'.json';b=encode(info)
        fid=put(d,p,name,b)
        require(put(d,p,name,b)==fid,'REPLAY_FAILED')
        print('DAILY Drive PRIVATE_READ_WRITE_REPLAY_OK')
    except Exception as e:print('DAILY Drive',safe(e));return 2
    for s in accounts:print('DAILY',s,accounts[s]['state'])
    return 0 if all(x['state']=='READY'for x in accounts.values()) else 2
if __name__=='__main__':sys.exit(preflight())
