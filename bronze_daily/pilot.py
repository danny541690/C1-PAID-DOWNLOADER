"""One approved business date. Data and receipts live in a private task, never production."""
import datetime as dt,json,sys,time,os,re
from .access import (FREE,BACK,Drive,DriveError,require,private,one,put,readback,identity,
                     FOLDER,locate,encode,safe,sha,stamp,account,TZ)
from .adapters import jobs,route,fetch,validate
DAY='2026-12-16'
def folder(d,p,name):
    if not d.children(p,name):
        try:d.mkdir(p,name)
        except DriveError:pass
    m=one(d,p,name);require(m['mimeType']==FOLDER,'NOT_FOLDER')
    return m['id']
def retriable(code):
    return code in ('TimeoutError','ConnectionResetError','RemoteDisconnected','IncompleteRead','gaierror','HTTP_408') or bool(re.fullmatch('HTTP_5[0-9]{2}',code))

class Journal:
    def __init__(self,d,p,info):
        self.d,self.p,self.info=d,p,info
        items=d.children(p)
        self.files={x['name']:private(x) for x in items}
        require(len(self.files)==len(items) and all(x['parents']==[p] for x in items),'AMBIGUOUS')
    def add(self,n,b,mime='application/json'):
        fid=put(self.d,self.p,n,b,mime)
        self.files[n]=dict(id=fid,ownedByMe=True,shared=False,trashed=False,size=len(b),sha256Checksum=sha(b))
        return fid
    def work(self,item,read_only=False):
        s,k,date=item[:3]
        url,data=route(*item)
        key=sha(encode([s,k,date,url,(data or b'').decode()]))
        out=dict(source=s,dataset=k,requested=date,url=url,body=(data or b'').decode(),
                 calls=0,bytes=0,unit=key,folder=self.p,state='HOLD')
        for n in range(1,4):
            pre=key+'-'+str(n)
            raw=pre+'.bin';intent=pre+'.intent.json';failure=pre+'.error.json'
            out.update(attempt=n)
            if raw in self.files:
                require(intent in self.files and failure not in self.files,'INCONSISTENT')
                b=readback(self.d,self.files[raw]);out['existing']=True
            elif intent in self.files:
                if failure not in self.files:return dict(out,reason='UNKNOWN_RECONCILE_ONLY')
                code=json.loads(readback(self.d,self.files[failure]))['reason']
                if not retriable(code) or n==3:return dict(out,reason=code)
                continue
            else:
                require(not read_only and failure not in self.files,'UNEXPECTED_FETCH')
                self.add(intent,encode(dict(self.info,unit=out,at=stamp())))
                out['calls']+=1
                try:b=fetch(*item)
                except Exception as e:
                    code=safe(e);self.add(failure,encode(dict(reason=code,at=stamp(),run=self.info['run'])))
                    if not retriable(code) or n==3:return dict(out,reason=code)
                    time.sleep(2**n);continue
                self.add(raw,b,'application/octet-stream')
                out['existing']=False
            out.update(file=self.files[raw]['id'],bytes=len(b),sha256=sha(b))
            try:
                detail=validate(*item[:3],b,*item[3:])
                out.update(detail,state='STRUCTURE_OK')
            except Exception as e:out.update(reason=safe(e),state='REVIEW')
            return out
        return dict(out,reason='TRY_LIMIT')
def pilot():
    info=identity()
    require(dt.datetime.now(TZ).date().isoformat()>=DAY and os.environ['GITHUB_REF']=='refs/heads/codex/bronze-daily-001-pilot','DAY_SCOPE')
    d=Drive();_,p=locate(d);usage=d.about()
    require('limit' not in usage or int(usage['limit'])-int(usage['usage'])>4_000_000_000,'SPACE')
    folder_id=folder(d,p,'PILOT-'+DAY)
    previous=one(d,p,'PILOT-49836129673.json')
    require(previous['sha256Checksum']=='447f7f785e2cbfcc2de04b3c1b8fe540da1a67cc606e77e122fd51e4cc743275','PILOT_DRIFT')
    baseline=json.loads(readback(d,previous))
    prior={(r['source'],r['dataset'],r['requested']):r for r in baseline['rows']}
    require(set(prior)==set(jobs(DAY)) and len(prior)==len(baseline['rows']),'UNIT_DRIFT')
    info.update(parent_run=baseline['run'])
    accounts={s:account(s) for s in (FREE,BACK)}
    result=[];journal={};blocked={s:a['state'] for s,a in accounts.items() if a['state']!='READY'}
    for item in jobs(DAY):
        s,k,date=item[:3];t=time.monotonic()
        try:
            if s in blocked:out=dict(source=s,dataset=k,requested=date,calls=0,bytes=0,state='HOLD',reason=blocked[s])
            else:
                if s not in journal:journal[s]=Journal(d,folder(d,folder_id,s),info)
                if s in accounts and sum(r['calls'] for r in result if r['source']==s)+3>accounts[s]['limit']-accounts[s]['used']:
                    raise ValueError('LIMIT_HOLD')
                before=prior[item]
                out=journal[s].work(item,read_only=(s!=FREE or before.get('file') is not None))
                if before.get('file'):
                    require(out.get('existing') and not out['calls'] and all(before[x]==out.get(x) for x in ('file','sha256','bytes','folder','unit')),'PRIOR_DRIFT')
                    out.update(previous=before['state'],previous_reason=before.get('reason'))
                if out.get('reason') in ('HTTP_401','HTTP_403','HTTP_429','FM_402','FM_403','FM_429'):blocked[s]=out['reason']
        except Exception as e:
            out=dict(source=s,dataset=k,requested=date,calls=None,bytes=None,state='HOLD',reason=safe(e))
            if isinstance(e,DriveError):blocked[s]=safe(e)
        out.update(seconds=round(time.monotonic()-t,2));result.append(out)
        print('DAILY',s,out.get('reason',out['state']),flush=True)
    for s,j in journal.items():
        try:
            again=Journal(d,j.p,info)
            for row in result:
                if row['source']!=s or not row.get('file'):continue
                replay=again.work((s,row['dataset'],row['requested']),read_only=True)
                row['replay']=replay.get('existing') and replay['calls']==0 and all(replay.get(x)==row.get(x) for x in ('state','period','sha256','file','bytes','rows'))
            require(len(d.children(j.p))==len(j.files),'REPLAY_CHANGED')
        except Exception as e:
            for row in result:
                if row['source']==s:row.update(replay=False,replay_error=safe(e))
    ok=all(r['state']=='STRUCTURE_OK' and r.get('replay') for r in result)
    info.update(accounts=accounts,rows=result,finished=stamp(),structure_pass=ok,production=False,scope=DAY)
    put(d,p,'PILOT-'+info['run']+'.json',encode(info))
    print('DAILY Drive REPORT_READBACK_OK',flush=True)
    return 0 if ok else 2
if __name__=='__main__':
    try:sys.exit(pilot())
    except Exception as e:print('DAILY Pilot',safe(e));sys.exit(3)
