"""One approved business date. Data and receipts live in a private task, never production."""
import datetime as dt,json,sys,time,os,re
from .access import (FREE,BACK,Drive,DriveError,require,private,one,put,readback,identity,
                     FOLDER,locate,encode,safe,sha,stamp,account,TZ)
from .policy import DOWNLOADS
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
        for n in range(1,DOWNLOADS+1):
            pre=key+'-'+str(n)
            raw=pre+'.bin';intent=pre+'.intent.json';failure=pre+'.error.json'
            out.update(attempt=n)
            if raw in self.files:
                require(intent in self.files and failure not in self.files,'INCONSISTENT')
                b=readback(self.d,self.files[raw]);out['existing']=True
            elif intent in self.files:
                if failure not in self.files:return dict(out,reason='UNKNOWN_RECONCILE_ONLY')
                code=json.loads(readback(self.d,self.files[failure]))['reason']
                if not retriable(code) or n==DOWNLOADS:return dict(out,reason=code)
                continue
            else:
                require(not read_only and failure not in self.files,'UNEXPECTED_FETCH')
                self.add(intent,encode(dict(self.info,unit=out,at=stamp())))
                out['calls']+=1
                try:b=fetch(*item)
                except Exception as e:
                    code=safe(e);self.add(failure,encode(dict(reason=code,at=stamp(),run=self.info['run'])))
                    if not retriable(code) or n==DOWNLOADS:return dict(out,reason=code)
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
