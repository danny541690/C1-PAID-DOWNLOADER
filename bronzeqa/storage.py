"""Append-only, private evidence. No Drive update/copy/delete endpoints."""
from __future__ import annotations
import hashlib,io,json,zipfile,re
from datetime import datetime,timezone
from .inventory import FOLDER,PIN,private,sha,pinned,encode,need,Stop
TASK='FD-BRONZE-QA-003'
PREV='FD-BRONZE-QA-002_六年行情抽查_20261215'
def utc():return datetime.now(timezone.utc).isoformat()
def one(d,parent,name,folder=False):
    x=d.children(parent,name)
    need(len(x)==1 and private(x[0]) and x[0]['parents']==[parent] and (x[0]['mimeType']==FOLDER)==folder,'UNSAFE_OR_MISSING_CHILD')
    return x[0]['id']
def descend(d,parent,*names):
    for n in names:parent=one(d,parent,n,True)
    return parent
def bind_inputs(d,cp):
    tasks=descend(d,cp['shared_folder_id'],'Tasks')
    prev=descend(d,tasks,PREV)
    parent=d.get(cp['target_root_id'])['parents']
    need(len(parent)==1,'NO_FINANCE_ROOT')
    raw=descend(d,parent[0],'02_Raw','00_Shared_Data','Tasks','FD-RAW-001')
    # Read only the pre-existing Bronze source catalogue, never create RAW data.
    paths={'manifest':(raw,'JARVIS_099_RAW_Inventory_Evidence_20261214.zip'),
           'queue':(prev,'JARVIS_099_Priority_7106.csv'),'round2':(prev,'04_Execution.zip')}
    return tasks,{key:pinned(d.read(one(d,p,n)),key) for key,(p,n) in paths.items()}

def archive(report,attachments=None):
    f=io.BytesIO()
    with zipfile.ZipFile(f,'w',zipfile.ZIP_DEFLATED,compresslevel=4)as z:
        blobs=attachments or {}
        for name,b in blobs.items():
            need(re.fullmatch(r'[a-zA-Z0-9_.-]+',name) and name!='receipt.json','BAD_MEMBER')
            z.writestr(name,b)
        z.writestr('receipt.json',encode(dict(report,attachment_sha256={n:sha(b)for n,b in blobs.items()})))
    return f.getvalue()
def unbox(blob):
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        need(len(z.namelist())==len(set(z.namelist())) and z.getinfo('receipt.json').file_size<100_000_000,'BAD_RECEIPT')
        rec=json.loads(z.read('receipt.json'))
        need(set(z.namelist())=={'receipt.json',*rec['attachment_sha256']},'MISSING_MEMBER')
        for n,h in rec['attachment_sha256'].items():need(sha(z.read(n))==h,'RECEIPT_CORRUPT')
        return rec
class Store:
    def __init__(self,d,root,tasks,project,cpfile,statefile,epoch):
        self.d=d; self.root=root; self.tasks=tasks;self.project=project
        self.cpfile=cpfile;self.statefile=statefile;self.epoch=epoch
        self.guard()
        self.files={}
        for x in d.children(root):
            need(x['name'] not in self.files,'EVIDENCE_NAME_COLLISION')
            self.check(x);self.files[x['name']]=x
    def guard(self):
        for fid,h in [(self.cpfile,PIN['checkpoint']),(self.statefile,PIN['state'])]:
            f=self.d.get(fid)
            need(private(f) and f.get('sha256Checksum')==h,'MIGRATION_DRIFT')
        for fid,parent in ((self.project,self.tasks),(self.root,self.project)):
            f=self.d.get(fid)
            need(private(f) and f['parents']==[parent] and f['mimeType']==FOLDER,'OUTPUT_DRIFT')
    def check(self,x):
        need(private(x) and x.get('parents')==[self.root] and x.get('sha256Checksum'),'OUTPUT_SCOPE')
    def read(self,name):
        m=self.files[name]; self.check(m)
        b=self.d.read(m['id'])
        need(sha(b)==m['sha256Checksum'] and len(b)==int(m['size']),'READBACK_FAILED')
        return b
    def put(self,name,data,mime='application/zip'):
        need(re.fullmatch(r'[A-Za-z0-9._-]+',name) and name not in self.files,'DUPLICATE_OUTPUT')
        self.guard()
        need(not self.d.children(self.root,name),'WRITE_COLLISION')
        # One write attempt. An ambiguous response stops this run. A later run re-lists before reuse.
        m=self.d.create(self.root,name,data,mime)
        self.check(m)
        need(m['name']==name and m['sha256Checksum']==sha(data),'CREATED_HASH')
        self.files[name]=m
        need(self.read(name)==data,'OUTPUT_READBACK')
    def save(self,name,payload,blobs=None):
        data=archive(dict(payload,epoch=self.epoch,created_utc=utc(),receipt_name=name),blobs)
        self.put(name,data)
        return unbox(data)
    def resume(self,name):
        obj=unbox(self.read(name))
        need(obj['epoch']==self.epoch and obj['receipt_name']==name,'RECEIPT_SCOPE')
        return obj
