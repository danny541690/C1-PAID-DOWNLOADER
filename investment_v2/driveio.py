"""Resolve the existing private tree through C1. Never create a new OAuth client."""
import json
from pathlib import Path
from bronze_auto.runtime import existing_drive,locations,one,private,read_verified,FOLDER
from bronze_auto.journal import ExistingDriveStore,digest
from .ledger import require,unpack

PROJECT='測試2_2027_0101'
SHARED='0.Shared_Chatgpt_Data'
CP_HASH='27919a508295106d8fd983283ae2eb29ec7bcecaeb3bb2de65d0e07b108b8494'
STATE_HASH='ea90637160d20a75ae5e14d0ebda7365b4a9c10585c381ba870f885e1863b4a7'

class Context:
    def __init__(self,d=None):
        self.d=d=d or existing_drive()
        self.bronze,_,project=locations(d)
        self.finance=private(d.get(self.bronze))['parents'][0]
        test=one(d,self.finance,'測試履歷')['id']
        self.root=one(d,test,PROJECT)['id']
        self.shared=one(d,self.root,SHARED)['id']
        self.sources={}
        self.folders={}
        self.stores={}
        def read(parent,name,optional=False):
            m=one(d,parent,name,optional)
            if m is None:
                self.sources[name]='MISSING_OPTIONAL'
                return None
            b=read_verified(d,m)
            self.sources[name]=dict(id=m['id'],sha256=digest(b))
            return b
        for name in ('00_START_HERE.md','AGENTS.md'):
            require(bool(read(self.shared,name)),'SHARED_RULES')
        state=json.loads(read(self.shared,'CURRENT_STATE.json'))
        require(state['project_id']=='J099-T2' and state['parent_folder_id']==self.root
                and state['shared_id']==self.shared and state['revision']==1
                and state['mode']=='PAUSED' and state['auto_resume'] is False,'RECONCILE_T2')
        for kind in ('handover','stop_receipt','acceptance'):
            r=state[kind]
            b=self.read(r)
            self.sources[kind]=dict(id=r['id'],sha256=digest(b))
            if kind=='handover':
                archived=json.loads(b)
                require(archived['handoff']==state['handoff'],'HANDOFF_DRIFT')
        self.runfolder=one(d,self.shared,'01_執行收據')['id']
        self.auditfolder=one(d,self.shared,'02_驗收與錯誤')['id']
        h=one(d,self.shared,'03_歷次交接')['id']
        require(not one(d,h,'T2_HANDOVER_0002.json',True),'NEW_HANDOFF_REQUIRES_RECONCILIATION')
        bs=one(d,self.bronze,'00_Shared_Data')['id']
        for parent,name in ((bs,'START_HERE.md'),(bs,'CURRENT_STATE.json'),(project,'QA007_CONTROL.json')):
            read(parent,name,True)
        journal=one(d,project,'BRONZE-AUTO')['id']
        require(not one(d,journal,'CHECKPOINT-000013444.json',True),'LEGACY_ADVANCED')
        b=read(journal,'CHECKPOINT-000013443.json')
        require(digest(b)==CP_HASH,'UNBOUND_LEGACY')
        cp=json.loads(b)
        require(cp['sequence']==state['handoff']['qa_sequence']==13443 and
                cp['state']['sha256']==state['handoff']['qa_state_sha256']==STATE_HASH,'LEGACY_STATE')
        self.cp=unpack(self.read(cp['state']))
        require(self.cp['stage']['state']=='CLOSED','LEGACY_BUSY')
        for f in ['AGENTS.md','policy.json']:
            self.sources['v2/'+f]=digest(Path(__file__).with_name(f).read_bytes())
        self.ledger=self.store(self.runfolder,'01_執行收據','IV2-ledger')
        self.audit=self.store(self.auditfolder,'02_驗收與錯誤','IV2-receipts')
        self.release=self.store(self.root,PROJECT,'IV2-releases')
    def read(self,ref):
        meta=private(self.d.get(ref['id']))
        if ref.get('parent'):
            require(meta['parents']==[ref['parent']],'PARENT_CHANGED')
        if ref.get('name'):
            require(meta['name']==ref['name'],'NAME_CHANGED')
        raw=read_verified(self.d,meta)
        require(digest(raw)==ref.get('sha256',ref.get('revision')) and
                len(raw)==int(ref['size']),'REVISION_CHANGED')
        return raw
    def child(self,parent,name):
        k=(parent,name)
        if k not in self.folders:
            meta=one(self.d,parent,name,True)
            if not meta:
                self.d.mkdir(parent,name)
                meta=one(self.d,parent,name)
            require(meta['mimeType']==FOLDER,'NOT_FOLDER')
            self.folders[k]=meta['id']
        return self.folders[k]
    def store(self,parent,parent_name,name):
        k=(parent,name)
        if k not in self.stores:
            self.stores[k]=ExistingDriveStore(self.d,self.child(parent,name),parent,
                                             expected_task_name=parent_name)
        return self.stores[k]
    def native(self,t,period):
        year=self.child(self.bronze,period[:4])
        provider=self.child(year,t['provider'])
        return self.store(provider,t['provider'],period[:7])
    def inventory(self):
        from .inventory import groups
        return groups(*(read_verified(self.d,one(self.d,self.root,n))
                      for n in ['J099_T2_Inventory_205913.zip','J099_T2_Handoff_69.zip']))
