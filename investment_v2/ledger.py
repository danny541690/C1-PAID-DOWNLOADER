"""Single-writer event log. Reservations and successors use create-by-ID only."""
import gzip
import json
import datetime as dt
from collections import Counter, defaultdict
from bronze_auto.journal import canonical, digest, MissingObject, StaleWriter, IntegrityError

def stamp():
    return dt.datetime.now(dt.timezone.utc).isoformat()

def pack(x):
    return gzip.compress(canonical(x), compresslevel=4, mtime=0)

def unpack(b):
    return json.loads(gzip.decompress(b))

def require(cond, reason):
    if not cond:
        raise ValueError(reason)

def checked(store, ref):
    data=store.read(ref['id'],ref)
    require(digest(data)==ref['sha256'] and len(data)==int(ref['size']), 'READBACK_DRIFT')
    return data

def reserve(store, name, data, oid=None):
    return dict(id=oid or store.generate_id(), parent=store.folder_id,
                name=name, sha256=digest(data), size=len(data))

def put(store, ref, data):
    require(ref['parent']==store.folder_id and ref['sha256']==digest(data)
            and ref['size']==len(data),'RESERVATION_DRIFT')
    saved=store.write_once(ref['id'], ref['name'], data)
    require(checked(store,ref)==data and saved['id']==ref['id'],'WRITE_READBACK')
    return ref

def summary(state):
    lanes=defaultdict(Counter)
    periods=defaultdict(list)
    errors={}
    accepted={}
    for k,r in state['jobs'].items():
        lanes[r['provider']][r['status']]+=1
        if r.get('error'):
            errors[k]=r['error']
        if r.get('bronze'):
            accepted[k]=r['bronze']
        if r.get('period') and r.get('bronze'):
            periods[r['provider']+'/'+r['dataset']].append(r['period'])
    require(sum(sum(c.values()) for c in lanes.values())==len(state['jobs']),'LEDGER_DRIFT')
    return dict(total=len(state['jobs']),lanes=dict(lanes),latest={k:max(v) for k,v in periods.items()},
                accepted=accepted, open_errors=errors, history=state.get('cursor',0),
                history_issues=state.get('history_issues',0),quality='UNKNOWN',research='HOLD',
                releases=state.get('releases',{}))

def blank():
    return dict(project='J099-IV2',jobs={},attempts={},cursor=0,releases={},history=[],quota=[],
                control={'auto':False},unknown=[],pending={})

class Book:
    """Each checkpoint contains events + bounded hot projection, not the physical corpus.
    Large historical results are in immutable segments. Competing writers cannot
    mint distinct successors because the previous checkpoint owns the next ID.
    """
    def __init__(self,store,run,epoch,rev,scope,readonly=False):
        self.store,self.run,self.epoch,self.rev,self.scope=store,run,epoch,rev,scope
        self.seq=0
        self.head=None
        self.state=blank()
        self.readonly=readonly
        self.slot=None
        self.events=[]
        if hasattr(store,'drive'):
            rows=store.drive.children(store.folder_id)
            refs=[store.get(x['id']) for x in sorted(
                (m for m in rows if m['name'].startswith('IV2-CP-')),key=lambda x:x['name'])[-2:]]
            names=[m['name'] for m in rows if m['name'].startswith('IV2-CP-')]
        else:
            allrefs=sorted((m for m in store.children() if m['name'].startswith('IV2-CP-')),key=lambda x:x['name'])
            refs=allrefs[-2:]
            names=[m['name'] for m in allrefs]
        require(sorted(names)==[self.name(i+1) for i in range(len(names))],'CHAIN_GAP_OR_FORK')
        if refs:
            self.head=refs[-1]
            cp=unpack(checked(store,self.head))
            self.seq=cp['sequence']
            require(self.seq==len(names) and cp['state']['project']=='J099-IV2','INVALID_HEAD')
            if self.seq>1:
                prev=unpack(checked(store,refs[-2]))
                require(prev['slot']==self.head['id'] and prev['sequence']==self.seq-1 and
                        cp['previous']['id']==refs[-2]['id'] and
                        cp['previous']['sha256']==refs[-2]['sha256'],'PARENT_FENCE')
            require(readonly or cp['epoch']<epoch or
                    (cp['epoch']==epoch and cp['run']==run and cp['rev']==rev),'STALE_WORKER')
            self.slot=cp['slot']
            self.state=cp['state']
            try:
                store.get(self.slot)
            except MissingObject:
                pass
            else:
                raise StaleWriter('SUCCESSOR_ALREADY_PRESENT')
        elif not readonly:
            # Only bootstrap from the one existing, serialized Hub.
            self.slot=store.generate_id()
    @staticmethod
    def name(i):
        return 'IV2-CP-%09d.json.gz'%i
    def log(self,kind,**details):
        self.events.append(dict(kind=kind,at=stamp(),**details))
    def commit(self,kind,**details):
        require(not self.readonly,'READ_ONLY')
        self.log(kind,**details)
        if self.head:
            require(self.store.get(self.head['id'])['sha256']==self.head['sha256'],'STALE_PARENT')
        elif any(x['name']==self.name(1) for x in self.store.children()):
            raise StaleWriter('ROOT_EXISTS')
        nxt=self.store.generate_id()
        data=pack(dict(sequence=self.seq+1,previous=self.head,slot=nxt,run=self.run,epoch=self.epoch,
                       rev=self.rev,scope=self.scope,state=self.state,events=self.events))
        ref=reserve(self.store,self.name(self.seq+1),data,self.slot)
        put(self.store,ref,data)
        self.head=ref
        self.seq+=1
        self.slot=nxt
        self.events=[]
        return ref
    def stage(self,values):
        # Persist intent for the entire batch before writes. Unresolved writes
        # are only looked up by ID on restart. They are never blindly sent twice.
        require(not self.state['pending'],'UNRECONCILED_WRITES')
        specs={}
        for k,(name,body,metadata) in values.items():
            ref=reserve(self.store,name,body)
            specs[k]=dict(ref=ref,metadata=metadata)
        self.state['pending']=specs
        self.commit('SAVE_INTENT',keys=sorted(specs))
        for k,entry in specs.items():
            put(self.store,entry['ref'],values[k][1])
        return specs
    def recover(self,apply):
        for k,item in list(self.state['pending'].items()):
            try:
                data=checked(self.store,item['ref'])
            except MissingObject:
                self.state.setdefault('uncertain',{})[k]=item
                self.log('UNRESOLVED_WRITE',key=k,ref=item['ref'],level='L4')
            else:
                apply(k,item,data)
            del self.state['pending'][k]
        for k,item in list(self.state.get('uncertain',{}).items()):
            try:
                data=checked(self.store,item['ref'])
            except MissingObject:
                continue
            apply(k,item,data)
            del self.state['uncertain'][k]
