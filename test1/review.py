"""One specific isolated transport incident. Reread the frozen original, never a website."""
import os
import gzip
import json
from .catalog import digest, encode, save, sink, stamp
from .contracts import probe
from bronze_auto.runtime import existing_drive, locations, private, one, read_verified, require

PLAN='cf78262d85fbcc087f353fc93bc495bb95523fd9cd5c582d196a07cae878abe1'
INDEX='a24a0b9968c419ba48955ee1732bea5dfb05b3e2aa3963c7be3c44205bcf9f88'


def recheck():
    require(os.environ['GITHUB_EVENT_NAME']=='workflow_dispatch' and
            os.environ['GITHUB_REF']=='refs/heads/codex/investment-v1-test1' and
            os.environ['GITHUB_RUN_ATTEMPT']=='1','ISOLATION_REQUIRED')
    d=existing_drive()
    dst,state=sink(d)
    root,_,_=locations(d)
    def read(name,expected):
        raw=read_verified(d,one(d,dst,name))
        require(digest(raw)==expected,'BINDING')
        return raw
    plan=json.loads(read('T1-52916080494-review.json',PLAN))
    doc=json.loads(read(plan['source_index'],INDEX))
    require(root==doc['root']==state['source_folder_id'] and plan['allow_publish'] is False
            and plan['attempt']==2 and plan['event']['attempt']==1,'PLAN')
    part,=[x for x in doc['parts'] if x['name']==plan['input']]
    entries=gzip.decompress(read(part['name'],part['sha256'])).splitlines()
    obj,=[r for r in map(json.loads,entries) if r['id']==plan['event']['id']]
    require(obj['sha256Checksum']==plan['event']['revision'] and obj['path'][1]=='MOPS',
            'WRONG_OBJECT')
    parent=root
    for name in obj['path'][:-1]:
        parent=one(d,parent,name)['id']
    require(obj['parents']==[parent],'LOCATION')
    prefix='T1-'+doc['run']+'-transport2'
    require(not d.children(dst,prefix+'-intent.json') and not d.children(dst,prefix+'.json'),
            'PREVIOUS_ATTEMPT_RECONCILE_ONLY')
    event=dict(plan=PLAN,predecessor=plan['event']['hash'],attempt=2,task=plan['event']['task'],
               run=os.environ['GITHUB_RUN_ID'],commit=os.environ['GITHUB_SHA'],started=stamp(),
               research='HOLD',source=obj['id'],revision=obj['sha256Checksum'])
    save(d,dst,prefix+'-intent.json',encode(event))
    try:
        raw=read_verified(d,obj)
        event.update(size=len(raw),sha256=digest(raw),probe=probe(obj,raw),identity='VERIFIED')
    except Exception as exc:
        event.update(identity='HOLD',reason=type(exc).__name__)
    event.update(end=stamp(),metrics=d.metrics())
    save(d,dst,prefix+'.json',encode(event))
    require(event['identity']=='VERIFIED','UNRESOLVED_IDENTITY')
    return dict(scope='SINGLE_READBACK',identity=event['identity'],research='HOLD')
