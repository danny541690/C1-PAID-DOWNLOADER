"""Freeze a file census in Test1's existing event log. No QA007 writes."""
import gzip
import json
import os
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path
from bronze_auto.scheduler import lane_for
from .catalog import ADMIN, FOLDER
from .jarvis import hub
from .jarvis.verify import require, sha, digest, canonical
from .universe import BLOCKS
from datetime import datetime

def load(index, expected_sha):
    index=Path(index)
    require(sha(index)==expected_sha,'INDEX_HASH')
    doc=json.loads(index.read_bytes())
    require(doc['official_publish'] is False and doc['scope']=='BRONZE_READ_ONLY' and
            doc['research']=='HOLD' and doc['scan_end'],'UNBOUND_SCOPE')
    parents={doc['root']:[]}
    files={}
    pairs=[]
    for part in doc['parts']:
        name=part['name']
        path=index.parent/name
        prefix='T1-'+doc['run']+'-'
        require(Path(name).name==name and name.startswith(prefix) and not path.is_symlink()
                and path.stat().st_size==part['size'] and sha(path)==part['sha256'],'PART_MISMATCH')
        with gzip.open(path) as f:
            for line in f:
                m=json.loads(line)
                if name.startswith(prefix+'pairs-'):
                    pairs.append(m)
                    continue
                oid=m['id']
                require(oid not in files and oid not in parents and m['path'][-1]==m['name']
                        and m['trashed'] is False and len(m['parents'])==1,'TREE_CONFLICT')
                if m['mimeType']==FOLDER:
                    require(m['excluded']==(len(m['path'])==1 and m['name'] in ADMIN),'UNAPPROVED_EXCLUSION')
                    parents[oid]=m['path']
                    files[oid]=m
                else:
                    files[oid]=m
    for m in files.values():
        require(parents.get(m['parents'][0])==m['path'][:-1] and
                (len(m['path'])==1 or m['path'][0] not in ADMIN),'PATH_DRIFT')
    for oid in parents:
        files.pop(oid,None)
    require(len(files)==doc['files'] and len(parents)==doc['folders']+1,'INCOMPLETE_TREE')
    return doc,files,pairs


def label(m):
    path=m['path']
    provider=path[0] if path[0]=='XQ_Manual' else path[1] if len(path)>=3 else 'OTHER'
    name=m['name']
    if provider=='XQ_Manual':
        ds='X17' if re.fullmatch(r'R12_X17_(RUN|DATA)_.*\.csv',name) else 'manual_other'
    elif provider=='TDCC' and name.startswith('distribution_'):
        ds='distribution'
    elif provider=='TAIFEX' and name.startswith('HISTORY_'):
        ds=name.split('_')[1]
    elif '__' in name:
        ds=name.split('__')[0]
    elif name.startswith('R3_') and re.match(r'R3_(.+?)_\d{4}-\d{2}',name):
        ds=re.match(r'R3_(.+?)_\d{4}-\d{2}',name).group(1)
    elif name.startswith('ANNUAL_'):
        ds=name.split('_')[1]
    elif name.startswith('NDC_SOURCE_ROWS'):
        ds='SOURCE_ROWS'
    else:
        ds='archive_pending' if name.lower().endswith('.zip') else 'unclassified'
    return provider,ds


def route(m, previous=None):
    version=m.get('sha256Checksum')
    if not m.get('ownedByMe') or m.get('shared') is not False:
        return 'HOLD_SCOPE'
    if not re.fullmatch('[0-9a-f]{64}',version or '') or not int(m.get('size') or 0):
        return 'HOLD_IDENTITY'
    if previous:
        require(previous['id']==m['id'],'IDENTITY')
        if previous.get('sha256Checksum')!=version:
            return 'REVISION_BRONZE'
        if previous.get('parents')!=m['parents'] or previous.get('size')!=m['size']:
            return 'CHECK_BINDING'
        if previous.get('verified_receipt') and previous.get('rule_current') is True:
            return 'CONFIRM_RECEIPT'
    return 'PROBE_BRONZE'


def freeze(index, expected_sha, state, root, previous=None, mode='bootstrap'):
    cfg=hub.policy()
    doc,files,pairs=load(index,expected_sha)
    require(doc['root']==root and mode in ('bootstrap','maintain','repair'),'ROOT_OR_MODE')
    previous=previous or {}
    task=cfg['project']+'/inventory/'+root
    rule=digest([sha(Path(__file__)),sha(Path(__file__).with_name('universe.py'))])
    key=digest([task,expected_sha,rule,digest(previous)])
    state=Path(state)
    with hub.lease(state),closing(sqlite3.connect(state/'ledger.sqlite')) as db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('create table if not exists event(seq integer primary key,record text not null,hash text unique not null)')
        events=hub.history(db)
        past=[x for x in events if x.get('key')==key]
        out=state/('work-'+key)
        if past and past[-1]['event']=='INDEX':
            require(sha(out)==past[-1]['sha256'],'WORKSET_CORRUPT')
            return past[-1]
        attempts=sum(x['event']=='SCAN_INTENT' and x['task']==task and
                     x['revision']==expected_sha for x in events)
        meta=dict(task=task,key=key,revision=expected_sha,implementation=rule,
                  mode=mode,run=doc['run'],attempt=attempts or 1)
        if not past:
            require(attempts<3,'ATTEMPT_LIMIT')
            meta['attempt']=attempts+1
            hub.append(db,events,'SCAN_INTENT',meta)
        totals=Counter()
        paths=Counter(tuple(r['path']) for r in files.values())
        providers=defaultdict(Counter)
        scopes=defaultdict(Counter)
        refs=defaultdict(list)
        for x in pairs:
            for ids in x['inputs'].values():
                for i in ids:
                    require(i in files and label(files[i])==('XQ_Manual','X17') and not refs[i],
                            'BAD_PAIR_BINDING')
                    refs[i].append(x['status'])
        now=datetime.fromisoformat(doc['start'])
        temp=out.with_suffix('.tmp')
        with temp.open('wb') as stream,gzip.GzipFile(filename='',mode='wb',fileobj=stream,mtime=0,compresslevel=3) as writer:
            for i,m in files.items():
                provider,ds=label(m)
                action=route(m,previous.get(i))
                if paths[tuple(m['path'])]>1:
                    action='HOLD_PATH_COLLISION'
                if action=='PROBE_BRONZE' and i in refs:
                    action='X17_'+refs[i][0]
                if action=='PROBE_BRONZE' and provider not in BLOCKS:
                    action='HOLD_CONTRACT'
                lane=lane_for({'task':{'window':'latest' if i not in previous and mode=='maintain'
                                         else 'history'}},now,acceptance=True)
                totals[action]+=1
                providers[provider][action]+=1
                scopes[(provider,ds)][action]+=1
                row=dict(id=i,task=digest([cfg['project'],'BRONZE',i]),revision=m['sha256Checksum'],
                         provider=provider,dataset_hint=ds,action=action,lane=lane)
                writer.write((canonical(row)+'\n').encode())
        seal=sha(temp)
        if out.exists():
            require(sha(out)==seal,'INDEX_CONFLICT')
            temp.unlink()
        else:
            os.link(temp,out)
            temp.unlink()
        with gzip.open(out) as rd:
            require(sum(1 for _ in rd)==len(files) and sha(out)==seal,'INDEX_READBACK')
        scope=[dict(provider=p,hint=ds,actions=dict(c),E=None,V=None,
                    requires=BLOCKS.get(p,['source_contract'])) for (p,ds),c in sorted(scopes.items())]
        result=dict(work=out.name,sha256=seal,files=len(files),actions=dict(totals),
                    removed_pending=sorted(set(previous)-set(files)),providers=dict(providers),
                    scopes=scope,financial_coverage=None,research='HOLD')
        hub.append(db,events,'INDEX',meta|result)
        hub.views(state,events)
        hub.put(state/'latest.json',dict(ledger_head=events[-1]['hash'],research='HOLD',
                                         production_commit=False,run=doc['run']))
        return events[-1]
