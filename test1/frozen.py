"""Verified continuation of the sealed Test1 workset. No Bronze enumeration."""
import gzip
import hashlib
import json
import re
import zipfile
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from bronze_auto.runtime import BRONZE_HASH, private, one, read_verified
from .catalog import digest, encode, ADMIN, FOLDER
from .jarvis.verify import require, sha
from .workset import label, route

PREFIX = 'T1-52916080494-'
RECEIPT = '1a016fa5a716bcf66c5b791056d04dd51b68187f8fd738c44c0c5fa03b3acf88'
COUNT = 205913


def checked(path, expected):
    require(path.is_file() and not path.is_symlink() and sha(path) == expected, 'FROZEN_HASH')
    return path


def open_evidence(folder, remote=None):
    """Pull only sealed metadata; never extract executable files from evidence."""
    folder = Path(folder)
    folder.mkdir(exist_ok=True, parents=True)
    def materialize(name, expected, link=None):
        require(Path(name).name == name and not name.startswith('.'), 'UNSAFE_PART')
        path = folder / name
        if not path.exists() and remote:
            d, dst = remote
            src = name if name.startswith(PREFIX) else PREFIX + name
            m = one(d, dst, src)
            require(not link or m['id'] == link, 'DRIVE_ID_DRIFT')
            b = read_verified(d, m)
            require(digest(b) == expected, 'TRANSFER_HASH')
            with path.open('xb') as f:
                f.write(b)
        return checked(path, expected)
    receipt = json.loads(materialize('receipt.json', RECEIPT).read_bytes())
    require(not receipt['production_commit'] and receipt['project']=='J099-CONVERT-T1', 'WRONG_STAGE')
    def registered(name):
        ref, = [f for f in receipt['files'] if f['name'] == PREFIX + name]
        return materialize(name, ref['sha256'], ref['id'])
    pack = registered('evidence.zip')
    with zipfile.ZipFile(pack) as z:
        index = z.read('receipts/'+PREFIX+'readback.json')
        require(digest(index) == receipt['input_revision'], 'INDEX')
        doc = json.loads(index)
        previous = '0'*64
        events = json.loads(z.read('private_state/master.json'))
        for event in events:
            key = event.pop('hash')
            require(event['previous'] == previous and digest(encode(event)) == key, 'PREDECESSOR')
            previous = key
        require(previous == receipt['ledger_head'], 'STALE_EVENT_HEAD')
        progress = json.loads(z.read('audit/progress.json'))
        todo = json.loads(z.read('audit/next.json'))
    require(doc['files'] == progress['files'] == COUNT and
            doc['scope'] == 'BRONZE_READ_ONLY' and doc['official_publish'] is False and
            digest(doc['root'].encode()) == BRONZE_HASH, 'SCOPE')
    work = registered('workset.jsonl.gz')
    require(sha(work) == todo['workset_sha'] == events[-1]['workset'], 'WORKSET')
    parts = [p for p in doc['parts'] if not p['name'].startswith(PREFIX+'pairs-')]
    def fetch(part):
        path = materialize(part['name'], part['sha256'], part['id'])
        require(path.stat().st_size == part['size'], 'SIZE')
    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(fetch, parts))
    return receipt, doc, events, progress, parts


def plan(folder, remote=None):
    folder = Path(folder)
    receipt, doc, events, progress, parts = open_evidence(folder, remote)
    attempts = Counter((e['task'], e['revision']) for e in events if e['event']=='PROBE_INTENT')
    observed = progress['files_by_probe']
    def lines(path):
        with gzip.open(folder/path) as stream:
            yield from map(json.loads, stream)
    parents = {doc['root']: []}
    for m in lines(PREFIX+'folders.jsonl.gz'):
        require(m['id'] not in parents and m['mimeType']==FOLDER and not m['trashed']
                and m['path'][-1]==m['name'] and len(m['parents'])==1, 'FOLDER_DRIFT')
        parents[m['id']] = m['path']
    require(len(parents)==doc['folders']+1, 'DIRECTORY_COUNT')
    for m in lines(PREFIX+'folders.jsonl.gz'):
        require(parents[m['parents'][0]] == m['path'][:-1], 'ORPHAN_DIRECTORY')
    meta = {}
    for p in parts:
        if p['name'].startswith(PREFIX+'files-'):
            for m in lines(p['name']):
                oid=m['id']
                require(oid not in meta and oid not in parents and len(m['parents'])==1 and
                        m['path'][0] not in ADMIN and m['path'][-1] == m['name'] and
                        parents[m['parents'][0]]==m['path'][:-1] and not m['trashed'], 'BINDING')
                meta[oid]=m
    require(len(meta)==COUNT and set(observed)<=meta.keys(), 'INVENTORY_MISMATCH')
    pairs=defaultdict(dict)
    singles=[]
    counted=Counter()
    for task in lines('workset.jsonl.gz'):
        m = meta.pop(task['id'])
        require((task['provider'],task['dataset_hint'])==label(m)
                and task['task']==digest(encode([receipt['project'],'BRONZE',m['id']]))
                and task['revision']==m['sha256Checksum'], 'TASK_BINDING')
        task.update(name=m['name'],path=m['path'],size=int(m['size']),parent=m['parents'][0],
                    observed=observed.get(m['id'],'NOT_PROBED'),used=attempts[task['task'],task['revision']])
        task['gate']=route(m)
        counted[task['provider']]+=1
        if task['dataset_hint']=='X17':
            role,period = re.fullmatch(r'R12_X17_(DATA|RUN)_(.+)\.csv',m['name']).groups()
            require(role not in pairs[period],'PAIR_DUPLICATE')
            pairs[period][role]=task
        else:
            singles.append((task,))
    require(not meta and len(pairs)==56 and all(set(p)=={'DATA','RUN'} for p in pairs.values()),'INCOMPLETE_BATCH')
    require(len(observed)==140 and COUNT-len(observed)==progress['not_probed'], 'PROBE_SCOPE')
    # Freeze the dispatch order. Pair jobs consume two inventory identities.
    singles.sort(key=lambda g:g[0]['observed']!='NOT_PROBED')
    groups=singles + [(p['DATA'],p['RUN']) for _,p in sorted(pairs.items())]
    return groups,dict(files=COUNT, tasks=len(groups), prior_observed=len(observed),
            unprobed=progress['not_probed'], sources=dict(counted), pairs=len(pairs),
            prior_exhausted=sum(v>=3 for v in attempts.values()), prior_attempts=sum(attempts.values()),
            predecessor=receipt['handoff_head'],ledger=receipt['ledger_head'],index=receipt['input_revision'],
            financial_coverage=None,research='HOLD',production_commit=False)
