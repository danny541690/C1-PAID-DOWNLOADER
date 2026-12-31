"""Read-only inventory adapter. All outputs are private Test1 evidence."""
import gzip
import hashlib
import json
import os
import re
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from bronze_auto.runtime import (existing_drive, locations, private, one, read_verified,
                                 require, FOLDER)
from .jarvis import finance

DEST = 'd5f8867569aee3fa2597c87cef72d5eeed5125961e8060128b8d0b6dba29b29a'
ADMIN = {'00_Shared_Data', '01_GitHub'}


def digest(b):
    return hashlib.sha256(b).hexdigest()


def encode(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()


def stamp():
    return datetime.now(timezone.utc).isoformat()


def sink(d):
    folders, token = [], None
    while True:
        matches, token = d.page("trashed=false and 'me' in owners and mimeType='" + FOLDER
                                + "' and name='02_共用履歷與驗收'", token)
        folders.extend(m for m in matches if digest(m['id'].encode()) == DEST)
        if not token:
            break
    require(len(folders) == 1, 'UNREGISTERED_EVIDENCE_FOLDER')
    dst = private(folders[0])
    state = json.loads(read_verified(d, one(d, dst['id'], 'CURRENT_STATE.json')))
    require(state['project'] == 'J099-CONVERT-T1' and dst['parents'] == [state['folder_id']]
            and state['evidence_folder_id'] == dst['id'], 'HANDOFF_CHANGED')
    entry = read_verified(d, one(d, state['folder_id'], '00_START_HERE.md'))
    require(b'J099-CONVERT-T1' in entry and b'HOLD' in entry, 'SCOPE_CHANGED')
    return dst['id'], state


def save(d, dst, name, data):
    require(digest(dst.encode()) == DEST and re.fullmatch(r'T1-[0-9]+-[A-Za-z0-9.-]+', name),
            'INVALID_OUTPUT')
    prior = d.children(dst, name)
    if not prior:
        try:
            d.create(dst, name, data, 'application/gzip' if name.endswith('.gz') else 'application/json')
        except Exception:
            # Never repeat a POST after an uncertain result.
            pass
    obj = one(d, dst, name)
    require(read_verified(d, obj) == data, 'OUTPUT_MISMATCH')
    return dict(name=name, id=obj['id'], size=len(data), sha256=digest(data))


def children(d, parents):
    require(all(re.fullmatch(r'[\w-]+', p) for p in parents), 'BAD_PARENT')
    query = "trashed=false and (" + " or ".join("'" + p + "' in parents" for p in parents) + ")"
    token, seen, rows = None, set(), []
    while True:
        batch, token = d.page(query, token)
        rows.extend(batch)
        if not token:
            return rows
        require(token not in seen, 'PAGE_LOOP')
        seen.add(token)


def scan(d, root, workers=4):
    todo, seen, files, dirs = {root: []}, {root}, [], []
    with ThreadPoolExecutor(workers) as pool:
        while todo:
            ids = sorted(todo)
            groups = [ids[i:i+8] for i in range(0, len(ids), 8)]
            following = {}
            for group, page in zip(groups, pool.map(lambda g: children(d, g), groups)):
                for m in page:
                    p, = m['parents']
                    require(p in group and m['id'] not in seen and not m['trashed'], 'INCONSISTENT_TREE')
                    seen.add(m['id'])
                    path = todo[p]+[m['name']]
                    item = {k:m.get(k) for k in ('id','name','parents','mimeType','size','sha256Checksum',
                                                   'modifiedTime','version','shared','ownedByMe','trashed')}
                    item['path'] = path
                    if m['mimeType'] == FOLDER:
                        item['excluded'] = p == root and m['name'] in ADMIN
                        if not item['excluded']:
                            following[m['id']] = path
                        dirs.append(item)
                    else:
                        files.append(item)
            todo = following
            print('Inventory depth verified', len(dirs), len(files), flush=True)
    return sorted(dirs, key=lambda r:r['id']), sorted(files, key=lambda r:r['id'])


def xq_summary(data, run):
    days, issues, bad, missing = Counter(), Counter(), Counter(), Counter()
    start = next(finance._csv(run, finance.RUN_HEADER))[1][2]
    def observe(line, row):
        days[row[1]] += 1
        for n, value in enumerate(row[2:], 1):
            if not value or finance.MISSING.fullmatch(value):
                missing[n] += 1
            elif not finance.NUMBER.fullmatch(value) or len(value)>32:
                bad[n] += 1
    def issue(reason, *args, **kwargs):
        issues[reason] += 1
    # Only the observer consumes records. Do not construct financial layers.
    class Window:
        def __iter__(self):
            yield start
        def __contains__(self, day):
            return False
    for _ in finance._batch(data, run, Window(), [], issue, observe):
        raise ValueError('UNEXPECTED_TRANSFORM')
    return dict(days=days, issues=issues, invalid_numeric=bad, missing=missing,
                rows=sum(days.values()), status='REVIEW' if issues or bad or missing or not days
                else 'STRUCTURE_ONLY')


def xq(d, files, local):
    pairs = defaultdict(dict)
    for m in files:
        if m['path'][0] != 'XQ_Manual':
            continue
        match = re.fullmatch(r'R12_X17_(DATA|RUN)_(.+)\.csv', m['name'])
        if match:
            role, period = match.groups()
            pairs[period].setdefault(role, []).append(m)
    for period, roles in sorted(pairs.items()):
        report = dict(period=period, status='HOLD',
                      inputs={k:[x['id'] for x in v] for k,v in roles.items()})
        try:
            require(set(roles) == {'DATA','RUN'} and all(len(v)==1 for v in roles.values()),'PAIR')
            objects = [roles[k][0] for k in ('DATA','RUN')]
            if all((x['id'],x['sha256Checksum']) in local for x in objects):
                report.update(status='CHECK_LOCAL_REPLAY')
            else:
                report.update(xq_summary(*(read_verified(d, m) for m in objects)))
        except Exception as exc:
            report.update(error=type(exc).__name__, reason=getattr(exc,'reason',None))
        yield report


def inventory():
    require(os.environ['GITHUB_EVENT_NAME']=='workflow_dispatch' and
            os.environ['GITHUB_REF']=='refs/heads/codex/investment-v1-test1' and
            os.environ['GITHUB_RUN_ATTEMPT']=='1', 'ISOLATION_REQUIRED')
    d = existing_drive()
    d._rps = 5
    root, _, _ = locations(d)
    dst, state = sink(d)
    require(root == state['source_folder_id'], 'ROOT_CHANGED')
    run = os.environ['GITHUB_RUN_ID']
    prefix = 'T1-'+run+'-'
    meta = dict(run=run, commit=os.environ['GITHUB_SHA'], root=root, start=stamp(),
                scope='BRONZE_READ_ONLY', research='HOLD', official_publish=False,
                expected_financial_keys=None, parts=[])
    save(d,dst,prefix+'intent.json',encode(meta))
    dirs, files = scan(d,root)
    meta.update(folders=len(dirs), files=len(files), scan_end=stamp())
    def part(tag, records):
        content = gzip.compress(b''.join(encode(r)+b'\n' for r in records),compresslevel=5,mtime=0)
        meta['parts'].append(save(d,dst,prefix+tag+'.jsonl.gz',content))
    part('folders',dirs)
    for i in range(0,len(files),12000):
        part('files-%06d'%i,files[i:i+12000])
    save(d,dst,prefix+'inventory.json',encode(meta))
    print('Inventory readback complete',len(files),flush=True)
    manifest = json.loads(read_verified(d,one(d,dst,'Test1_inputs.private.json')))
    local = {(r['drive_id'],r['sha256']) for j in manifest['jobs'] for r in j['files'].values()}
    reports = []
    for i,record in enumerate(xq(d, files, local),1):
        reports.append(record)
        if i%8==0:
            part('pairs-%03d'%i,reports)
            reports=[]
            print('Pair checkpoint',i,flush=True)
    if reports:
        part('pairs-last',reports)
    meta.update(end=stamp(), metrics=d.metrics())
    save(d,dst,prefix+'readback.json',encode(meta))
    return dict(inventory=len(files), status='EVIDENCE_ONLY', research='HOLD')
