"""One pinned, non-production, private comparison. Public output is fixed codes only."""
from pathlib import Path
import io
import json
import os
import sys
import traceback
from http.client import HTTPSConnection
from zipfile import ZipFile, ZIP_DEFLATED

sys.path.insert(0,str(Path(__file__).resolve().parent / 'jarvis099_bronze_migration'))
import audit41
import evidence41
import plan41
import publish41
import repair41
import transfer
from journal import locate, child, sha, require, now, encode, Hold, one
from drive import Drive, DriveError, FOLDER

ROOT = Path(os.environ['RUNNER_TEMP']) / 'single-review'
BASE = '0068c603d8fb71832b9b5bfeb808c83c602e8501'
CP = '2de3076c635d9c6c8ec4327908b85d0f71638eb9cfdb9165b54a05ff4e5b1138'
STATE = 'c6551b35d77aa5273d9797f6d1cb5c9420bb6aed2c70a860eb101deedd397568'
PLAN = '92bef2729bd14f6067f4c33086d410304d118ac5570211901854aad59d06a018'
FOLDER_PIN = 'be5f3fc2b5dfedfe8add8c66b8788e6edc9fea0fc2826aebb7f1e4f6d85520fa'
ZIP_PIN = '526a80b32990e85c3d6c5a1609a81ffbff799f2c701bb9065d0341f8330750f6'
OUTPUT_PIN = '922ca4317820cee2ebfcbcaf7ac572518f334709c734debc70d413845dac57cf'
SOURCE_PIN = 'ef491dcafd733f1c6f896128ea694d25fd7da167aca3d015a92958a95821b0ab'
PACK = 'c90b8bf6bbee6634e46a290af2794034dd44eb664f056d424f29a921d7f2d550'
PROGRAM = '9660905a8aa1b9ca207ee8e98a2c530ae3f080af0ea00ce6f8192916c208f6d2'


def pinned(d, parent, pin, folder):
    item = one([m for m in d.children(parent) if sha(m['id'].encode()) == pin], 'private_binding')
    require(item['parents'] == [parent] and item['ownedByMe'] and not item['shared']
            and not item['trashed'] and (item['mimeType'] == FOLDER) == folder, 'private_scope')
    return item['id']


def locations(d):
    data = locate(d)
    entry = child(d,data[0]['task_folder_id'],'Analysis_41_20261215')['id']
    parent = pinned(d,entry,FOLDER_PIN,True)
    return data, pinned(d,parent,ZIP_PIN,False), pinned(d,parent,OUTPUT_PIN,True)


def extract(raw, dest):
    require(sha(raw)==PACK, 'package_digest')
    with ZipFile(io.BytesIO(raw)) as archive:
        require(len(archive.namelist())==len(set(archive.namelist()))==29, 'package_count')
        expected = {}
        for line in archive.read('SHA256SUMS').decode().splitlines():
            h,name = line.split(None,1)
            expected[name.removeprefix('./')] = h
        require(set(expected)==set(archive.namelist())-{'SHA256SUMS'}
                and expected['check_case41.py']==PROGRAM, 'program_binding')
        for name,digest in expected.items():
            content = archive.read(name)
            require(sha(content)==digest and not name.startswith('/') and '..' not in Path(name).parts,
                    'file_digest')
            if name in ('check_case41.py','test_case41.py') or (
                    name.startswith(('input/','twse/')) and name.endswith(('.csv','.json','.gz'))):
                target = dest/name
                target.parent.mkdir(parents=True,exist_ok=True)
                with target.open('xb') as out:
                    out.write(content)


def activity(d, parent, sid):
    # Query only the old dispatch interval and the already pinned destination.
    # No additional scopes. No response headers, tokens or actor names in evidence.
    conn = HTTPSConnection('driveactivity.googleapis.com',timeout=30)
    q = dict(ancestorName='items/'+parent,pageSize=100,
             filter='time >= "2026-12-14T14:43:18Z" AND time <= "2026-12-14T18:26:34Z" AND detail.action_detail_case:CREATE')
    info = dict(query=q, checked=now(), pages=0, matches=[], complete=False)
    try:
        for _ in range(5):
            conn.request('POST','/v2/activity:query',encode(q),
                         {'Authorization':'Bearer '+d._token(),'Content-Type':'application/json'})
            with conn.getresponse() as response:
                info['http']=response.status
                body=json.loads(response.read())
                if response.status!=200:
                    info['error']=body.get('error',{}).get('status','unavailable')
                    break
            info['pages']+=1
            for event in body.get('activities',[]):
                for action in event.get('actions',[]):
                    item=action.get('detail',{}).get('create',{}).get('copy',{}).get('originalObject',{})
                    if item.get('driveItem',{}).get('name')=='items/'+sid:
                        info['matches'].append({'time':action.get('timestamp'),
                            'target':action.get('target',{}).get('driveItem',{}).get('name')})
            if not body.get('nextPageToken'):
                info['complete']=True
                break
            q=dict(q,pageToken=body['nextPageToken'])
    except Exception as e:
        info['error']=type(e).__name__
    finally:
        conn.close()
    return info


def prepare(d):
    ROOT.mkdir(mode=0o700)
    data, archive, output = locations(d)
    require(not d.children(output), 'prior_evidence')
    cp,state,cfile,sfile,result,index=data
    require(cfile['sha256Checksum']==CP==sha(encode(cp)) and sfile['sha256Checksum']==STATE
            and cp['revision']==state['checkpoint_revision']==5232 and cp['status']=='PARTIAL_HOLD',
            'changed_controls')
    s=cp['r3']['repair41']
    require(s['sha']==BASE and s['plan_hash']==PLAN and not s.get('inflight')
            and cp['r3']['owner']['run_id']==49454454875, 'changed_predecessor')
    # The Git tree of the R4.1 reader is verified before use. Keep its version
    # distinct from this non-production diagnostic job's commit in the receipt.
    reader=plan41.Reader(d,cp,dict(sha=BASE))
    reader.cfile,reader.sfile,reader.result,reader.index=cfile,sfile,result,index
    reader.folder,reader.task=reader.r['evidence_folder'],cp['task_folder_id']
    reader.guard=lambda: None
    b=plan41.read_base(reader)
    gate=repair41.replay(reader,b)
    require(audit41.validate_audit(reader,PLAN,plan41.head(reader.r))==cp['status']
            and publish41.consistent(reader,cp['status']), 'publication_unverified')
    sid,= [k for k,v in gate.latest.items() if v['state']!='VERIFIED']
    row=gate.latest[sid]
    case=gate.cases[sid]
    require(sha(sid.encode())==SOURCE_PIN and row['attempts']==1
            and row['state']=='COPY_RESULT_UNKNOWN' and not row['target_id']
            and not case['reserved_target_id'] and case['actions']==[plan41.LEGACY]
            and len(gate.latest)==205077 and len(gate.used)==205076
            and evidence41.probe_visible(d,reader.r['probe']), 'exception_scope')
    live=d.get(sid)
    require(transfer.same_source(case['source'],live) and not live['trashed']
            and row['op']==case['original']['op']==transfer._op(case['source'],case['parent']),
            'source_changed')
    target=d.get(case['parent'])
    require(target['capabilities']['canListChildren'] and not target['trashed']
            and target['ownedByMe'] and not target['shared'],'parent_access')
    extract(d.read(archive),ROOT/'input')
    report=dict(run=os.environ['GITHUB_RUN_ID'],driver_sha=os.environ['GITHUB_SHA'],reader_sha=BASE,
                control=CP,state=STATE,plan=PLAN,ledger_head=plan41.head(reader.r),
                protected_digest=s['verified_digest'],verified=len(gate.used),status=cp['status'],
                source=live,op=row['op'],parent=case['parent'],attempts=row['attempts'],
                marker_visible=True,publication_consistent=True,source_verified=True,
                activity=activity(d,case['parent'],sid),time=now(),market_writes=0)
    (ROOT/'preflight.json').write_bytes(encode(report))
    print('Canonical replay and private program checks passed',flush=True)


def archive_results(d):
    data, _, output=locations(d)
    require(data[2]['sha256Checksum']==CP and not d.children(output),'changed_scope')
    stream=io.BytesIO()
    with ZipFile(stream,'w',compression=ZIP_DEFLATED) as archive:
        for file in [ROOT/'preflight.json', ROOT/'exit.txt', *(ROOT/'one_day').glob('*')]:
            require(file.is_file() and not file.is_symlink(),'output_type')
            archive.write(file,file.name)
    raw=stream.getvalue()
    require(len(raw)<5_000_000,'output_limit')
    meta=d.create(output,'isolated-'+os.environ['GITHUB_RUN_ID']+'.zip',raw,'application/zip')
    require(meta['parents']==[output] and meta['ownedByMe'] and not meta['shared']
            and d.read(meta['id'])==raw, 'archive_readback')
    print('Private result read back. Comparison exit', (ROOT/'exit.txt').read_text().strip())


if __name__=='__main__':
    try:
        if sys.argv[1]=='prepare':
            prepare(Drive())
        elif sys.argv[1]=='archive':
            archive_results(Drive())
        else:
            raise Hold('unknown_mode')
    except Exception as e:
        print('Stopped',e.reason if isinstance(e,DriveError) else str(e) if isinstance(e,Hold)
              else type(e).__name__,[f.lineno for f in traceback.extract_tb(e.__traceback__)[-3:]])
        sys.exit(1)
