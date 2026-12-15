"""Read an authenticated QA004 handover for a later program, without releasing data."""
import argparse,gzip,io,json,re,zipfile
from pathlib import Path
from .inventory import sha,need,encode,Stop
from .storage import unbox
from .repair_ledger import ticket_id,CLOSED,lines
from .repair_runner import PROJECT,PARENT,INPUT

def verified_backlog(blob,expected_sha,commit):
    """Use SHA and commit from an independently verified private folder/ledger."""
    need(sha(blob)==expected_sha and re.fullmatch(r'[0-9a-f]{40}',commit),'HANDOVER_DIGEST')
    meta=unbox(blob)
    config=dict(task=PROJECT,version=1,commit=commit,parent=PARENT,qa003_input=INPUT,raw_admission='HOLD')
    need(meta['epoch']==sha(encode(config)) and meta['commit']==commit and
         meta['raw_admission']=='HOLD' and meta['receipt_name']=='HANDOVER-'+meta['run']+'.zip','HANDOVER_BINDING')
    with zipfile.ZipFile(io.BytesIO(blob))as z:
        s=json.loads(z.read('summary.json'))
        need(s['source_input_sha256']==INPUT,'HANDOVER_INPUT')
        need(s['task']==PROJECT and s['raw_admission']=='HOLD' and s['released'] is False
             and s['commit']==commit and s['qa003_commit']==PARENT and s['run']==meta['run'],'HANDOVER_SCOPE')
        idx=json.loads(gzip.decompress(z.read('index.json.gz')))
        seen=set();pending=[]
        for closed,name in [(False,'next_round.jsonl.gz'),(True,'verified_replacements.jsonl.gz')]:
            with gzip.GzipFile(fileobj=z.open(name))as g:
                for line in g:
                    row=json.loads(line);key=row['ticket']
                    need(key not in seen and key==ticket_id(row['batch'],row['kind'],row['key']) and
                         row['step'] in idx['steps'] and row['batch'] in idx['inputs'] and
                         (row['status']in CLOSED)==closed and (row['action']=='RESOLVED_ISOLATED')==closed and
                         row['activated'] is False and row['raw_authorized'] is False,'HANDOVER_ROW')
                    seen.add(key)
                    if closed:need(row['bundle'] in idx['bundles'],'HANDOVER_BUNDLE')
                    else:
                        pending.append(dict(row,origin_commit=commit,origin_handover_sha256=expected_sha,
                           source_receipt=idx['inputs'][row['batch']],step_receipt=idx['steps'][row['step']],
                           evidence_bundle=idx['bundles'].get(row.get('bundle'))))
    need(len(pending)==s['queue_count']==meta['queue_size'] and
         len(seen)==len(pending)+s['closed_files_in_isolation'],'HANDOVER_COUNT')
    return pending

def main():
    cli=argparse.ArgumentParser()
    cli.add_argument('archive',type=Path)
    cli.add_argument('--sha256',required=True)
    cli.add_argument('--commit',required=True)
    cli.add_argument('--out',type=Path,required=True)
    args=cli.parse_args()
    items=verified_backlog(args.archive.read_bytes(),args.sha256,args.commit)
    with args.out.open('xb')as out:out.write(lines(items))
    print('Unresolved tickets exported privately:',len(items))

if __name__=='__main__':main()
