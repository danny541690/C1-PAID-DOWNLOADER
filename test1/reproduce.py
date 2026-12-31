"""Reproduce up to eight pinned days once. Local output only. No cloud writes."""
import argparse,json,subprocess,sys,os
from pathlib import Path
from jarvis import hub
from jarvis.verify import require
from run import pull

def replay(m,folder,state,drive=None,workers=1):
    hub.policy()
    if drive:
        entries=drive.children(m['start_folder'],'00_START_HERE.md')
        require(len(entries)==1,'START_ENTRY_NOT_UNIQUE')
        doc=drive.read(entries[0]['id']).decode('utf-8-sig')
        require('J099-CONVERT-T1' in doc and 'HOLD' in doc,'STALE_OR_WRONG_SCOPE')
        pull(m,folder,drive)
    outcome=hub.run(m,folder,state,'bootstrap',workers)
    if any(x['action']=='HOLD' or x.get('receipt',{}).get('source_status')=='PARTIAL' for x in outcome['results']):
        raise ValueError('PARTIAL_SEE_LOCAL_LEDGER')
    replay=hub.run(m,folder,state,'maintain',workers)
    require(replay['pair_scans']==0 and all(x['action']=='REUSE' for x in replay['results']),'NOT_IDEMPOTENT')
    for x in outcome['results']:
        path=Path(state)/x['candidate']
        with (path/'gold.jsonl').open(encoding='utf8') as stream: sample=json.loads(next(stream))
        traced=hub.verified_trace(path,sample['id'])
        require(len(traced['ancestors'])==6,'EXPECTED_SIX_ANCESTORS')
        raw=next(x for x in traced['ancestors'] if x.startswith('raw:'))
        require(sample['id'] in hub.verified_trace(path,raw)['descendants'],'NO_REVERSE_PATH')
    result={'scope':'LOCAL_TEST_ONLY','research':'HOLD','production_commit':False,
            'days':[r['day'] for r in replay['results']],'action':[r['action'] for r in outcome['results']],
            'checks':['replay_no_parse','readback','sampled_trace_both_directions'],
            'ledger_head':replay['ledger_head']}
    hub.put(Path(state)/'replay_summary.json',result)
    return result

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--manifest',default='../Test1_inputs.private.json')
    ap.add_argument('--folder',default='../private_cache')
    ap.add_argument('--state',default='../private_state')
    ap.add_argument('--from-existing-hub',action='store_true')
    ap.add_argument('--workers',type=int,default=1)
    args=ap.parse_args()
    subprocess.run([sys.executable,'-B','run.py','selftest'],cwd=hub.HOME,check=True)
    drv=None
    if args.from_existing_hub:
        from bronze_auto.runtime import existing_drive
        drv=existing_drive()
    result=replay(json.loads(Path(args.manifest).read_text(encoding='utf8')),args.folder,args.state,drv,args.workers)
    print(json.dumps(result,indent=2))
if __name__=='__main__':main()
