from pathlib import Path
import sys,json,time,hashlib,statistics,tempfile
import argparse
a=argparse.ArgumentParser()
a.add_argument('--manifest',default='../Test1_inputs.private.json')
a.add_argument('--folder',default='../private_cache')
a.add_argument('--output',default='../benchmark.json')
args=a.parse_args()
from jarvis import hub
manifest=json.loads(Path(args.manifest).read_text())
results=[]
for cycle in range(3):
 for mode,work in [('separate',1),('serial',1),('parallel',2)]:
    with tempfile.TemporaryDirectory() as temp:
        state=Path(temp)
        start=time.perf_counter()
        res=[hub.run(m,args.folder,state,workers=work) for m in ([manifest] if mode!='separate' else [{'jobs':[j]}for j in manifest['jobs']])]
        wall=time.perf_counter()-start
        rc=[r['receipt'] for m in res for r in m['results']]
        if cycle==0 and mode=='separate':first=rc
        assert rc==first
        now=time.perf_counter()
        reuse=hub.run(manifest,args.folder,state,'maintain',work)
        repeat=time.perf_counter()-now
        assert reuse['pair_scans']==0 and all(r['action']=='REUSE' for r in reuse['results'])
        r=dict(cycle=cycle+1,mode=mode,workers=work,elapsed=round(wall,4),repeat=round(repeat,4),pair_scans=sum(m['pair_scans'] for m in res),unchanged_scans=reuse['pair_scans'],all_receipts_equal=True)
        print(r,flush=True);results.append(r)
summary={k:round(statistics.median([r['elapsed']for r in results if r['mode']==k]),3) for k in ['separate','serial','parallel']}
summary['reuse']=round(statistics.median([r['repeat']for r in results]),3)
Path(args.output).write_text(json.dumps(dict(local_only=True,days=['20261214','20261215'],median_seconds=summary,results=results),indent=2))
print(summary)
