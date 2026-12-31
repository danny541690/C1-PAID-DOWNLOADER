"""One existing Hub, three modes. Retain all measurements as isolated evidence."""
from pathlib import Path
import json
from .jarvis import hub
from .jarvis.verify import require
from .lineage_adapter import audit
from .workset import freeze,load
from .batch import local_batch
from bronze_auto.runtime import existing_drive
from bronze_auto.runtime import BRONZE_HASH
from .catalog import digest


def run(args):
    mode=args.mode
    state=Path(args.state)
    if args.recheck:
        require(mode=="repair" and not args.index and not args.manifest,"RECHECK_ONLY")
        from .review import recheck
        return recheck()
    if args.index:
        require(args.sha256 and args.root and digest(args.root.encode())==BRONZE_HASH,'ROOT_OR_HASH')
        prior={}
        if args.previous:
            require(args.previous_sha,'PREVIOUS_UNSEALED')
            base,prior,_=load(args.previous,args.previous_sha)
            require(base['root']==args.root,'PREVIOUS_SCOPE')
        e=freeze(args.index,args.sha256,state,args.root,prior,mode)
        result=dict(index=e['sha256'],actions=e['actions'],files=e['files'],research='HOLD')
        if args.cache:
            existing_drive()  # register the pinned transport module for vendor parsers, no OAuth call
            doc,files,_=load(args.index,args.sha256)
            result['batch']=local_batch(files,args.cache,state,doc['run'],mode,workers=args.workers)
        return result
    require(args.manifest and args.folder,'FROZEN_MANIFEST_REQUIRED')
    require(mode!='repair' or args.day,'REPAIR_DAY')
    manifest=json.loads(Path(args.manifest).read_bytes())
    require(digest(manifest['source_root'].encode())==BRONZE_HASH,'BRONZE_ROOT')
    pairs={(j['files']['xq_data']['sha256'],j['files']['xq_run']['sha256']) for j in manifest['jobs']}
    summary=hub.run(manifest,args.folder,state,mode,min(len(pairs),args.workers),args.day)
    if not args.day and all(r['action']!='HOLD' for r in summary['results']):
        graph=audit(args.manifest,args.folder,state)
        hub.put(state/('graph-'+graph['ledger_head']+'.json'),graph)
    return dict(research='HOLD',pairs=summary['pair_scans'],actions=[r['action'] for r in summary['results']])
