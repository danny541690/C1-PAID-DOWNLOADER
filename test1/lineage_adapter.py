"""Audit sealed Test1 candidates using the unchanged Bronze Auto R5.2 lineage API.

No production writes. Run with both the pinned worker and Test1 on PYTHONPATH.
Source IDs are bound by digest to private intents. Dates and artifact hashes
are never used to infer point-in-time availability or a financial population.
"""
import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date
from pathlib import Path

from bronze_auto import lineage as L
from .jarvis import hub
from .jarvis.verify import canonical, data, digest, require, sha


def read(path):
    return json.loads(path.read_text(encoding='utf8'))


def audit_rows(dest, day, inputs):
    """Verify both directions for every candidate, not only a sample."""
    sources = {'sha256:' + x['sha256'] for x in inputs.values()}
    require(len(sources) == 4, 'AMBIGUOUS_SOURCE_DIGEST')
    parents, children, layer = {}, defaultdict(set), {k: 'bronze' for k in sources}
    gold = set()
    for name, prior in [('raw','bronze'), ('silver','raw'), ('gold','silver')]:
        for row in data(dest, name):
            key = row['id']
            p = set(row['parents'])
            require(row['day'] == day and key not in layer and len(p) == len(row['parents'])
                    and p and all(layer.get(k) == prior for k in p), 'UNBOUND_OR_DUPLICATE_EDGE')
            if name != 'raw':
                require(row['known_at'] is None and row['pit_ready'] is False, 'PIT_WAS_PROMOTED')
            layer[key] = name
            parents[key] = p
            for k in p:
                children[k].add(key)
            if name == 'gold':
                gold.add(key)

    def closure(links, key):
        found, todo = set(), [key]
        while todo:
            for k in links.get(todo.pop(), ()):
                if k not in found:
                    found.add(k)
                    todo.append(k)
        return found

    upstream = {key: set() for key in sources}
    for key in gold:
        chain = closure(parents, key)
        require(Counter(layer[k] for k in chain) == {'bronze':3, 'raw':2, 'silver':1},
                'INCOMPLETE_GOLD_ANCESTRY')
        for k in chain & sources:
            upstream[k].add(key)
    for k in sources:
        require(closure(children,k) & gold == upstream[k], 'REVERSAL_FAILED')
    return dict(day=day, nodes=dict(Counter(layer.values())), edges=sum(map(len, parents.values())),
                gold_checked_both_ways=len(gold), pit_eligible=0)


def audit(manifest, folder, state):
    """Pass paths to the private manifest, native cache, and Test1 ledger."""
    state, folder = Path(state).resolve(), Path(folder).resolve()
    cfg = hub.policy()
    require(not state.is_relative_to(folder), 'OVERLAPPING_STATE')
    jobs = read(Path(manifest))['jobs']
    require(0 < len(jobs) <= 8 and len({j['day'] for j in jobs}) == len(jobs), 'AMBIGUOUS_BATCH')
    files, graph, roots, terminals, report, accepted = {}, [], {}, {}, [], []
    # One physical Drive object and version can serve multiple partitions.
    def add(path, layer, aid, revision, **kw):
        raw = path.read_bytes()
        status = L.build_manifest(layer=layer, artifact_id=aid, version=revision,
                                  content=raw, times={}, **kw)
        require(status['artifact']['sha256'] == revision, 'VERSION_CONTENT_MISMATCH')
        files[(aid,revision)] = path
        graph.append(status)
        return L.reference(status)

    def reader(a):
        return files[(a['id'],a['version'])].read_bytes()

    with hub.lease(state), closing(sqlite3.connect((state/'ledger.sqlite').as_uri()+'?mode=ro', uri=True)) as db:
        events = hub.history(db)
        require(events and read(state/'latest.json')['ledger_head']==events[-1]['hash'], 'STALE_VIEW')
        for job in jobs:
            day = job['day']
            local = hub.frozen(job,folder)
            scope = date.fromisoformat(day).isoformat()
            task = cfg['project']+'/TSE_OTC/X17_PRICE/'+day
            matches = [e for e in events if e['event']=='CANDIDATE' and e['task']==task
                       and e['input_digest']==digest(job)]
            require(matches, 'UNSEALED_PARTITION')
            same = [e for e in matches if e['key']==matches[-1]['key']]
            require(len(same)==1, 'AMBIGUOUS_RECEIPT')
            event = same[0]
            require(event['key']==digest([task,event['revision'],event['implementation'],job.get('expected')])
                    and event['revision']==digest({k:v['sha256'] for k,v in job['files'].items()}), 'TASK_DRIFT')
            dest = (state/event['candidate']).resolve()
            require(dest.parent==state and all((dest/n).resolve().parent==dest for n in
                    ['intent.json','receipt.json','raw.jsonl','silver.jsonl','gold.jsonl','issues.jsonl']),
                    'OUTSIDE_PARTITION')
            rc = hub.recover(dest,job)
            require(digest(rc)==event['receipt_digest'] and rc==event['receipt'], 'STALE_RECEIPT')
            require(rc['source_status']=='CANDIDATE_ONLY' and rc['research']=='HOLD', 'SOURCE_NOT_CANDIDATE')
            accepted.append(event['hash'])
            report.append(audit_rows(dest,day,job['files']))
            parents = []
            for role,x in sorted(job['files'].items()):
                native = Path(local[role])
                require(x['drive_id'] and native.stat().st_size==x['bytes'], 'SOURCE_METADATA')
                aid, revision = 'drive-id-digest:'+digest(x['drive_id']), x['sha256']
                if aid not in roots:
                    roots[aid] = add(native,'BRONZE',aid,revision,contract={'source':role})
                require(roots[aid]['sha256']==revision,'INPUT_VERSION_CONFLICT')
                parents.append(roots[aid])
            for name in ('raw','silver','gold'):
                path = dest/(name+'.jsonl')
                keys = [r['id'] for r in data(dest,name)]
                require(len(keys)==len(set(keys))==rc['counts'][name], 'ROW_KEYS')
                aid = 'local-candidate:'+event['hash']+':'+name
                parents = [add(path,name.upper(),aid,rc['sha256'][name],parents=parents,
                      contract={'dataset':'X17_PRICE','period_start':scope,'period_end':scope},
                      rows={'count':len(keys),'keys_sha256':digest(sorted(keys))},
                      transform={'id':task,'version':event['implementation'],
                                 'code_sha256':event['implementation'],'parameters_sha256':event['input_digest']})]
            terminals[day]=parents[0]['manifest_id']

        result = L.audit_lineage(graph,reader)
        require(not result['graph_errors'] and not result['cycles'] and not result['release_authorized'],
                'GRAPH_CONFLICT')
        require(all(r['integrity']==r['lineage']=='VERIFIED' and r['status']=='HOLD'
                    and r['pit']=='UNKNOWN' and r['semantics']=='UNKNOWN'
                    for r in result['artifacts'].values()), 'GRAPH_OR_EVIDENCE_DRIFT')
        reverse = {r['manifest_id']: L.affected_by_revision(graph,r['manifest_id']) for r in roots.values()}
        for day,mid in terminals.items():
            t=L.trace(graph,mid)
            require(len(t['nodes'])==7 and not (t['missing'] or t['cycle'] or t['conflicts']),
                    'UNBOUND_GOLD_GRAPH')
            require({k for k,v in reverse.items() if mid in v}==set(t['nodes']) & set(reverse),
                    'REVERSE_ARTIFACT_DRIFT')
        return dict(scope='ISOLATED_CANDIDATES', production_commit=False, research='HOLD',
                    ledger_head=events[-1]['hash'], sealed_events=accepted, days=report,
                    financial_coverage=None, lineage_runtime_sha256=sha(L.__file__),
                    manifests=graph, audit=result, affected_by_revision=reverse, gold=terminals)


if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__)
    for k in ('manifest','folder','state','output'):
        ap.add_argument('--'+k, type=Path, required=True)
    a=ap.parse_args()
    require(all(not a.output.resolve().is_relative_to(p.resolve()) for p in (a.folder,a.state)),
            'OUTPUT_MUST_BE_SEPARATE')
    answer=audit(a.manifest,a.folder,a.state)
    with a.output.open('x',encoding='utf8') as f:
        f.write(canonical(answer)+'\n')
    print(canonical({'days':answer['days'],'layers':answer['audit']['layers'],'sha256':sha(a.output)}))
