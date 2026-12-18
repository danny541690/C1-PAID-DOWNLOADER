"""Read-only inheritance of a sealed R3.2 run. Never advance the legacy writer."""
import collections
import gzip
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from .policy import encode, sha, stamp
from .journal import JournalError
from .diagnostics import diagnostic


def check(ok, code):
    if not ok:
        raise ValueError(code)


def verified(d, ref):
    from .runtime import read_verified, private
    m = private(d.get(ref['id']))
    check(m['parents'] == [ref['parent']] and m['name'] == ref['name'], 'REFERENCE_LOCATION')
    raw = read_verified(d, m)
    check(len(raw) == int(ref['size']) and sha(raw) == ref.get('sha256', ref.get('sha')),
          'REFERENCE_CONTENT')
    return raw


def adopt(c, d, project, config):
    from .runtime import one, read_verified, private
    from .migration import verify_pending_batch
    m = one(d, project, config['adoption_name'])
    raw = read_verified(d, m)
    check(sha(raw) == config['adoption_sha256'], 'ADOPTION_HASH')
    doc = json.loads(gzip.decompress(raw))
    a, p, files = doc['anchor'], doc['pending'], doc['files']
    old = c.state['imports'].get('legacy')
    check(a['register_sha256'] == doc['register_sha'] == files['REGISTER.json.gz']['sha256']
          and p['chain_digest'] == a['chain_digest'] and p['prefix_verified']
          and p['register_bound'] and p['pending_start'] == a['committed_processed']
          and p['pending_end'] == doc['processed'] and p['source_http_requests'] == 0,
          'PREFIX_BINDING')
    if old:
        check(old['index']['sha256'] == sha(raw) and c.state['history_cursor'] >= doc['processed'],
              'MIGRATION_REGRESSION')
        c.inheritance = doc
        return
    parent = a['tail']['parent']
    check(private(d.get(parent))['parents'] == [project], 'CAMPAIGN_SCOPE')
    listing = d.children(parent)
    check(len(listing) == len(files) == len({r['id'] for r in listing}), 'LEGACY_CHANGED')
    for candidate in listing:
        x = private(candidate)
        f = files[x['name']]
        check(x['parents'] == [parent] and x['id'] == f['id'] and int(x['size']) == f['size']
              and x['sha256Checksum'] == f['sha256'], 'CAMPAIGN_BYTES_CHANGED')
    check(json.loads(verified(d, doc['daily']['current'])) == doc['daily']['tip']
          and not doc['daily']['tip']['active'], 'DAILY_TIP_CHANGED')
    # A digest-pinned external verification receipt covers every old batch.
    # Recompute the open one in the runner against the full original REGISTER.
    register = verified(d, files['REGISTER.json.gz'])
    refs = dict(p['artifacts'], blocked=files['BLOCKED-4.json'])
    daily = json.loads(gzip.decompress(verified(d, files['DAILY.json.gz'])))['register']
    fresh = verify_pending_batch(a, *(verified(d, refs[k]) for k in ('blocked','intent','result','control')),
        register, refs, checkpoint_bytes=verified(d, a['tail']), daily_register=daily)
    check(fresh == p, 'OPEN_BATCH_DRIFT')
    check(private(d.get(a['tail']['id']))['sha256Checksum'] == a['tail']['sha256']
          and not d.children(parent, 'CHECKPOINT-%06d.json' % (a['checkpoint_count']+1)), 'NEW_LEGACY_HEAD')
    c.register = json.loads(gzip.decompress(register))
    check(len(c.register) == a['total'], 'REGISTER_LENGTH')
    c.inheritance = doc
    ref = dict(id=m['id'], parent=project, name=m['name'], size=len(raw), sha256=sha(raw))
    c.state['imports']['legacy'] = dict(index=ref, ordered_register=files['REGISTER.json.gz'],
        sealed=a['chain_digest'], summary=doc['legacy_import']['summary'], daily=doc['daily']['tip']['latest'])
    c.state['imports']['campaign_migration'] = dict(anchor=a['tail'], pending=p,
        observed=doc['verified'], reused_scan=doc['processed'], total=a['total'], financial_accepted=False)
    c.state['history_cursor'] = doc['processed']
    c.state['history_summary'] = {'processed': doc['processed'], 'observed': doc['verified'],
        'held': doc['processed']-doc['verified'], 'total': a['total']}
    c.commit([dict(type='ADOPT_SEALED_PREFIX', campaign=a['campaign'], checkpoint=a['tail'],
        receipt=ref, inherited_batches=len(doc['chain'])-1, operation='COMMIT_SAVED_B10_ONLY',
        start=p['pending_start'], end=p['pending_end'], keyset=p['checks']['keyset'],
        source_http_requests=0, financial_acceptance=False, old_writer_resumed=False)], [ref])


def scan(c, d, config):
    """One ordered window, one writer. Isolate invalid originals in the batch ledger."""
    if not getattr(c, 'inheritance', None):
        raise ValueError('PREFIX_RECHECK_PENDING')
    total = c.inheritance['anchor']['total']
    cursor = c.state['history_cursor']
    if cursor == total:
        return {'finished_scan': True}
    if not hasattr(c, 'register'):
        ref = c.state['imports']['legacy']['ordered_register']
        c.register = json.loads(gzip.decompress(verified(d, ref)))
    check(len(c.register) == total and c.inheritance['processed'] <= cursor < total, 'REGISTER_CURSOR')
    if not hasattr(c, 'analyser'):
        for path, digest in config['analysis_files'].items():
            check(sha(Path(path).read_bytes()) == digest, 'PINNED_ANALYSIS_CHANGED')
        from bronzeqa.qa007_checks import analyse
        c.analyser = analyse
    cap = max(1, min(256, int(config['legacy_readbacks_per_batch'])))
    part = []
    nbytes = 0
    for x in c.register[cursor:cursor+cap]:
        if not isinstance(x,dict):
            part.append(x)
            continue
        try:
            size = max(0,int((x.get('live') or {}).get('size') or 0))
        except (TypeError,ValueError,AttributeError):
            size = 128*1024*1024
        if part and nbytes + size > 100*1024*1024:
            break
        nbytes += size
        part.append(x)
    import time
    started=time.monotonic()
    analyse=c.analyser
    def read(x):
        begin=time.monotonic()
        r = {k:x.get(k) for k in ('task_key','file_id','destination','dataset','source','folder_period','scope')}
        r.update(accepted=False, raw_authorized=False, expected_sha=x.get('stored_sha256'),
                 request_key=sha(encode(['drive-read',x.get('file_id'),x.get('stored_sha256')])))
        try:
            for field in ('task_key','file_id','dataset','source','folder_period','scope','stored_sha256'):
                if field not in x:
                    raise KeyError(field)
            live = x.get('live') or {}
            check(x['destination'], 'COPY_RESULT_UNKNOWN_NO_RESEND')
            check(live.get('accessible') and live.get('sha'), 'SNAPSHOT_REVIEW')
            check(int(live['size']) <= 128*1024*1024, 'SIZE_REVIEW')
            ref = dict(id=x['destination'], parent=live['parent'], name=live['path'].split('/')[-1],
                       size=int(live['size']), sha256=live['sha'])
            data = verified(d, ref)
            read_done=time.monotonic()
            r.update(analyse(x, data, set()))
            r.update(read_seconds=read_done-begin,analyse_seconds=time.monotonic()-read_done)
            if r.get('fm') and isinstance(r['fm'],dict):
                flags=r['fm'].get('diagnostics',{})
                if 'NULL_PRICE_REVIEW' in flags or 'OHLC' in flags:
                    r['review_rule']='TRADE_STATUS_AND_UNADJUSTED_OFFICIAL_SESSION_REQUIRED'
            r['issues'] = sorted(set(r['issues']) | set(r.get('quote_issues', [])))
            r['reference'] = ref
            if x['dataset']=='TaiwanStockPrice' and x['source']=='FinMind_Backer' and r['issues']:
                from .performance import classify_prices
                r['price_review']=classify_prices(data)
            if x.get('stored_sha256') and live['sha'] != x['stored_sha256']:
                r['issues'].append('HISTORICAL_HASH_REVISION_REVIEW')
        except Exception as exc:
            r['diagnostic'] = diagnostic(exc,'HISTORY_READBACK')
            code = str(exc)
            r.update(issues=[code if code.isupper() and code.replace('_','').isalnum() and len(code)<80
                             else 'READ_OR_PARSER_'+type(exc).__name__.upper()],
                     http=getattr(exc, 'code', None))
        return r
    opt=getattr(c,'lanes',{}).get('history_acceptance',{})
    overlap=getattr(c,'overlap',None) if c.workers>1 and nbytes<=100*1024*1024 else None
    width=min(opt.get('max_inflight',16),max(1,c.workers//2 if overlap else c.workers))
    with ThreadPoolExecutor(max_workers=width) as pool:
        # Keep the original offset when a historical row has no key.
        # The synthetic quarantine identifier is never a financial identity.
        def scoped(i):
            x = part[i]
            if not isinstance(x,dict) or not isinstance(x.get('task_key'),str) or not x.get('task_key'):
                return dict(task_key=sha(encode(['isolated',c.inheritance['register_sha'],cursor+i])),
                    source=None, accepted=False,raw_authorized=False,offset=cursor+i,
                    issues=['HISTORICAL_KEY_MISSING'])
            return read(x)
        pending=[pool.submit(scoped,i) for i in range(len(part))]
        if overlap:
            overlap(c.workers-width)
        rows=[job.result() for job in pending]
    check(c.state['history_cursor']==cursor,'CURSOR_CHANGED')
    check(all((r.get('offset') == cursor+i if r.get('issues') == ['HISTORICAL_KEY_MISSING'] else r['task_key']==x['task_key']) for i,(x,r) in enumerate(zip(part,rows))) and
          len(set(x['task_key'] for x in rows)) == len(rows), 'HISTORY_WINDOW_KEYS')
    end = cursor + len(rows)
    summary = dict(start=cursor,end=end,observed=sum('reference' in x for x in rows),
        source_requests=0, levels=dict(collections.Counter('L2' if x['issues'] else 'L0' for x in rows)),
        issues=dict(collections.Counter(k for x in rows for k in x['issues'])),
        providers=dict(collections.Counter(x.get('source') or 'UNKNOWN' for x in rows)))
    summary.update(read_worker_seconds=sum(r.get('read_seconds',0) for r in rows),
                   analyse_worker_seconds=sum(r.get('analyse_seconds',0) for r in rows),
                   bytes=sum(r.get('bytes',0) or 0 for r in rows),width=width,
                   window_wall_seconds=time.monotonic()-started)
    evidence = encode(dict(summary=summary, rows=rows, register_sha=c.inheritance['register_sha']))
    saved = c.journal.put_blob(gzip.compress(evidence,mtime=0),kind='history-batch')
    check(gzip.decompress(c._read(saved)) == evidence, 'SCAN_READBACK')
    c.state.setdefault('history_batches', []).append(saved)
    c.state['history_cursor'] = end
    h = c.state['history_summary']
    h['processed'] = end
    h['observed'] += summary['observed']
    h['held'] = end - h['observed']
    h['latest'] = summary
    for k,count in summary['issues'].items():
        counts = h.setdefault('residual_flags', {})
        counts[k] = counts.get(k,0)+count
    c.commit([dict(type='HISTORY_BATCH_SAVED',lane='history_acceptance',receipt=saved,
                   summary=summary, financial_acceptance=False)], [saved])
    return dict(finished_scan=end==total,summary=summary,next_cursor=end)

