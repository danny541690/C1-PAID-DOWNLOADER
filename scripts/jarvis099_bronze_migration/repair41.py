"""Single publisher for the narrow R4.1 repair. No alternate control store."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import time
from uuid import uuid4

import audit41
import evidence41
import fixed_fixture
import migration
import plan41
import publish41
import report41
from drive import DriveError
from gate41 import Gate, validate_draft, proof
from journal import Journal, Hold, encode, require, now, sha
from plan41 import Reader, BASE, FIRST, LEGACY, digest, observe, head


class Publisher(Journal):
    load = Reader.load

    def unchanged(self):
        self.guard()
        require(self.d.get(self.cfile['id'])['sha256Checksum'] == self.cfile['sha256Checksum']
                == sha(self.d.read(self.cfile['id'])), 'checkpoint_stale')

    def persist41(self, status):
        self.guard()
        require(not self.r.get('inflight') and self.r['owner'] == self.info, 'wrong_publisher')
        from datetime import datetime
        self.cp.update(pit_entry_permitted_by_this_task=False, quality='COPY_INTEGRITY_ONLY',
                       as_of_date_taipei=str(datetime.now(publish41.TAIPEI).date()))
        # Reuse R3's readback and production_migration_complete contract.
        super().save(status, public=False)
        print('R4.1', status, 'revision', self.cp['revision'], 'verified',
              self.r['counts']['verified'], flush=True)


def recount(j, latest):
    counts, lanes = migration.summary(latest, j.cp['total_eligible_original_files'])
    for name, n in j.r['scope']['lanes'].items():
        lanes[name].update(expected=n, outstanding=n-lanes[name].get('VERIFIED',0))
    return counts, lanes


def validate_fixture(fixture, folder, implementation):
    require(fixture['passed'] is True and fixture['parent'] == folder
            and fixture['run']['sha'] == implementation and fixture['source_id'] != fixture['target_id']
            and fixture['target_id'] == fixture['returned_id'] == fixture['reserved_target_id']
            and fixture['target']['appProperties']['r3op'] == fixture['op']
            and any(e['phase'] == 'repeat_copy' and e['http'] == 409
                    for e in fixture['observations']), 'fixture_contract')


def replay(j, b):
    s = j.r['repair41']
    if s.get('continuation'):
        token = s['continuation']
        require(j.cp['status'] == 'CONTINUE' and token['previous'] == j.r['owner']
                and token['ledger_head'] == head(j.r)
                and all(token[k] == s[k] for k in ('sha','phase','plan_hash','round','plan')),
                'repair_continuation')
    plan, draft = j.load(s['plan']), j.load(s['draft'])
    require(digest(plan) == s['plan_hash'] and plan['sha'] == j.info['sha'] == s['sha']
            and plan['round'] == s['round'] and plan['fixture'] == s['fixture']
            and plan['draft'] == s['draft'] and s['baseline_digest'] == BASE
            and s['verified_digest'] == b['verified'] and digest(j.load(plan['base'])) == BASE
            and j.r['last_receipt'] == j.r['ledger_tail'][-1], 'plan_reference')
    validate_fixture(j.load(s['fixture']), j.r['evidence_folder'], s['sha'])
    require(draft['owner'] == j.load(plan['base'])['r3']['owner'], 'original_owner')
    gate = Gate(j, b, draft, plan)
    # Validate the full mapping independently of the counts and receipt head.
    import hashlib
    h = hashlib.sha256()
    with ThreadPoolExecutor(6) as pool:
        for shard in pool.map(j.load, plan['protected']):
            for line in shard:
                h.update(encode(line) + b'\n')
    require(h.hexdigest() == b['verified'], 'protected_mapping')
    for ref in j.r['ledger_tail'][30:]:
        gate.advance(j.load(ref), ref)
    if s.get('inflight'):
        inflight = j.load(s['inflight'])
        require(s['inflight']['id'] not in gate.seen and inflight['run']['sha'] == s['sha'],
                'invalid_inflight')
        gate.intent(inflight['rows'])
    require(recount(j, gate.latest) == (j.r['counts'],j.r['by_lane']), 'replay_counts')
    return gate


def resume_view(j, b):
    gate = replay(j,b)
    # Read-only preflight never changes the canonical plan or its IDs.
    return {k:observe(j,c) for k,c in gate.cases.items() if gate.latest[k]['state'] != 'VERIFIED'}


def mapping(j,b):
    refs, rows = [], []
    for key in sorted(b['latest'].keys() - b['cases'].keys()):
        v = b['latest'][key]
        rows.append([key, digest(b['by_id'][key]), v['target_id'], v.get('quality'),
                     b['refs'][key], digest(v)])
        if len(rows) == 10000:
            refs.append(j.blob('protected41', rows))
            rows = []
    if rows:
        refs.append(j.blob('protected41', rows))
    return refs


def begin(j, b, draft, base, plan_run):
    validate_draft(j, b, draft)
    require(digest(base) == BASE and draft['owner'] == base['r3']['owner']
            and j.cfile['sha256Checksum'] == BASE and j.state['checkpoint_revision'] == base['revision'],
            'apply_ancestor')
    j.unchanged()
    fixture = fixed_fixture.run_fixture(j)
    fixture_ref = j.blob('fixture41', fixture)
    if not fixture['passed']:
        print('Private fixture stopped', fixture['phase'], fixture.get('http'), fixture.get('reason'),
              flush=True)
        raise Hold('fixture_contract')
    validate_fixture(j.load(fixture_ref),j.folder,j.info['sha'])
    print('Private fixture verified, duplicate response 409',flush=True)
    base_ref, draft_ref = j.blob('baseline41',base), j.blob('draft41',draft)
    protected = mapping(j,b)
    keys = sorted(k for k,c in draft['cases'].items() if FIRST in c['actions'])
    j.unchanged()
    allocated = j.d.generate_ids(len(keys))
    plan = dict(schema='R4.1', sha=j.info['sha'], round=uuid4().hex, cap=3, fixture=fixture_ref,
                draft=draft_ref, draft_hash=digest(draft), base=base_ref, created=now(),
                protected=protected, reserved=dict(zip(keys,allocated)), plan_run=plan_run,
                mapping_schema='JSONL [source_id, source_row_sha, target_id, quality, [ref,index], receipt_row_sha]',
                implementation=j.info, tests='isolated suite passed before OAuth on this commit')
    gate = Gate(j,b,draft,plan)
    ref = j.blob('execution41',plan)
    require(digest(j.load(ref)) == gate.plan_hash, 'plan_readback')
    j.r['repair41'] = dict(phase='repair', sha=j.info['sha'], round=plan['round'], plan=ref,
                           baseline_digest=BASE, verified_digest=b['verified'], draft=draft_ref,
                           plan_hash=gate.plan_hash, fixture=fixture_ref, run_history=[j.info],
                           preflight_run=plan_run, prior_blockers=j.r.get('blockers'))
    j.r.update(enabled=False, active_slots=0, blockers=[], next='resume-repair41')
    j.persist41('REPAIRING')
    return gate


def confirm(j,c):
    obs = observe(j,c)
    if obs['decision'] != 'BLOCKED':
        try:
            proof(c,obs,obs['decision'])
        except (Hold,KeyError,TypeError):
            obs = dict(decision='BLOCKED',reason='preflight_evidence_mismatch',
                       phase='proof',http=None,observed=obs)
    return obs


def reserve(j,g,items):
    s = j.r['repair41']
    require(not s.get('inflight') and not g.claims and s['plan_hash'] == g.plan_hash, 'inflight_busy')
    g.intent(items)
    j.unchanged()
    intent = dict(run=j.info,rows=items,created=now(),revision=j.cp['revision']+1)
    ref = j.blob('intent41',intent)
    require(j.load(ref) == intent, 'reservation_readback')
    s['inflight'] = ref
    j.persist41('REPAIRING')
    # Only this process may dispatch this reservation. Recovered intents are read-only.
    j.unchanged()
    g.claims = {digest(x['authorization']) for x in items}
    return ref


def commit(j,g,rows,intent=None):
    s = j.r['repair41']
    require(s.get('inflight') == intent and s['plan_hash'] == g.plan_hash, 'not_current_intent')
    batch = dict(run=j.info, intent=intent, receipts=rows, ended=now())
    g.batch(batch)
    ref = j.blob('receipts41',batch)
    g.advance(j.load(ref),ref)
    j.r['ledger_tail'].append(ref)
    j.r['last_receipt'] = ref
    j.r['batches'] += 1
    s.pop('inflight',None)
    g.claims.clear()
    j.r['counts'],j.r['by_lane'] = recount(j,g.latest)
    j.persist41('REPAIRING')


def dispatch(j,g,item,ref):
    auth = item['authorization']
    c = g.check(auth)
    obs = confirm(j,c)
    if obs['decision'] != 'CLEAR':
        return g.make(auth,obs,phase='before_post',http=obs.get('http'))
    c = g.claim(auth,obs,ref)
    try:
        response = j.d.copy_fixed(auth['id'],c['parent'],c['source']['name'],c['op'],c['reserved_target_id'])
        http = j.d.last_status
        result = dict(http=http, returned_id=response.get('id'), retryable=True, reason=None)
    except DriveError as exc:
        http = j.d.last_status
        result = dict(http=http, reason=exc.reason, retryable=exc.transient or http == 409,
                      limited=exc.limited, hard=exc.hard, retry_after=exc.retry_after)
    result['pre_post'] = obs
    obs = confirm(j,c)
    # Direct observation is mandatory even after 2xx or 409. Never accept a
    # contradictory returned ID as evidence of success.
    if ('returned_id' in result and result['returned_id'] != c['reserved_target_id']) or (
            obs.get('target_id') and obs['target_id'] != c['reserved_target_id']):
        obs = dict(decision='BLOCKED',reason='returned_id_conflict',observed=obs)
        result['retryable'] = False
    return g.make(auth,obs,'confirmed' if http is not None else 'uncertain',http,'copy_readback',result)


def recover(j,g):
    ref = j.r['repair41']['inflight']
    intent = j.load(ref)
    g.intent(intent['rows'])
    require(ref['id'] not in g.seen and intent['run']['sha'] == j.info['sha'], 'recover_binding')
    rows = []
    for item in intent['rows']:
        auth = item['authorization']
        obs = confirm(j,g.check(auth))
        if obs.get('target_id') and obs['target_id'] != auth['reserved_target_id']:
            obs = dict(decision='BLOCKED',reason='uncertain_other_candidate',observed=obs)
        rows.append(g.make(auth,obs,'uncertain',phase='recover_inflight'))
    commit(j,g,rows,ref)


def repair(j,g,stop):
    s = j.r['repair41']
    require(evidence41.probe_visible(j.d,j.r['probe']), 'app_marker_unavailable')
    if s.get('inflight'):
        recover(j,g)
    pending = [k for k,c in g.cases.items() if g.latest[k]['state'] != 'VERIFIED'
               and g.latest[k].get('reason') != 'returned_id_conflict']
    with ThreadPoolExecutor(4) as pool:
        for cycle in range(4):
            if not pending:
                break
            if cycle:
                time.sleep(2**cycle)
            again = []
            for i in range(0,len(pending),4):
                if stop():
                    return False
                keys = pending[i:i+4]
                observations = pool.map(lambda k:confirm(j,g.cases[k]), keys)
                items,reads = [],[]
                for key,obs in zip(keys,observations):
                    prev = g.latest[key]
                    if (obs['decision'] == 'CLEAR' and prev['attempts'] < 3
                            and prev.get('retryable',True) and cycle < 3):
                        items.append(dict(authorization=g.envelope(key,True),observation=obs))
                    else:
                        auth = g.envelope(key,False)
                        if obs['decision'] == 'VERIFIED' or not g.events[key]:
                            reads.append(g.make(auth,obs,http=obs.get('http'),phase='reconcile'))
                if reads:
                    commit(j,g,reads)
                if not items:
                    continue
                require(evidence41.probe_visible(j.d,j.r['probe']), 'app_marker_unavailable')
                ref = reserve(j,g,items)
                rows = list(pool.map(lambda x:dispatch(j,g,x,ref), items))
                commit(j,g,rows,ref)
                require(not any((row.get('response') or {}).get('hard') for row in rows), 'copy_resource_hold')
                again.extend(row['id'] for row in rows if row['state'] != 'VERIFIED'
                             and row['reason'] != 'returned_id_conflict')
            pending = again
    return True


def reconstruct(j,b,g):
    # Reuse only the already hash-verified immutable R3 prefix of this run.
    # Re-read each R4.1 receipt and its intent through the same replay gate.
    base = dict(b, latest=b['latest'].copy())
    base['latest'].update({k:c['original'] for k,c in b['cases'].items()})
    after = replay(j,base)
    require(after.predecessors == g.predecessors and after.events == g.events
            and plan41.protected(after.latest,b['refs'],b['by_id'],b['cases'].keys())[0] == b['verified'],
            'receipt_replay')
    return after


def run(d, data, info, github, workflow, capacity, deadline):
    cp, state, meta = data[:3]
    mode, started = info['mode'], time.monotonic()
    stop = lambda: time.monotonic() - started > deadline
    require(meta['sha256Checksum'] == digest(cp) and state['checkpoint_revision'] <= cp['revision']
            and cp['r3']['evidence_folder'] and cp['quality'] == 'COPY_INTEGRITY_ONLY',
            'control_revision')
    # Use a reader until all canonical predecessors have been loaded and validated.
    reader = Reader(d,cp,info)
    b = plan41.read_base(reader)
    base = deepcopy(cp)
    current = cp['r3'].get('repair41')
    if not current:
        require(mode == 'repair41' and cp['status'] == 'PARTIAL_HOLD', 'initial_repair_mode')
        prior = github('actions/runs/49453517866/attempts/1')
        require(prior['status'] == 'completed' and prior['conclusion'] == 'success'
                and prior['head_sha'] == '9f53aedc95852d08e6b6027f55d096272fc27132'
                and prior['display_title'] == 'Bronze / plan-repair41', 'read_only_run')
        plan_run = {k:prior[k] for k in ('id','run_attempt','head_sha','conclusion','html_url')}
        draft = plan41.preview(reader,b)
        for c in draft['cases'].values():
            if c['preflight']['decision'] != 'BLOCKED':
                proof(c,c['preflight'],c['preflight']['decision'])
        validate_draft(reader,b,draft)
        require(any(c['preflight']['decision'] in ('CLEAR','VERIFIED')
                    for c in draft['cases'].values()), 'no_proven_actions')
    else:
        require(current['sha'] == info['sha'], 'plan_sha_changed')
        gate = replay(reader,b)
    require(github('git/ref/heads/main')['object']['sha'] == info['sha'], 'main_changed')
    j = Publisher(d,info,data)
    if current and current['phase'] == 'publication_pending':
        status = audit41.validate_audit(j,current['plan_hash'],head(j.r))
        require(status == cp['status'], 'wrong_status')
        if not publish41.consistent(j,status):
            publish41.publish(j,status)
            require(publish41.consistent(j,status), 'publication_readback')
            print('Publications restored', status,flush=True)
            return 0
        # A deliberate resume may adopt a late delivery. No writes for an
        # unchanged exception. publish-only can never re-enter market work.
        if mode != 'resume-repair41' or status == 'RECONCILED':
            print('Already published',status,flush=True)
            return 0
        require(evidence41.probe_visible(d,j.r['probe']),'marker_not_visible')
        pending = [k for k in gate.cases if gate.latest[k]['state'] != 'VERIFIED'
                   and gate.latest[k].get('reason') != 'returned_id_conflict']
        checks = [confirm(j,gate.cases[k]) for k in pending]
        if not any(o['decision'] == 'VERIFIED' or (o['decision'] == 'CLEAR' and
                   gate.latest[k].get('retryable') and gate.latest[k]['attempts'] < 3)
                   for k,o in zip(pending,checks)):
            print('No new evidence. Publication unchanged.',flush=True)
            return 0
        current['phase'] = 'repair'
    require(mode != 'publish-only', 'audit_proof_required')
    capacity(j)
    if not current:
        gate = begin(j,b,draft,base,plan_run)
    else:
        current['run_history'].append(info)
        current.pop('continuation', None)
        gate.j = j
    s = j.r['repair41']
    require(s['phase'] in ('repair','audit'), 'repair_phase')

    def pause():
        import continuation
        require(cp['revision'] > base['revision'], 'no_progress')
        continuation.enqueue_repair(j,github,workflow)
        return 0

    if s['phase'] == 'repair':
        if not repair(j,gate,stop):
            return pause()
        gate = reconstruct(j,b,gate)
        require(all(gate.events[k] for k in gate.cases), 'missing_case_receipt')
        s['verified_digest_after'] = b['verified']
        s['observations'] = dict(through=now(), elapsed=round(time.monotonic()-started,3),
                                 max_workers=4, metrics=d.metrics())
        s['phase'] = 'audit'
        j.persist41('AUDITING')
    status = audit41.audit(j,b['source'],gate.latest,s['plan_hash'],head(j.r),stop)
    if status == 'CONTINUE':
        return pause()
    require(status == audit41.validate_audit(j,s['plan_hash'],head(j.r)), 'audit_readback')
    report41.save_report(j,gate.cases,gate.latest,gate.predecessors,gate.events)
    s['phase'] = 'publication_pending'
    j.r.update(active_slots=0,enabled=False,
               blockers=[] if status == 'RECONCILED' else ['private_audit_exceptions'],
               next='archive complete' if status == 'RECONCILED' else 'review private exceptions, reconcile only')
    j.persist41(status)
    publish41.publish(j,status)
    require(publish41.consistent(j,status), 'publication_readback')
    print('Private evidence and controls read back', status,flush=True)
    # The run can complete successfully while the data status is PARTIAL_HOLD.
    return 0
