"""One transition validator for plan acceptance, intent, dispatch, commit and replay."""
from copy import deepcopy
from collections import defaultdict
from journal import TASK, require
from plan41 import BASE, CASES, SCOPE, FIRST, LEGACY, ADOPT, digest, predecessor
import transfer


def validate_draft(j, b, draft):
    require(draft['task'] == j.cp['task_id'] == TASK and draft['schema'] == 'R4.1'
            and draft['revision'] == 5195 and draft['baseline'] == BASE
            and draft['scope'] == SCOPE == j.cp['source_snapshot_manifest']['sha256']
            and draft['sidecar'] == b['sidecar'] and draft['probe'] is True
            and draft['set_hash'] == digest(sorted(draft['cases'])) == CASES
            and draft['cases'].keys() == b['cases'].keys()
            and draft['verified_digest'] == b['verified'] and draft['implementation'] == j.info['sha'],
            'draft_binding')
    for key, c in draft['cases'].items():
        raw = b['cases'][key]
        legacy = raw['original']['state'] == 'COPY_RESULT_UNKNOWN'
        require(all(c[k] == v for k,v in raw.items())
                and c['source']['id'] == key == c['original']['id']
                and c['original']['state'] in ('HOLD','COPY_RESULT_UNKNOWN')
                and c['original']['attempts'] == int(legacy) and c['reserved_target_id'] is None
                and c['current_predecessor'] == c['original_predecessor']
                and c['actions'] == ([LEGACY] if legacy else [FIRST, ADOPT])
                and c['original_predecessor']['sha256'] == digest(c['original'])
                and c['op'] in (None, transfer._op(c['source'], c['parent']))
                and (not legacy or c['op'] == c['original']['op'])
                and (c['preflight']['decision'] == 'BLOCKED' or c['op']), 'draft_predecessor')


def _source_ok(row, obs, key):
    item = obs[key]
    if transfer.same_source(row,item):
        return True
    prefix = 'source_before' if key == 'source' else key
    return (not item.get('trashed') and all(row[k] == item[k] for k in transfer.IDENTITY)
            and all(not item.get(k) or item[k] == row[k] for k in transfer.HASHES)
            and obs.get(prefix+'_stream_sha256') == row['sha256Checksum']
            and obs.get(prefix+'_stream_md5') == row['md5Checksum'])


def proof(case, obs, expected):
    """Re-evaluate the immutable observation on every transition and replay."""
    row, parent, op = case['source'], case['parent'], case['op']
    require(op and op == transfer._op(row, parent) == obs['op'] and obs['parent'] == parent
            and obs['decision'] == expected and obs['source_version'] == row['version']
            and obs['source']['capabilities']['canCopy']
            and all(_source_ok(row, obs, k) for k in ('source','source_after')),
            'preflight_identity')
    for side, last in [('source',row['parents'][0]), ('target',parent)]:
        chain = obs['ancestry'][side]
        frozen = case['preflight']['ancestry'][side]
        require(chain and chain[-1]['id'] == last and
                [f['id'] for f in chain] == [f['id'] for f in frozen]
                and all(f['capabilities']['canListChildren'] and not f['trashed']
                        and (side != 'target' or f['capabilities']['canAddChildren']) for f in chain),
                'ancestry_changed')
    require({'parent_name','parent_op','global_op','source_after'} <=
            {e['phase'] for e in obs['observations'] if e.get('ok')}, 'incomplete_search')
    if expected == 'CLEAR':
        require(not obs['candidates'] and FIRST in case['actions'], 'unsafe_copy_candidate')
        if case.get('reserved_target_id'):
            require(any(e['phase'] == 'direct_get' and e.get('http') == 404
                        and e.get('id') == case['reserved_target_id'] for e in obs['observations']),
                    'direct_read_required')
        return
    key, target = obs['target_id'], obs['target']
    require(key and key != row['id'] and list(obs['candidates']) == [key], 'unproven_candidate')
    item = obs['candidates'][key]
    require(target['id'] == key and target['parents'] == [parent] and target['name'] == row['name']
            and target['size'] == row['size'] and transfer.same_source(target, item)
            and item['appProperties']['r3op'] == op and not item['shared'] and item['ownedByMe']
            and all(not item.get(k) or item[k] == row[k] for k in transfer.HASHES)
            and (all(item.get(k) == row[k] for k in transfer.HASHES)
                 or (obs['grade'] == 'STREAM_SHA256_SIZE' and target['streamSha256'] == row['sha256Checksum'])),
            'unproven_target')


class Gate:
    def __init__(self, j, b, draft, plan):
        validate_draft(j, b, draft)
        self.j, self.b, self.plan = j, b, plan
        self.latest = b['latest']
        self.plan_hash = digest(plan)
        self.cases, self.predecessors, self.events = {}, {}, defaultdict(list)
        self.used = set(b['targets'])
        self.pins = {}
        self.seen = set()
        self.claims = set()
        ids = plan['reserved']
        require(plan['draft_hash'] == digest(draft) and plan['round'] and
                plan['sha'] == j.info['sha'] and plan['cap'] == 3 and
                plan['schema'] == 'R4.1' and set(ids) == {
                    k for k,c in draft['cases'].items() if FIRST in c['actions']}
                and len(set(ids.values())) == len(ids) and all(ids.values())
                and not set(ids.values()).intersection(self.used | b['by_id'].keys()), 'execution_binding')
        for key, case in draft['cases'].items():
            require(self.latest[key] == case['original'], 'original_predecessor')
            self.cases[key] = dict(case, reserved_target_id=ids.get(key))
            self.pins[key] = digest(self.cases[key])
            self.predecessors[key] = case['original_predecessor']

    def envelope(self, key, reserve):
        require(key in self.cases and type(reserve) is bool, 'outside_repair_set')
        case, prev = self.cases[key], self.latest[key]
        require(self.pins[key] == digest(case) and prev['id'] == key and prev['state'] in ('HOLD', 'COPY_RESULT_UNKNOWN')
                and digest(prev) == self.predecessors[key]['sha256']
                and digest(self.plan) == self.plan_hash and self.plan['sha'] == self.j.info['sha']
                and self.j.cp['source_snapshot_manifest']['sha256'] == SCOPE, 'current_predecessor')
        attempts = prev['attempts'] + int(reserve)
        if reserve:
            require(case['actions'] == [FIRST, ADOPT] and case['reserved_target_id']
                    and case['op'] and prev.get('retryable', True), 'copy_not_authorized')
        require(case['original']['attempts'] <= prev['attempts'] <= attempts <= 3, 'attempt_cap')
        return dict(task=TASK, scope=SCOPE, set_hash=CASES, baseline=BASE, plan_hash=self.plan_hash,
                    round=self.plan['round'], sha=self.plan['sha'], id=key,
                    fingerprint=digest(case['source']), parent=case['parent'], op=case['op'],
                    original_predecessor=deepcopy(case['original_predecessor']),
                    current_predecessor=deepcopy(self.predecessors[key]), reserved_target_id=case['reserved_target_id'],
                    action=FIRST if reserve else case['actions'][-1],
                    attempts=attempts, cap=3, reserve=reserve)

    def check(self, auth):
        require(auth == self.envelope(auth['id'], auth['reserve']), 'authorization_changed')
        return self.cases[auth['id']]

    def intent(self, rows):
        require(0 < len(rows) <= 4 and len({r['authorization']['id'] for r in rows}) == len(rows),
                'reservation_batch')
        for item in rows:
            auth = item['authorization']
            case = self.check(auth)
            require(auth['reserve'], 'read_only_authority')
            proof(case, item['observation'], 'CLEAR')

    def claim(self, auth, obs, intent_ref):
        case = self.check(auth)
        active = self.j.r['repair41']
        require(auth['reserve'] and active['inflight'] == intent_ref and active['plan_hash'] == self.plan_hash
                and digest(auth) in self.claims, 'post_without_reservation')
        proof(case, obs, 'CLEAR')
        self.claims.remove(digest(auth))
        return case

    def make(self, auth, obs, post='none', http=None, phase='read', response=None):
        c = self.check(auth)
        old, src = c['original'], c['source']
        verified = obs['decision'] == 'VERIFIED'
        require(post in ('none','confirmed','uncertain') and (auth['reserve'] or post == 'none'),
                'post_without_intent')
        if verified:
            require(self.latest[auth['id']].get('reason') != 'returned_id_conflict'
                    and (not response or 'returned_id' not in response
                         or response['returned_id'] == auth['reserved_target_id']), 'conflicting_copy_response')
            proof(c, obs, 'VERIFIED')
            target = obs['target_id']
            require(target not in self.used and target not in self.b['by_id']
                    and (target == auth['reserved_target_id'] or
                         target not in self.plan['reserved'].values()) and
                    (post == 'none' or target == auth['reserved_target_id']), 'wrong_or_used_target')
        uncertain = old['state'] == 'COPY_RESULT_UNKNOWN' or auth['attempts'] > 0
        state = 'VERIFIED' if verified else ('COPY_RESULT_UNKNOWN' if uncertain else 'HOLD')
        return dict(id=src['id'], state=state, attempts=auth['attempts'], authorization=auth,
                    source={k:src[k] for k in transfer.IDENTITY + transfer.HASHES},
                    bytes=int(src['size']), path=src['path'], lane=src['lane'], quality=old['quality'],
                    op=c['op'], parent=c['parent'], reserved_target_id=c['reserved_target_id'],
                    target_id=obs['target_id'] if verified else None,
                    target=obs['target'] if verified else None, grade=obs.get('grade') if verified else None,
                    reused=verified and (c['actions'] == [LEGACY] or obs['target_id'] != c['reserved_target_id']),
                    observation=obs, reason=obs['reason'], http=http, phase=phase, post=post, response=response,
                    retryable=not verified and c['actions'] != [LEGACY] and auth['attempts'] < 3
                    and (response or {}).get('retryable', True))

    def batch(self, batch):
        rows = batch['receipts']
        require(batch['run']['sha'] == self.plan['sha'] and rows and
                len({v['id'] for v in rows}) == len(rows), 'receipt_members')
        if batch['intent']:
            require(batch['intent']['id'] not in self.seen, 'repeated_intent')
            intent = self.j.load(batch['intent'])
            self.intent(intent['rows'])
            require(intent['run']['sha'] == self.plan['sha'] and
                    [x['authorization'] for x in intent['rows']] == [v['authorization'] for v in rows],
                    'intent_predecessors')
        targets = set()
        for v in rows:
            if v.get('response') and 'pre_post' in v['response']:
                proof(self.check(v['authorization']), v['response']['pre_post'], 'CLEAR')
            auth = v['authorization']
            require(bool(batch['intent']) == auth['reserve'] and
                    v == self.make(auth, v['observation'], v['post'], v['http'], v['phase'], v['response']),
                    'receipt_transition')
            if v['target_id']:
                require(v['target_id'] not in targets, 'duplicate_receipt_target')
                targets.add(v['target_id'])

    def advance(self, batch, ref):
        self.batch(batch)
        if batch['intent']:
            self.seen.add(batch['intent']['id'])
        for n,v in enumerate(batch['receipts']):
            key = v['id']
            self.latest[key] = v
            self.predecessors[key] = predecessor(ref, n, v)
            self.events[key].append(v)
            if v['target_id']:
                self.used.add(v['target_id'])
