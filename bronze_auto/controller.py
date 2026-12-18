"""One writer coordinates independent source workers and read-back acceptance.

All network results are candidates. Source workers never write a ledger. Every
request attempt is committed BEFORE dispatch, so a timeout or runner restart
cannot clear a budget. A saved response is committed before parsing, allowing
uncertain execution to resume validation without downloading the response again.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from datetime import datetime, timezone
from collections import Counter
import json
import time
import traceback

from . import coverage, lineage, scheduler
from .diagnostics import diagnostic
from .quality_projection import project_state_parts
from .acceptance import validate_capture, content_receipt
from .sources import provider_failure
from .policy import (SOURCES, can_attempt, defer_time, encode, new_attempt_state,
                     redact, reserve_attempt, sha, source_account, stamp, classify_issue, retry_after, open_recovery)


def scope_for(task):
    return {k: task[k] for k in coverage.SCOPES}


def task_identity(task):
    # Work identity excludes a schema/version label. The actual source schema
    # remains part of content acceptance and input-version evidence.
    scope = coverage.normalize_scope(scope_for(task))
    return sha(encode({k: v for k, v in scope.items() if k != 'schema'}))


def initial_state():
    return dict(tasks={}, attempts={}, backlog={}, receipts={}, results={},
                evidence={}, manifests={}, source_cooldown={}, quotas={},
                planning={}, catalog={}, epochs=[], stage=None, imports={},
                last_served={}, dispatch_sequence=0, provider_circuit={}, dataset_circuit={}, lane_served={},
                lane_events={}, maintenance={}, acceptance={}, execution_history=[])


class Controller:
    def __init__(self, journal, client, inspect, contract, *, raw_sink=None,
                 clock=None, workers=8, per_hour=None, revision='uninstalled', external_reader=None,
                 lane_weights=None, per_account_workers=None, daily_enabled=True, acceptance_batch=32, repair_enabled=True, history_enabled=True):
        self.journal, self.client = journal, client
        self.inspect, self.contract = inspect, contract
        self.raw_sink = raw_sink
        self.external_reader = external_reader
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.workers = max(1, min(16, int(workers)))
        self.lane_weights = scheduler.weights(lane_weights)
        self.per_account_workers = {k: max(1, min(4, int(v)))
                                    for k, v in (per_account_workers or {}).items()}
        self.daily_enabled = bool(daily_enabled)
        self.repair_enabled = bool(repair_enabled)
        self.history_enabled = bool(history_enabled)
        self.acceptance_batch = max(1, min(256, int(acceptance_batch)))
        self.per_hour = per_hour or dict.fromkeys(SOURCES + ('FinMind_shared',), 120)
        self.revision = revision
        self.state = journal.load_state()
        for k, v in initial_state().items():
            self.state.setdefault(k, deepcopy(v))

    def commit(self, events, receipts=()):
        local = []
        for ref in receipts:
            if ref.get('parent') == self.journal.store.folder_id:
                local.append(ref)
            else:
                self._read(ref)
                self.state.setdefault('external_receipts', {}).setdefault(ref['id'], ref)
        observations = (self.journal.store.drain_observations()
                        if hasattr(self.journal.store, 'drain_observations') else [])
        start=time.monotonic()
        result=self.journal.commit(self.state, list(events) + observations, receipts=local)
        self.commit_seconds=getattr(self,'commit_seconds',0)+(time.monotonic()-start)
        return result

    def issue(self, key, phase, code, evidence=None, *, context=None, observed=None):
        issue_id = sha(encode([key, phase, code]))
        old = self.state['backlog'].get(issue_id, {})
        provider = self.state['tasks'].get(key, {}).get('task', {}).get('provider')
        policy = classify_issue(code, phase, provider, context=context)
        observation = dict(at=stamp(self.clock()), revision=self.revision,
                           evidence=evidence, observed=redact(observed) if observed else None,
                           attempts=deepcopy(self.state['attempts'].get(key)))
        history = list(old.get('history', []))
        if not history or history[-1] != observation:
            history.append(observation)
        self.state['backlog'][issue_id] = {
            **old, 'task_key': key, 'phase': phase, 'code': code,
            'certainty': 'OBSERVED', 'status': 'RECORDED' if policy['level'] == 'L0' else 'OPEN',
            'first_seen': old.get('first_seen', stamp(self.clock())),
            'last_seen': stamp(self.clock()), 'revision': self.revision,
            'evidence': evidence, 'attempts': deepcopy(self.state['attempts'].get(key)),
            'policy': policy, 'level': policy['level'], 'provider': provider, 'history': history,
        }
        return issue_id

    def pause_provider(self, provider, code, evidence):
        """Authentication/capability failure never suspends another provider."""
        old = self.state['provider_circuit'].get(provider, {})
        self.state['provider_circuit'][provider] = {
            **old, 'state': 'PAUSED', 'reason': code, 'evidence': evidence,
            'since': old.get('since', stamp(self.clock())) if old.get('state') == 'PAUSED' else stamp(self.clock()),
            'pause_generation': old.get('pause_generation', 0) + int(old.get('state') != 'PAUSED'),
            'at': stamp(self.clock()),
        }

    def resume_provider(self, provider, evidence, evidence_bytes, *, commit_result=True):
        """A tested existing credential/capability can close its own circuit.

        This does not acquire credentials or reset task retry counters. The
        caller must supply an actual, sanitized successful capability probe.
        """
        if (evidence.get('provider') != provider or evidence.get('kind') not in
            ('CREDENTIAL_RECOVERED', 'CAPABILITY_RECOVERED') or
            evidence.get('independently_verified') is not True or
            evidence.get('sha256') != sha(evidence_bytes)):
            raise ValueError('PROVIDER_RECOVERY_PROOF_REQUIRED')
        circuit = self.state['provider_circuit'].get(provider)
        if not circuit or circuit.get('state') != 'PAUSED':
            return False
        proof = self.journal.put_blob(evidence_bytes, kind='provider-recovery')
        circuit.update(state='ACTIVE', recovery=evidence, receipt=proof,
                       recovered_at=stamp(self.clock()))
        for key, row in self.state['tasks'].items():
            if row['task']['provider'] == provider and row['status'] == 'PROVIDER_PAUSED':
                attempts = self.state['attempts'][key]
                if not attempts.get('legacy_unknown') and not can_attempt(attempts, row['phase']):
                    open_recovery(attempts, evidence, evidence_bytes)
                row['status'] = 'RETRY'
        if commit_result:
            self.commit([{'type': 'PROVIDER_RECOVERED', 'provider': provider,
                          'receipt': proof, 'attempt_counters_reset': False}], [proof])
        return True

    def _proven_free_gap(self, task):
        """Free is dispatched only against a saved, scoped gap ledger receipt.

        A truthy flag/string is not proof. The gap planner must preserve its
        known official population/availability evidence and missing native keys.
        This method independently reads those receipts without a source call.
        """
        ref = task.get('gap_evidence')
        if isinstance(ref, str):
            ref = self.state['evidence'].get(ref)
        if not isinstance(ref, dict) or not all(k in ref for k in ('id', 'parent', 'size', 'sha256')):
            return None
        try:
            raw = self._read(ref); proof = json.loads(raw)
            if (proof.get('kind') != 'OFFICIAL_GAP' or proof.get('official_provider') not in SOURCES[:6]
                or proof.get('population_known') is not True or proof.get('availability') != 'AVAILABLE'
                or proof.get('status') not in ('MISSING', 'INVALID')
                or not proof.get('missing_native_keys') or not isinstance(proof['missing_native_keys'], list)
                or proof.get('entity') not in ('all', task.get('entity'))
                or proof.get('target_dataset') != task.get('dataset')
                or not proof.get('period_start') or not proof.get('period_end')
                or proof['period_start'] > task['period_start'] or proof['period_end'] < task['period_end']
                or not isinstance(proof.get('basis_evidence'), list) or not proof['basis_evidence']):
                return None
            for basis in proof['basis_evidence']:
                self._read(basis)
            return {'receipt': ref, 'sha256': sha(raw), 'official_provider': proof['official_provider'],
                    'missing_keyset_sha256': sha(encode(sorted(set(proof['missing_native_keys'])))),
                    'missing_count': len(set(proof['missing_native_keys']))}
        except Exception:
            # Only evidence reads occur here; no master write is swallowed.
            return None

    def enroll(self, tasks, unknown=(), *, epoch=None):
        added = 0; bindings = []
        for t0 in tasks:
            t = deepcopy(t0)
            try:
                key = task_identity(t)
            except (KeyError, TypeError, ValueError, AttributeError) as exc:
                ident = sha(encode(['invalid-proposal',t]))
                self.issue(ident, 'PLAN', 'ROW_SHAPE_UNPROVEN', diagnostic(exc,'PLAN'))
                bindings.append(dict(type='PROPOSAL_ISOLATED',task_key=ident))
                continue
            if key in self.state['tasks']:
                # Re-enrollment cannot reset status, repair attempts or errors.
                if self.state['tasks'][key]['task'].get('request') != t.get('request'):
                    self.issue(key, 'PLAN', 'REQUEST_REVISION_REVIEW')
                    continue
                row = self.state['tasks'][key]
                if row['task'].get('schema') != t.get('schema'):
                    observations = row.setdefault('schema_label_observations', [])
                    if t.get('schema') not in observations:
                        observations.append(t.get('schema'))
                        bindings.append({'type': 'SCHEMA_LABEL_OBSERVED', 'level': 'L0',
                            'task_key': key, 'label': t.get('schema'),
                            'source_requests': 0, 'attempts_preserved': True})
                if t.get('provider') == 'FinMind_Free' and row['status'] == 'POLICY_HOLD':
                    binding = self._proven_free_gap(t)
                    if binding:
                        row['gap_binding'] = binding; row['task']['gap_evidence'] = t['gap_evidence']
                        row['status'] = 'PENDING'
                        bindings.append({'type': 'FREE_GAP_BINDING_RESOLVED', 'task_key': key,
                                         'receipt': binding['receipt']})
                old = self.state['attempts'][key]
                inherited = t.get('inherited_attempts') or {}
                if (old.get('legacy_unknown') and inherited.get('history_complete') is True
                    and all(type(inherited.get(k)) is int and inherited[k] >= 0 for k in ('download', 'repair'))
                    and not t.get('legacy_attempts_unknown')):
                    proven = new_attempt_state(t.get('attempt_limit', 3), inherited)
                    previous = deepcopy(old)
                    for name in ('generation', 'incident_download', 'incident_repair',
                                 'lifetime_download', 'lifetime_repair', 'limit_download', 'limit_repair'):
                        if proven.get(name) is not None:
                            old[name] = max(old.get(name) or 0, proven[name])
                    if old['limit_download'] == 5 or old['limit_repair'] == 5:
                        old['contract'] = 'LEGACY_DAILY_5_PLUS_5'
                    old['legacy_unknown'] = False
                    old.setdefault('binding_history', []).append({
                        'at': stamp(self.clock()), 'input': inherited,
                        'previous': previous, 'rule': 'MONOTONIC_VERIFIED_LEGACY_BINDING'})
                    row = self.state['tasks'][key]
                    row['task']['legacy_attempts_unknown'] = False
                    row['task']['inherited_attempts'] = inherited
                    row['task']['attempt_limit'] = max(old['limit_download'], old['limit_repair'])
                    if row.get('pending_ref') and row.get('response'):
                        row['status'] = 'CAPTURED'
                    elif row['status'] == 'EXHAUSTED' and can_attempt(old, row['phase']):
                        row['status'] = 'PENDING'
                    bindings.append({'type': 'LEGACY_BINDING_RESOLVED', 'task_key': key,
                        'input_sha256': sha(encode(inherited)), 'attempts_preserved': True,
                        'history_complete': True})
                continue
            self.state['tasks'][key] = {
                'task': t, 'status': 'PENDING', 'available': 'UNKNOWN',
                'created': stamp(self.clock()), 'phase': 'download',
                'captures': [], 'accepted_versions': [], 'pending_ref': None,
            }
            self.state['attempts'][key] = new_attempt_state(
                t.get('attempt_limit', 3), t.get('inherited_attempts'))
            if t.get('legacy_attempts_unknown'):
                self.state['attempts'][key]['legacy_unknown'] = True
            if t.get('provider') == 'FinMind_Free':
                binding = self._proven_free_gap(t)
                if binding is None:
                    self.state['tasks'][key]['status'] = 'POLICY_HOLD'
                    self.issue(key, 'PLAN', 'FREE_REQUIRES_PROVEN_OFFICIAL_GAP')
                else:
                    self.state['tasks'][key]['gap_binding'] = binding
            added += 1
        for item in unknown:
            if not isinstance(item, dict):
                item = {'code': 'UNSTRUCTURED_CATALOG_ISSUE', 'observed': redact(item)}
            identity = sha(encode(item))
            self.state['catalog'].setdefault(identity, item)
        if epoch and epoch not in self.state['epochs']:
            self.state['epochs'].append(epoch)
        self.commit([{'type': 'PLAN', 'at': stamp(self.clock()),
                      'added': added, 'catalog_unknown': len(self.state['catalog']),
                      'epoch': epoch}] + bindings)
        return added

    def _read(self, ref):
        if ref.get('parent') == self.journal.store.folder_id:
            return self.journal.store.read(ref['id'], ref)
        if not self.external_reader:
            raise ValueError('EXTERNAL_READER_REQUIRED')
        raw = self.external_reader(ref)
        if sha(raw) != ref['sha256'] or len(raw) != ref['size']:
            raise ValueError('EXTERNAL_READBACK_MISMATCH')
        return raw

    def _isolate_artifact_faults(self, report):
        seen = self.state.setdefault('artifact_faults_seen', {})
        events = []; recovered_refs = []
        for fault in report.get('artifact_issues', []):
            ref = fault['expected']; ident = ref['id']
            signature = sha(encode([ident, ref['sha256'], fault['code']]))
            if signature in seen:
                continue
            seen[signature] = fault
            affected = []
            for key, row in self.state['tasks'].items():
                current = [row.get('pending_ref'), row.get('acceptance'), row.get('lineage')]
                current += row.get('captures', [])[-1:]
                if not any(isinstance(x, dict) and x.get('id') == ident for x in current):
                    continue
                affected.append(key)
                row.setdefault('artifact_faults', []).append(fault)
                row['last_capture_failed'] = True
                row['source_bytes_verified'] = False
                self.state['results'].pop(key, None)
                # Preserve original acceptance evidence. Current admission is a
                # separate conservative projection with affected rows at zero.
                self.state.setdefault('acceptance_overrides', {})[key] = {
                    'decision': 'ARTIFACT_QUARANTINED', 'artifact': ref,
                    'observed_at': stamp(self.clock())}
                self.issue(key, 'STORAGE_RECHECK', fault['code'], ref)
                if row.get('pending_ref', {}).get('id') == ident:
                    row['phase'] = 'repair'
                    row['status'] = 'RETRY' if can_attempt(self.state['attempts'][key], 'repair') else 'QUARANTINED'
                elif row.get('captures') and row['captures'][-1]['id'] == ident:
                    # Reconstruct only the exact previously committed envelope.
                    envelope = {'task_key': key, 'attempt': row.get('active_attempt'),
                        'request_sha256': sha(encode(row['task']['request'])),
                        'raw': row['pending_ref'], 'response': row.get('response')}
                    if row.get('active_attempt_kind') == 'CAPABILITY_HEALTH':
                        envelope.update(attempt_kind='CAPABILITY_HEALTH', operation_id=row.get('operation_id'))
                    raw = encode(envelope)
                    if sha(raw) == ref['sha256']:
                        replacement = self.journal.put_blob(raw, kind='response')
                        row['captures'].append(replacement); row['status'] = 'CAPTURED'
                        recovered_refs.append(replacement)
                        events.append({'type': 'EXACT_ENVELOPE_RECOVERED', 'task_key': key,
                            'prior': ref, 'replacement': replacement, 'source_requests': 0})
                    else:
                        row['status'] = 'CAPTURED_HOLD'
                else:
                    row['status'] = 'CAPTURED' if row.get('pending_ref') else 'CAPTURED_HOLD'
            if not affected:
                self.issue(ident, 'STORAGE_RECHECK', fault['code'], ref)
            events.append({'type': 'BUSINESS_ARTIFACT_QUARANTINED', 'level': 'L2',
                           'artifact': ref, 'task_keys': affected, 'other_work_continues': True})
        if events:
            self.commit(events, recovered_refs)

    def reconcile(self):
        """Do not re-request a response already saved before a crash."""
        report = self.journal.reconcile(); recovered = []; recovered_events = []
        active_refs = {}
        for key, row in self.state['tasks'].items():
            refs = [row.get('pending_ref'), row.get('acceptance'), row.get('lineage')]
            refs += row.get('captures', [])[-1:]
            for ref in refs:
                if isinstance(ref, dict) and ref.get('id'):
                    active_refs.setdefault(ref['id'], []).append(key)
        self.state['current_artifact_issues'] = [
            {**fault, 'task_keys': active_refs[fault['expected']['id']]}
            for fault in report.get('artifact_issues', [])
            if fault.get('expected', {}).get('id') in active_refs]
        self._isolate_artifact_faults(report)
        for key,row in self.state['tasks'].items():
            if 'status' not in row:
                self._isolate(key,'RECONCILE',KeyError('status'))
        for key, row in self.state['tasks'].items():
            if row['status'] == 'IN_FLIGHT':
                # An attempt counts even if the HTTP result is unknown.
                # Saved response envelope, if present, is recovered by digest
                # or operation id by the journal's orphan reconciliation.
                row['status'] = 'UNRESOLVED_INTENT'
                self.issue(key, 'DISPATCH', 'INTENT_RESULT_UNKNOWN')
        # Orphan response blobs can be linked to a precommitted intent. Only
        # envelopes with matching task key+attempt+request digest are adopted.
        unresolved_tasks = any(row['status'] == 'UNRESOLVED_INTENT' for row in self.state['tasks'].values())
        children = report.get('unlinked_blobs', []) if unresolved_tasks else []
        if unresolved_tasks and hasattr(self.journal.store,'recover_capture'):
            from .durable import recovered as restore
            for key, row in self.state['tasks'].items():
                if row['status'] == 'UNRESOLVED_INTENT':
                    found = restore(self, key, row)
                    if found:
                        recovered.extend(found)
                        recovered_events.append(dict(type='RECOVERY', phase='RECONCILED',
                            task_key=key, operation_id=row['operation_id'], receipt=found[-1]))
        for meta in children:
            if not meta.get('name', '').startswith('BLOB--response--'):
                continue
            try:
                x = json.loads(self._read(meta))
                key = x['task_key']; row = self.state['tasks'].get(key)
                if (not row or row['status'] != 'UNRESOLVED_INTENT' or
                    x['attempt'] != row.get('active_attempt') or
                    x['request_sha256'] != sha(encode(row['task']['request']))):
                    continue
                self._read(x['raw'])
                row['pending_ref'] = x['raw']; row['response'] = x['response']
                row['status'] = 'CAPTURED'
                if meta not in row['captures']:
                    row['captures'].append(meta)
                recovered.extend([x['raw'], meta])
                recovered_events.append({'type': 'RECOVERY', 'phase': 'RECONCILED',
                    'operation_id': row.get('operation_id'), 'task_key': key, 'receipt': meta})
            except Exception as exc:
                # This is an uncommitted candidate read, never a master-chain
                # check or a journal write. A damaged orphan is isolated.
                self.issue(meta.get('id', 'unidentified-orphan'), 'RECONCILE',
                           'ORPHAN_CANDIDATE_UNREADABLE', meta, observed=type(exc).__name__)
                continue
        for key, row in self.state['tasks'].items():
            if row['status'] == 'UNRESOLVED_INTENT':
                # Only GET/POST read requests may retry, no unknown external
                # write is retried here. Counter remains charged.
                if hasattr(self.journal.store,'recover_capture'):
                    # A killed process may have delivered an unobserved request.
                    # Reconcile on each startup and never refund/reissue it.
                    continue
                row['status'] = 'RETRY'
                row['next_due'] = defer_time(self.clock(), row['active_attempt'])
        self.commit([{'type': 'RECONCILE', 'at': stamp(self.clock()),
                      'report': report}] + recovered_events, recovered)
        return report

    def request_recheck(self, key, reason, *, source_revision=None):
        """Published recent periods may be checked for corrections on schedule.

        A successful prior capture opens a new *revision observation*, not a
        failed incident. Lifetime download count and original issues survive.
        Failed tasks are never reset by rolling lookback or a new date/run.
        """
        row = self.state['tasks'][key]
        if row['status'] not in ('VERIFIED', 'SOURCE_VERIFIED', 'ADMITTED_99'):
            return False
        a = self.state['attempts'][key]
        if row.get('last_capture_failed'):
            return False
        row['status'] = 'PENDING'
        row['observation_revision'] = row.get('observation_revision', 0) + 1
        row['recheck_reason'] = reason
        row['source_revision'] = source_revision
        # This is a new successful observation cycle, never a failure recovery.
        a['cycle_start_download'] = a['incident_download']
        a['cycle_start_repair'] = a['incident_repair']
        row['phase'] = 'download'
        self.commit([{'type': 'REVISION_OBSERVATION', 'task_key': key,
                      'revision': row['observation_revision'], 'reason': reason}])
        return True

    def eligible(self):
        now = self.clock(); candidates = []; remaining = {}
        ordered = sorted(self.state['tasks'].items(), key=lambda item:
                         item[1]['task'].get('period_end', ''), reverse=True)
        for key, row in ordered:
            if row['status'] not in ('PENDING', 'RETRY'):
                continue
            task = row['task']
            if not isinstance(task.get('request'), dict) or row.get('phase') not in ('download','repair'):
                self._isolate(key, 'PLAN', KeyError('phase' if row.get('phase') not in ('download','repair') else 'request'))
                continue
            account = source_account(task['provider'])
            if task['provider'].startswith('FinMind') and hasattr(self,'allowed_roles') and task['provider'] not in self.allowed_roles:
                continue
            if self.state['provider_circuit'].get(task['provider'], {}).get('state') == 'PAUSED':
                continue
            if self.state['dataset_circuit'].get(task['provider'] + '|' + task['dataset'], {}).get('state') == 'PAUSED':
                continue
            if row.get('next_due', '') > stamp(now):
                continue
            if self.state['source_cooldown'].get(account, '') > stamp(now):
                continue
            lane = scheduler.lane_for(row, now)
            if not self.repair_enabled and lane.endswith('_repair'):
                continue
            if not self.history_enabled and lane.startswith('history_'):
                continue
            if (self.state.get('maintenance', {}).get('history_paused')
                    and lane in ('history_download', 'history_gap')):
                continue
            a = self.state['attempts'][key]
            if not can_attempt(a, row['phase']):
                row['status'] = 'EXHAUSTED'
                self.issue(key, row['phase'], 'ATTEMPT_BUDGET_EXHAUSTED_OR_UNKNOWN')
                continue
            hour = now.strftime('%Y-%m-%dT%H')
            budget = self.state['quotas'].get(account, {})
            used = budget.get('used', 0) if budget.get('hour') == hour else 0
            remaining[account] = max(0, self.per_hour.get(account, 120) - used)
            if remaining[account]:
                candidates.append(key)
        return scheduler.select(candidates, self.state['tasks'], now,
            self.state['lane_served'], self.lane_weights, source_account,
            self.per_account_workers, remaining, limit=self.workers,
            daily_enabled=self.daily_enabled, options=getattr(self,"lanes",{}))

    def _fetch(self, key):
        try:
            reply = self.client.request(deepcopy(self.state['tasks'][key]['task']))
            if not isinstance(reply, dict):
                return dict(status=422, body=b'', headers={}, observed_at=stamp(self.clock()),
                            error_code='SOURCE_CLIENT_RETURNED_INVALID_RESULT')
            return reply
        except Exception as exc:
            code = redact(str(exc))
            auth = code in ('TOKEN_MISSING_EXISTING_CREDENTIAL_REQUIRED', 'TOKEN_EXPIRED',
                            'BACKER_CAPABILITY_INVALID', 'CREDENTIAL_INVALID')
            return dict(status=401 if auth else 0, body=b'', headers={},
                        observed_at=stamp(self.clock()),
                        error_code='CREDENTIAL_INVALID' if auth else None,
                        transport_error=type(exc).__name__)

    def dispatch(self, keys):
        if len(keys) != len(set(keys)) or not set(keys) <= set(self.eligible()):
            raise ValueError('DISPATCH_REQUIRES_UNIQUE_BUDGETED_ELIGIBLE_TASKS')
        intents = []
        now = self.clock()
        for key in keys:
            row = self.state['tasks'][key]
            n = reserve_attempt(self.state['attempts'][key], row['phase'])
            row.update(status='IN_FLIGHT', active_attempt=n, active_attempt_kind='SOURCE_READ')
            account = source_account(row['task']['provider'])
            self.state['dispatch_sequence'] += 1
            self.state['last_served'][account] = self.state['dispatch_sequence']
            lane = scheduler.lane_for(row, now)
            self.state['lane_served'][lane] = self.state['lane_served'].get(lane, 0) + 1
            row['last_lane'] = lane
            budget = self.state['quotas'].setdefault(account, {})
            hour = now.strftime('%Y-%m-%dT%H')
            budget.update(hour=hour, used=(budget.get('used', 0) if budget.get('hour') == hour else 0) + 1)
            row['operation_id'] = sha(encode([key, row['phase'], n]))
            intents.append({'type': 'INTENT', 'operation': 'SOURCE_READ',
                            'operation_id': row['operation_id'], 'phase': 'INTENT',
                            'task_key': key, 'lane': lane, 'attempt': n, 'attempt_phase': row['phase'],
                            'request_sha256': sha(encode(row['task']['request'])),
                            'at': stamp(now)})
        self.commit(intents)  # Mandatory before external I/O.
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            pending = {pool.submit(self._fetch, key): key for key in keys}
            for future in as_completed(pending):
                key, reply = pending[future], future.result()
                row = self.state['tasks'][key]
                body = reply.get('body', b'')
                if not isinstance(body, bytes):
                    row['status'] = 'CAPTURED_HOLD'; row['last_capture_failed'] = True
                    self.issue(key, 'DOWNLOAD', 'SOURCE_RETURNED_NONBYTES', observed=type(body).__name__)
                    self.commit([{'type': 'REQUEST_FAILED', 'task_key': key,
                                  'operation_id': row['operation_id'], 'attempt': row['active_attempt'],
                                  'reason': 'SOURCE_RETURNED_NONBYTES'}])
                    continue
                response = {k: v for k, v in reply.items() if k != 'body'}
                if not isinstance(response.get('headers', {}), dict):
                    response['headers'] = {}
                    self.issue(key,'DOWNLOAD','DOCUMENTED_ALIAS_HEADERS_IGNORED',
                               {'rule':'discard non-mapping optional transport metadata only'})
                response['headers'] = {k: v for k, v in response.get('headers', {}).items()
                                       if isinstance(k,str) and isinstance(v,str) and k.lower() in ('content-type', 'etag', 'last-modified', 'retry-after')}
                response.pop('request_headers', None)
                store = self.journal.store
                if hasattr(store,'capture_context'):
                    store.capture_context = dict(operation_id=row['operation_id'], task_key=key,
                        attempt=row['active_attempt'], response=response,
                        request_sha256=sha(encode(row['task']['request'])))
                try:
                    raw = self.journal.put_blob(body, kind='raw')
                finally:
                    if hasattr(store,'capture_context'):
                        store.capture_context = None
                envelope = {'task_key': key, 'attempt': row['active_attempt'],
                            'request_sha256': sha(encode(row['task']['request'])),
                            'raw': raw, 'response': response}
                saved = self.journal.put_blob(encode(envelope), kind='response')
                row.update(status='CAPTURED', pending_ref=raw, response=response)
                row['captures'].append(saved)
                self.commit([{'type': 'CAPTURE', 'task_key': key, 'phase': 'COMMITTED',
                              'operation_id': row['operation_id'],
                              'attempt': row['active_attempt'], 'receipt': saved}],
                            [raw, saved])

    def _candidate_read(self, key, ref=None):
        """Recover transient saved-candidate reads with a durable total of three.

        The candidate's identity/hash is never weakened. Master journal commits
        are outside the read catch and therefore still stop unsafe publication.
        """
        row = self.state['tasks'][key]; ref = ref or row['pending_ref']
        incident_key = ref['id'] + ':' + ref['sha256']
        incidents = row.setdefault('readback_incidents', {})
        incident = incidents.get(incident_key)
        if incident and incident.get('state') == 'OPEN' and incident['attempts'] >= 3:
            raise ValueError('CANDIDATE_READBACK_BUDGET_EXHAUSTED')
        for _ in range(3):
            recovering = incident and incident.get('state') == 'OPEN'
            attempt = incident['attempts'] + 1 if recovering else 1
            if attempt > 3:
                raise ValueError('CANDIDATE_READBACK_BUDGET_EXHAUSTED')
            if recovering:
                incident['attempts'] = attempt
                self.commit([{'type': 'READBACK_RETRY_INTENT', 'task_key': key,
                              'receipt': ref, 'attempt': attempt}])
            try:
                raw = self._read(ref)
            except Exception as exc:
                code = redact(str(exc))
                permanent = any(word in code.upper() for word in
                    ('DIGEST', 'CONTENT_READBACK', 'IDENTITY_OR_CONTENT', 'PARENT',
                     'SCOPE_NOT_VERIFIED', 'PRIVATE_IMMUTABLE', 'MISMATCH'))
                if not recovering:
                    prior = incident
                    incident = {'state': 'OPEN', 'attempts': 1, 'first_seen': stamp(self.clock()),
                                'generation': (prior or {}).get('generation', 0) + 1,
                                'previous': prior, 'failures': []}
                    incidents[incident_key] = incident
                incident['failures'].append({'attempt': attempt, 'at': stamp(self.clock()),
                                             'type': type(exc).__name__, 'message': code})
                if permanent:
                    incident['attempts'] = max(incident['attempts'], attempt)
                    incident['permanent'] = True
                self.issue(key, 'READBACK', 'CANDIDATE_CONTENT_CHANGED' if permanent else
                           'CANDIDATE_READBACK_FAILED', ref, observed=code)
                self.commit([{'type': 'READBACK_FAILED', 'task_key': key,
                              'receipt': ref, 'attempt': attempt, 'permanent': permanent}])
                if permanent:
                    raise ValueError('CANDIDATE_CONTENT_CHANGED') from exc
                if incident['attempts'] >= 3:
                    raise ValueError('CANDIDATE_READBACK_BUDGET_EXHAUSTED') from exc
                continue
            if recovering:
                incident.update(state='RESOLVED', resolved_at=stamp(self.clock()),
                                verified_sha256=sha(raw), verified_size=len(raw))
                for issue in self.state['backlog'].values():
                    if issue.get('task_key') == key and issue.get('phase') == 'READBACK' and issue['status'] == 'OPEN':
                        issue.update(status='RESOLVED', resolved_at=stamp(self.clock()), resolution=ref)
                self.commit([{'type': 'SAVED_RESULT_RECONCILED', 'level': 'L1',
                              'task_key': key, 'receipt': ref, 'attempt': attempt,
                              'source_requests': 0, 'verified_sha256': sha(raw)}])
            return raw
        raise ValueError('CANDIDATE_READBACK_BUDGET_EXHAUSTED')

    def validate_one(self, key):
        row = self.state['tasks'][key]
        try:
            return self._validate_capture_row(key)
        except (KeyError, TypeError, AttributeError, IndexError, ValueError) as exc:
            # Journal failures and uncertain writes must reach the writer fence.
            if any(f.filename.endswith(('journal.py', 'durable.py'))
                   for f in traceback.extract_tb(exc.__traceback__)):
                raise
            self._isolate(key, 'ACCEPT', exc)

    def _isolate(self, key, phase, exc):
        row = self.state['tasks'][key]
        proof = diagnostic(exc, phase)
        proof.update(task_key=key, attempt=row.get('active_attempt'),
                     operation_id=row.get('operation_id'), checkpoint=self.journal.sequence)
        row['status'] = 'QUARANTINED'
        self.issue(key, phase, 'ROW_SHAPE_UNPROVEN', proof)
        self.commit([dict(type='ROW_ISOLATED', diagnostic=proof, task_key=key,
                          source_requests=0, accepted=False)])

    def _validate_capture_row(self, key):
        row = self.state['tasks'][key]; task = row['task']
        response = row['response']
        try:
            cached=getattr(self,'_parsed',{}).get(key)
            raw = cached[2] if cached is not None else self._candidate_read(key)
        except ValueError as exc:
            row['status'] = 'CAPTURED_HOLD'; row['last_capture_failed'] = True
            row['last_validation_revision'] = self.revision
            self.issue(key, 'ACCEPT', redact(str(exc)), row['pending_ref'])
            self.commit([{'type': 'ACCEPT_HOLD', 'task_key': key,
                          'operation_id': row.get('operation_id'), 'attempt': row['active_attempt'],
                          'reason': 'CANDIDATE_READBACK_FAILED', 'observed': type(exc).__name__}])
            return
        detected = provider_failure(task, raw, response)
        status = int(detected.get('effective_status', response.get('status', 0)))
        if detected.get('level') or status != 200:
            observed_code = detected.get('code') or ''
            code = (observed_code if observed_code.startswith('FINMIND_')
                    else response.get('error_code') or 'SOURCE_HTTP_' + str(status))
            policy = classify_issue(code, provider=task['provider'])
            if detected.get('level'):
                policy = dict(level=detected['level'], scope=detected['scope'],
                    automatic=detected['level'] == 'L1', action=detected['action'])
            row['last_capture_failed'] = True
            header = response.get('headers', {}).get('Retry-After') or response.get('headers', {}).get('retry-after')
            if hasattr(self,'lifecycle') and task['provider'] in SOURCES[:6] and status in (401,403):
                policy=dict(level='L3',scope='DATASET',automatic=False,action='WAIT_FOR_ROUTE_RECOVERY')
            wait_seconds = max(int(detected.get('retry_after_seconds') or 0),
                               retry_after(header, self.clock()) if header else 0)
            row['next_due'] = defer_time(self.clock(), row['active_attempt'], wait_seconds)
            row['status'] = 'RETRY' if policy['automatic'] else 'CAPTURED_HOLD'
            if policy['level'] == 'L3' and policy['scope'] == 'PROVIDER':
                row['status'] = 'PROVIDER_PAUSED'
                self.pause_provider(task['provider'], code, row['pending_ref'])
            elif policy['level'] == 'L3' and policy['scope'] == 'DATASET':
                row['status'] = 'DATASET_PAUSED'
                self.state['dataset_circuit'][task['provider'] + '|' + task['dataset']] = {
                    'state': 'PAUSED', 'reason': code, 'receipt': row['pending_ref'], 'at': stamp(self.clock())}
            elif policy['level'] == 'L1' and policy['scope'] in ('ACCOUNT', 'PROVIDER', 'FinMind_shared'):
                self.state['source_cooldown'][source_account(task['provider'])] = row['next_due']
            issue_id = self.issue(key, 'download', code, row['pending_ref'])
            self.state['backlog'][issue_id].update(policy=policy, level=policy['level'])
            self.commit([{'type': 'REQUEST_FAILED', 'task_key': key, 'http': status,
                          'operation_id': row['operation_id'], 'attempt': row['active_attempt'],
                          'policy': policy, 'at': stamp(self.clock())}])
            return
        # Candidate parser supplies observations only. The acceptance module
        # independently reparses source bytes and actual stored bytes.
        evidence = {}; parsed = {}
        try:
            try:
                memo=getattr(self,'_parsed',{}).pop(key,None)
                if memo is not None and memo[0]==sha(raw):
                    parsed=memo[1].result()
                else:
                    parsed = self.inspect(task, raw, response)
            except Exception as exc:
                # Adapters receive bytes and must not mutate journal state. An
                # unexpected parser exception is a task fault, not a Hub stop.
                raise ValueError('ADAPTER_' + type(exc).__name__ + ':' + redact(str(exc))) from exc
            row['last_validation_revision'] = self.revision
            row['parsed_summary'] = {k: v for k, v in parsed.items() if k not in
                ('rows','keys','native_keys','actual_keys','observed_links','discovered_download_tasks',
                 'discovered_catalog_tasks','row_hashes','data','records')}
            if parsed.get('status') == 'DISCOVERED':
                children = parsed.get('discovered_catalog_tasks', []) + parsed.get('discovered_download_tasks', [])
                row['status'] = 'CATALOG_OBSERVED'
                saved = self.journal.put_blob(encode({'task_key': key, 'raw': row['pending_ref'],
                    'observed_links': parsed.get('observed_links'), 'discovered': children}), kind='catalog')
                row['catalog_receipt'] = saved
                self.commit([{'type': 'CATALOG_OBSERVED', 'task_key': key, 'receipt': saved,
                              'operation_id': row.get('operation_id')}], [saved])
                self.enroll(children, parsed.get('diagnostics', []))
                return
            diagnostic_codes = {d.get('code') for d in parsed.get('diagnostics', []) if isinstance(d, dict)}
            auth_codes = diagnostic_codes & {'FINMIND_AUTH_REQUIRED', 'CREDENTIAL_INVALID',
                                              'BACKER_CAPABILITY_INVALID'}
            if auth_codes:
                code = sorted(auth_codes)[0]
                row['status'] = 'PROVIDER_PAUSED'; row['last_capture_failed'] = True
                self.pause_provider(task['provider'], code, row['pending_ref'])
                self.issue(key, 'ACCEPT', code, row['pending_ref'])
                self.commit([{'type': 'PROVIDER_PAUSED', 'task_key': key,
                              'provider': task['provider'], 'reason': code}])
                return
            try:
                contract = self.contract(task, raw, parsed)
            except Exception as exc:
                raise ValueError('CONTRACT_' + type(exc).__name__ + ':' + redact(str(exc))) from exc
            parsed.setdefault('coverage_contract', contract)
            readback = self._candidate_read(key)
            try:
                capture = json.loads(self._candidate_read(key, row['captures'][-1]))
            except (ValueError, KeyError, IndexError, TypeError) as exc:
                raise ValueError('CANDIDATE_ENVELOPE_READBACK_DEFERRED') from exc
            bound = (capture['task_key'] == key and capture['raw'] == row['pending_ref']
                     and capture['request_sha256'] == sha(encode(task['request'])))
            validated = validate_capture(task, raw, readback, parsed, response,
                controls={'ledger': bound, 'lineage': bound, 'no_systemic_fault': bound})
            if hasattr(self,'lifecycle'):
                from .production import restrict_mask
                restrict_mask(validated)
            evidence = validated['evidence']
            result = validated['partitions'][0] if len(validated['partitions']) == 1 else validated['rollup']
            source_evidence = []
            for h, data in evidence.items():
                ref = row['pending_ref'] if h == sha(raw) else self.journal.put_blob(data, kind='proof')
                if ref['sha256'] != h:
                    raise ValueError('EVIDENCE_DIGEST_MISMATCH')
                self.state['evidence'].setdefault(h, ref)
                source_evidence.append(ref)
            compact = {k: v for k, v in validated.items() if k not in
                       ('evidence', 'populations', 'comparisons', 'actual_keys')}
            for p in compact['partitions']:
                p.pop('admitted', None); p.pop('unlogged', None)
            report = self.journal.put_blob(encode({'acceptance': compact,
                'result': result, 'contract': contract, 'source_evidence': source_evidence}), kind='acceptance')
            row['acceptance'] = report
            self.state['results'][key] = result
            all_verified = validated['verified_all']
            financial = validated.get('financial_quality', {})
            row['financial_quality'] = {k: v for k, v in financial.items() if k not in
                ('admitted_keys', 'by_scope', 'record_issues', 'observations', 'domain_semantics')}
            row['financial_quality']['record_issues'] = len(financial.get('record_issues', []))
            row['source_bytes_verified'] = bool(all_verified)
            self.state['acceptance'][key] = {'receipt': report, 'raw_verified': bool(all_verified),
                'financial_parts': [{k: v for k, v in part.items() if k in
                    ('scope_key', 'scope', 'known', 'expected', 'checked', 'correct',
                     'percent', 'threshold_met', 'decision', 'rule', 'rule_scope', 'authoritative',
                     'basis', 'vendor_native_correct')}
                    for part in financial.get('by_scope', [])],
                'financial_summary': deepcopy(row['financial_quality']), 'mask_in_receipt': True}
            # Raw source correctness and financial row admission are distinct.
            # >=99% partition admission never licenses editing native values.
            if not all_verified:
                row['status'] = 'CAPTURED_HOLD'
                row['last_capture_failed'] = True
                self.issue(key, 'ACCEPT', 'CONTENT_EXCEPTION', report)
            else:
                native_ref = row['pending_ref']
                if self.raw_sink:
                    native_ref = self.raw_sink(task, raw, parsed, self)
                self._manifest(key, native_ref, raw, parsed, validated, report)
                row['accepted_versions'].append({'raw': native_ref, 'capture': row['captures'][-1],
                                                 'acceptance': report})
                financial_all = (financial.get('known') is True and financial.get('expected', 0) > 0
                                 and financial.get('correct') == financial.get('expected'))
                row['status'] = ('VERIFIED' if financial_all else 'ADMITTED_99'
                                 if validated.get('bronze_eligible') else 'SOURCE_VERIFIED')
                row['available'] = 'PUBLISHED'; row['last_capture_failed'] = False
                if financial.get('record_issues'):
                    self.issue(key, 'FINANCIAL', 'FINANCIAL_RECORD_EXCEPTIONS', report)
                elif not financial.get('known'):
                    self.issue(key, 'FINANCIAL', 'FINANCIAL_SEMANTICS_UNPROVEN', report)
                for issue in self.state['backlog'].values():
                    if (issue.get('task_key') == key and issue.get('status') == 'OPEN'
                            and (issue.get('phase') in ('download', 'repair', 'ACCEPT', 'DISPATCH')
                                 or financial_all and issue.get('phase') == 'FINANCIAL')):
                        issue.update(status='RESOLVED', resolved_at=stamp(self.clock()),
                                     resolution=report)
            if not all_verified:
                self._bounded_repair(key, parsed, validated['errors'])
            if hasattr(self, 'lifecycle'):
                from .journal import JournalError
                try:
                    self.lifecycle(self,key,validated,report,parsed,evidence)
                except JournalError:
                    raise
                except Exception as exc:
                    self.issue(key,'CATALOG','EVIDENCE_PROJECTION_PENDING',report,observed=type(exc).__name__)
            self.commit([{'type': 'ACCEPT', 'task_key': key, 'result': row['status'],
                          'operation_id': row['operation_id'], 'attempt': row['active_attempt'],
                          'receipt': report}], [report] + source_evidence)
        except (ValueError, KeyError, TypeError, UnicodeError) as exc:
            row['last_validation_revision'] = self.revision
            code = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            row['status'] = 'CAPTURED_HOLD'
            row['last_capture_failed'] = True
            self.issue(key, 'ACCEPT', redact(code), row.get('pending_ref'), observed=diagnostic(exc,'ACCEPT'))
            # Schema/scope ambiguity cannot be repaired by repeatedly fetching
            # identical bytes. A later verified parser/source correction may
            # open a recovery generation through an explicit event.
            self._bounded_repair(key, parsed or {'diagnostics': [{'code': redact(code)}]}, [redact(code)])
            self.commit([{'type': 'ACCEPT_HOLD', 'task_key': key,
                          'operation_id': row.get('operation_id'), 'attempt': row['active_attempt'],
                          'reason': redact(code), 'raw_preserved': True}])

    def _bounded_repair(self, key, parsed, errors):
        """Refetch malformed content; unsupported contracts stay listed."""
        row = self.state['tasks'][key]
        diagnostics = {x.get('code', '') for x in parsed.get('diagnostics', [])}
        codes = diagnostics or set(errors)
        if row.get('publication_pending') or any(any(marker in code for marker in
            ('NATIVE_PUBLISH_DEFERRED', 'CANDIDATE_READBACK', 'CANDIDATE_ENVELOPE',
             'CANDIDATE_CONTENT_CHANGED')) for code in codes):
            return
        unsupported = any(any(word in code for word in
            ('NOT_AVAILABLE', 'UNSUPPORTED', 'REQUIRE', 'CONTRACT', 'UNBOUND', 'UNKNOWN')) for code in codes)
        if unsupported or not codes:
            return
        hashes = row.setdefault('failed_content_hashes', [])
        current = row.get('pending_ref', {}).get('sha256')
        if current:
            hashes.append(current)
        if len(hashes) >= 2 and hashes[-2] == hashes[-1]:
            row['status'] = 'QUARANTINED'
            self.issue(key, 'repair', 'IDENTICAL_INVALID_CONTENT_PRESERVED', row.get('pending_ref'))
            return
        row['phase'] = 'repair'
        if can_attempt(self.state['attempts'][key], 'repair'):
            row['status'] = 'RETRY'
            row['next_due'] = defer_time(self.clock(), row['active_attempt'])
        else:
            row['status'] = 'EXHAUSTED'

    def _manifest(self, key, ref, raw, parsed, validated, report):
        row = self.state['tasks'][key]; t = row['task']
        bounds = [coverage._bounds(p['scope']['period']) for p in validated['partitions']]
        period_start = str(min(a for a, b in bounds))
        period_end = str(max(b for a, b in bounds))
        c = dict(dataset=t['dataset'], source=t['provider'], market=t['market'],
                 session=t['session'], units=parsed.get('units'), schema_id=t['schema'],
                 schema_version='R5', period_start=period_start, period_end=period_end)
        before = self.state['manifests'].get(key)
        broken_receipts = {x['expected']['id'] for x in row.get('artifact_faults', [])}
        if (before and before['artifact']['sha256'] == sha(raw)
                and before['artifact']['id'] == ref['id']
                and row.get('lineage', {}).get('id') not in broken_receipts):
            # Another source observation is a new capture receipt, not a new
            # physical data revision. Preserve the original availability time.
            return
        supersedes = [lineage.reference(before)] if before and before['artifact']['sha256'] != sha(raw) else []
        version = str(ref.get('version') or ref['sha256'])
        artifact = {'id': ref['id'], 'version': version, 'sha256': sha(raw), 'size': len(raw)}
        checks = content_receipt(validated, artifact, c, checked_at=stamp(self.clock()),
            validator={'id': 'bronze_auto.acceptance', 'version': 'R5',
                       'code_sha256': sha(__import__('pathlib').Path(__file__).with_name('acceptance.py').read_bytes())})
        checks_ref = self.journal.put_blob(encode(checks), kind='content-check')
        self.state['receipts'].setdefault(checks_ref['sha256'], checks_ref)
        ev = [{'kind': 'CONTENT', 'artifact': {'id': checks_ref['id'],
               'version': str(checks_ref.get('version') or checks_ref['sha256']),
               'sha256': checks_ref['sha256'], 'size': checks_ref['size']}}]
        for ob in validated['observations']:
            pr = self.state['evidence'][ob['proof_sha256']]
            ev.append({'kind': 'SOURCE_SCOPE', 'artifact': {'id': pr['id'],
                'version': str(pr.get('version') or pr['sha256']), 'sha256': pr['sha256'], 'size': pr['size']}})
        m = lineage.build_manifest(layer='BRONZE', artifact_id=ref['id'],
                version=version, content=raw, contract=c,
                times={'published_at': parsed.get('published_at'),
                       'acquired_at': row['response'].get('observed_at', stamp(self.clock())),
                       'available_at': row['response'].get('observed_at', stamp(self.clock()))},
                supersedes=supersedes,
                rows=validated['rows'], evidence=ev)
        saved = self.journal.put_blob(encode(m), kind='lineage')
        self.state['receipts'].setdefault(saved['sha256'], saved)
        if before:
            self.state['receipts'].setdefault(before['manifest_id'],
                {'historical_manifest': before})
        self.state['manifests'][key] = m
        row['lineage'] = saved
        if supersedes:
            self.issue(key, 'DOWNSTREAM', 'REVALIDATE_DESCENDANTS', saved)

    def ledger_views(self):
        """Read-only projections of this writer's state, committed together.

        One immutable bundle holds the master index, eight functional indexes,
        acceptance and error books. Subledgers contain task keys instead of
        copying mutable task state into competing masters.
        """
        master = {}; lines = {lane: [] for lane in scheduler.LANES}
        for key, row in self.state['tasks'].items():
            task = row['task']; lane = scheduler.lane_for(row, self.clock())
            master[key] = {'task_key': key, 'provider': task['provider'], 'dataset': task['dataset'],
                'period_start': task['period_start'], 'period_end': task['period_end'],
                'status': row['status'], 'lane': lane, 'attempts': deepcopy(self.state['attempts'][key]),
                'capture': row.get('pending_ref'), 'acceptance': row.get('acceptance'),
                'lineage': row.get('lineage'), 'native_write': row.get('native_write')}
            lines[lane].append(key)
            if row.get('acceptance'):
                accept_lane = scheduler.lane_for(row, self.clock(), acceptance=True)
                if accept_lane != lane:
                    lines[accept_lane].append(key)
        return {'project': 'FD-BRONZE-QA-007', 'schema': 'R5_LEDGER_VIEWS',
                'history_receipts':self.state.get('history_batches',[]),
                'history_reviews':self.state.get('price_review_v1',{}),
                'queue_observation':self.state.get('lane_snapshot',{}),
                'basis_sequence':self.state.get('views_basis_sequence'),
                'history_status':self.state.get('history_summary'),
                'migration':self.state['imports'].get('campaign_migration'),
                'imports':self.state['imports'].get('legacy'),
                'at': stamp(self.clock()), 'revision': self.revision,
                'truth': 'SAME_IMMUTABLE_EVENTS_AND_CHECKPOINT_STATE',
                'master': master, 'functional': lines,
                'acceptance': deepcopy(self.state['acceptance']),
                'errors': deepcopy(self.state['backlog']),
                'capability_health': deepcopy(self.state.get('capability_health', {})),
                'counting_rule': 'UNIQUE_TASK_KEY; functional membership is not additive progress'}

    def _acceptance_slice(self, deadline):
        captured = [k for k, r in self.state['tasks'].items() if r['status'] == 'CAPTURED']
        keys = scheduler.select(captured, self.state['tasks'], self.clock(),
            self.state['lane_served'], self.lane_weights, source_account, {}, {},
            limit=self.acceptance_batch, acceptance=True, options=getattr(self,"lanes",{}))
        processed = 0
        if not keys or time.monotonic()>=deadline:
            return 0
        # A parse is speculative. Publication still requires a fresh verified read.
        if hasattr(self,'lanes') and self.workers>1 and len(keys)>1:
            width=min(2,self.workers)
            keys=keys[:width]
            with ThreadPoolExecutor(max_workers=width) as pool:
                self._parsed={}
                try:
                    for key in keys:
                        row=self.state['tasks'][key]
                        ref=row.get('pending_ref') or {}
                        if (not isinstance(ref,dict) or type(ref.get('size'))!=int or ref['size']>4000000
                            or row.get('readback_incidents') or not isinstance(row.get('response'),dict)
                            or row['response'].get('status')!=200):
                            continue
                        try:
                            raw=self._candidate_read(key)
                        except ValueError:
                            continue
                        self._parsed[key]=(sha(raw),pool.submit(self.inspect,deepcopy(row['task']),raw,deepcopy(row['response'])),raw)
                    return self._finish_keys(keys,deadline)
                finally:
                    self._parsed={}
        return self._finish_keys(keys,deadline)

    def _finish_keys(self,keys,deadline):
        processed = 0
        for key in keys:
            if time.monotonic() >= deadline:
                break
            lane = scheduler.lane_for(self.state['tasks'][key], self.clock(), acceptance=True)
            self.state['lane_served'][lane] = self.state['lane_served'].get(lane, 0) + 1
            self.validate_one(key)
            processed += 1
        return processed

    def tick(self, max_seconds=300, max_requests=100):
        if not getattr(self, 'reconciled_in_process',False):
            self.reconcile()
        start = time.monotonic(); used = 0; accepted = 0
        deadline = start + max(0, max_seconds - min(30, max_seconds / 2))
        revalidations = []
        for key, row in self.state['tasks'].items():
            if (row['status'] == 'CAPTURED_HOLD' and row.get('pending_ref')
                    and (row.get('last_validation_revision') != self.revision or
                         row.get('publication_pending') and row.get('publication_attempts', 0) < 3)):
                row['status'] = 'CAPTURED'
                row['last_validation_revision'] = self.revision
                revalidations.append({'type': 'REVALIDATE_SAVED_BYTES', 'task_key': key,
                                      'revision': self.revision, 'source_requests': 0})
        if revalidations:
            self.commit(revalidations)
        while time.monotonic() < deadline:
            completed = self._acceptance_slice(deadline)
            accepted += completed
            if time.monotonic() >= deadline:
                break
            keys = self.eligible()[:max(0, max_requests - used)] if used < max_requests else []
            if keys:
                self.dispatch(keys); used += len(keys)
            elif not completed:
                break
        # Bounded final acceptance leaves time for report and immutable commit.
        accepted += self._acceptance_slice(start + max_seconds)
        if getattr(self,'defer_views',False):
            return {'stage_activity':{'source_requests':used,'acceptance_tasks':accepted}}
        from .performance import snapshot
        self.state['lane_snapshot']=snapshot(self)
        self.state['views_basis_sequence']=self.journal.sequence
        views = self.journal.put_blob(encode(self.ledger_views()), kind='ledgers')
        self.state['ledger_views'] = views
        report = self.report()
        report['ledger_views'] = views
        report['stage_activity'] = {'source_requests': used, 'acceptance_tasks': accepted}
        saved = self.journal.put_blob(encode(report), kind='report')
        self.state['last_report'] = saved
        self.commit([{'type': 'STAGE_FINISH', 'at': stamp(self.clock()),
                      'report': saved, 'requests': used, 'acceptance_tasks': accepted, 'ledger_views': views}], [saved, views])
        return report

    def report(self):
        counts = Counter(r['status'] for r in self.state['tasks'].values())
        sources = {s: {'tasks': 0, 'verified': 0, 'first_verified': None,
                       'latest_verified': None, 'last_contiguous_complete_period': None,
                       'financially_qualified': 0, 'source_verified': 0} for s in SOURCES}
        for row in self.state['tasks'].values():
            t = row['task']; item = sources[t['provider']]; item['tasks'] += 1
            if row['status'] in ('VERIFIED', 'SOURCE_VERIFIED', 'ADMITTED_99'):
                item['verified'] += 1
                item['source_verified'] += 1
                item['financially_qualified'] += int(row['status'] in ('VERIFIED', 'ADMITTED_99'))
                date = row.get('parsed_summary', {}).get('period_end') or t['period_end']
                item['latest_verified'] = max(item['latest_verified'] or date, date)
                first = row.get('parsed_summary', {}).get('period_start') or t['period_start']
                item['first_verified'] = min(item['first_verified'] or first, first)
        pending = sum(counts[x] for x in ('PENDING', 'RETRY', 'CAPTURED', 'IN_FLIGHT'))
        grouped = {}
        scopes = {}
        for key, row in self.state['tasks'].items():
            if row['task'].get('api_mode') == 'CATALOG_DISCOVERY':
                continue
            result = self.state['results'].get(key)
            scope = result['scope'] if result and result.get('scope') else scope_for(row['task'])
            sk = coverage.scope_key(scope); scopes[sk] = scope
            if result:
                grouped[sk] = result
        quality = coverage.rollup(list(grouped.values()), list(scopes.values())) if scopes else {'decision': 'HOLD', 'expected': None}
        financial_parts = {part['scope_key']: part for part in project_state_parts(self.state)}
        required_parts = [p for p in financial_parts.values() if p['scope']['provider'] in SOURCES[:6]]
        official_quality = coverage.rollup_financial(required_parts)
        optional_quality = coverage.rollup_financial([p for p in financial_parts.values()
            if p['scope']['provider'] not in SOURCES[:6]])
        catalog_view = self.state.get('maintenance', {}).get('catalog', {})
        required_catalog_unknown = catalog_view.get('required_unresolved')
        if isinstance(required_catalog_unknown, list):
            required_catalog_unknown = len(required_catalog_unknown)
        if type(required_catalog_unknown) is not int:
            required_catalog_unknown = sum(item.get('provider') in (None,) + SOURCES[:6]
                for item in self.state['catalog'].values())
        represented = {p['scope']['provider'] for p in required_parts}
        missing_mandatory = [provider for provider in SOURCES[:6] if provider not in represented]
        quality_label = ('COMPLETE_99_WITH_EXCEPTIONS' if self.state.get('maintenance', {}).get('history_paused')
            else 'REGISTERED_SCOPES_QUALIFIED' if official_quality['threshold_met']
            and not required_catalog_unknown and not missing_mandatory else 'PARTIAL_OR_UNKNOWN')
        return dict(project='FD-BRONZE-QA-007', release='BRONZE-AUTO-R5.2',
            checked_at=stamp(self.clock()), execution='CONTINUE' if pending else 'IDLE',
            quality=quality_label,
            financial_quality={'official_registered_scopes': official_quality,
                               'optional_registered_scopes': optional_quality,
                               'required_catalog_unknown': required_catalog_unknown,
                               'missing_mandatory_sources': missing_mandatory,
                               'scope': 'Only explicitly registered independently checked native scopes'},
            task_states=dict(counts), sources=sources,
            lanes={lane: {'served': self.state['lane_served'].get(lane, 0),
                          'pending': sum(scheduler.lane_for(row, self.clock()) == lane and row['status'] in
                              ('PENDING', 'RETRY', 'CAPTURED') for row in self.state['tasks'].values())}
                   for lane in scheduler.LANES},
            concurrency={'workers': self.workers, 'account_max_parallel': self.per_account_workers,
                         'default_account_max_parallel': 1, 'daily_enabled': self.daily_enabled,
                         'repair_enabled': self.repair_enabled, 'history_enabled': self.history_enabled},
            capability_health_requests_total=sum(x['attempts'] for x in self.state.get('capability_health', {}).values()),
            provider_circuits=self.state['provider_circuit'],
            dataset_circuits=self.state['dataset_circuit'],
            error_levels=dict(Counter(x.get('level', 'L2') for x in self.state['backlog'].values()
                                      if x['status'] == 'OPEN')),
            source_relative_coverage=quality,
            legacy_scan=self.state.get('history_summary'),
            catalog_unknown=len(self.state['catalog']),
            open_issues=sum(x['status'] == 'OPEN' for x in self.state['backlog'].values()),
            formal_commit='IMMUTABLE_CHECKPOINT',
            research={'RAW': 'NOT_BUILT_BY_THIS_PROGRAM', 'SILVER': 'NOT_BUILT_BY_THIS_PROGRAM',
                      'GOLD': 'NOT_BUILT_BY_THIS_PROGRAM', 'PIT': 'REQUIRES_VERSION_AVAILABILITY_EVIDENCE'},
            scope='Only registered source/dataset/mode/period scopes; full catalogue unknown remains HOLD')
