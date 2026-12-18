"""Bounded capability checks using only the existing FinMind client credential.

Health reads are separately pre-booked against the shared account. A successful
response is saved and passed to normal independent acceptance, avoiding a second
source request. No credentials, permissions or tokens are acquired here.
"""
from copy import deepcopy
import json

from .policy import encode, sha, stamp, source_account, defer_time, retry_after
from .sources import _token, provider_failure


def probe_changed_credentials(c):
    provider = 'FinMind_Backer'
    circuit = c.state['provider_circuit'].get(provider, {})
    paused_datasets = {key.split('|', 1)[1] for key, value in c.state['dataset_circuit'].items()
                       if key.startswith(provider + '|') and value.get('state') == 'PAUSED'}
    provider_paused = circuit.get('state') == 'PAUSED'
    if not provider_paused and not paused_datasets:
        return {'status': 'NOT_PAUSED', 'requests': 0}
    environment = getattr(c.client, 'environment', {})
    token = _token(provider, environment)
    if not token:
        return {'status': 'WAITING_EXISTING_CREDENTIAL', 'requests': 0}
    fingerprint = sha(token.encode())
    candidates = [(key, row) for key, row in c.state['tasks'].items()
                  if row['task']['provider'] == provider and
                  (provider_paused and row['status'] == 'PROVIDER_PAUSED' or
                   row['task']['dataset'] in paused_datasets and row['status'] == 'DATASET_PAUSED')]
    if not candidates:
        return {'status': 'NO_AFFECTED_REQUEST', 'requests': 0}
    key, row = max(candidates, key=lambda item: item[1]['task'].get('period_end', ''))
    dataset = row['task']['dataset']
    incident = circuit if provider_paused else c.state['dataset_circuit'][provider + '|' + dataset]
    identity = sha(encode([provider, None if provider_paused else dataset,
                           incident.get('since') or incident.get('at'), fingerprint]))
    health = c.state.setdefault('capability_health', {}).setdefault(identity, {
        'provider': provider, 'dataset': dataset, 'credential_fingerprint': fingerprint,
        'attempts': 0, 'limit': 2, 'task_key': key, 'state': 'OPEN', 'history': []})
    if health.get('state') == 'CAPTURED' and health.get('saved_candidate'):
        return _adopt_saved(c, health, provider_paused=provider_paused, requests=0)
    if health['attempts'] >= health['limit']:
        return {'status': 'HEALTH_BUDGET_EXHAUSTED', 'requests': 0}
    if health.get('next_due', '') > stamp(c.clock()):
        return {'status': 'HEALTH_DEFERRED', 'requests': 0}
    account = source_account(provider)
    if c.state['source_cooldown'].get(account, '') > stamp(c.clock()):
        return {'status': 'ACCOUNT_COOLDOWN', 'requests': 0}
    hour = c.clock().strftime('%Y-%m-%dT%H')
    quota = c.state['quotas'].setdefault(account, {})
    used = quota.get('used', 0) if quota.get('hour') == hour else 0
    if used >= c.per_hour.get(account, 120):
        return {'status': 'ACCOUNT_QUOTA_RESERVED', 'requests': 0}
    health['attempts'] += 1
    quota.update(hour=hour, used=used + 1)
    operation_id = sha(encode(['CAPABILITY_HEALTH', identity, health['attempts']]))
    health['operation_id'] = operation_id
    c.commit([{'type': 'CAPABILITY_HEALTH_INTENT', 'phase': 'INTENT',
        'operation': 'CAPABILITY_HEALTH', 'operation_id': operation_id,
        'task_key': key, 'provider': provider, 'attempt': health['attempts'],
        'limit': health['limit'], 'request_sha256': sha(encode(row['task']['request']))}])
    try:
        reply = c.client.request(deepcopy(row['task']))
        if not isinstance(reply, dict):
            raise ValueError('INVALID_HEALTH_RESPONSE')
    except Exception as exc:
        reply = {'status': 0, 'body': b'', 'complete': False,
                 'observed_at': stamp(c.clock()), 'transport_error': type(exc).__name__}
    raw = reply.get('body', b'')
    if not isinstance(raw, bytes) or token.encode() in raw:
        raw = b''
        reply = {'status': 0, 'complete': False, 'observed_at': stamp(c.clock()),
                 'transport_error': 'SENSITIVE_OR_INVALID_RESPONSE_NOT_PERSISTED'}
    response = {name: deepcopy(reply[name]) for name in
        ('status', 'complete', 'observed_at', 'request_url', 'transport_error') if name in reply}
    response['headers'] = {name.lower(): value for name, value in reply.get('headers', {}).items()
        if name.lower() in ('content-type', 'etag', 'last-modified', 'retry-after')}
    saved = c.journal.put_blob(raw, kind='capability-body')
    readback = c.journal.store.read(saved['id'], saved)
    failure = provider_failure(row['task'], readback, response)
    try:
        payload = json.loads(readback)
        success = (response.get('status') == 200 and response.get('complete') is True
                   and isinstance(payload, dict) and payload.get('status') == 200
                   and isinstance(payload.get('data'), list) and failure.get('level') is None)
    except (ValueError, TypeError, UnicodeError):
        success = False
    proof_bytes = encode({'kind': 'CAPABILITY_HEALTH', 'provider': provider, 'dataset': dataset,
        'operation_id': operation_id, 'task_key': key, 'request_sha256': sha(encode(row['task']['request'])),
        'raw': saved, 'response': response, 'success': success, 'failure': failure})
    proof = c.journal.put_blob(proof_bytes, kind='capability-health')
    if c.journal.store.read(proof['id'], proof) != proof_bytes:
        raise ValueError('CAPABILITY_PROOF_READBACK_FAILED')
    health['history'].append({'attempt': health['attempts'], 'receipt': proof,
                              'success': success, 'observed_at': stamp(c.clock())})
    if success:
        envelope = {'task_key': key, 'attempt': health['attempts'],
            'attempt_kind': 'CAPABILITY_HEALTH', 'operation_id': operation_id,
            'request_sha256': sha(encode(row['task']['request'])), 'raw': saved, 'response': response}
        capture = c.journal.put_blob(encode(envelope), kind='response')
        health.update(state='CAPTURED', saved_candidate={'body': saved, 'proof': proof, 'capture': capture})
        c.commit([{'type': 'CAPABILITY_HEALTH_CAPTURE_SAVED', 'phase': 'VERIFIED',
            'operation_id': operation_id, 'task_key': key, 'receipt': proof,
            'candidate': capture, 'source_requests': 1}], [saved, proof, capture])
        return _adopt_saved(c, health, provider_paused=provider_paused, requests=1)
    delay = max(int(failure.get('retry_after_seconds') or 0),
                retry_after(response['headers'].get('retry-after'), c.clock())
                if response['headers'].get('retry-after') else 0)
    health['next_due'] = defer_time(c.clock(), health['attempts'], delay)
    if failure.get('scope') == 'FinMind_shared':
        c.state['source_cooldown'][account] = health['next_due']
    issue = c.issue(key, 'CAPABILITY_HEALTH', failure.get('code') or 'CAPABILITY_HEALTH_UNPROVEN', proof)
    if failure.get('level'):
        c.state['backlog'][issue].update(level=failure['level'], policy={
            'level': failure['level'], 'scope': failure['scope'], 'action': failure['action'],
            'automatic': failure['level'] == 'L1'})
    c.commit([{'type': 'CAPABILITY_HEALTH_FAILED', 'phase': 'FAILED', 'outcome_known': True,
        'operation_id': operation_id, 'task_key': key, 'receipt': proof,
        'attempt': health['attempts'], 'source_requests': 1}], [saved, proof])
    return {'status': 'STILL_PAUSED', 'requests': 1}


def _adopt_saved(c, health, *, provider_paused, requests):
    key = health['task_key']; row = c.state['tasks'][key]
    saved = health['saved_candidate']; provider = row['task']['provider']; dataset = row['task']['dataset']
    proof_bytes = c.journal.store.read(saved['proof']['id'], saved['proof'])
    proof_doc = json.loads(proof_bytes)
    raw = c.journal.store.read(saved['body']['id'], saved['body'])
    envelope = json.loads(c.journal.store.read(saved['capture']['id'], saved['capture']))
    if not (proof_doc.get('success') is True and proof_doc.get('task_key') == key
            and proof_doc.get('request_sha256') == sha(encode(row['task']['request']))
            and envelope.get('task_key') == key and envelope.get('raw') == saved['body']
            and envelope.get('request_sha256') == proof_doc['request_sha256']
            and proof_doc.get('raw') == saved['body'] and sha(raw) == saved['body']['sha256']):
        raise ValueError('SAVED_HEALTH_CANDIDATE_BINDING_FAILED')
    evidence = {'kind': 'CREDENTIAL_RECOVERED' if provider_paused else 'CAPABILITY_RECOVERED',
                'provider': provider, 'dataset': dataset, 'sha256': sha(proof_bytes),
                'independently_verified': True}
    receipts = [saved['body'], saved['proof'], saved['capture']]
    if provider_paused:
        c.resume_provider(provider, evidence, proof_bytes, commit_result=False)
        receipts.append(c.state['provider_circuit'][provider]['receipt'])
    else:
        c.state['dataset_circuit'][provider + '|' + dataset].update(
            state='ACTIVE', recovery=evidence, receipt=saved['proof'], recovered_at=stamp(c.clock()))
        for candidate in c.state['tasks'].values():
            if candidate['task']['provider'] == provider and candidate['task']['dataset'] == dataset and candidate['status'] == 'DATASET_PAUSED':
                candidate['status'] = 'RETRY'
    row.update(status='CAPTURED', pending_ref=saved['body'], response=envelope['response'],
               active_attempt=envelope['attempt'], active_attempt_kind='CAPABILITY_HEALTH',
               operation_id=health['operation_id'])
    if saved['capture'] not in row['captures']:
        row['captures'].append(saved['capture'])
    health.update(state='RESOLVED', resolved_at=stamp(c.clock()))
    c.commit([{'type': 'CAPABILITY_HEALTH_RECOVERED', 'phase': 'COMMITTED',
        'operation_id': health['operation_id'], 'task_key': key, 'receipt': saved['proof'],
        'candidate': saved['capture'], 'source_requests': requests, 'download_counters_preserved': True}], receipts)
    return {'status': 'RECOVERED_SAVED_CANDIDATE', 'requests': requests}
