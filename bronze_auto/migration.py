"""Read-only R3/R3.2 checkpoint and pending-batch migration verification.

Nothing here writes a checkpoint, clears BLOCKED, starts a writer, or requests
market data. A returned receipt preserves historical scan work and failures;
it never turns a file readback into financial correctness or RAW admission.
"""
from collections import Counter
from copy import deepcopy
import gzip
import io
import json
import re

from .policy import encode, sha

SCHEMA = 'JARVIS-QA007-MIGRATION-R5'
MAX_JSON_BYTES = 768 * 1024 * 1024
CONTENT_FIELDS = ('id', 'parent', 'name', 'size', 'sha256')


class MigrationError(ValueError):
    pass


def _need(condition, code):
    if not condition:
        raise MigrationError(code)


def _json(raw):
    _need(isinstance(raw, bytes), 'MIGRATION_BYTES_REQUIRED')
    if raw.startswith(b'\x1f\x8b'):
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            raw = stream.read(MAX_JSON_BYTES + 1)
    _need(len(raw) <= MAX_JSON_BYTES, 'MIGRATION_INPUT_TOO_LARGE')
    def pairs(items):
        result = {}
        for key, value in items:
            _need(key not in result, 'MIGRATION_DUPLICATE_FIELD')
            result[key] = value
        return result
    def finite(value):
        raise MigrationError('MIGRATION_NONFINITE_NUMBER')
    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=finite)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise MigrationError('MIGRATION_INVALID_JSON') from exc


def _ref(value, raw=None):
    _need(isinstance(value, dict), 'MIGRATION_REFERENCE_REQUIRED')
    parents = value.get('parents') or value.get('parent_ids')
    parent = value.get('parent') or (parents[0] if parents and len(parents) == 1 else None)
    result = {'id': value.get('id'), 'parent': parent,
              'name': value.get('name') or value.get('title'),
              'sha256': value.get('sha256') or value.get('sha256Checksum') or value.get('sha256_checksum'),
              'size': int(value['size']) if value.get('size') is not None else None}
    _need(all(result[k] for k in ('id', 'parent', 'name')), 'MIGRATION_REFERENCE_BINDING')
    if raw is not None:
        _need(result['sha256'] in (None, sha(raw)) and result['size'] in (None, len(raw)),
              'MIGRATION_OBJECT_CONTENT_CHANGED')
        result.update(sha256=sha(raw), size=len(raw))
    _need(re.fullmatch('[0-9a-f]{64}', str(result['sha256'])) is not None and
          type(result['size']) is int and result['size'] >= 0, 'MIGRATION_REFERENCE_HASH_REQUIRED')
    return result


def _same(left, right, code):
    _need(_ref(left) == _ref(right), code)


def _work(register_bytes):
    work = _json(register_bytes)
    _need(isinstance(work, list), 'MIGRATION_FROZEN_REGISTER_REQUIRED')
    keys = [x.get('task_key') for x in work if isinstance(x, dict)]
    _need(len(keys) == len(work) and all(isinstance(k, str) and k for k in keys)
          and len(set(keys)) == len(keys), 'MIGRATION_REGISTER_KEYS')
    return work


def verify_checkpoint_chain(root_bytes, root_ref, checkpoint_items, register_bytes, snapshot_bytes):
    """Validate saved checkpoint bytes and preserve their original progress.

    checkpoint_items is [(reference, bytes), ...], from CHECKPOINT-000001 onward.
    References are normalized or Drive metadata. Historical execution SHAs and
    Drive metadata counters are recorded, not compared to the new release.
    Historical artifact receipts are linked, but their original market files
    are NOT reread here. Active-writer checks remain the existing Hub's duty.
    """
    root = _json(root_bytes); previous = _ref(root_ref, root_bytes)
    _need(previous['name'] == 'B00-ROOT.json' and root.get('raw_authorized') is False,
          'MIGRATION_ROOT_SHAPE')
    snapshot = _json(snapshot_bytes); work = _work(register_bytes)
    _need(snapshot.get('count') == len(work) and snapshot.get('work') == sha(encode([r['task_key'] for r in work]))
          and snapshot.get('raw_authorized') is False, 'MIGRATION_REGISTER_SNAPSHOT_BINDING')
    campaign = root.get('env', {}).get('run'); snapshot_id = root.get('snapshot')
    _need(campaign and snapshot_id and root.get('slot'), 'MIGRATION_CAMPAIGN_REQUIRED')
    next_slot, processed, sequence = root['slot'], 0, 0
    seen, artifacts, executors, attempts = {previous['id']}, {}, set(), []
    tail = None; chain_hashes = [previous['sha256']]
    for reference, raw in checkpoint_items:
        sequence += 1; current = _ref(reference, raw); checkpoint = _json(raw)
        _need(current['name'] == f'CHECKPOINT-{sequence:06d}.json' and
              current['parent'] == previous['parent'] and current['id'] == next_slot and
              current['id'] not in seen, 'MIGRATION_CHECKPOINT_FORK_OR_GAP')
        _same(checkpoint.get('previous'), previous, 'MIGRATION_PREDECESSOR_CHANGED')
        _need(checkpoint.get('snapshot') == snapshot_id and checkpoint.get('raw_authorized') is False,
              'MIGRATION_CHECKPOINT_SCOPE')
        if checkpoint.get('state') == 'BATCH':
            _need(checkpoint.get('start') == processed and
                  type(checkpoint.get('processed')) is int and
                  processed < checkpoint['processed'] <= len(work), 'MIGRATION_SCAN_OFFSET_GAP')
            processed = checkpoint['processed']
        _need(checkpoint.get('processed') == processed, 'MIGRATION_SCAN_OFFSET_DRIFT')
        for item in checkpoint.get('artifacts', []) + checkpoint.get('shards', []):
            normalized = _ref(item)
            _need(normalized['parent'] == current['parent'], 'MIGRATION_ARTIFACT_PARENT')
            if normalized['name'] in artifacts:
                _same(artifacts[normalized['name']], normalized, 'MIGRATION_ARTIFACT_COLLISION')
            artifacts[normalized['name']] = normalized
        if checkpoint.get('executor'):
            executors.add(checkpoint['executor'])
        if checkpoint.get('state') in ('PREPARE', 'STAGE') and checkpoint.get('plan'):
            plan = checkpoint['plan']
            attempts.append({'checkpoint': current, 'start': plan.get('start'),
                'attempt': plan.get('attempt'), 'finish_attempt': plan.get('finish_attempt'),
                'kind': 'LEGACY_DRIVE_READ_AND_RESULT_PUBLICATION_NOT_MARKET_HTTP'})
        seen.add(current['id']); chain_hashes.append(current['sha256'])
        next_slot, previous, tail = checkpoint.get('slot'), current, checkpoint
        _need(next_slot and next_slot not in seen, 'MIGRATION_SUCCESSOR_SLOT_REUSE')
    _need(tail is not None, 'MIGRATION_EMPTY_CHAIN')
    for name, raw in (('REGISTER.json.gz', register_bytes), ('SNAPSHOT.json', snapshot_bytes)):
        _need(name in artifacts and artifacts[name]['sha256'] == sha(raw) and
              artifacts[name]['size'] == len(raw), 'MIGRATION_FREEZE_ARTIFACT_CHANGED')
    return {'schema': SCHEMA, 'kind': 'CHECKPOINT_CHAIN_VERIFIED',
        'campaign': campaign, 'snapshot': snapshot_id, 'root': _ref(root_ref, root_bytes),
        'tail': previous, 'tail_record': deepcopy(tail), 'checkpoint_count': sequence,
        'chain_digest': sha(encode(chain_hashes)), 'committed_processed': processed,
        'register_sha256': sha(register_bytes), 'snapshot_sha256': sha(snapshot_bytes),
        'total': len(work), 'prior_executors': sorted(executors), 'attempt_history': attempts,
        'financial_acceptance': False, 'raw_authorized': False,
        'writer_takeover_authorized': False, 'source_http_requests': 0,
        'scope': 'Saved checkpoint chain and frozen inventory; original financial content not revalidated'}


def inspect_pending_artifacts(checkpoint_bytes, checkpoint_ref, blocked_bytes,
                              intent_bytes, result_bytes, b10_bytes, refs,
                              *, register_slice=None, daily_register=None, shard_blobs=None):
    """Inspect real R3.2 pending artifacts; no REGISTER means no commit claim."""
    checkpoint = _json(checkpoint_bytes); cp_ref = _ref(checkpoint_ref, checkpoint_bytes)
    blocked, intent, b10 = map(_json, (blocked_bytes, intent_bytes, b10_bytes))
    _need(checkpoint.get('state') == 'BLOCKED' and checkpoint.get('raw_authorized') is False,
          'MIGRATION_EXPECTED_BLOCKED_TAIL')
    bound = [r for r in checkpoint.get('artifacts', []) if r.get('id') == refs['blocked']['id']]
    _need(len(bound) == 1, 'MIGRATION_FAILURE_REFERENCE_REQUIRED')
    _same(bound[0], _ref(refs['blocked'], blocked_bytes), 'MIGRATION_FAILURE_HASH')
    _need(blocked.get('pending_slot') == cp_ref['id'] and blocked.get('snapshot') == checkpoint.get('snapshot')
          and blocked.get('processed') == checkpoint.get('processed') and
          blocked.get('raw_authorized') is False, 'MIGRATION_FAILURE_LINK')
    _same(blocked.get('previous'), checkpoint.get('previous'), 'MIGRATION_FAILURE_PREDECESSOR')
    plan = blocked.get('open_batch')
    _need(isinstance(plan, dict) and plan.get('start') == checkpoint['processed'] and
          type(plan.get('end')) is int and plan['end'] > plan['start'], 'MIGRATION_PENDING_RANGE')
    normalized = {}
    for key, raw in (('intent', intent_bytes), ('result', result_bytes), ('control', b10_bytes)):
        reference = _ref(refs[key], raw); normalized[key] = reference
        _need(reference['name'] == plan[key] and plan.get('ids', {}).get(plan[key]) == reference['id']
              and reference['parent'] == cp_ref['parent'], 'MIGRATION_PENDING_RESERVED_ID')
    _same(b10.get('roundtrip'), normalized['result'], 'MIGRATION_B10_RESULT_BINDING')
    _need(intent.get('snapshot') == checkpoint['snapshot'] and intent.get('market_requests') == 0
          and intent.get('calls') == 'Drive GET only' and intent.get('raw_authorized') is False,
          'MIGRATION_INTENT_SCOPE')
    rows = _json(result_bytes)
    if plan.get('parts'):
        _need(isinstance(rows, dict) and rows.get('schema') == 'R32_ROWS', 'MIGRATION_SHARD_INDEX')
        manifest = rows; rows = []
        _need(len(manifest['parts']) == len(plan['parts']), 'MIGRATION_SHARD_COUNT')
        for part, reference in zip(plan['parts'], manifest['parts']):
            _need(part['name'] == reference['name'] and part['sha256'] == reference['sha256'] and
                  reference['id'] == plan['ids'][part['name']], 'MIGRATION_SHARD_RESERVATION')
            raw = (shard_blobs or {}).get(reference['id'])
            _need(isinstance(raw, bytes), 'MIGRATION_SHARD_BYTES_REQUIRED')
            _ref(reference, raw); rows.extend(_json(raw))
        _need(len(rows) == manifest['count'] and sha(encode(rows)) == manifest['digest'], 'MIGRATION_SHARD_CONTENT')
    _need(isinstance(rows, list) and len(rows) == plan['end'] - plan['start'], 'MIGRATION_BATCH_SIZE')
    keys = [r.get('task_key') for r in rows]
    _need(all(keys) and len(set(keys)) == len(keys), 'MIGRATION_DUPLICATE_TASK')
    _need(intent.get('tasks') == [[r['task_key'], r['request_key']] for r in rows], 'MIGRATION_INTENT_TASK_BINDING')
    _need(all(r.get('raw_authorized') is False and not r.get('accepted') and isinstance(r.get('issues'), list)
              for r in rows), 'MIGRATION_UNAUTHORIZED_ACCEPTANCE')
    observed = sum(bool(r.get('sha256')) for r in rows)
    checks = {'rows': len(rows), 'observed': observed, 'held': len(rows) - observed,
              'keyset': sha(encode(sorted(keys))), 'issue_counts': dict(Counter(i for r in rows for i in r['issues'])),
              'lane_counts': dict(Counter(r['source'] for r in rows)), 'raw_authorized': False}
    _need(all(b10.get(key) == value for key, value in checks.items()), 'MIGRATION_B10_CONTROL_DRIFT')
    if register_slice is not None:
        _need(isinstance(register_slice, list) and len(register_slice) == len(rows), 'MIGRATION_REGISTER_SLICE_SIZE')
        for original, row in zip(register_slice, rows):
            _need(all(original.get(k) == row.get(k) for k in
                ('task_key', 'file_id', 'destination', 'source', 'dataset', 'scope', 'folder_period')),
                'MIGRATION_REGISTER_TASK_DRIFT')
            request_key = sha(encode(['drive-read', original['file_id'], original['stored_sha256']]))
            _need(row['request_key'] == request_key, 'MIGRATION_REGISTER_REQUEST_DRIFT')
            if row.get('sha256'):
                live = original.get('live') or {}
                _need(row['sha256'] == live.get('sha') and row.get('bytes') == int(live.get('size', -1)),
                      'MIGRATION_FROZEN_CONTENT_DRIFT')
                daily = (daily_register or {}).get(row['destination'])
                if daily:
                    _need((daily['sha256'], daily['parent'], int(daily['bytes'])) ==
                          (row['sha256'], live['parent'], row['bytes']), 'MIGRATION_DAILY_CONTENT_DRIFT')
            else:
                _need(row['issues'], 'MIGRATION_MISSING_CONTENT_WITHOUT_ISSUE')
    return {'schema': SCHEMA, 'kind': 'PENDING_ARTIFACTS_CHECKED', 'campaign': blocked.get('root'),
        'snapshot': checkpoint['snapshot'], 'committed_processed': checkpoint['processed'],
        'pending_start': plan['start'], 'pending_end': plan['end'], 'pending_checked_count': len(rows),
        'register_bound': register_slice is not None,
        'next_scan_offset_candidate': plan['end'] if register_slice is not None else None,
        'artifacts': normalized, 'failure': _ref(refs['blocked'], blocked_bytes), 'checkpoint': cp_ref,
        'checks': checks, 'attempt': plan.get('attempt'), 'finish_attempt': plan.get('finish_attempt', 0),
        'attempt_semantics': 'LEGACY_DRIVE_READ_AND_RESULT_PUBLICATION_NOT_MARKET_HTTP',
        'issue_records_sha256': sha(encode([[r['task_key'], r['issues']] for r in rows])),
        'financial_acceptance': False, 'raw_authorized': False, 'source_http_requests': 0,
        'recommended_action': 'APPEND_MIGRATION_AND_REUSE_SCAN_RESULTS' if register_slice is not None
                              else 'VERIFY_FROZEN_REGISTER_BINDING_FIRST',
        'old_checkpoint_rewritten': False, 'blocked_history_preserved': True}


def verify_pending_batch(anchor, blocked_bytes, intent_bytes, result_bytes, b10_bytes,
                         register_bytes, refs, *, checkpoint_bytes, daily_register=None, shard_blobs=None):
    _need(anchor.get('schema') == SCHEMA and anchor.get('kind') == 'CHECKPOINT_CHAIN_VERIFIED',
          'MIGRATION_VERIFIED_PREFIX_REQUIRED')
    _need(anchor.get('register_sha256') == sha(register_bytes) and
          anchor['tail']['sha256'] == sha(checkpoint_bytes), 'MIGRATION_ANCHOR_CHANGED')
    work = _work(register_bytes); plan = _json(blocked_bytes).get('open_batch', {})
    _need(plan.get('start') == anchor['committed_processed'] and
          type(plan.get('end')) is int and plan['start'] < plan['end'] <= len(work), 'MIGRATION_RANGE_OUTSIDE_REGISTER')
    receipt = inspect_pending_artifacts(checkpoint_bytes, anchor['tail'], blocked_bytes,
        intent_bytes, result_bytes, b10_bytes, refs, register_slice=work[plan['start']:plan['end']],
        daily_register=daily_register, shard_blobs=shard_blobs)
    _need(receipt['campaign'] == anchor['campaign'] and receipt['snapshot'] == anchor['snapshot'],
          'MIGRATION_CAMPAIGN_CHANGED')
    receipt.update(chain_digest=anchor['chain_digest'], prefix_verified=True,
                   original_total=anchor['total'], old_next_slot=anchor['tail_record']['slot'],
                   writer_takeover_authorized=False, official_financial_revalidation='PENDING')
    return receipt
