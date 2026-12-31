"""Existing OAuth/Drive locations, rolling planning and immutable native storage.

Private object IDs are discovered in the existing tree and kept in its private
journal. This module creates no permission, Secret, Variable or public index.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo
import calendar
import gzip
import hashlib
import importlib
import json
import os
import subprocess
import sys
import zipfile
import io
import time

from .diagnostics import diagnostic
from .controller import Controller, initial_state, task_identity
from .journal import ExistingDriveStore, Journal, JournalError, IntegrityError, UncertainWrite
from .content_identity import read_content, ContentIdentityError
from .operations import apply_controls, bind_legacy_tasks, apply_legacy_binding, plan_history
from .policy import encode, sha, stamp
from .sources import HttpClient, SourceRegistry, default_specs, inspect_payload, coverage_contract
from . import lineage, idle_gate

FOLDER = 'application/vnd.google-apps.folder'
BRONZE_HASH = '16e60f96fd42291cf4d5cb2fe089e43638d1a57cdee807408dec7dca84d50a75'
PROJECT = 'FD-BRONZE-QA-007'
FOLDER_NAME = 'BRONZE-AUTO'
TZ = ZoneInfo('Asia/Taipei')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def private(m):
    require(m.get('ownedByMe') is True and m.get('shared') is False and
            m.get('trashed') is False, 'PRIVATE_SCOPE_REQUIRED')
    return m


def one(d, p, name, optional=False):
    matches = d.children(p, name)
    if optional and not matches:
        return None
    require(len(matches) == 1 and matches[0]['parents'] == [p], 'PATH_NOT_UNIQUE')
    return private(matches[0])


def read_verified(d, m, *, record=None):
    raw, ref, proof = read_content(d.get, d.read, m['id'], expected=m,
        expected_parent=m.get('parents', [None])[0], record=record, require_private=True)
    return raw


def existing_drive():
    repo = Path(__file__).resolve().parents[1]
    path = repo / 'scripts/jarvis099_bronze_migration'
    if not path.is_dir():  # source-tree offline development, never a fallback credential.
        path = Path.cwd() / 'scripts/jarvis099_bronze_migration'
    require(path.is_dir(), 'EXISTING_DRIVE_IMPLEMENTATION_MISSING')
    sys.path.insert(0, str(path))
    return importlib.import_module('drive').Drive()


def locations(d):
    # Locate by a pre-existing object digest, not a newly chosen folder name.
    token = None; found = []
    while True:
        rows, token = d.page("trashed=false and 'me' in owners and mimeType='" + FOLDER
                             + "' and name='01_Bronze'", token)
        found.extend(m for m in rows if sha(m['id'].encode()) == BRONZE_HASH)
        if not token:
            break
    require(len(found) == 1, 'REGISTERED_BRONZE_ROOT_NOT_FOUND')
    bronze = private(found[0])['id']
    shared = one(d, bronze, '00_Shared_Data')['id']
    tasks = one(d, shared, 'Tasks')['id']
    project = one(d, tasks, PROJECT)['id']
    return bronze, tasks, project


def runtime_folder(d, project):
    found = one(d, project, FOLDER_NAME, optional=True)
    if found:
        return found['id']
    # Bootstrap only executes inside the existing fixed Hub concurrency group.
    # A lost mkdir reply is reconciled by exact parent/name; never blind retry.
    try:
        d.mkdir(project, FOLDER_NAME)
    except Exception:
        pass
    found = one(d, project, FOLDER_NAME, optional=True)
    require(found is not None and found['mimeType'] == FOLDER, 'BOOTSTRAP_FOLDER_UNRESOLVED')
    return found['id']


def writer_identity(stage):
    require(os.getenv('GITHUB_REPOSITORY') == 'danny541690/C1-PAID-DOWNLOADER', 'REPO_SCOPE')
    require(os.getenv('GITHUB_REF') == 'refs/heads/main', 'DEFAULT_BRANCH_REQUIRED')
    run = os.environ['GITHUB_RUN_ID']; attempt = int(os.environ['GITHUB_RUN_ATTEMPT'])
    number = int(os.environ['GITHUB_RUN_NUMBER'])
    require(run.isdecimal() and 1 <= stage <= 2 and 1 <= attempt < 10000, 'RUN_IDENTITY')
    revision = os.environ['BRONZE_WORKER_SHA']
    actual = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    require(actual == revision, 'WORKER_CHECKOUT_MISMATCH')
    return f'{run}:{attempt}:stage{stage}', number * 1000000 + attempt * 10 + stage, revision


def stage_start(c, stage, writer):
    previous = c.state.get('stage')
    run, attempt, _ = writer.split(':')
    if stage == 2:
        require(previous and previous.get('run') == run and previous.get('attempt') == attempt
                and previous.get('stage') == 1 and previous.get('state') == 'CLOSED',
                'SAME_RUN_PREVIOUS_STAGE_RECEIPT_REQUIRED')
    # workflow-level concurrency prevents another active Run. Interrupted work
    # is reconciled by intent+slot before a new stage writes business results.
    c.state['stage'] = dict(run=run, attempt=attempt, stage=stage, state='OPEN', writer=writer,
                            started_at=stamp(c.clock()), previous=previous and previous.get('receipt'),
                            counters_at_open=idle_gate.counters(c.state))
    c.commit([{'type': 'SCOPE_AND_RULES', 'writer': writer,
               'steps': ['scope', 'rules_plan'], 'revision': c.revision}])


def refresh_controls(current, updated):
    # No override is a valid outcome. Never clear a live dictionary or its alias.
    candidate = dict(current)
    candidate.update(dict(updated))
    controls = {k: candidate[k] for k in
                ('workers','daily_enabled','history_enabled','repair_enabled') if k in candidate}
    controls.setdefault('workers', 8)
    return apply_controls(candidate, controls)


def read_shared_context(c, d, bronze, project, config):
    """Read shared project evidence every invocation; old snapshots are context."""
    shared = one(d, bronze, '00_Shared_Data')['id']
    documents = []
    for parent, name in ((shared, 'START_HERE.md'), (shared, 'CURRENT_STATE.json'),
                         (project, 'QA007_CONTROL.json')):
        try:
            meta = one(d, parent, name, optional=True)
            if meta is None:
                continue
            raw = read_verified(d, meta)
            ref = c.journal.put_blob(raw, kind='shared-context')
            documents.append({'name': name, 'original_id': meta['id'], 'sha256': sha(raw), 'ref': ref})
            if name == 'QA007_CONTROL.json':
                config = apply_controls(config, json.loads(raw))
            elif name == 'CURRENT_STATE.json':
                current = json.loads(raw)
                if current.get('task_id', current.get('active_task_id')) != PROJECT:
                    c.state.setdefault('context_notes', {})['shared_state'] = 'OTHER_PROJECT_SNAPSHOT_NOT_QA007_LIVE_STATE'
        except JournalError:
            raise
        except Exception as exc:
            c.issue(sha(encode([parent, name])), 'CONTEXT', 'CONTEXT_ITEM_DEFERRED',
                    {'name': name, 'observed_type': type(exc).__name__})
    rules = Path(__file__).with_name('AGENTS.md').read_bytes()
    c.state['startup_context'] = {'documents': documents, 'rules_sha256': sha(rules),
        'config_sha256': sha(encode(config)), 'read_at': stamp(c.clock()),
        'user_policy': 'OFFICIAL_NATIVE_CONTENT_FIRST_THRESHOLD_GE_99'}
    c.commit([{'type': 'SHARED_CONTEXT_READ', 'context': c.state['startup_context']}],
             [x['ref'] for x in documents])
    return config


class LegacyReadDeferred(ValueError):
    """A historical business object failed; the master itself may still work."""


def legacy_read(c, ref):
    try:
        return c.journal.store.read(ref['id'], ref)
    except (JournalError, ContentIdentityError, KeyError, OSError) as exc:
        raise LegacyReadDeferred('LEGACY_ARTIFACT_READ_DEFERRED') from exc


def component_step(c, name, action):
    """A legacy import or lineage fault is a scoped backlog, not a global stop."""
    if getattr(c,'lifecycle',None) and name in ('FRONTIERS','LATEST_PLAN','MAINTENANCE','HISTORY_PLAN','LINEAGE'):
        # Pure planning / projection has no source dispatch. Each effect has
        # its own journal barrier. Do not burn attempts on a skipped planner.
        try:
            return action()
        except JournalError:
            raise
        except Exception as exc:
            c.issue(sha(encode(['component',name])), name,'COMPONENT_DEFERRED',
                    diagnostic(exc, name))
            c.commit([dict(type='COMPONENT_DEFERRED',component=name,exception=type(exc).__name__,diagnostic=diagnostic(exc,name))])
            return dict(status='DEFERRED')
    incident = c.state.setdefault('component_incidents', {}).setdefault(name,
        {'attempts': 0, 'lifetime_attempts': 0, 'status': 'READY'})
    if incident['status'] == 'DEFERRED' and incident['attempts'] >= 3:
        return {'status': 'ISOLATED', 'component': name, 'reason': 'COMPONENT_ATTEMPTS_EXHAUSTED'}
    if incident['status'] == 'READY':
        incident['attempts'] = 0
    incident['attempts'] += 1
    incident['lifetime_attempts'] += 1
    incident['status'] = 'DEFERRED'
    c.commit([{'type': 'COMPONENT_INTENT', 'component': name,
               'attempt': incident['attempts'], 'lifetime_attempt': incident['lifetime_attempts']}])
    try:
        result = action()
        incident['status'] = 'READY'
        c.commit([{'type': 'COMPONENT_COMPLETED', 'component': name}])
        return result
    except JournalError:
        # The only authoritative state cannot be discarded or forged.
        raise
    except Exception as exc:
        detail = {'component': name, 'exception': type(exc).__name__, 'diagnostic':diagnostic(exc,name),
                  'code': str(exc) if str(exc).replace('_', '').isalnum() else 'COMPONENT_FAILURE'}
        c.issue(sha(encode(['component', name])), name, 'COMPONENT_DEFERRED', detail)
        c.commit([{'type': 'COMPONENT_DEFERRED', **detail}])
        return {'status': 'DEFERRED', **detail}


def import_legacy_snapshot(c, d, tasks, project):
    """Freeze existing receipts and original registers once, without modifying R3."""
    if c.state['imports'].get('legacy'):
        return
    roots = [x for x in d.children(project) if x.get('mimeType') == FOLDER
             and x['name'].endswith('-50078980005')]
    require(len(roots) == 1, 'QA007_R31_IMPORT_ROOT_REQUIRED')
    frozen = {}; refs = []
    for name in ('B00-ROOT.json', 'SNAPSHOT.json', 'REGISTER.json.gz', 'EXPECTED.json.gz', 'DAILY.json.gz'):
        meta = one(d, roots[0]['id'], name, optional=True)
        require(meta is not None, 'LEGACY_REGISTER_MISSING_' + name)
        data = read_verified(d, meta)
        ref = c.journal.put_blob(data, kind='legacy')
        frozen[name] = {'original_id': meta['id'], 'sha256': sha(data), 'ref': ref}
        refs.append(ref)
    checkpoints = sorted((m for m in d.children(roots[0]['id']) if m['name'].startswith('CHECKPOINT-')
                          and m['name'].endswith('.json')), key=lambda m: m['name'])
    require(checkpoints, 'LEGACY_CHECKPOINT_MISSING')
    cp_bytes = read_verified(d, checkpoints[-1])
    cp_ref = c.journal.put_blob(cp_bytes, kind='legacy')
    refs.append(cp_ref)
    frozen['latest_checkpoint'] = {'original_id': checkpoints[-1]['id'], 'sha256': sha(cp_bytes), 'ref': cp_ref}
    # Importer reports unbound attempts separately; never replace them with zero.
    from .legacy import import_records
    reg = legacy_read(c, frozen['REGISTER.json.gz']['ref'])
    daily = legacy_read(c, frozen['DAILY.json.gz']['ref'])
    # Daily's full closed report carries per-request attempts; the QA summary
    # alone must not initialize unknown counters to zero.
    daily_project = one(d, tasks, 'FD-BRONZE-DAILY-001')['id']
    daily_runs = one(d, daily_project, 'R3_RUNS')['id']
    head = json.loads(read_verified(d, one(d, daily_runs, 'CURRENT.json')))
    # Read the last committed Daily snapshot even while another incremental
    # Daily epoch is active. Its newer live head is not a historical veto.
    if head.get('active'):
        c.state.setdefault('context_notes', {})['daily_active'] = 'IMPORT_LAST_COMMITTED_SNAPSHOT_ONLY'
    last = head['latest']; parent = last['folder']
    receipt_bytes = read_verified(d, d.get(last['report']['id']))
    require(sha(receipt_bytes) == last['report']['sha256'], 'DAILY_REPORT_DIGEST')
    receipt = json.loads(receipt_bytes)
    bundle = {}
    wanted = {'MASTER.json.gz', 'AFTER.json.gz', 'REQUESTS.json.gz', 'PARENT.json.gz',
              'B09.json.gz', 'B10.json.gz', 'REGISTER.json.gz', 'CURRENT_STOCK.json.gz'}
    for item in receipt['attachments']:
        if item['name'] not in wanted:
            continue
        meta = private(d.get(item['id']))
        require(meta['parents'] == [parent], 'DAILY_ATTACHMENT_PARENT')
        data = read_verified(d, meta)
        require(sha(data) == item['sha256'], 'DAILY_ATTACHMENT_DIGEST')
        refs.append(c.journal.put_blob(data, kind='legacy'))
        bundle[item['name']] = json.loads(gzip.decompress(data))
    master = bundle.get('MASTER.json.gz', {})
    input_parent = private(d.get(parent))['parents'][0]
    require(private(d.get(input_parent))['parents'] == [daily_runs], 'DAILY_INPUT_ROOT_CHAIN')
    for item in master.get('input_attachments', []):
        if item['name'] not in ('PARENT.json.gz', 'CURRENT_STOCK.json.gz', 'CALENDARS.json'):
            continue
        meta = private(d.get(item['id']))
        require(meta['parents'] == [input_parent], 'DAILY_INPUT_ATTACHMENT_PARENT')
        data = read_verified(d, meta)
        require(sha(data) == item['sha256'], 'DAILY_INPUT_ATTACHMENT_DIGEST')
        saved_input = c.journal.put_blob(data, kind='legacy')
        refs.append(saved_input)
        if item['name'] == 'CALENDARS.json':
            c.state['imports']['calendar'] = saved_input
        else:
            bundle[item['name']] = json.loads(gzip.decompress(data))
    if not bundle:
        bundle = json.loads(gzip.decompress(daily))
    daily_full = encode(bundle)
    refs.append(c.journal.put_blob(daily_full, kind='legacy'))
    old_zip = read_verified(d, one(d, project, 'JARVIS_099_QA007_Evidence.zip'))
    with zipfile.ZipFile(io.BytesIO(old_zip)) as z:
        matches = [n for n in z.namelist() if n.endswith('linked_queue.jsonl.gz')]
        require(len(matches) == 1, 'LEGACY_ERROR_HISTORY_REQUIRED')
        linked = z.read(matches[0])
    refs.append(c.journal.put_blob(linked, kind='legacy'))
    imported = import_records(reg, daily_bytes=daily_full, linked_queue_bytes=linked)
    bind_legacy_tasks(c, imported)
    packed = imported
    imported_ref = c.journal.put_blob(gzip.compress(encode(packed), mtime=0), kind='legacy-index')
    refs.append(imported_ref)
    # Keeping immutable source files prevents a large historical register being
    # copied into every small checkpoint. Existing originals are read on demand.
    c.state['imports']['legacy'] = {'files': frozen, 'index': imported_ref,
         'summary': imported.get('summary'), 'status': 'IMPORTED_REQUIRES_CONTENT_RECONCILIATION'}
    c.state['catalog']['legacy_unresolved'] = {
        'code': 'LEGACY_CONTENT_AND_ATTEMPTS_REQUIRE_RECONCILIATION',
        'index': imported_ref, 'scope_through': '2026-12-16'}
    c.commit([{'type': 'LEGACY_IMPORT', 'files': frozen, 'index': imported_ref}], refs)


def migrate_legacy_campaign(c, d, project):
    """Preserve old results through a new-master receipt, not old-slot writes."""
    if c.state['imports'].get('campaign_migration') or not c.state['imports'].get('legacy'):
        return
    from .migration import verify_checkpoint_chain, verify_pending_batch
    frozen = c.state['imports']['legacy']['files']
    def original(meta):
        raw = read_verified(d, meta)
        return dict(id=meta['id'], parent=meta['parents'][0], name=meta['name'],
                    sha256=sha(raw), size=len(raw)), raw
    root_meta = d.get(frozen['B00-ROOT.json']['original_id']); folder = root_meta['parents'][0]
    require(private(d.get(folder))['parents'] == [project], 'LEGACY_CAMPAIGN_PARENT')
    root_ref, root_bytes = original(root_meta)
    register_ref = frozen['REGISTER.json.gz']['ref']; snapshot_ref = frozen['SNAPSHOT.json']['ref']
    register = legacy_read(c, register_ref)
    snapshot = legacy_read(c, snapshot_ref)
    items = sorted((m for m in d.children(folder) if m['name'].startswith('CHECKPOINT-')
                    and m['name'].endswith('.json')), key=lambda m: m['name'])
    checkpoints = [original(meta) for meta in items]
    anchor = verify_checkpoint_chain(root_bytes, root_ref, checkpoints, register, snapshot)
    tail = anchor['tail_record']; receipt = {'anchor': anchor, 'pending': None}
    if tail.get('state') == 'BLOCKED':
        failed = [r for r in tail.get('artifacts', []) if r.get('name', '').startswith('BLOCKED-')]
        require(len(failed) == 1, 'LEGACY_BLOCKED_RECEIPT_REQUIRED')
        blocked_ref, blocked = original(d.get(failed[0]['id'])); plan = json.loads(blocked).get('open_batch')
        if plan:
            payloads, bound = {}, {'blocked': blocked_ref}
            for kind in ('intent', 'result', 'control'):
                bound[kind], payloads[kind] = original(d.get(plan['ids'][plan[kind]]))
            shards = {plan['ids'][part['name']]: read_verified(d, d.get(plan['ids'][part['name']]))
                      for part in plan.get('parts', [])}
            receipt['pending'] = verify_pending_batch(anchor, blocked, payloads['intent'],
                payloads['result'], payloads['control'], register, bound,
                checkpoint_bytes=checkpoints[-1][1], shard_blobs=shards)
    saved = c.journal.put_blob(encode(receipt), kind='migration')
    c.state['imports']['campaign_migration'] = {'receipt': saved,
        'committed_scan_offset': anchor['committed_processed'],
        'saved_pending_checked': (receipt.get('pending') or {}).get('pending_checked_count', 0),
        'financial_acceptance': False, 'old_master_preserved': True}
    c.commit([{'type': 'LEGACY_CAMPAIGN_LINKED', 'receipt': saved, 'source_http_requests': 0}], [saved])


def reconcile_history(c, d, config):
    from .history import reconcile_batch, prepare_workset
    if c.state['imports']['legacy'].get('ordered_register'):
        from .bridge import scan
        return scan(c,d,config)
    imported_ref = c.state['imports']['legacy']['index']
    memo = getattr(c, '_legacy_invocation_cache', None)
    if not memo or memo['sha256'] != imported_ref['sha256']:
        imported = json.loads(gzip.decompress(legacy_read(c, imported_ref)))
        memo = dict(sha256=imported_ref['sha256'], imported=imported, prepared=prepare_workset(imported))
        c._legacy_invocation_cache = memo
    imported = memo['imported']
    cache = {}
    def reader(asset):
        meta = private(d.get(asset['file_id']))
        data = read_verified(d, meta)
        ref = dict(id=meta['id'], parent=meta['parents'][0], name=meta['name'],
                   version=str(meta.get('version') or sha(data)), size=len(data), sha256=sha(data))
        cache[asset['file_id']] = ref
        return {'body': data, 'ref': ref}
    batch = reconcile_batch(imported, reader, cursor=c.state.get('history_cursor'),
                            max_items=config.get('legacy_readbacks_per_batch', config.get('legacy_readbacks_per_stage', 256)),
                            prepared=memo['prepared'])
    saved = c.journal.put_blob(gzip.compress(encode(batch), mtime=0), kind='history-batch')
    if saved not in c.state.setdefault('history_batches', []):
        c.state['history_batches'].append(saved)
    c.state['pending_history_batch'] = saved
    c.commit(batch['events'] + [{'type': 'HISTORY_BATCH_SAVED', 'receipt': saved}], [saved])
    for task in batch['candidates']:
        task.update(window='history', work_kind='gap')
    c.enroll(batch['candidates'])
    for item in batch['holds']:
        c.issue(item.get('task_key') or item.get('asset_id') or sha(encode(item)),
                'LEGACY', item['code'], saved)
    for item in batch['reuse_candidates']:
        task = item['task']; task.update(window='history', work_kind='download'); key = task_identity(task)
        prior = c.state['tasks'].get(key)
        if prior and prior['status'] in ('VERIFIED', 'SOURCE_VERIFIED', 'ADMITTED_99'):
            continue
        if (prior and c.state['attempts'][key].get('legacy_unknown')
                and task.get('legacy_attempts_unknown', True)):
            c.issue(key, 'LEGACY', 'DUPLICATE_NEW_AND_LEGACY_TASK_REQUIRES_BINDING', saved)
            continue
        c.enroll([task])
        row = c.state['tasks'][key]
        old_ref = cache[item['existing_ref']['id']]
        raw_ref = old_ref
        original = item['original_capture']
        observed = original.get('fetched_at') or original.get('at')
        if not observed:
            row['status'] = 'CAPTURED_HOLD'
            c.issue(key, 'LEGACY', 'ORIGINAL_CAPTURE_TIME_UNKNOWN', saved)
            continue
        response = dict(status=200, complete=True, observed_at=observed,
                        request_url=original['request_url'], headers={},
                        original_ref=old_ref, original_receipt=original)
        attempt = original['lifetime_attempt']
        envelope = dict(task_key=key, attempt=attempt,
                        request_sha256=sha(encode(task['request'])), raw=raw_ref, response=response)
        capture = c.journal.put_blob(encode(envelope), kind='response')
        row.update(status='CAPTURED', pending_ref=raw_ref, response=response,
                   active_attempt=attempt, operation_id=sha(encode([key, 'legacy', original])),
                   current_source_comparison='PENDING')
        if capture not in row['captures']:
            row['captures'].append(capture)
        c.commit([{'type': 'LEGACY_REUSE', 'task_key': key, 'receipt': saved,
                   'original_capture': original, 'source_http_requests': 0}], [raw_ref, capture])
    c.state['history_cursor'] = batch['next_cursor']
    c.state['history_summary'] = batch['summary']
    c.state['pending_history_batch'] = None
    c.commit([{'type': 'LEGACY_RECONCILIATION_COMPLETE', 'batch': saved,
               'current_official_comparison': 'NOT_IMPLIED'}])
    return {'finished_scan': batch.get('finished_scan', False), 'summary': batch['summary'],
            'next_cursor': batch['next_cursor']}


def rolling_plan(c, config, now=None):
    if hasattr(c,'lifecycle'):
        from .production import latest
        return latest(c, config, (now or datetime.now(TZ)).astimezone(TZ))
    if not config.get('daily_enabled', True):
        return {'planned': 0, 'daily_enabled': False}
    now = (now or datetime.now(TZ)).astimezone(TZ)
    cutoff = now.date()
    specs = config.get('datasets') or default_specs(include_catalog=True)
    registry = SourceRegistry(); tasks = []; unknown = []
    for spec in registry.discovery_specs():
        discovered = registry.plan(spec, str(cutoff), str(cutoff))
        for task in discovered['tasks']:
            task.update(window='latest', work_kind='download')
        tasks.extend(discovered['tasks']); unknown.extend(discovered['unknown'])
    for spec in specs:
        if spec['dataset'].startswith('tick_') or any(x in spec['dataset'].lower() for x in ('tick', 'minute')):
            c.state.setdefault('excluded_by_user', {})[sha(encode(spec))] = {
                'spec': spec, 'reason': 'USER_DAILY_OR_LONGER_ONLY'}
            continue
        if spec['provider'] == 'NDC' and spec['dataset'] == 'business':
            continue  # Publication discovery supplies the current attachment URL.
        if spec.get('entity') == 'UNBOUND':
            unknown.append({'spec': spec, 'code': 'DATED_ENTITY_OR_PROVEN_GAP_REQUIRED'})
            continue
        signature = sha(encode(spec))
        plan = c.state['planning'].setdefault(signature, {})
        # Re-read a short revision window, while older history is a separate
        # durable queue. Candidate calendar dates are not a completeness census.
        source_cutoff = cutoff if now.hour >= config.get('daily_probe_hour', 20) else cutoff - timedelta(days=1)
        start = source_cutoff - timedelta(days=config.get('recent_days', 5))
        if spec.get('frequency') == 'MONTH':
            start = (cutoff.replace(day=1) - timedelta(days=35)).replace(day=1)
            source_cutoff = cutoff.replace(day=1) - timedelta(days=1)
        result = registry.plan(spec, str(start), str(source_cutoff))
        # Do not spend new 3-attempt budgets on an unresolved legacy work unit.
        for task in result['tasks']:
            task = apply_legacy_binding(c, task, config['legacy_scope_end'])
            task.update(window='latest', work_kind='download')
            tasks.append(task)
        unknown.extend(result['unknown'])
        plan.update(last_planned_at=stamp(now), latest_candidate=str(cutoff),
                    history_start=spec.get('history_start'),
                    historical_state='LEGACY_RECONCILIATION_REQUIRED')
    c.enroll(tasks, unknown, epoch={'cutoff': str(cutoff), 'catalog_sha256': sha(encode(specs))})
    # Same unchanged task is not fetched every heartbeat. Successful recent
    # captures are checked for revisions at the configured cadence.
    interval = timedelta(hours=config.get('revision_probe_hours', 6))
    for key, row in list(c.state['tasks'].items()):
        observed = row.get('response', {}).get('observed_at')
        if (row['status'] in ('VERIFIED', 'SOURCE_VERIFIED', 'ADMITTED_99') and observed and
            datetime.fromisoformat(observed.replace('Z', '+00:00')) + interval <= now
            and row['task']['period_end'] >= str(cutoff - timedelta(days=7))):
            c.request_recheck(key, 'RECENT_OFFICIAL_REVISION_WINDOW')


class NativePublishDeferred(ValueError):
    pass


class _CommitFailure(RuntimeError):
    def __init__(self, original):
        self.original = original


class NativePublisher:
    """Append native originals and bounded, immutable physical repairs.

    A corrupt object remains at its original ID. A repair uses the already
    captured source bytes, a deterministic incident name and a precommitted ID;
    it never mutates the corrupt object or dispatches a market request.
    """
    def __init__(self, d, bronze):
        self.drive, self.bronze = d, bronze

    def _commit(self, c, events):
        try:
            return c.commit(events)
        except Exception as exc:
            raise _CommitFailure(exc) from exc

    def _folder(self, parent, name, c, key):
        existing = one(self.drive, parent, name, optional=True)
        if existing:
            require(existing['mimeType'] == FOLDER, 'FOLDER_TYPE')
            return existing['id']
        row = c.state['tasks'][key]
        ident = sha(encode([parent, name]))
        planned = row.setdefault('folder_intents', {})
        if ident not in planned:
            planned[ident] = self.drive.generate_ids(1)[0]
            self._commit(c, [{'type': 'FOLDER_INTENT', 'task_key': key, 'name': name,
                       'reserved_id': planned[ident]}])
        object_id = planned[ident]
        attempts = row.setdefault('folder_attempts', {})
        used = attempts.get(ident, 0)
        if hasattr(c,'lifecycle') and used:
            found = private(self.drive.get(object_id))
            require(found['parents']==[parent] and found['name']==name and found['mimeType']==FOLDER
                    and one(self.drive,parent,name)['id']==object_id,'FOLDER_UNRESOLVED')
            return object_id
        require(used < 3, 'NATIVE_FOLDER_ATTEMPTS_EXHAUSTED')
        attempts[ident] = used + 1
        self._commit(c, [{'type': 'FOLDER_CREATE_ATTEMPT', 'task_key': key,
                         'reserved_id': object_id, 'attempt': attempts[ident]}])
        first_error = None
        try:
            self.drive._send('POST', '/drive/v3/files', {'fields': 'id'},
                encode({'id': object_id, 'name': name, 'parents': [parent], 'mimeType': FOLDER}),
                'application/json')
        except Exception as exc:
            first_error = {'exception': type(exc).__name__, 'code': getattr(exc, 'code', None),
                           'reason': getattr(exc, 'reason', None)}
        try:
            m = private(self.drive.get(object_id))
        except Exception as exc:
            row.setdefault('folder_write_errors', {})[ident] = {'post_error': first_error,
                'readback_error': {'exception': type(exc).__name__, 'code': getattr(exc, 'code', None)}}
            raise
        require(m['parents'] == [parent] and m['name'] == name and m['mimeType'] == FOLDER,
                'FOLDER_WRITE_UNRESOLVED')
        require(one(self.drive, parent, name)['id'] == object_id, 'DUPLICATE_FOLDER')
        return object_id

    def __call__(self, task, raw, parsed, c):
        key = task_identity(task); row = c.state['tasks'][key]
        try:
            result = self._publish(task, raw, parsed, c)
            row['publication_pending'] = False
            row['native_current'] = result
            row.pop('native_scope_hold', None)
            if row.get('native_repair_required'):
                row['native_repair_required'].update(state='RESTORED', replacement=result,
                    restored_at=stamp(c.clock()), source_requests=0)
            for issue in c.state['backlog'].values():
                if issue.get('task_key') == key and issue.get('phase') == 'NATIVE_REPAIR' and issue['status'] == 'OPEN':
                    issue.update(status='RESOLVED', resolved_at=stamp(c.clock()), resolution=result)
            return result
        except _CommitFailure as exc:
            raise exc.original
        except Exception as exc:
            row['publication_pending'] = not bool(row.get('native_scope_hold'))
            row['publication_attempts'] = row.get('publication_attempts', 0) + 1
            row['publication_failures_lifetime'] = row.get('publication_failures_lifetime', 0) + 1
            detail = {'exception': type(exc).__name__, 'code': getattr(exc, 'code', None),
                      'at': stamp(c.clock()), 'attempt': row['publication_attempts']}
            if isinstance(exc, UncertainWrite):
                detail['expected'] = exc.expected
                detail['diagnostics'] = exc.diagnostics
                row['native_uncertainty'] = exc.diagnostics
            row['publication_error'] = detail
            row.setdefault('publication_error_history', []).append(detail)
            raise NativePublishDeferred('NATIVE_PUBLISH_DEFERRED') from exc

    def _probe(self, store, expected, raw):
        """Distinguish proved damage from a transient read and a moved object."""
        from .journal import MissingObject
        try:
            meta = self.drive.get(expected['id'])
        except Exception as exc:
            if isinstance(exc, MissingObject) or getattr(exc, 'code', None) == 404:
                return 'MISSING', {'expected': expected, 'code': 'NATIVE_OBJECT_MISSING'}
            raise
        observed = {field: meta.get(field) for field in
                    ('id', 'parents', 'name', 'sha256Checksum', 'size', 'trashed', 'ownedByMe', 'shared')}
        if (meta.get('parents') != [expected['parent']] or
            expected.get('name') and meta.get('name') != expected['name'] or
            meta.get('ownedByMe') is not True or meta.get('shared') is not False):
            return 'SCOPE_CHANGED', {'expected': expected, 'observed': observed,
                                     'code': 'NATIVE_ARTIFACT_SCOPE_CHANGED'}
        if meta.get('trashed') is True:
            return 'MISSING', {'expected': expected, 'observed': observed, 'code': 'NATIVE_OBJECT_TRASHED'}
        try:
            ref = store.get(expected['id'])
            stored = store.read(expected['id'], expected)
        except IntegrityError as exc:
            if exc.code in ('CONTENT_CHANGED', 'CONTENT_SIZE_CHANGED'):
                return 'DAMAGED', {'expected': expected, 'observed': observed,
                                   'code': exc.code, 'diagnostic': exc.diagnostic}
            raise
        if stored != raw:
            return 'DAMAGED', {'expected': expected, 'observed': observed,
                               'code': 'NATIVE_CONTENT_MISMATCH', 'actual_sha256': sha(stored)}
        return 'VERIFIED', ref

    def _scope_hold(self, c, key, fault):
        row = c.state['tasks'][key]
        row['native_scope_hold'] = fault
        row['publication_pending'] = False
        c.issue(key, 'NATIVE_REPAIR', 'NATIVE_ARTIFACT_SCOPE_CHANGED', fault)
        self._commit(c, [{'type': 'NATIVE_SCOPE_QUARANTINED', 'task_key': key,
                          'fault': fault, 'source_requests': 0, 'object_modified': False}])
        raise ValueError('NATIVE_SCOPE_CHANGE_REQUIRES_REVIEW')

    def _repair(self, c, key, store, base_name, raw, fault):
        row = c.state['tasks'][key]
        expected = fault['expected']
        signature = sha(encode(['NATIVE_PHYSICAL_REPAIR_V1', expected['id'],
                                store.folder_id, sha(raw)]))
        repairs = row.setdefault('native_repairs', {})
        incident = repairs.get(signature)
        if incident is None:
            reserved = store.generate_id()
            stem, suffix = base_name.rsplit('.', 1)
            incident = {'state': 'OPEN', 'attempts': 0, 'fault': fault,
                        'source_ref': row['pending_ref'], 'created_at': stamp(c.clock()),
                        'source_requests': 0, 'prior_publication_attempts': row.get('publication_attempts', 0)}
            repairs[signature] = incident
            # A newly proved physical failure is a separate recovery incident.
            # Prior counts stay in the incident and lifetime error history.
            row['publication_attempts'] = 0
            incident['intent'] = {'id': reserved,
                'name': stem + '__repair_' + signature[:20] + '.' + suffix,
                'parent': store.folder_id, 'sha256': sha(raw), 'size': len(raw)}
            c.issue(key, 'NATIVE_REPAIR', 'NATIVE_PUBLISH_DEFERRED', fault)
            self._commit(c, [{'type': 'NATIVE_REPAIR_PLANNED', 'task_key': key,
                'incident': signature, 'fault': fault, 'intent': incident['intent'],
                'source_ref': row['pending_ref'], 'source_requests': 0,
                'old_object_preserved': True}])
        intent = incident['intent']
        require(intent['parent'] == store.folder_id and intent['sha256'] == sha(raw)
                and intent['size'] == len(raw), 'NATIVE_REPAIR_BINDING_REQUIRED')
        state, observed = self._probe(store, intent, raw)
        if state == 'SCOPE_CHANGED':
            self._scope_hold(c, key, observed)
        if state == 'DAMAGED':
            incident['state'] = 'CONFLICT'
            self._commit(c, [{'type': 'NATIVE_REPAIR_TARGET_CONFLICT', 'task_key': key,
                              'incident': signature, 'fault': observed, 'object_modified': False}])
            raise ValueError('NATIVE_REPAIR_TARGET_REQUIRES_REVIEW')
        if state == 'VERIFIED':
            # Readback may settle a lost acknowledgement even when all three
            # write/recovery attempts are exhausted. No new POST is issued.
            ref = observed
        else:
            require(incident['attempts'] < 3, 'NATIVE_REPAIR_BUDGET_EXHAUSTED')
            uncertainty = row.get('native_uncertainty')
            if uncertainty and uncertainty.get('expected', {}).get('id') == intent['id']:
                store.restore_uncertainty(uncertainty)
            incident['attempts'] += 1
            self._commit(c, [{'type': 'NATIVE_REPAIR_WRITE_INTENT', 'task_key': key,
                              'incident': signature, 'intent': intent,
                              'attempt': incident['attempts'], 'source_requests': 0}])
            ref = store.write_once(intent['id'], intent['name'], raw)
            require(store.read(ref['id'], intent) == raw, 'NATIVE_REPAIR_READBACK_FAILED')
        if incident.get('state') != 'VERIFIED' or incident.get('receipt') != ref:
            incident.update(state='VERIFIED', receipt=ref, verified_at=stamp(c.clock()))
            self._commit(c, [{'type': 'NATIVE_REPAIR_READBACK', 'task_key': key,
                'incident': signature, 'receipt': ref, 'source_ref': row['pending_ref'],
                'attempts': incident['attempts'], 'source_requests': 0}])
        if row.get('native_uncertainty', {}).get('expected', {}).get('id') == ref['id']:
            row.pop('native_uncertainty', None)
        return ref

    def _publish(self, task, raw, parsed, c):
        key = task_identity(task); row = c.state['tasks'][key]
        # Published period comes from parsed content, never the fetch timestamp.
        start = parsed['period_start']; end = parsed['period_end']
        year, month = end[:4], end[:7]
        require(year.isdecimal() and len(month) == 7, 'NATIVE_CONTENT_PERIOD_REQUIRED')
        y = self._folder(self.bronze, year, c, key)
        source = self._folder(y, task['provider'], c, key)
        dest = self._folder(source, month, c, key)
        store = ExistingDriveStore(self.drive, dest, source, expected_task_name=task['provider'])
        suffix = ('zip' if raw.startswith(b'PK') else 'json' if raw.lstrip()[:1] in (b'{', b'[')
                  else 'html' if b'<html' in raw[:300].lower() or b'<table' in raw[:3000].lower() else 'csv')
        name = task['dataset'] + '__' + start + '--' + end + '__' + sha(raw)[:24] + '.' + suffix
        # Prefer the current accepted physical copy, including an earlier
        # repair. The quarantined canonical name is never overwritten/reused.
        current = c.state['manifests'].get(key, {}).get('artifact', {})
        candidates = [row.get('native_current')]
        candidates += [item.get('raw') for item in reversed(row.get('accepted_versions', []))
                       if item.get('raw', {}).get('id') == current.get('id')]
        original = row.get('response', {}).get('original_ref')
        if original and original.get('parent') == dest:
            candidates.append(original)
        visited = set()
        for candidate in candidates:
            if not candidate or candidate.get('sha256') != sha(raw) or candidate['id'] in visited:
                continue
            visited.add(candidate['id'])
            if candidate.get('parent') != dest:
                self._scope_hold(c, key, {'expected': candidate, 'registered_parent': dest,
                                         'code': 'NATIVE_ARTIFACT_SCOPE_CHANGED'})
            expected = {**candidate, 'size': len(raw), 'sha256': sha(raw)}
            state, observed = self._probe(store, expected, raw)
            if state == 'VERIFIED':
                return observed
            if state == 'SCOPE_CHANGED':
                self._scope_hold(c, key, observed)
            return self._repair(c, key, store, name, raw, observed)
        found = one(self.drive, dest, name, optional=True)
        if found:
            expected = dict(id=found['id'], parent=dest, name=name, sha256=sha(raw), size=len(raw))
            state, observed = self._probe(store, expected, raw)
            if state == 'VERIFIED':
                return observed
            if state == 'SCOPE_CHANGED':
                self._scope_hold(c, key, observed)
            return self._repair(c, key, store, name, raw, observed)
        intent = row.get('native_write')
        if not intent or any(intent.get(field) != expected for field, expected in
                             (('sha256', sha(raw)), ('parent', dest), ('name', name))):
            if intent:
                row.setdefault('native_write_history', []).append(intent)
            intent = dict(id=store.generate_id(), name=name, parent=dest, sha256=sha(raw), size=len(raw))
            row['native_write'] = intent
            self._commit(c, [{'type': 'NATIVE_WRITE_INTENT', 'task_key': key, 'intent': intent}])
        uncertainty = row.get('native_uncertainty')
        if uncertainty and uncertainty.get('expected', {}).get('id') == intent['id']:
            store.restore_uncertainty(uncertainty)
        if hasattr(c,'lifecycle') and row.get('create_reserved')==intent['id']:
            ref = store.reconcile_write(intent)
        else:
            if hasattr(c,'lifecycle'):
                row['create_reserved']=intent['id']
                self._commit(c,[dict(type='NATIVE_POST_RESERVED',task_key=key,intent=intent)])
            ref = store.write_once(intent['id'], name, raw)
        require(store.read(ref['id'], intent) == raw, 'NATIVE_READBACK_FAILED')
        return ref


def audit_registered_lineage(c, d, *, interval_hours=24, max_manifests=64):
    """Rotate physical readback independently of code releases, at most 64.

    Native object failures enqueue acceptance/publication from saved captures.
    They do not initiate market requests or overwrite a historical artifact.
    Master writes below stay outside all business-object read exception paths.
    """
    now = c.clock()
    interval = timedelta(hours=max(1, int(interval_hours)))
    limit = max(1, min(64, int(max_manifests)))
    manifests = list(c.state['manifests'].values())
    manifests += [x['historical_manifest'] for x in c.state['receipts'].values()
                  if isinstance(x, dict) and 'historical_manifest' in x]
    manifests += c.state.get('downstream_manifests', [])
    index = {m['manifest_id']: m for m in manifests}
    seen = c.state.setdefault('lineage_audited', {})
    def prior_time(mid):
        try:
            value = datetime.fromisoformat(seen[mid]['checked_at'].replace('Z', '+00:00'))
            return value if value.tzinfo is not None else datetime.min.replace(tzinfo=timezone.utc)
        except (ValueError, TypeError, KeyError):
            return datetime.min.replace(tzinfo=timezone.utc)
    needed = sorted((mid for mid in index if now - prior_time(mid) >= interval),
                    key=lambda mid: (prior_time(mid), mid))
    if not needed:
        return {'status': 'NOT_DUE', 'source_requests': 0}
    selected = []
    selected_set = set()
    for candidate in needed:
        queue = [candidate]
        while queue and len(selected) < limit:
            mid = queue.pop(0)
            if mid in selected_set or mid not in index:
                continue
            selected.append(mid); selected_set.add(mid)
            queue.extend(ref.get('manifest_id') for ref in
                         index[mid].get('parents', []) + index[mid].get('supersedes', []))
        if len(selected) >= limit:
            break
    current = {manifest['manifest_id']: key for key, manifest in c.state['manifests'].items()}
    bindings = {}
    subjects = {}
    for mid in selected:
        key = current.get(mid)
        if key is None:
            continue
        row = c.state['tasks'].get(key)
        if row is None:
            continue
        artifact = index[mid]['artifact']
        subjects[artifact['id']] = (key, index[mid])
        for ref in [row.get('native_current'), row.get('pending_ref'), row.get('native_write')] + [
                item.get('raw') for item in row.get('accepted_versions', [])]:
            if isinstance(ref, dict) and ref.get('id') == artifact['id'] and ref.get('sha256') == artifact['sha256']:
                bindings[(artifact['id'], artifact['sha256'])] = {**ref, 'size': artifact['size']}
    failures, read_cache, path_cache = {}, {}, {}
    def reader(artifact):
        identity = (artifact['id'], artifact['sha256'])
        if identity in read_cache:
            return read_cache[identity]
        ref = bindings.get(identity)
        if ref is None:
            for section in ('evidence', 'receipts'):
                value = c.state.get(section, {}).get(artifact['sha256'])
                if isinstance(value, dict) and value.get('id') == artifact['id']:
                    ref = value; break
        if ref is None:
            value = c.state.get('external_receipts', {}).get(artifact['id'])
            if value and value.get('sha256') == artifact['sha256']:
                ref = value
        meta = None
        scope_changed = False
        try:
            if ref and ref.get('parent') == c.journal.store.folder_id:
                # An immutable proof/capture is business evidence, not HEAD.
                raw = c._read(ref)
            else:
                meta = d.get(artifact['id'])
                if ref and (meta.get('parents') != [ref['parent']] or
                            ref.get('name') and meta.get('name') != ref['name']):
                    scope_changed = True
                    raise ValueError('NATIVE_ARTIFACT_SCOPE_CHANGED')
                if meta.get('ownedByMe') is not True or meta.get('shared') is not False:
                    scope_changed = True
                    raise ValueError('NATIVE_ARTIFACT_SCOPE_CHANGED')
                if artifact['id'] in subjects and isinstance(c.raw_sink, NativePublisher):
                    require(ref is not None, 'NATIVE_REGISTERED_PARENT_UNKNOWN')
                    task_key, manifest = subjects[artifact['id']]
                    period = manifest['contract']['period_end']
                    provider = c.state['tasks'][task_key]['task']['provider']
                    binding = (ref['parent'], provider, period[:7], c.raw_sink.bronze)
                    if binding not in path_cache:
                        month = d.get(ref['parent'])
                        source = d.get(month['parents'][0])
                        year = d.get(source['parents'][0])
                        path_cache[binding] = (month.get('name') == period[:7]
                            and source.get('name') == provider and year.get('name') == period[:4]
                            and year.get('parents') == [c.raw_sink.bronze]
                            and all(m.get('ownedByMe') is True and m.get('shared') is False
                                    and m.get('trashed') is False and m.get('mimeType') == FOLDER
                                    for m in (month, source, year)))
                    if not path_cache[binding]:
                        scope_changed = True
                        raise ValueError('NATIVE_ARTIFACT_SCOPE_CHANGED')
                raw = read_verified(d, private(meta))
            require(sha(raw) == artifact['sha256'] and len(raw) == artifact['size'], 'LINEAGE_ARTIFACT_DIGEST')
            read_cache[identity] = raw
            return raw
        except Exception as exc:
            failures[artifact['id']] = {'expected': ref or artifact,
                'code': 'NATIVE_ARTIFACT_SCOPE_CHANGED' if scope_changed else 'NATIVE_ARTIFACT_READBACK_FAILED',
                'scope_changed': scope_changed, 'exception': type(exc).__name__,
                'observed_code': getattr(exc, 'code', None), 'at': stamp(now),
                'observed_parent': meta.get('parents') if meta else None}
            raise
    checked = lineage.audit_lineage([index[mid] for mid in selected], reader, as_of=stamp(now))
    repairs = []
    events = []
    for mid in selected:
        key = current.get(mid)
        if key is None or key not in c.state['tasks']:
            continue
        row = c.state['tasks'][key]
        artifact = index[mid]['artifact']
        fault = failures.get(artifact['id'])
        if fault:
            if row['status'] in ('VERIFIED', 'ADMITTED_99', 'SOURCE_VERIFIED'):
                row.setdefault('publication_incidents', []).append({
                    'prior_attempts': row.get('publication_attempts', 0),
                    'new_fault': fault, 'at': stamp(now)})
                row['publication_attempts'] = 0
            row.setdefault('native_fault_history', []).append(fault)
            row['native_repair_required'] = {'state': 'OPEN', 'fault': fault,
                'manifest_id': mid, 'source_ref': row.get('pending_ref'), 'source_requests': 0}
            row['status'] = ('CAPTURED_HOLD' if fault['scope_changed'] or not row.get('pending_ref')
                             else 'CAPTURED')
            row['publication_pending'] = not fault['scope_changed'] and bool(row.get('pending_ref'))
            row['last_validation_revision'] = c.revision
            row['last_capture_failed'] = True
            row['source_bytes_verified'] = False
            c.state['results'].pop(key, None)
            if fault['scope_changed']:
                row['native_scope_hold'] = fault
            c.issue(key, 'NATIVE_REPAIR', 'NATIVE_ARTIFACT_SCOPE_CHANGED' if fault['scope_changed']
                    else 'NATIVE_PUBLISH_DEFERRED', fault)
            repairs.append(key)
            events.append({'type': 'NATIVE_READBACK_REPAIR_QUEUED', 'task_key': key,
                'manifest_id': mid, 'fault': fault, 'candidate_state': row['status'],
                'source_requests': 0, 'old_object_preserved': True})
        elif row.get('native_scope_hold') and row.get('native_repair_required', {}).get('state') == 'OPEN':
            # A moved object restored to its registered place is evidence for
            # reacceptance, not a silently invented completed repair.
            row.pop('native_scope_hold', None)
            row['status'] = 'CAPTURED' if row.get('pending_ref') else 'CAPTURED_HOLD'
            row['publication_pending'] = bool(row.get('pending_ref'))
            events.append({'type': 'NATIVE_SCOPE_READBACK_RECOVERED', 'task_key': key,
                           'manifest_id': mid, 'source_requests': 0})
    checked['registered_total'] = len(index)
    checked['inspected_in_this_stage'] = len(selected)
    checked['remaining_new_or_changed'] = len(set(needed) - selected_set)
    checked['audit_scope'] = 'PERIODIC_CONTENT_BOUND_GRAPH'
    checked['interval_hours'] = int(interval.total_seconds() / 3600)
    checked['native_repairs_queued'] = repairs
    checked['readback_faults'] = failures
    saved = c.journal.put_blob(encode(checked), kind='lineage-audit')
    for mid in selected:
        seen[mid] = {'revision': c.revision, 'receipt': saved, 'checked_at': stamp(now),
                     'next_check_at': stamp(now + interval),
                     'integrity': checked['artifacts'].get(mid, {}).get('integrity', 'UNKNOWN')}
    c.state['last_lineage_audit'] = saved
    c.commit(events + [{'type': 'LINEAGE_AUDIT', 'receipt': saved,
               'registered_manifests': len(index), 'transform_executed': False,
               'source_requests': 0}], [saved])
    return checked


def update_maintenance(c):
    """A completion decision never gates ordinary download/repair work."""
    from .admission import maintenance_gate
    registered = c.state.get('evidence', {})
    memo = getattr(c, '_maintenance_evidence_cache', None)
    if memo is None:
        memo = {}; c._maintenance_evidence_cache = memo
    evidence = {}
    pending = []
    def references(value):
        if isinstance(value, str):
            if len(value) == 64 and value in registered and all(ch in '0123456789abcdef' for ch in value):
                pending.append(value)
        elif isinstance(value, dict):
            for key, item in value.items():
                references(key); references(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                references(item)
    references(c.state.get('official_scope_epoch'))
    references(c.state.get('latest_publications'))
    for resolution in c.state.get('catalog_resolutions', {}).values():
        if isinstance(resolution, dict):
            references(resolution.get('receipt'))
    visited = set()
    while pending:
        digest = pending.pop()
        if digest in visited:
            continue
        visited.add(digest)
        try:
            raw = memo.get(digest)
            if raw is None:
                raw = c._read(registered[digest])
                if sha(raw) != digest:
                    continue
                memo[digest] = raw
            evidence[digest] = raw
        except Exception:
            # Evidence reads only: an unavailable proof prevents false closure.
            continue
        try:
            references(json.loads(raw))
        except (ValueError, TypeError, UnicodeError):
            pass  # Native CSV/archive evidence has no JSON reference closure.
    result = maintenance_gate(c.state,
        epoch=c.state.get('official_scope_epoch'),
        latest_publications=c.state.get('latest_publications'),
        evidence=evidence, as_of=c.clock())
    saved = c.journal.put_blob(encode(result), kind='maintenance')
    c.state['maintenance'] = result
    c.state['maintenance']['receipt'] = saved
    c.commit([{'type': 'MAINTENANCE_DECISION', 'decision': result['decision'],
               'history_paused': result['history_paused'], 'receipt': saved}], [saved])
    return result


def continue_work(c, d, config, *, deadline, request_budget, monotonic=time.monotonic, on_heartbeat=None):
    """Drain several batches in one stage, interleaving downloads and acceptance."""
    batches = 0; before = c.state.get('dispatch_sequence', 0)
    result = c.report()
    history_available = bool(not idle_gate.history_done(c.state) and c.state['imports'].get('legacy') and
        config.get('history_enabled', True) and not c.state.get('maintenance', {}).get('history_paused'))
    limit = max(1, int(config.get('history_batches_per_stage', 128)))
    heartbeat_at = getattr(c, '_heartbeat_at', monotonic())
    while monotonic() < deadline - 30:
        if on_heartbeat and monotonic() - heartbeat_at >= config.get('heartbeat_minutes', 15) * 60:
            heartbeat_at = monotonic()
            on_heartbeat()
            if monotonic()>=deadline-60:
                break
            history_available = bool(not idle_gate.history_done(c.state) and c.state['imports'].get('legacy') and
                config.get('history_enabled', True) and not c.state.get('maintenance', {}).get('history_paused'))
        history_progress = False
        live=hasattr(c,'lanes')
        started=monotonic()
        cursor=c.state.get('history_cursor',0)
        initial=c.state.get('dispatch_sequence',0)
        activity={}
        def mix(free):
            old=c.workers
            try:
                c.workers=free
                c.defer_views=True
                used=c.state.get('dispatch_sequence',0)-before
                activity.update(c.tick(max_seconds=min(config.get('work_slice_seconds',90),max(0,deadline-monotonic()-60)),
                    max_requests=max(0,request_budget-used))['stage_activity'])
            finally:
                c.workers=old
                c.defer_views=False
        if live:
            if deadline-monotonic()<120:
                break
            ready=any(r['status']=='CAPTURED' for r in c.state['tasks'].values()) or bool(c.eligible())
            c.overlap=mix if ready and c.workers>1 else None
        if history_available and batches < limit and getattr(c,'lanes',{}).get('history_acceptance',{}).get('enabled',True):
            old_cursor = c.state.get('history_cursor')
            out = component_step(c, 'HISTORY_READBACK', lambda: reconcile_history(c, d, config))
            batches += 1
            history_progress = c.state.get('history_cursor') != old_cursor
            if (out or {}).get('finished_scan') or (out or {}).get('status') in ('DEFERRED', 'ISOLATED'):
                history_available = False
        seconds = min(config.get('work_slice_seconds', 120), max(0, deadline - monotonic() - 20))
        used = c.state.get('dispatch_sequence', 0) - before
        if live:
            c.overlap=None
            if not activity and (ready or not history_progress):
                mix(c.workers)
            from .performance import record_window
            record_window(c,d,started,cursor,c.state.get('dispatch_sequence',0)-initial,activity.get('acceptance_tasks',0))
            result={'stage_activity':activity}
            c.state['work_status']='RUNNING' if history_progress or any(activity.values()) else 'NO_READY_TASK'
            if not history_progress and request_budget<=used:
                c.state['work_status']='REQUEST_BUDGET'
            if batches>=limit and history_progress:
                c.state['work_status']='WINDOW_LIMIT'
        else:
            result = c.tick(max_seconds=seconds, max_requests=max(0, request_budget - used))
            activity = result.get('stage_activity', {})
        if not history_progress and not (activity.get('source_requests') or activity.get('acceptance_tasks')):
            break
    return result


def public_report(result, maintenance=None):
    """Whitelist aggregates; private object references never reach Actions logs."""
    scalar = lambda value: value if value is None or isinstance(value, (str, int, float, bool)) else None
    out = {key: result.get(key) for key in
        ('project', 'release', 'checked_at', 'execution', 'quality', 'task_states', 'sources',
         'lanes', 'concurrency', 'error_levels', 'legacy_scan', 'catalog_unknown', 'open_issues',
         'formal_commit', 'research', 'stage_activity', 'scope', 'capability_health_requests_total')}
    quality = result.get('financial_quality', {})
    public_metrics = {'known', 'expected', 'checked', 'correct', 'percent', 'threshold_operator',
                      'threshold_percent', 'threshold_met', 'decision', 'rules_scope',
                      'raw_mutated', 'basis', 'vendor_native_correct', 'coverage_percent',
                      'correctness_percent', 'verified_expected_percent'}
    out['financial_quality'] = {name: {k: scalar(v) for k, v in quality.get(name, {}).items()
                                     if k in public_metrics and (v is None or isinstance(v, (str, int, float, bool)))}
                               for name in ('official_registered_scopes', 'optional_registered_scopes')}
    out['financial_quality']['required_catalog_unknown'] = quality.get('required_catalog_unknown')
    out['provider_states'] = {name: value.get('state') for name, value in result.get('provider_circuits', {}).items()}
    out['maintenance'] = {key: (maintenance or {}).get(key) for key in
                          ('decision', 'history_paused', 'threshold_operator', 'threshold_percent')}
    return out


def close_stage(c, stage, writer, reason, *, reuse=False):
    """Commit before signalling stage 2. Missing output preserves the old path."""
    opening = c.state['stage']['counters_at_open']
    totals = {k: v - opening[k] for k, v in idle_gate.counters(c.state).items()}
    require(all(n >= 0 for n in totals.values()), 'ACTIVITY_COUNTER_REGRESSION')
    # Keep both report pointers on the complete, compatible report schema.
    # The new checkpoint and event carry the current stage's independent totals.
    receipt = c.state['last_report']
    if reuse:
        c.state['work_status'] = 'NO_READY_TASK'
    c.state['stage'].update(state='CLOSED', finished_at=stamp(c.clock()), idle_reuse=reuse,
                            receipt=receipt, stage2_required=bool(reason), follow_up=reason, stage_totals=totals)
    c.commit([{'type': 'SAVE_AND_KNOWLEDGE', 'steps': ['execute', 'accept', 'save', 'knowledge'],
               'writer': writer, 'report': receipt, 'idle_reuse': reuse,
               'stage2_required': bool(reason), 'follow_up': reason, 'stage_totals': totals}])
    output = os.getenv('GITHUB_OUTPUT')
    if stage == 1 and output:
        with open(output, 'a', encoding='utf-8') as stream:
            stream.write('stage2_required=' + ('true' if reason else 'false') + '\n')
    result = public_report(c.report(), c.state.get('maintenance'))
    result.update(idle_reuse=reuse, stage2_required=bool(reason), follow_up=reason, stage_totals=totals)
    if reuse:
        result.update(execution='NO_READY_TASK', stage_activity=dict(source_requests=0, acceptance_tasks=0))
    return result


def unchanged_prefix(c, d, project, config):
    """Only a confirmed sealed register can defer reloading old adoption bytes.

    The original reader still runs on first use, changed identity/controls,
    missing metadata, pending incidents or any regular (non-idle) path.
    """
    legacy = c.state.get('imports', {}).get('legacy', {})
    ref = legacy.get('index')
    incident = c.state.get('component_incidents', {}).get('PREFIX_ADOPTION', {})
    if (not ref or not legacy.get('sealed') or incident.get('status') != 'READY'
            or not idle_gate.history_done(c.state)):
        return False
    try:
        meta = one(d, project, config['adoption_name'])
        return (ref['parent'] == project and ref['id'] == meta['id']
                and meta['name'] == ref['name'] == config['adoption_name']
                and int(meta['size']) == int(ref['size'])
                and meta['sha256Checksum'] == ref['sha256'] == config['adoption_sha256'])
    except Exception:
        # No mutation on this optional read. Fall through to the bounded
        # adoption step, which retains its normal incident receipt.
        return False


def production_tick(config, minutes, stage):
    started = time.monotonic()
    # Bound the first push proof. The same Hub resumes the identical ledger.
    if os.getenv('GITHUB_EVENT_NAME')=='push':
        return {'mode':'DEPLOYMENT_CHECK_ONLY','stage':stage,'source_requests':0}
    deadline = started + min(240, max(1, minutes)) * 60
    writer, epoch, revision = writer_identity(stage)
    d = existing_drive(); bronze, tasks, project = locations(d)
    folder = runtime_folder(d, project)
    from .durable import PersistentStore
    from . import bridge, production
    journal = Journal.open_or_bootstrap(PersistentStore(d, folder, project, writer), writer,
        writer_epoch=epoch, initial_state=initial_state(),
        bootstrap_evidence={'concurrency_group': 'fd-bronze-qa-007', 'revision': revision})
    def external_reader(ref):
        meta = private(d.get(ref['id']))
        require(meta['parents'] == [ref['parent']], 'EXTERNAL_RECEIPT_PARENT_CHANGED')
        raw = read_verified(d, meta)
        require(sha(raw) == ref['sha256'] and len(raw) == int(ref['size']), 'EXTERNAL_RECEIPT_CHANGED')
        return raw
    c = Controller(journal, HttpClient(), inspect_payload, coverage_contract,
                   raw_sink=NativePublisher(d, bronze), revision=revision,
                   workers=config['workers'], per_hour=config['requests_per_hour'],
                   external_reader=external_reader,
                   lane_weights=config.get('lane_weights'),
                   per_account_workers=config.get('per_account_workers'),
                   daily_enabled=config.get('daily_enabled', True),
                   repair_enabled=config.get('repair_enabled', True),
                   history_enabled=config.get('history_enabled', True),
                   acceptance_batch=config.get('acceptance_batch', 16))
    from .performance import configure, route_work, previous_reviews, revision_review
    restored = c.state.get('active_controls',{})
    if restored:
        config=apply_controls(config,restored)
    previous=journal.sequence
    closed_before = (c.state.get('stage') or {}).get('state') == 'CLOSED'
    prior_time=(c.state.get('stage') or {}).get('finished_at') or c.state.get('last_heartbeat')
    stage_start(c, stage, writer)
    c.state['resume_context']=dict(from_sequence=previous,previous_activity=prior_time,event=os.getenv('GITHUB_EVENT_NAME'),
        previous_heartbeat=c.state.get('last_heartbeat'),at=stamp(c.clock()),startup_seconds=time.monotonic()-started,
        replay=dict(getattr(journal,'replay_profile',{})))
    config = read_shared_context(c, d, bronze, project, config)
    c.workers = max(1, min(16, config['workers']))
    c.daily_enabled = config.get('daily_enabled', True)
    c.repair_enabled = config.get('repair_enabled', True)
    c.history_enabled = config.get('history_enabled', True)
    configure(c,config)
    c._heartbeat_at = started
    reconciliation = c.reconcile()
    c.reconciled_in_process = True
    c.lifecycle = production.observe
    c.allowed_roles = set()
    c.state.setdefault('epoch_family',sha(encode([journal.root_id,config['adoption_sha256']])))
    event = os.getenv('GITHUB_EVENT_NAME')
    c.prefix_deferred = bool(event == 'schedule' and closed_before and c.state.get('idle_baseline')
                             and not reconciliation.get('requires_reconciliation', True)
                             and unchanged_prefix(c, d, project, config))
    if not c.prefix_deferred:
        component_step(c,'PREFIX_ADOPTION',lambda: bridge.adopt(c,d,project,config))
    from .recovery import probe_changed_credentials
    before = c.state.get('dispatch_sequence', 0)
    # Re-evaluate eligibility, current source cutoffs, controls and role budgets
    # on *every* wake. A previous NO_READY_TASK is not a dispatch decision.
    planned_at = c.clock()
    plan = component_step(c, 'LATEST_PLAN', lambda: rolling_plan(c, config, planned_at))
    if isinstance(plan, dict) and plan.get('status') == 'DEFERRED':
        planned_at = None
    if 'FinMind_Backer' in c.allowed_roles and idle_gate.backer_paused(c.state):
        component_step(c,'BACKER_HEALTH',lambda: probe_changed_credentials(c))
    audited = False
    if idle_gate.can_reuse(c, event, closed_before, reconciliation, planned_at):
        # Even a quiet source window can reveal a broken native artifact.
        component_step(c, 'LINEAGE', lambda: audit_registered_lineage(c, d, max_manifests=6))
        audited = True
        if idle_gate.can_reuse(c, event, closed_before, reconciliation, planned_at):
            return close_stage(c, stage, writer, None, reuse=True)
    if c.prefix_deferred:
        c.prefix_deferred = False
        component_step(c,'PREFIX_ADOPTION',lambda: bridge.adopt(c,d,project,config))
    c.tick(max_seconds=min(max(1, config.get('startup_latest_minutes', 8)) * 60,
                           max(1, deadline - time.monotonic() - 30)),
           max_requests=min(config.get('startup_latest_requests', 24), config['max_requests_per_stage']))
    component_step(c,'HISTORY_PLAN',lambda: production.historical(c,config,datetime.now(TZ)))
    component_step(c,'HISTORY_PLAN',lambda: route_work(c,config))
    if time.monotonic()<deadline-180 and idle_gate.review_due(c):
        component_step(c,'PRICE_REVIEW',lambda: previous_reviews(c,d))
    used = c.state.get('dispatch_sequence', 0) - before
    def heartbeat():
        updated = read_shared_context(c, d, bronze, project, config)
        config.update(refresh_controls(config, updated))
        c.workers = min(c.workers,config['workers']) if config['workers']==c.state['active_controls'].get('workers') else config['workers']
        configure(c,config)
        c.daily_enabled = config.get('daily_enabled', True)
        c.history_enabled = config.get('history_enabled', True)
        c.repair_enabled = config.get('repair_enabled', True)
        component_step(c, 'LATEST_PLAN', lambda: rolling_plan(c, config))
        if 'FinMind_Backer' in c.allowed_roles and idle_gate.backer_paused(c.state):
            component_step(c, 'BACKER_HEALTH', lambda: probe_changed_credentials(c))
        component_step(c,'FRONTIERS',lambda: revision_review(c))
        c.tick(max_seconds=0,max_requests=0)
        if time.monotonic()<deadline-240 and idle_gate.review_due(c):
            component_step(c,'PRICE_REVIEW',lambda: previous_reviews(c,d))
        component_step(c,'FRONTIERS',lambda: production.report(c,config))
        c.state['last_heartbeat'] = stamp(c.clock())
        c.commit([{'type': 'HEARTBEAT', 'at': c.state['last_heartbeat'],
                   'interval_minutes': config.get('heartbeat_minutes', 15)}])
    result = continue_work(c, d, config, deadline=deadline,
                           request_budget=max(0, config['max_requests_per_stage'] - used),
                           on_heartbeat=heartbeat)
    component_step(c,'FRONTIERS',lambda: revision_review(c))
    c.tick(max_seconds=0,max_requests=0)
    if not audited:
        component_step(c, 'LINEAGE', lambda: audit_registered_lineage(c, d, max_manifests=6))
    checked_at = c.clock()
    frontiers = component_step(c,'FRONTIERS',lambda: production.report(c,config))
    maintenance = component_step(c, 'MAINTENANCE', lambda: update_maintenance(c))
    reason = idle_gate.work_reason(c, reconciliation, planned_at)
    if any(isinstance(result, dict) and result.get('status') == 'DEFERRED'
           for result in (frontiers, maintenance)):
        c.state.pop('idle_baseline', None)
        reason = 'PROJECTION_RETRY'
    elif not reason:
        idle_gate.set_baseline(c, checked_at)
    return close_stage(c, stage, writer, reason)
