"""One private publisher. Drive metadata is evidence, not a distributed lock."""
import gzip
import hashlib
import json
import os
import threading
import time
from datetime import datetime, timezone
from uuid import uuid4

from drive import FOLDER, DriveError

TASK = 'FD-BRONZE-MIG-001'
REPO = 'danny541690/C1-PAID-DOWNLOADER'
# Non-reversible pins over high-entropy IDs. No Drive IDs in Git or workflow inputs.
TASK_PIN = 'c613feb992bf9ec6394db71c6e5cefbf1939709c7b39b19393db40016841a52f'
SCOPE_PIN = '1fe737088c719c82f89a5454d43b1c4d011d4dc2a978015c55e1f5b092f691f8'
KEYS = ('source_root_id', 'target_root_id', 'shared_folder_id', 'task_folder_id', 'reference_folder_id')


class Hold(Exception):
    """Only static reason codes, never provider messages."""


def require(ok, code):
    if not ok:
        raise Hold(code)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()


def now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def one(matches, code='ambiguous_child'):
    require(len(matches) == 1, code)
    return matches[0]


def child(d, parent, name):
    item = one(d.children(parent, name), 'child_missing_or_ambiguous')
    require(item.get('parents') == [parent] and not item.get('trashed'), 'child_moved')
    return item


def directory(d, parent, name, create=True):
    found = d.children(parent, name)
    require(found or create, 'target_parent_missing')
    if not found:
        try:
            created = d.mkdir(parent, name)
        except DriveError as exc:
            if not exc.transient:
                raise
            # Never repeat a create after an ambiguous transport result.
            created = None
        for delay in (0, 1, 3):
            time.sleep(delay)
            found = d.children(parent, name)
            if found:
                break
        require(found and (not created or found[0]['id'] == created['id']), 'folder_write_unknown')
    item = one(found, 'folder_conflict')
    require(item['mimeType'] == FOLDER and item['parents'] == [parent] and not item.get('shared')
            and item.get('ownedByMe') and not item.get('trashed'), 'unsafe_folder')
    return item['id']


def locate(d):
    token, seen, found = None, set(), []
    q = f"name = '{TASK}' and mimeType = '{FOLDER}' and trashed = false and 'me' in owners"
    while True:
        items, token = d.page(q, token)
        found.extend(x for x in items if sha(x['id'].encode()) == TASK_PIN)
        if not token:
            break
        require(token not in seen, 'task_pagination')
        seen.add(token)
    folder = one(found, 'task_not_visible')
    task = folder['id']
    checkpoint = child(d, task, 'checkpoint.json')
    cp = json.loads(d.read(checkpoint['id']))
    require(cp['task_folder_id'] == task and cp['task_id'] == TASK and cp['source_read_only']
            and not cp['raw_entry_permitted_by_this_task'], 'scope')
    shared, target = cp['shared_folder_id'], cp['target_root_id']
    state = child(d, shared, 'CURRENT_STATE.json')
    result = child(d, task, 'result.md')
    index = child(d, target, '01_GitHub')
    pins = [cp[k] for k in KEYS] + [x['id'] for x in (checkpoint, state, result, index)]
    require(sha('|'.join(pins).encode()) == SCOPE_PIN, 'scope_pin')
    current = json.loads(d.read(state['id']))
    require(current['active_task_id'] == TASK and all(cp[k] == current[k] for k in KEYS)
            and current['execution_repository']['full_name'] == REPO
            and current['instruction_revision'] == 'R3_PAID_REPO_BINDING', 'state_scope')
    require(child(d, shared, 'Tasks')['id'] == one(folder['parents'])
            and d.get(shared)['parents'] == [target], 'hierarchy')
    for item in [folder, checkpoint, state, result, d.get(target), d.get(shared)]:
        require(item['ownedByMe'] and not item['shared'] and not item['trashed']
                and item['capabilities']['canEdit'], 'private_owner')
    source = d.get(cp['source_root_id'])
    require(source['mimeType'] == FOLDER and not source['trashed'] and
            source['capabilities']['canListChildren'], 'source_access')
    for key in ('specification_file', 'codex_instruction_file'):
        spec = current[key]
        live = child(d, task, spec['name'])
        require(live['id'] == spec['id'] and sha(d.read(live['id'])) == spec['sha256'], 'spec_changed')
    require(len(cp['receipts']) == 2 and cp['revision'] >= 1, 'pilot_history')
    return cp, current, checkpoint, state, result, index


def run_info():
    e = os.environ
    return dict(repo=REPO, branch=e['GITHUB_REF_NAME'], sha=e['GITHUB_SHA'],
                workflow_sha=e['WORKFLOW_SHA'], run_id=int(e['GITHUB_RUN_ID']),
                attempt=int(e['GITHUB_RUN_ATTEMPT']), job=e['GITHUB_JOB'],
                mode=e['R3_MODE'], started=now())


class Journal:
    def __init__(self, d, info, data):
        self.d, self.info, self.thread = d, info, threading.get_ident()
        self.cp, self.state, self.cfile, self.sfile, self.result, self.index = data
        self.r = self.cp.setdefault('r3', {})
        self.task = self.cp['task_folder_id']
        self.start = time.monotonic()
        self.orig = d.read(self.result['id']).split(b'\n<!-- R3-LIVE -->')[0]
        self.folder = directory(d, self.task, 'R3_Evidence', not self.r.get('evidence_folder'))
        require(self.r.get('evidence_folder', self.folder) == self.folder, 'evidence_folder_changed')
        self.r['evidence_folder'] = self.folder
        self.r['prior_owner'] = self.r.get('owner')
        self.r['owner'] = info
        self.r['runtime'] = {'oauth': True, 'quota_remaining_api': None,
                             'runner': 'standard public Linux', 'billing_minutes_remaining': None}

    def guard(self):
        require(threading.get_ident() == self.thread, 'publisher_only')

    def blob(self, label, obj, parent=None):
        self.guard()
        data = gzip.compress(encode(obj), compresslevel=3, mtime=0)
        require(len(data) < 5_000_000, 'chunk_too_large')
        name = f"{label}-{self.info['run_id']}-{uuid4().hex}.json.gz"
        parent = parent or self.folder
        try:
            item = self.d.create(parent, name, data, 'application/gzip')
        except DriveError as exc:
            if not exc.transient:
                raise
            # A transport loss can hide a durable write. Recover the original
            # UUID, never issue another create for the same journal event.
            for delay in (0, 1, 3):
                time.sleep(delay)
                matches = self.d.children(parent, name)
                if matches:
                    break
            item = one(matches, 'journal_write_unknown')
        require(item['parents'] == [parent] and not item['shared'] and item['ownedByMe']
                and self.d.read(item['id']) == data, 'evidence_readback')
        return dict(id=item['id'], sha256=sha(data), bytes=len(data))

    def load(self, ref):
        data = self.d.read(ref['id'])
        require(sha(data) == ref['sha256'], 'evidence_hash')
        return json.loads(gzip.decompress(data))

    def update(self, meta, data):
        self.guard()
        item = self.d.get(meta['id'])
        # Drive may advance version asynchronously after successful media writes.
        # Only tolerate provider metadata churn on a canonical control document.
        # The previous body, location, name, modification time and privacy must match.
        require(not item['trashed'] and not item['shared'] and item['ownedByMe']
                and item['capabilities']['canEdit'] and item.get('sha256Checksum')
                and all(item[k] == meta[k] for k in
                        ('parents', 'name', 'modifiedTime', 'sha256Checksum', 'mimeType')),
                'external_revision')
        try:
            self.d.update(meta['id'], data, meta['mimeType'])
        except DriveError as exc:
            if not exc.transient:
                raise
        fresh = self.d.get(meta['id'])
        require(fresh['sha256Checksum'] == sha(data) and fresh['parents'] == meta['parents']
                and self.d.read(meta['id']) == data, 'publish_readback')
        meta.update(fresh)

    def save(self, status, public=True):
        self.guard()
        c, r, st = self.cp, self.r, self.state
        counts = r.get('counts', {})
        total, verified = c['total_eligible_original_files'], counts.get('verified', 0)
        c.update(status=status, execution=('R41_GITHUB_CONTROLLER' if 'repair41' in r else 'R3_GITHUB_CONTROLLER'),
                 revision=c['revision'] + 1,
                 full_copy_progress_percent=(100.0 * verified / total if total else None),
                 production_migration_complete=(status == 'RECONCILED'), updated_utc=now(),
                 blockers=r.get('blockers', []), next_actions=[r.get('next', status)])
        r['heartbeat'] = now()
        r['run_elapsed_seconds'] = round(time.monotonic() - self.start, 2)
        self.update(self.cfile, encode(c))
        if not public:
            return
        st.update({k: c[k] for k in ('status','updated_utc','production_migration_complete',
                                      'full_copy_progress_percent','total_eligible_original_files')})
        st.update(revision=st['revision'] + 1, checkpoint_revision=c['revision'],
                  inventory={k: {p: v.get(p) for p in ('pages', 'objects', 'done', 'observed_until')}
                             for k, v in r.get('scans', {}).items()},
                  throughput=r.get('throughput'), last_batch_slots=r.get('batch_slots'),
                  pool=r.get('adaptive', {}).get('slots'),
                  formal_run_id=r.get('formal_run_id'), last_run=self.info,
                  counters=counts, blockers=c['blockers'], next=c['next_actions'][0],
                  specification_status='R3_IMPLEMENTED', note='Copy integrity only. No RAW release.')
        st['execution_repository']['auth_runtime_verified_for_this_migration'] = bool(r.get('probe'))
        self.update(self.sfile, encode(st))
        text = (f"\n<!-- R3-LIVE -->\n## R3 執行狀態 · {now()}\n\n"
                f"**{status}** · [Run {self.info['run_id']}](https://github.com/{REPO}/actions/runs/{self.info['run_id']})"
                f" · attempt {self.info['attempt']} · `{self.info['sha']}`\n\n"
                f"固定分母 {total if total is not None else '尚未完成盤點'}。僅核對搬運完整性，未放行 RAW。\n\n"
                f"最新斷點見 checkpoint.json。歷次收據及調速紀錄見 R3_Evidence。\n\n"
                f"```json\n{json.dumps(dict(counts=counts,throughput=st['throughput'],pool=st['pool'],blockers=c['blockers'],next=st['next']),ensure_ascii=False,indent=2)}\n```\n")
        self.update(self.result, self.orig + text.encode())
        print('R3', status, 'revision', c['revision'], 'verified', verified, 'total', total, flush=True)
