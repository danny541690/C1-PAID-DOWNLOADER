"""Archive capacity evidence, isolated from the live migration publisher.

Source and destination originals are read-only. Only this auditor's pre-created,
private task subfolder may receive evidence. No archive member is extracted or
executed. Expanded sizes are one archive level, not recursively expanded bytes
and not a statement that market records are valid or historically complete.
"""

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import os
import posixpath
import re
import stat
import threading
import time
import zipfile
import zlib
from uuid import uuid4

from drive import Drive, DriveError, FOLDER, KNOWN
from journal import Hold, child, encode, locate, now, require, sha

SCHEMA = "capacity_audit_v1"
AUDIT_FOLDER = "Capacity_Audit_20261213"
CONFIG_NAME = "capacity_audit_config.json"
CHECKPOINT_NAME = "audit_checkpoint.json"
MAX_EXPANDED = 1_073_741_824
MAX_MEMBERS = 200_000
CHUNK = 1024 * 1024
SUCCESS = {"VERIFIED_GZIP_STREAM", "VERIFIED_ZIP_STREAM",
           "INHERITED_GZIP_LENGTH", "INHERITED_ZIP_LENGTH"}
CONTROL = re.compile(r"(^|[^a-z0-9])(readme|manifest|metadata|receipt|ledger|"
                     r"checkpoint|audit|provenance|quality|lineage|log)([^a-z0-9]|$)")
TEST = re.compile(r"(^|[^a-z0-9])(test|pilot|canary|sample|synthetic|fixture)([^a-z0-9]|$)")
SAFE_HOLD_CODES = frozenset('''unsupported_archive_kind invalid_evidence_reference evidence_hash
source_snapshot_incomplete source_snapshot_pin source_scope_not_accepted approved_scope_mismatch
source_duplicate source_integrity_fields known_size_id known_size_binding known_size_invalid
known_zip_scope summary_source_duplicate summary_unknown_id summary_binding summary_expanded_size
audit_checkpoint_ambiguous audit_identity_changed audit_checkpoint_parent audit_single_publisher
audit_write_unknown audit_evidence_readback audit_checkpoint_changed audit_checkpoint_write_unknown
audit_resume_duplicate audit_folder_private audit_config_scope known_size_duplicate
audit_resume_known_overlap audit_duplicate_result ambiguous_child child_missing_or_ambiguous
child_moved task_pagination task_not_visible scope scope_pin state_scope hierarchy private_owner
source_access spec_changed pilot_history'''.split())


class AuditLimit(Exception):
    pass


def archive_kind(row):
    name = row['name'].lower()
    if name.endswith('.zip'):
        return 'zip'
    if name.endswith(('.gz', '.gzip')):
        return 'gzip'
    return 'plain'


def unsafe_member(name):
    normalized = name.replace('\\', '/')
    return (normalized.startswith('/') or bool(re.match(r'^[A-Za-z]:', normalized))
            or '\x00' in normalized or '..' in normalized.split('/'))


def stream_size(stream, budget, digest=None):
    total = 0
    while True:
        piece = stream.read(min(CHUNK, budget - total + 1))
        if not piece:
            return total
        total += len(piece)
        if total > budget:
            raise AuditLimit('expanded_byte_limit')
        if digest is not None:
            digest.update(piece)


def inspect_bytes(row, packed, max_expanded=MAX_EXPANDED):
    """Hash-bound evidence. CRC/decompression checks never extract paths."""
    record = {'file_id': row['id'], 'path': row['path'], 'lane': row['lane'],
              'kind': archive_kind(row), 'stored_bytes': int(row['size']),
              'stored_sha256': row['sha256Checksum'],
              'expanded_scope': 'one_archive_level', 'market_quality': 'UNKNOWN'}
    if len(packed) != record['stored_bytes'] or sha(packed) != record['stored_sha256']:
        return dict(record, state='ERROR_STORED_SIZE_OR_SHA', expanded_bytes=None)
    record['stored_content_verified'] = True
    try:
        if record['kind'] == 'gzip':
            digest = hashlib.sha256()
            with gzip.GzipFile(fileobj=io.BytesIO(packed), mode='rb') as stream:
                expanded = stream_size(stream, max_expanded, digest)
            return dict(record, state='VERIFIED_GZIP_STREAM', expanded_bytes=expanded,
                        expanded_sha256=digest.hexdigest(), crc_verified=True,
                        length_evidence='FRESH_STREAM_DECOMPRESSION')
        require(record['kind'] == 'zip', 'unsupported_archive_kind')
        with zipfile.ZipFile(io.BytesIO(packed)) as archive:
            members = archive.infolist()
            if len(members) > MAX_MEMBERS:
                raise AuditLimit('member_count_limit')
            file_members = [m for m in members if not m.is_dir()]
            declared = sum(m.file_size for m in file_members)
            record.update(member_count=len(file_members), declared_expanded_bytes=declared,
                          nested_archive_members=sum(m.filename.lower().endswith(
                              ('.zip', '.gz', '.gzip', '.rar', '.7z')) for m in file_members),
                          unsafe_member_paths=sum(unsafe_member(m.filename) for m in members),
                          symlink_members=sum(stat.S_ISLNK(m.external_attr >> 16)
                                              for m in file_members))
            if declared > max_expanded:
                raise AuditLimit('expanded_byte_limit')
            if any(m.flag_bits & 1 for m in file_members):
                return dict(record, state='ERROR_ENCRYPTED_ZIP', expanded_bytes=None)
            expanded = 0
            types = Counter()
            groups = defaultdict(lambda: {'members': 0, 'bytes': 0})
            member_evidence = []
            names = Counter(m.filename for m in file_members)
            record['duplicate_member_names'] = sum(n - 1 for n in names.values() if n > 1)
            for member in file_members:
                member_digest = hashlib.sha256()
                with archive.open(member, 'r') as stream:
                    actual = stream_size(stream, max_expanded - expanded, member_digest)
                if actual != member.file_size:
                    return dict(record, state='ERROR_ZIP_MEMBER_SIZE', expanded_bytes=None)
                expanded += actual
                low = member.filename.lower()
                group = 'test_named' if TEST.search(low) else (
                    'control_named' if CONTROL.search(low) else 'unclassified_data_candidate')
                groups[group]['members'] += 1
                groups[group]['bytes'] += actual
                types[posixpath.splitext(low)[1] or '[no_extension]'] += 1
                member_evidence.append({'name': member.filename, 'bytes': actual,
                                        'sha256': member_digest.hexdigest(), 'name_group': group})
            return dict(record, state='VERIFIED_ZIP_STREAM', expanded_bytes=expanded,
                        crc_verified=True, member_extensions=dict(types),
                        member_name_groups=dict(groups), members=member_evidence,
                        length_evidence='FRESH_STREAM_DECOMPRESSION')
    except AuditLimit as exc:
        return dict(record, state='LIMIT_' + str(exc).upper(), expanded_bytes=None)
    except (zipfile.BadZipFile, gzip.BadGzipFile, EOFError, OSError, RuntimeError,
            ValueError, NotImplementedError, zlib.error):
        # Provider/member details must never reach public logs.
        return dict(record, state='ERROR_ARCHIVE_STREAM', expanded_bytes=None)


def load_ref(d, ref):
    require(isinstance(ref, dict) and set(('id', 'sha256', 'bytes')) <= set(ref),
            'invalid_evidence_reference')
    raw = d.read(ref['id'])
    require(len(raw) == ref['bytes'] and sha(raw) == ref['sha256'], 'evidence_hash')
    return raw


def originals(cp, rows):
    scan = cp['r3']['scans']['source']
    require(scan['done'] and len(rows) == scan['objects'], 'source_snapshot_incomplete')
    require(cp['source_snapshot_manifest']['immutable'] and
            cp['source_snapshot_manifest']['sha256'] == sha(encode(scan['parts'])),
            'source_snapshot_pin')
    require(not cp['r3']['scope']['duplicate_or_unsafe'] and
            not cp['r3']['scope'].get('unknown_extensions'), 'source_scope_not_accepted')
    # This project already approved .raw through hash/receipt eligibility. The
    # frozen scan predates that binding; exact final count and bytes are required.
    selected = [r for r in rows if r['category'] == 'original' or
                (r['category'] == 'unknown' and r['path'].endswith('.raw'))]
    require(len(selected) == cp['total_eligible_original_files'] and
            sum(int(r['size']) for r in selected) == cp['r3']['scope']['bytes'] and
            dict(Counter(r['lane'] for r in selected)) == cp['r3']['scope']['lanes'],
            'approved_scope_mismatch')
    require(len({r['id'] for r in selected}) == len(selected) and
            len({r['path'] for r in selected}) == len(selected), 'source_duplicate')
    require(all(r.get('sha256Checksum') and int(r['size']) >= 0 and
                not r.get('unsafe_path') for r in selected), 'source_integrity_fields')
    return selected


def inherit_lengths(raw_jsonl_gzip, index, kind):
    inherited = {}
    with gzip.GzipFile(fileobj=io.BytesIO(raw_jsonl_gzip)) as stream:
        for line in stream:
            evidence = json.loads(line)
            fid = evidence['file_id']
            require(fid in index and fid not in inherited, 'known_size_id')
            row = index[fid]
            require(archive_kind(row) == kind and int(row['size']) == evidence['bytes']
                    and row['sha256Checksum'] == evidence['packed_sha'], 'known_size_binding')
            count = evidence['raw_bytes'] if kind == 'gzip' else evidence['expanded_bytes']
            require(isinstance(count, int) and not isinstance(count, bool) and count >= 0,
                    'known_size_invalid')
            if kind == 'zip':
                require(evidence.get('expanded_scope') == 'one_archive_level',
                        'known_zip_scope')
            inherited[fid] = {'file_id': fid, 'path': row['path'], 'lane': row['lane'],
                              'kind': kind, 'stored_bytes': int(row['size']),
                              'stored_sha256': row['sha256Checksum'],
                              'expanded_bytes': count, 'expanded_scope': 'one_archive_level',
                              'state': 'INHERITED_' + kind.upper() + '_LENGTH',
                              'length_evidence': evidence.get('raw_size_evidence',
                                  evidence.get('size_evidence', 'HISTORICAL_RECEIPT')),
                              'fresh_content_check': False, 'market_quality': 'UNKNOWN'}
            for key in ('member_count', 'nested_archive_members', 'crc_verified', 'raw_sha'):
                if key in evidence:
                    inherited[fid][key] = evidence[key]
    return inherited


def summarize(rows, records):
    """One original file ID contributes once; errors never count as zero bytes."""
    index = {r['id']: r for r in rows}
    require(len(index) == len(rows), 'summary_source_duplicate')
    require(set(records) <= set(index), 'summary_unknown_id')
    by_lane = defaultdict(lambda: dict(files=0, stored_bytes=0, plain_files=0,
        plain_bytes=0, archives=0, expanded_archive_bytes_known=0,
        archives_length_known=0, archives_pending=0, archives_errors=0,
        nested_archive_members_known=0, zip_nested_status_unknown=0,
        fresh_stream_verified=0))
    states = Counter()
    for row in rows:
        lane = by_lane[row['lane']]
        lane['files'] += 1
        lane['stored_bytes'] += int(row['size'])
        if archive_kind(row) == 'plain':
            lane['plain_files'] += 1
            lane['plain_bytes'] += int(row['size'])
            continue
        lane['archives'] += 1
        record = records.get(row['id'])
        if record is None:
            lane['archives_pending'] += 1
            continue
        require(record['file_id'] == row['id'] and
                record['stored_sha256'] == row['sha256Checksum'] and
                record['stored_bytes'] == int(row['size']), 'summary_binding')
        states[record['state']] += 1
        if record['state'] in SUCCESS:
            require(isinstance(record.get('expanded_bytes'), int) and
                    record['expanded_bytes'] >= 0, 'summary_expanded_size')
            lane['expanded_archive_bytes_known'] += record['expanded_bytes']
            lane['archives_length_known'] += 1
            lane['nested_archive_members_known'] += record.get('nested_archive_members', 0)
            lane['zip_nested_status_unknown'] += (record['kind'] == 'zip' and
                                                  'nested_archive_members' not in record)
            lane['fresh_stream_verified'] += record['state'].startswith('VERIFIED_')
        else:
            lane['archives_errors'] += 1
    totals = {key: sum(x[key] for x in by_lane.values()) for key in next(iter(by_lane.values()), {})}
    totals['one_level_expanded_bytes_known'] = totals.get('plain_bytes', 0) + totals.get('expanded_archive_bytes_known', 0)
    totals['one_level_capacity_complete'] = not (totals.get('archives_pending', 0) or totals.get('archives_errors', 0))
    return {'schema': SCHEMA, 'by_lane': dict(by_lane), 'totals': totals,
            'archive_states': dict(states), 'market_quality': 'UNKNOWN',
            'expanded_scope': 'one_archive_level',
            'recursive_expanded_total': None,
            'plain_file_content_verification': 'METADATA_ONLY',
            'notes': ['Expanded sizes include all file members, including archive control files.',
                      'Nested archives are counted at their inner stored size, not recursively expanded.',
                      'Capacity and CRC evidence do not prove market coverage or value correctness.']}


def safe_error(exc):
    if isinstance(exc, Hold):
        code = str(exc)
        return {'kind': 'HOLD', 'reason': code if code in SAFE_HOLD_CODES else 'HOLD'}
    if isinstance(exc, DriveError):
        safe = KNOWN | {'transport', 'httpError', 'incompleteSearch', 'paginationLoop'}
        return {'kind': 'DRIVE_ERROR', 'code': exc.code,
                'reason': exc.reason if exc.reason in safe else 'UNRECOGNIZED'}
    return {'kind': type(exc).__name__}


class ArchiveWorker:
    """A hard account/quota failure blocks all not-yet-started source reads."""
    def __init__(self, drive):
        self.drive = drive
        self.blocked = threading.Event()
        self.lock = threading.Lock()
        self.first_failure = None

    def __call__(self, row):
        if self.blocked.is_set():
            return None
        try:
            return inspect_bytes(row, self.drive.read(row['id']))
        except DriveError as exc:
            failure = safe_error(exc)
            if exc.hard:
                with self.lock:
                    if self.first_failure is None:
                        self.first_failure = failure
                    self.blocked.set()
            return dict(file_id=row['id'], path=row['path'], lane=row['lane'],
                        kind=archive_kind(row), stored_bytes=int(row['size']),
                        stored_sha256=row['sha256Checksum'], expanded_bytes=None,
                        state='ERROR_SOURCE_READ', provider_code=exc.code,
                        provider_reason=failure['reason'], global_failure=exc.hard,
                        market_quality='UNKNOWN')


def adjust_rate(drive, metrics):
    if not any(metrics.get(key, 0) for key in ('errors', 'limited', 'retries')):
        drive.faster()
    with drive._gate:
        drive._rps = min(16.0, drive._rps)
        return drive._rps


def status_for(summary, *, blocked=False, deadline=False):
    if blocked:
        return 'BLOCKED_GLOBAL_ACCESS'
    totals = summary['totals']
    if totals['one_level_capacity_complete']:
        return 'COMPLETE'
    if not totals['archives_pending']:
        return 'PARTIAL_ERRORS'
    return 'PAUSED_DEADLINE' if deadline else 'AUDITING'


class Publisher:
    """Evidence writes are constrained to one pre-existing private audit folder."""
    def __init__(self, d, folder, config_sha, snapshot_sha):
        self.d, self.folder = d, folder
        self.thread = threading.get_ident()
        self.identity = dict(schema=SCHEMA, config_sha256=config_sha,
                             source_snapshot_sha256=snapshot_sha)
        found = d.children(folder, CHECKPOINT_NAME)
        require(len(found) <= 1, 'audit_checkpoint_ambiguous')
        self.meta = found[0] if found else None
        self.previous = d.read(self.meta['id']) if self.meta else None
        self.state = json.loads(self.previous) if self.previous else dict(self.identity, parts=[], revision=0)
        require(all(self.state.get(k) == v for k, v in self.identity.items()), 'audit_identity_changed')
        require(not self.meta or self.meta['parents'] == [folder], 'audit_checkpoint_parent')

    def _create(self, name, data, mime):
        require(threading.get_ident() == self.thread, 'audit_single_publisher')
        try:
            item = self.d.create(self.folder, name, data, mime)
        except DriveError as exc:
            if not exc.transient:
                raise
            found = self.d.children(self.folder, name)
            require(len(found) == 1, 'audit_write_unknown')
            item = found[0]
        require(item.get('parents') == [self.folder] and item.get('ownedByMe')
                and not item.get('shared') and self.d.read(item['id']) == data,
                'audit_evidence_readback')
        return item

    def chunk(self, records):
        if not records:
            return
        data = gzip.compress(encode(records), compresslevel=3, mtime=0)
        name = 'archive-capacity-' + uuid4().hex + '.json.gz'
        item = self._create(name, data, 'application/gzip')
        self.state['parts'].append({'id': item['id'], 'bytes': len(data), 'sha256': sha(data)})

    def save(self, summary, status):
        require(threading.get_ident() == self.thread, 'audit_single_publisher')
        self.state.update(status=status, summary=summary, updated_utc=now(),
                          revision=self.state['revision'] + 1,
                          run_id=os.environ.get('GITHUB_RUN_ID'),
                          code_sha=os.environ.get('GITHUB_SHA'))
        data = encode(self.state)
        if self.meta:
            live = self.d.get(self.meta['id'])
            require(live['parents'] == [self.folder] and live.get('ownedByMe')
                    and not live.get('shared') and not live.get('trashed')
                    and self.d.read(self.meta['id']) == self.previous, 'audit_checkpoint_changed')
            try:
                self.d.update(self.meta['id'], data)
            except DriveError as exc:
                if not exc.transient:
                    raise
            require(self.d.read(self.meta['id']) == data, 'audit_checkpoint_write_unknown')
        else:
            self.meta = self._create(CHECKPOINT_NAME, data, 'application/json')
        self.previous = data

    def resume(self):
        result = {}
        for ref in self.state['parts']:
            for record in json.loads(gzip.decompress(load_ref(self.d, ref))):
                fid = record['file_id']
                require(fid not in result, 'audit_resume_duplicate')
                result[fid] = record
        return result


def main():
    d = Drive()
    # This independent reader deliberately remains below the production pool's
    # request rate. Existing Drive retry/backoff applies; no quota bypass.
    d._rps = 6.0
    started = time.monotonic()
    cp = locate(d)[0]
    folder = child(d, cp['task_folder_id'], AUDIT_FOLDER)
    require(folder['mimeType'] == FOLDER and folder.get('ownedByMe')
            and not folder.get('shared') and not folder.get('trashed'), 'audit_folder_private')
    config_meta = child(d, folder['id'], CONFIG_NAME)
    raw_config = d.read(config_meta['id'])
    config = json.loads(raw_config)
    require(config['schema'] == SCHEMA and config['source_snapshot_sha256'] ==
            cp['source_snapshot_manifest']['sha256'], 'audit_config_scope')
    with ThreadPoolExecutor(max_workers=4) as pool:
        all_rows = []
        for data in pool.map(lambda ref: load_ref(d, ref), cp['r3']['scans']['source']['parts']):
            all_rows.extend(json.loads(gzip.decompress(data)))
    rows = originals(cp, all_rows)
    index = {r['id']: r for r in rows}
    known = {}
    for kind in ('gzip', 'zip'):
        if config.get('known_' + kind):
            additions = inherit_lengths(load_ref(d, config['known_' + kind]), index, kind)
            require(not set(known).intersection(additions), 'known_size_duplicate')
            known.update(additions)
    pub = Publisher(d, folder['id'], sha(raw_config), config['source_snapshot_sha256'])
    fresh = pub.resume()
    require(not set(fresh).intersection(known), 'audit_resume_known_overlap')
    records = dict(known)
    records.update(fresh)
    pending = [r for r in rows if archive_kind(r) != 'plain' and r['id'] not in records]
    summary = summarize(rows, records)
    pub.save(summary, status_for(summary))
    print('archive audit', summary['totals'], flush=True)
    worker = ArchiveWorker(d)
    d.metrics()  # Separate bootstrap reads from the first measured archive batch.
    with ThreadPoolExecutor(max_workers=8) as pool:
        for offset in range(0, len(pending), 200):
            if time.monotonic() - started > 300 * 60:
                break
            batch_start = time.monotonic()
            batch = [r for r in pool.map(worker, pending[offset:offset + 200]) if r is not None]
            batch_seconds = time.monotonic() - batch_start
            metrics = d.metrics()
            next_rps = adjust_rate(d, metrics) if not worker.blocked.is_set() else d._rps
            for record in batch:
                require(record['file_id'] not in records, 'audit_duplicate_result')
                records[record['file_id']] = record
            pub.chunk(batch)
            summary = summarize(rows, records)
            pub.state.setdefault('batches', []).append({
                'updated_utc': now(), 'seconds': batch_seconds, 'processed': len(batch),
                'metrics': metrics, 'next_rps': next_rps,
                'elapsed_run_seconds': time.monotonic() - started})
            if worker.first_failure:
                pub.state['global_failure'] = worker.first_failure
            status = status_for(summary, blocked=worker.blocked.is_set())
            pub.save(summary, status)
            print('archive audit', summary['totals'], flush=True)
            if worker.blocked.is_set():
                break
    summary = summarize(rows, records)
    status = status_for(summary, blocked=worker.blocked.is_set(), deadline=True)
    pub.save(summary, status)
    print('archive audit status', status, summary['totals'], flush=True)
    return 0 if status == 'COMPLETE' else 2


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as exc:
        # Full diagnostic paths and server response bodies are intentionally not
        # printed to this public repository's Actions log.
        print('Archive audit stopped; no production state was changed.', safe_error(exc), flush=True)
        raise SystemExit(2)
