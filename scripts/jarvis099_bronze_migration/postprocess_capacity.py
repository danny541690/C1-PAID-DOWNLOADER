"""Local postprocessing of immutable archive-capacity evidence.

No network access and no deletion. Byte identity is SHA256 plus byte length;
this is not stock-row, semantic, or PIT deduplication. Container bytes never
enter the expanded-content union alongside their own expanded members.
"""
import argparse
from collections import Counter, defaultdict
import csv
import gzip
import hashlib
import json
from pathlib import Path
import re

from capacity_audit import (SUCCESS, archive_kind, inherit_lengths, originals,
                            sha, summarize)


def need(condition, code):
    if not condition:
        raise ValueError(code)


def exact_key(digest, size):
    need(isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest), 'invalid_sha256')
    need(isinstance(size, int) and not isinstance(size, bool) and size >= 0, 'invalid_byte_count')
    return digest, size


def file_sha(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def dump_json(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding='utf-8')


def write_jsonl_gzip(path, records):
    with gzip.open(path, 'wt', encoding='utf-8') as stream:
        for record in records:
            stream.write(json.dumps(record, ensure_ascii=False, separators=(',', ':')) + '\n')


def load_parts(directory, checkpoint, allow_partial=False):
    """Match downloaded filenames by content hash, never infer part ordering."""
    needed = {ref['sha256']: ref for ref in checkpoint['parts']}
    need(len(needed) == len(checkpoint['parts']), 'duplicate_part_hash')
    found = {}
    for path in directory.iterdir():
        if path.is_file() and path.name.endswith('.gz'):
            digest = file_sha(path)
            if digest in needed:
                need(path.stat().st_size == needed[digest]['bytes'], 'part_byte_mismatch')
                found.setdefault(digest, path)
    missing = [ref for digest, ref in needed.items() if digest not in found]
    need(allow_partial or not missing, 'required_audit_parts_not_downloaded')
    records = {}
    for ref in checkpoint['parts']:
        path = found.get(ref['sha256'])
        if path is None:
            continue
        data = json.loads(gzip.decompress(path.read_bytes()))
        need(isinstance(data, list), 'part_records_not_list')
        for record in data:
            fid = record['file_id']
            need(fid not in records, 'duplicate_audit_file_id')
            records[fid] = record
    return records, missing


def group_stats(groups):
    occurrences = sum(len(refs) for refs in groups.values())
    gross = sum(size * len(refs) for (_, size), refs in groups.items())
    unique = sum(size for (_, size) in groups)
    repeated = [refs for refs in groups.values() if len(refs) > 1]
    return {'occurrences': occurrences, 'gross_bytes': gross,
            'unique_sha_size_keys': len(groups), 'unique_bytes': unique,
            'duplicate_groups': len(repeated),
            'extra_occurrences': occurrences - len(groups),
            'byte_identical_redundancy_bytes': gross - unique,
            'cross_lane_groups': sum(len({r['lane'] for r in refs}) > 1 for refs in repeated)}


def duplicate_records(groups):
    for (digest, size), refs in sorted(groups.items()):
        if len(refs) > 1:
            yield {'sha256': digest, 'bytes': size, 'occurrences': len(refs),
                   'extra_occurrences': len(refs) - 1,
                   'redundant_bytes': size * (len(refs) - 1), 'references': refs}


def source_ref(row, kind):
    return {'kind': kind, 'source_file_id': row['id'], 'source_path': row['path'],
            'lane': row['lane']}


def analyze(rows, records, legacy_archives, *, artifact_parts_missing=0,
            publisher_complete=True):
    """Compute capacities, storage identity and one-level payload identity."""
    capacity = summarize(rows, records)
    current = {r['id']: r for r in rows}
    physical = defaultdict(list)
    zip_members = defaultdict(list)
    payloads = defaultdict(list)
    by_lane_physical = defaultdict(lambda: defaultdict(list))
    by_lane_payload = defaultdict(lambda: defaultdict(list))
    payload_gaps = []
    member_lists_missing = []
    expected_payload_bytes = 0

    def add_payload(key, ref):
        payloads[key].append(ref)
        by_lane_payload[ref['lane']][key].append(ref)

    for row in rows:
        kind = archive_kind(row)
        key = exact_key(row['sha256Checksum'], int(row['size']))
        reference = source_ref(row, 'CURRENT_STORED_' + kind.upper() + '_FILE')
        physical[key].append(reference)
        by_lane_physical[row['lane']][key].append(reference)
        if kind == 'plain':
            payload_ref = source_ref(row, 'CURRENT_PLAIN_FILE')
            payload_ref.update(hash_evidence='DRIVE_SOURCE_SNAPSHOT_SHA256',
                               name_group='source_original')
            add_payload(key, payload_ref)
            expected_payload_bytes += key[1]
            continue
        record = records.get(row['id'])
        if record is None or record['state'] not in SUCCESS:
            payload_gaps.append({'file_id': row['id'], 'path': row['path'], 'kind': kind,
                                 'reason': 'CAPACITY_PENDING_OR_ERROR', 'known_bytes': None})
            continue
        expanded = record['expanded_bytes']
        expected_payload_bytes += expanded
        if kind == 'gzip':
            digest = record.get('expanded_sha256') or record.get('raw_sha')
            if not digest:
                payload_gaps.append({'file_id': row['id'], 'path': row['path'], 'kind': kind,
                                     'reason': 'EXPANDED_HASH_MISSING', 'known_bytes': expanded})
                continue
            key = exact_key(digest, expanded)
            reference = source_ref(row, 'CURRENT_GZIP_EXPANDED_PAYLOAD')
            reference.update(hash_evidence=record.get('length_evidence'),
                             fresh_stream_verified=record['state'] == 'VERIFIED_GZIP_STREAM',
                             name_group='source_original_payload')
            add_payload(key, reference)
            continue
        members = record.get('members')
        if not isinstance(members, list):
            member_lists_missing.append(row['id'])
            payload_gaps.append({'file_id': row['id'], 'path': row['path'], 'kind': kind,
                                 'reason': 'ZIP_MEMBER_HASH_LIST_MISSING', 'known_bytes': expanded})
            continue
        need(sum(m['bytes'] for m in members) == expanded, 'zip_members_expanded_sum_mismatch')
        need(len(members) == record.get('member_count', len(members)), 'zip_member_count_mismatch')
        for ordinal, member in enumerate(members):
            key = exact_key(member['sha256'], member['bytes'])
            reference = source_ref(row, 'CURRENT_ZIP_MEMBER')
            reference.update(member_name=member['name'], member_ordinal=ordinal,
                             name_group=member.get('name_group', 'UNKNOWN'),
                             hash_evidence=record.get('length_evidence'),
                             fresh_stream_verified=record['state'] == 'VERIFIED_ZIP_STREAM')
            zip_members[key].append(reference)
            add_payload(key, reference)

    need(expected_payload_bytes == capacity['totals']['one_level_expanded_bytes_known'],
         'payload_gross_capacity_mismatch')
    physical_stats = group_stats(physical)
    zip_stats = group_stats(zip_members)
    zip_stats.update(
        duplicate_groups_across_containers=sum(len({r['source_file_id'] for r in refs}) > 1
                                               for refs in zip_members.values()),
        extra_occurrences_within_container=sum(
            sum(n - 1 for n in Counter(r['source_file_id'] for r in refs).values())
            for refs in zip_members.values()))
    union_stats = group_stats(payloads)
    union_stats.update(
        matched_representation_groups=sum(len({r['kind'] for r in refs}) > 1
                                          for refs in payloads.values()),
        gross_bytes_without_payload_hash=max(0, expected_payload_bytes - union_stats['gross_bytes']),
        payload_identity_evidence_complete=(not payload_gaps and not artifact_parts_missing))
    needs = capacity['totals']['archives_pending'] + capacity['totals']['archives_errors']
    crc_evidence_errors = sum(
        record.get('crc_verified') is False or
        (record['state'] in ('VERIFIED_GZIP_STREAM', 'VERIFIED_ZIP_STREAM') and
         record.get('crc_verified') is not True)
        for record in records.values())
    # A published COMPLETE is additional evidence, never a substitute for counts.
    full_capacity = (not needs and not crc_evidence_errors and not artifact_parts_missing and publisher_complete
                     and capacity['totals']['one_level_capacity_complete'])
    union_stats['full_one_level_union_complete'] = full_capacity and not payload_gaps

    # Use direct stored files separately from expanded payloads. The old archive
    # outer file is not included in the one-level union or added to current data.
    comparisons = []
    archive_comparisons = []
    for old in legacy_archives:
        outer_key = exact_key(old['sha256'], old['stored_bytes'])
        legacy_members = old['members']
        need(sum(m['bytes'] for m in legacy_members) == old['expanded_bytes'],
             'legacy_archive_member_size_mismatch')
        archive_comparisons.append({'legacy_file_id': old['file_id'], 'legacy_path': old['path'],
            'stored_bytes': old['stored_bytes'], 'expanded_bytes': old['expanded_bytes'],
            'legacy_crc_verified': old.get('crc_verified') is True,
            'current_outer_file_matches': physical.get(outer_key, [])})
        for ordinal, member in enumerate(legacy_members):
            key = exact_key(member['sha256'], member['bytes'])
            matches = []
            # A plain-file match appears in both indexes. Deduplicate its identity.
            seen_refs = set()
            for ref in physical.get(key, []) + payloads.get(key, []):
                identity = (ref['source_file_id'], ref.get('member_ordinal'),
                            'plain' if ref['kind'] in ('CURRENT_STORED_PLAIN_FILE', 'CURRENT_PLAIN_FILE') else ref['kind'])
                if identity not in seen_refs:
                    seen_refs.add(identity)
                    matches.append(ref)
            state = ('EXACT_BYTES_FOUND' if matches else
                     'NO_EXACT_MATCH_AT_AUDITED_ONE_LEVEL' if union_stats['full_one_level_union_complete']
                     else 'NOT_FOUND_IN_AUDITED_EVIDENCE_YET')
            comparisons.append({'legacy_archive_file_id': old['file_id'],
                'legacy_archive_path': old['path'], 'legacy_member_ordinal': ordinal,
                'member_name': member['name'], 'bytes': member['bytes'], 'sha256': member['sha256'],
                'legacy_crc_verified': old.get('crc_verified') is True,
                'status': state, 'matches': matches,
                'semantic_equivalence_tested': False})
    tdcc_counts = Counter(r['status'] for r in comparisons)
    tdcc = {'legacy_archives': len(legacy_archives), 'legacy_members': len(comparisons),
            'legacy_gross_member_bytes': sum(r['bytes'] for r in comparisons),
            'legacy_unique_member_bytes': sum(size for digest, size in
                {exact_key(r['sha256'], r['bytes']) for r in comparisons}),
            'status_counts': dict(tdcc_counts),
            'matched_member_bytes_gross': sum(r['bytes'] for r in comparisons if r['matches']),
            'unmatched_member_bytes_gross': sum(r['bytes'] for r in comparisons if not r['matches']),
            'complete_for_one_level_exact_match': union_stats['full_one_level_union_complete'],
            'notes': ['No exact byte match does not establish semantic absence.',
                      'Legacy archive/member bytes are not added to the current 0.98 capacity.',
                      'Nested compressed content has not been recursively searched.']}
    per_lane = {}
    for lane, values in capacity['by_lane'].items():
        per_lane[lane] = dict(values,
            expanded_bytes_known=values['plain_bytes'] + values['expanded_archive_bytes_known'],
            physical_identity=group_stats(by_lane_physical[lane]),
            one_level_payload_identity=group_stats(by_lane_payload[lane]))
    summary = {'schema': 'capacity_postprocess_v1', 'capacity': capacity,
        'full_capacity_complete': full_capacity, 'artifact_parts_missing': artifact_parts_missing,
        'crc_evidence_errors': crc_evidence_errors,
        'publisher_complete': publisher_complete,
        'physical_file_identity': physical_stats, 'zip_member_identity': zip_stats,
        'byte_identical_payload_content_union_one_level': union_stats,
        'by_lane': per_lane, 'payload_hash_gaps': len(payload_gaps),
        'zip_member_hash_lists_missing': len(member_lists_missing), 'legacy_tdcc': tdcc,
        'limitations': ['Exact SHA256 plus size identity only; not stock-row or semantic deduplication.',
                       'No file was removed and control/test-named members remain included.',
                       'Physical stored-file identity and expanded-payload identity are separate metrics.',
                       'Expanded capacity and payload union are one archive level only.',
                       'Per-lane unique bytes can sum above global unique bytes when lanes share content.',
                       'Historical gzip raw SHA/length evidence is reused and labeled, not freshly re-read.',
                       'Market quality and year/date coverage are not established by these checks.']}
    return summary, {'physical': physical, 'zip_members': zip_members, 'payloads': payloads,
                     'payload_gaps': payload_gaps, 'tdcc_members': comparisons,
                     'tdcc_archives': archive_comparisons}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-inventory', type=Path, required=True)
    parser.add_argument('--known-gzip', type=Path, required=True)
    parser.add_argument('--known-zip', type=Path)
    parser.add_argument('--audit-parts-dir', type=Path, required=True)
    parser.add_argument('--audit-checkpoint', type=Path, required=True)
    parser.add_argument('--migration-checkpoint', type=Path)
    parser.add_argument('--audit-config', type=Path)
    parser.add_argument('--legacy-tdcc', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--allow-partial', action='store_true')
    args = parser.parse_args()
    all_rows = json.loads(args.source_inventory.read_text())
    checkpoint = json.loads(args.audit_checkpoint.read_text())
    if args.migration_checkpoint:
        cp = json.loads(args.migration_checkpoint.read_text())
        need(cp['source_snapshot_manifest']['sha256'] == checkpoint['source_snapshot_sha256'],
             'source_snapshot_hash_mismatch')
        rows = originals(cp, all_rows)
    else:
        rows = [r for r in all_rows if r['category'] == 'original' or
                (r['category'] == 'unknown' and r['path'].endswith('.raw'))]
    expected = checkpoint['summary']['totals']
    need(len(rows) == expected['files'] and sum(int(r['size']) for r in rows) == expected['stored_bytes'],
         'audit_source_scope_mismatch')
    index = {r['id']: r for r in rows}
    need(len(index) == len(rows), 'source_file_id_duplicate')
    if args.audit_config:
        config = json.loads(args.audit_config.read_text())
        need(file_sha(args.audit_config) == checkpoint['config_sha256'], 'audit_config_hash_mismatch')
        for kind in ('gzip', 'zip'):
            path = getattr(args, 'known_' + kind)
            if path:
                ref = config['known_' + kind]
                need(path.stat().st_size == ref['bytes'] and file_sha(path) == ref['sha256'],
                     'known_evidence_hash_mismatch')
    known = inherit_lengths(args.known_gzip.read_bytes(), index, 'gzip')
    if args.known_zip:
        known_zip = inherit_lengths(args.known_zip.read_bytes(), index, 'zip')
        need(not set(known).intersection(known_zip), 'known_evidence_duplicate')
        known.update(known_zip)
    fresh, missing = load_parts(args.audit_parts_dir, checkpoint, args.allow_partial)
    need(not set(fresh).intersection(known), 'fresh_and_known_overlap')
    records = dict(known)
    records.update(fresh)
    legacy = json.loads(args.legacy_tdcc.read_text())
    summary, detail = analyze(rows, records, legacy, artifact_parts_missing=len(missing),
                              publisher_complete=checkpoint['status'] == 'COMPLETE')
    if not missing:
        need(summary['capacity']['totals'] == checkpoint['summary']['totals'],
             'recomputed_summary_disagrees_with_publisher')
    summary['provenance'] = {'source_inventory_sha256': file_sha(args.source_inventory),
        'known_gzip_sha256': file_sha(args.known_gzip),
        'audit_checkpoint_sha256': file_sha(args.audit_checkpoint),
        'legacy_tdcc_inventory_sha256': file_sha(args.legacy_tdcc),
        'source_snapshot_sha256': checkpoint['source_snapshot_sha256'],
        'audit_code_sha': checkpoint.get('code_sha'), 'audit_run_id': checkpoint.get('run_id'),
        'audit_updated_utc': checkpoint.get('updated_utc'),
        'referenced_parts': len(checkpoint['parts']),
        'verified_downloaded_parts': len(checkpoint['parts']) - len(missing),
        'missing_part_refs': missing}
    args.out.mkdir(parents=True, exist_ok=True)
    dump_json(args.out / 'summary.json', summary)
    dump_json(args.out / 'tdcc_archive_member_matches.json', {
        'summary': summary['legacy_tdcc'], 'archives': detail['tdcc_archives'],
        'members': detail['tdcc_members']})
    dump_json(args.out / 'payload_hash_gaps.json', detail['payload_gaps'])
    for name, key in [('physical_file_duplicate_groups', 'physical'),
                      ('zip_member_duplicate_groups', 'zip_members'),
                      ('payload_duplicate_groups', 'payloads')]:
        write_jsonl_gzip(args.out / (name + '.jsonl.gz'), duplicate_records(detail[key]))
    with (args.out / 'capacity_by_source.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        fields = ['source', 'files', 'stored_bytes', 'expanded_bytes_known',
                  'archives_pending', 'archives_errors', 'fresh_stream_verified',
                  'nested_archive_members_known', 'physical_unique_bytes',
                  'physical_redundant_bytes', 'payload_gross_bytes_with_hash',
                  'payload_unique_bytes', 'payload_redundant_bytes']
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for lane, values in sorted(summary['by_lane'].items()):
            writer.writerow(dict(source=lane, **{k: values[k] for k in fields[1:8]},
                physical_unique_bytes=values['physical_identity']['unique_bytes'],
                physical_redundant_bytes=values['physical_identity']['byte_identical_redundancy_bytes'],
                payload_gross_bytes_with_hash=values['one_level_payload_identity']['gross_bytes'],
                payload_unique_bytes=values['one_level_payload_identity']['unique_bytes'],
                payload_redundant_bytes=values['one_level_payload_identity']['byte_identical_redundancy_bytes']))
    # Aggregates only; no private filenames or records in this convenience output.
    print(json.dumps({'full_capacity_complete': summary['full_capacity_complete'],
        'capacity': summary['capacity']['totals'],
        'payload_union': summary['byte_identical_payload_content_union_one_level'],
        'legacy_tdcc': summary['legacy_tdcc']}, ensure_ascii=False))
    return 0 if summary['full_capacity_complete'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
