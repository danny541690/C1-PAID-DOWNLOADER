"""Finalize eligibility once, against only the immutable preflight rows."""
from collections import Counter, defaultdict
import re

from journal import encode, now, require, sha

NATIVE = re.compile(r'^[0-9a-f]{64}_([0-9a-f]{64})[.]raw$', re.I)
RULE = 'R3.1-native-binary'
EVIDENCE = re.compile(r'^(.+[.]raw)[.]receipt_([0-9a-f]{64})[.]json$', re.I)


def qualify(rows):
    receipts = defaultdict(list)
    for row in rows:
        match = EVIDENCE.fullmatch(row['path'])
        if (match and row['category'] in ('control', 'sidecar')
                and match[2].lower() == row.get('sha256Checksum')):
            receipts[match[1]].append(row)
    selected = []
    for row in rows:
        if row['category'] != 'unknown' or row.get('unsafe_path'):
            continue
        match = NATIVE.fullmatch(row['name'])
        if (not match or match[1].lower() != row.get('sha256Checksum')
                or row.get('size') is None or row['mimeType'].startswith('application/vnd.google-apps.')
                or not re.match(r'^[0-9]{4}/[^/]+/', row['path'])):
            continue
        row['category'] = 'original'
        row['evidence'] = [{k: r.get(k) for k in ('id', 'sha256Checksum', 'size', 'version')}
                           for r in receipts[row['path']] if r['parents'] == row['parents']]
        selected.append(dict(id=row['id'], evidence=row['evidence']))
    return selected


def bind(j, rows):
    """Record the inspection classification separately from the first copy denominator."""
    c, r = j.cp, j.r
    selected = qualify(rows)
    marker = sha(encode([RULE, c['source_snapshot_manifest']['sha256'], selected]))
    if r.get('selection'):
        require(r['selection']['sha256'] == marker, 'eligibility_changed')
        return
    require(not (r.get('inflight') or r.get('batches') or r.get('sample') or
                 c.get('production_workflow_dispatched')), 'cannot_rebind_live_snapshot')
    originals = [v for v in rows if v['category'] == 'original']
    overview = dict(rule=RULE, sha256=marker, frozen_utc=now(), native_binaries=len(selected),
                    observed_total=c['total_eligible_original_files'], original_count=len(originals),
                    inspection_categories=r['scope']['categories'], parts=[])
    for i in range(0, len(selected), 2000):
        overview['parts'].append(j.blob('native-eligibility', selected[i:i+2000]))
    unknowns = Counter(x['name'].rpartition('.')[-1].lower() for x in rows if x['category'] == 'unknown')
    r['scope'].update(categories=dict(Counter(v['category'] for v in rows)),
                      lanes=dict(Counter(v['lane'] for v in originals)),
                      unknown_extensions=dict(unknowns.most_common(30)),
                      bytes=sum(int(v['size']) for v in originals))
    r['selection'] = overview
    c['total_eligible_original_files'] = len(originals)
    r['counts']['pending'] = len(originals) - r['counts']['verified']
    j.save('ELIGIBILITY_FROZEN')
