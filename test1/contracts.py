"""Offline, read-only Test1 file probe. No claim of source identity or completeness.

The path nominates a provider. A content observation never supplies the official
expected population, publication date, unit contract or PIT admission. A parser
failure affects this object only. No network, file writes or credential access.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import re
import stat
import zipfile
import zlib

if not __package__:
    import sys
    from pathlib import Path
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from bronze_auto import coverage, history, sources

MAX_RAW = 64 * 1024**2
MAX_PAYLOAD = 24 * 1024**2
MAX_MEMBERS = 128
MAX_RATIO = 200
GZIP = b'\x1f\x8b'
ZIP = b'PK'
RULE = 'TEST1_NATIVE_OBSERVATION_1'


def _check(condition, reason):
    if not condition:
        raise ValueError(reason)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _provider(path):
    labels = {p.lower().replace('_', ''): p for p in sources.PROVIDERS}
    labels['xqmanual'] = 'XQ_Manual'
    matches = {labels[p] for name in path[:-1]
               if (p := re.sub(r'[-_ ]', '', name.lower())) in labels}
    _check(len(matches) == 1, 'SOURCE_PATH_UNRESOLVED')
    return matches.pop()


def _unpack(raw, out):
    """One layer only, no extraction. Check all members, parse only unambiguous data."""
    limit = min(MAX_PAYLOAD, MAX_RATIO * len(raw))
    if raw.startswith(GZIP):
        out['format'] = 'gzip'
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            payload = stream.read(limit + 1)
        _check(len(payload) <= limit, 'ARCHIVE_LIMIT')
    elif raw.startswith(ZIP):
        out['format'] = 'zip'
        # Reject huge central directories before ZipFile allocates per-entry objects.
        _check(raw.count(b'PK\x01\x02') <= MAX_MEMBERS, 'MEMBER_LIMIT')
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            infos = z.infolist()
            _check(0 < len(infos) <= MAX_MEMBERS, 'MEMBER_LIMIT')
            _check(sum(i.file_size for i in infos) <= limit, 'ARCHIVE_LIMIT')
            members, seen = [], set()
            for i in infos:
                name = i.orig_filename
                _check(name == i.filename and '\\' not in name and ':' not in name
                       and not set(name.rstrip('/').split('/')) & {'', '.', '..'}
                       and name.casefold() not in seen
                       and not stat.S_ISLNK(i.external_attr >> 16), 'UNSAFE_OR_DUPLICATE_MEMBER')
                seen.add(name.casefold())
                _check(not i.flag_bits & 1 and i.compress_type in
                       (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED), 'MEMBER_ENCODING')
                if i.is_dir():
                    _check(i.file_size == 0, 'DIRECTORY_HAS_PAYLOAD')
                    continue
                _check(0 < i.file_size <= i.compress_size * MAX_RATIO, 'MEMBER_LIMIT')
                with z.open(i) as f:
                    body = f.read(i.file_size + 1)
                _check(len(body) == i.file_size, 'MEMBER_LENGTH')
                members.append(_sha(body))
                payload = body
            out['member_hashes'] = members
            _check(len(members) == 1, 'ARCHIVE_MEMBER_CONTRACT_REQUIRED')
    else:
        out['format'] = 'plain'
        payload = raw
    _check(0 < len(payload) <= MAX_PAYLOAD, 'PAYLOAD_SIZE')
    _check(not payload.startswith((GZIP, ZIP)), 'NESTED_CONTAINER_REVIEW')
    return payload


def _market(provider, obj):
    tables = obj.get('tables', [obj])
    _check(isinstance(tables, list), 'TABLES_FORMAT')
    matches = []
    for t in tables:
        if not isinstance(t, dict) or not t.get('data'):
            continue
        fields = [sources._clean(v) for v in t.get('fields', [])]
        if not any(re.search('代號|代碼', f) for f in fields):
            continue
        if (any(f in ('收盤價', '收盤', '收市價') for f in fields)
                and any('成交股數' in f for f in fields)):
            matches.append('prices_indices' if provider == 'TWSE' else 'prices')
        else:
            signature = ' '.join(fields) + ' ' + str(t.get('title', ''))
            matches.extend(k for k, cue in sources.MARKET_CUES.items()
                           if k not in ('prices', 'prices_indices', 'indices')
                           and re.search(cue, signature))
    _check(len(matches) == 1, 'MARKET_CONTRACT_UNRESOLVED')
    return matches[0]


def _task(provider, payload, out):
    day = None
    entity = 'all'
    unit = 'native'
    if provider == 'MOPS':
        from bronze_daily.revenue import text
        match = re.match(r'(上市公司|上櫃公司)(\d{2,3})年(\d{1,2})月份\(累計與當月\)營業收入統計表',
                         text(sources._decode(payload)[0]))
        _check(match, 'MOPS_CONTRACT_REQUIRED')
        key = 'sii' if match[1] == '上市公司' else 'otc'
        day = f'{int(match[2]) + 1911:04}-{int(match[3]):02}'
        _check(history._period(day), 'MOPS_PERIOD')
        unit = 'TWD_1000'
    else:
        if provider == 'XQ_Manual':
            raise ValueError('XQ_PAIR_REQUIRED')
        if provider == 'NDC':
            raise ValueError('NDC_BUNDLE_CONTRACT_REQUIRED')
        dates = history._probe_dates(payload, provider)['actual_periods']
        _check(all(re.fullmatch(r'\d{4}-\d{2}-\d{2}', d) for d in dates),
               'NATIVE_DAY_REQUIRED')
        out['dates'] = dates
        day = max(dates)
        if provider == 'TAIFEX':
            fields = next(csv.reader(io.StringIO(sources._decode(payload)[0])))
            key = 'opt' if any(f.strip() in ('履約價', 'StrikePrice') for f in fields) else 'fut'
        elif provider == 'TDCC':
            key = 'distribution'
        else:
            obj = sources._json(payload)
            if provider.startswith('FinMind_'):
                # Date/price columns alone cannot distinguish adjusted from raw.
                key = obj.get('dataset')
                _check(isinstance(key, str) and re.fullmatch('[A-Za-z][A-Za-z0-9_]{0,90}', key),
                       'VENDOR_DATASET_UNPROVEN')
                from bronze_daily.catalog import FM
                _check(key in FM, 'VENDOR_CONTRACT_REQUIRED')
                if provider == 'FinMind_Free':
                    ids = {r.get('stock_id') for r in obj['data']}
                    _check(len(ids) == 1 and all(ids), 'FREE_ENTITY_UNPROVEN')
                    entity = str(ids.pop())
            else:
                key = _market(provider, obj)
    return dict(provider=provider, dataset=key, api_mode='OBSERVED',
                market=provider, session='UNPROVEN', unit=unit, schema=RULE,
                frequency='MONTH' if provider == 'MOPS' else 'DAY',
                period=day, entity=entity, period_mode='CONTENT_OBSERVED')


def probe(meta: dict, raw: bytes) -> dict:
    """Return private evidence for the controller. Never authorize publication."""
    out = dict(rule=RULE, status='HOLD', issues=[], accepted=False, source_verified=False,
               provider=None, dataset=None, dates=[], rows=0, key_fields=[], sha256=None)
    try:
        _check(isinstance(raw, bytes) and 0 < len(raw) <= MAX_RAW, 'RAW_SIZE')
        out['sha256'] = _sha(raw)
        _check(isinstance(meta, dict) and meta.get('id') and meta.get('name'),
               'METADATA_REQUIRED')
        path = meta.get('path')
        _check(isinstance(path, list) and len(path) >= 2 and all(isinstance(p, str) and p for p in path)
               and path[-1] == meta['name'], 'PATH_BINDING')
        _check(str(meta.get('size')) == str(len(raw)), 'SIZE_MISMATCH')
        _check(out['sha256'] == meta.get('sha256Checksum'), 'SHA256_MISMATCH')
        out['provider'] = _provider(path)
        payload = _unpack(raw, out)
        out['payload_sha256'] = _sha(payload)
        task = _task(out['provider'], payload, out)
        result = sources.inspect_payload(task, payload)
        out['issues'] = [d['code'] for d in result['diagnostics'] if d.get('severity') != 'INFO']
        _check(result['status'] == 'PARSED', 'NATIVE_PARSE_FAILED')
        out.update(dataset=task['dataset'], dates=result['actual_periods'],
                   rows=result['row_count'], key_fields=result.get('raw_key_fields') or result['key_fields'])
        if result.get('raw_capture_tables'):
            out['other_tables'] = len(result['raw_capture_tables'])
        if result.get('coverage_contract'):
            records = coverage.parse_records(result['coverage_scope'], payload, result['coverage_contract'])
            _check(len(records) == out['rows'], 'NATIVE_KEY_COUNT_MISMATCH')
            out['key_content_digest'] = _sha(json.dumps(sorted(records.items()),
                                                          separators=(',', ':')).encode())
        else:
            out['issues'].append('INDEPENDENT_KEYS_UNPROVEN')
        if len(path) >= 4 and re.fullmatch(r'\d{4}', path[0]) and re.fullmatch(r'(?:\d{4}-)?\d{1,2}', path[2]):
            prefix = path[0] + '-' + path[2].split('-')[-1].zfill(2)
            if any(d[:7] != prefix for d in out['dates']):
                out['issues'].append('OBSERVED_PERIOD_OUTSIDE_FOLDER_REVIEW')
        out['status'] = 'REVIEW' if out['issues'] else 'STRUCTURE_ONLY'
    except (gzip.BadGzipFile, zipfile.BadZipFile, EOFError, zlib.error):
        out['issues'].append('INVALID_CONTAINER')
    except Exception as exc:
        out['issues'].append(sources._error_code(exc))
    return out
