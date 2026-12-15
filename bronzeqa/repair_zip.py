"""Offline correction of one stale manifest byte count, never an upstream row.

Scope: one archived TWSE margin report and manifest.json, in a verified
Bronze catalogue. The returned ZIP is a separate derived copy. Any other
ambiguity leaves the source unchanged and emits a stable review reason.
"""
import io
import json
import re
import stat
import zipfile
from datetime import date
from . import refetch
from .inventory import sha
from .inspect_file import inspect_blob

_LIMIT = 8 * 1024**2
_SUMMARY = '項目 買進 賣出 現金(券)償還 前日餘額 今日餘額'.split()
_DETAIL = ('代號 名稱 買進 賣出 現金償還 前日餘額 今日餘額 次一營業日限額 '
           '買進 賣出 現券償還 前日餘額 今日餘額 次一營業日限額 資券互抵 註記').split()
_LABELS = ['融資(交易單位)', '融券(交易單位)', '融資金額(仟元)']
_GROUPS = [('股票', 2), ('融資', 6), ('融券', 6), ('', 1), ('', 1)]


class _Review(Exception):
    pass


def _need(condition, code):
    if not condition:
        raise _Review(code)


def _object(pairs):
    d = dict(pairs)
    _need(len(d) == len(pairs), 'ZIP_DUPLICATE_JSON_KEY')
    return d


def _invalid_number(_):
    raise _Review('ZIP_NONFINITE_NUMBER')


def _parse(data):
    return json.loads(data.decode('utf-8-sig'), object_pairs_hook=_object,
                      parse_constant=_invalid_number, parse_float=_invalid_number)


def _size(v):
    _need(type(v) in (str, int) and re.fullmatch('[0-9]{1,12}', str(v)), 'ZIP_INVALID_SIZE')
    return int(v)


def _members(blob, x):
    _need(isinstance(blob, bytes) and 0 < len(blob) <= _LIMIT and
          len(blob) == _size(x['stored_bytes']) and sha(blob) == x['stored_sha256'],
          'ZIP_OUTER_DIGEST_MISMATCH')
    catalogue = x['zip_members']
    entries = {}
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        _need(len(catalogue) == len(z.infolist()) == 2 and not z.comment and
              len(set(z.namelist())) == 2 and 'manifest.json' in z.namelist(),
              'ZIP_UNSUPPORTED_LAYOUT')
        refs = {_size(r['member_index']): r for r in catalogue}
        _need(set(refs) == {0, 1}, 'ZIP_MEMBER_INDEX')
        _need(sum(i.file_size for i in z.infolist()) ==
              _size(x['one_level_expanded_bytes']) <= _LIMIT, 'ZIP_EXPANSION_SIZE')
        for pos, info in enumerate(z.infolist()):
            name = info.filename
            _need(name == info.orig_filename and re.fullmatch(r'manifest\.json|[a-f0-9]{24}\.raw', name)
                  and not info.flag_bits & 1 and not info.comment and not info.extra
                  and stat.S_IFMT(info.external_attr >> 16) in (0, stat.S_IFREG)
                  and info.compress_type in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED),
                  'ZIP_MEMBER_UNSAFE')
            r = refs[pos]
            _need(name == r['member_name'] and 0 < info.file_size == _size(r['bytes']),
                  'ZIP_MEMBER_SIZE_MISMATCH')
            data = z.read(info)  # Also checks each CRC.
            _need(len(data) == info.file_size and sha(data) == r['sha256'],
                  'ZIP_MEMBER_DIGEST_MISMATCH')
            entries[name] = data
    return entries


def _numbers(values):
    _need(all(isinstance(v, str) and len(v) <= 25 and
              re.fullmatch(r'[0-9]{1,3}(?:,[0-9]{3})*|[0-9]+', v) for v in values),
          'MARGIN_NON_INTEGER')
    return [int(v.replace(',', '')) for v in values]


def _validate_report(raw, u, day):
    doc = _parse(raw)
    _need(doc['stat'] == 'OK' and doc['date'] == day.strftime('%Y%m%d')
          and type(doc['tables']) is list and len(doc['tables']) == 2, 'MARGIN_DATE_OR_TABLES')
    summary, details = doc['tables']
    roc = f'{day.year-1911:03}年{day.month:02}月{day.day:02}日 '
    _need(summary['title'] == roc + '信用交易統計' and details['title'] == roc + '融資融券彙總 (全部)'
          and summary['fields'] == _SUMMARY and details['fields'] == _DETAIL
          and [(g['title'],g['span']) for g in details['groups']] == _GROUPS,
          'MARGIN_LAYOUT_REVIEW')
    for table in doc['tables']:
        rows = table['data']
        _need(type(rows) is list and 0 < len(rows) <= 20000 and all(
            type(row) is list and len(row) == len(table['fields']) for row in rows)
            and _size(table.get('totalCount', len(rows))) == len(rows), 'MARGIN_ROW_LAYOUT')
    totals, rows = summary['data'], details['data']
    _need([r[0] for r in totals] == _LABELS and type(u['rows']) is int
          and u['rows'] == len(totals) + len(rows), 'MARGIN_ROW_COUNT')
    keys = set()
    sums = [0] * 13
    for row in rows:
        code = row[0]
        _need(isinstance(code, str) and re.fullmatch('[0-9]{4,6}[A-Z]?', code)
              and isinstance(row[1], str) and row[1].strip() and isinstance(row[-1], str),
              'MARGIN_ROW_IDENTITY')
        _need(code not in keys, 'MARGIN_DUPLICATE_SECURITY')
        keys.add(code)
        v = _numbers(row[2:15])
        _need(v[3]+v[0]-v[1]-v[2] == v[4] and v[9]+v[7]-v[6]-v[8] == v[10],
              'MARGIN_BALANCE_REVIEW')
        sums = [a+b for a,b in zip(sums,v)]
    # Original v093_three_year_repair.tabular only indexed these four-digit IDs.
    _need(u['codes_found'] == sorted(c for c in keys if re.fullmatch('[1-9][0-9]{3}', c)),
          'MARGIN_CODE_LIST_REVIEW')
    _need(_numbers(totals[0][1:]) == sums[:5] and _numbers(totals[1][1:]) == sums[6:11],
          'MARGIN_TOTAL_REVIEW')
    # The monetary summary is in displayed thousands. Do not certify exact TWD.
    _numbers(totals[2][1:])


def _correct(blob, x):
    _need(x['source'] == 'TWSE' and x['archive_kind'] == 'zip'
          and x.get('scope','frozen') == 'frozen' and x.get('file_id')
          and not x.get('pre'), 'ZIP_SCOPE_UNSUPPORTED')
    data = _members(blob, x)
    original = data['manifest.json']
    m = _parse(original)
    _need(type(m['units']) is list and len(m['units']) == 1 and 'receipts' not in m,
          'ZIP_UNSUPPORTED_MANIFEST')
    u = m['units'][0]
    _need(u['source'] == m.get('source', 'TWSE') == 'TWSE' and u['category'] == 'margin'
          and u['status'] in ('SAVED_BASIC_VERIFIED', 'RAW_DOWNLOADED_UNVERIFIED')
          and u.get('http_status', 200) in (200, '200') and u['file'] == u['unit_id'] + '.raw'
          and u['file'] in data and u.get('run') == m.get('run')
          and not any(t.get(k) for t in (m,u) for k in ('numeric_verified','pit_verified')),
          'ZIP_MANIFEST_SCOPE')
    day = date.fromisoformat(u['period'])
    period = day.isoformat()[:7]
    _need(u['period'] == day.isoformat() and x['folder_period'] == period == u['month']
          and x.get('folder_year', period[:4]) == period[:4]
          and u.get('date', u['period']) == u['period'] and u.get('method','GET') == 'GET'
          and not u.get('params'), 'ZIP_UNPROVEN_PERIOD')
    url = refetch._build('TWSE', 'margin', u['period'])
    _need(refetch._same_url(u['url'], url) and refetch.is_allowed_url(url)
          and refetch._same_url(u.get('final_url', url),url), 'ZIP_UNPROVEN_URL')
    raw = data[u['file']]
    _need(sha(raw) == u['sha256'], 'ZIP_MANIFEST_HASH_CONFLICT')
    before = u['bytes']
    _need(type(before) is int and before > 0 and before != len(raw), 'ZIP_NO_STALE_BYTE_COUNT')
    _validate_report(raw,u,day)
    check = inspect_blob(blob,x)
    _need(check['status'] == 'ERROR' and check['issue_counts'] == {'ZIP_RECEIPT_CONFLICT':1},
          'ZIP_OTHER_ANOMALIES')
    # Change a single numeric token. Preserve all unrelated metadata literally.
    found = list(re.finditer(rb'"bytes"\s*:\s*([0-9]+)', original))
    _need(len(found) == 1 and int(found[0][1]) == before, 'ZIP_AMBIGUOUS_BYTE_FIELD')
    a,b = found[0].span(1)
    updated = original[:a] + str(len(raw)).encode('ascii') + original[b:]
    u['bytes'] = len(raw)
    _need(_parse(updated) == m, 'ZIP_MANIFEST_DELTA')
    data['manifest.json'] = updated
    result = io.BytesIO()
    with zipfile.ZipFile(result, 'w') as z:
        for name, content in data.items():
            # Stored bytes and fixed ZIP timestamps give identical retries across runners.
            z.writestr(zipfile.ZipInfo(name),content)
    corrected = result.getvalue()
    newmeta = dict(stored_sha256=sha(corrected), stored_bytes=len(corrected),
                   expanded_sha256='', one_level_expanded_bytes=sum(map(len,data.values())),
                   zip_members=[dict(member_index=i, member_name=n, bytes=len(v), sha256=sha(v))
                                for i,(n,v) in enumerate(data.items())])
    target = dict(x,**newmeta)
    reopened = _members(corrected,target)
    _need(reopened == data and reopened[u['file']] == raw, 'ZIP_CORRECTION_READBACK')
    _need(refetch._request(target,corrected) == ('margin',u['period'],url,sha(raw)),
          'ZIP_CORRECTED_ROUTE')
    _validate_report(reopened[u['file']],_parse(reopened['manifest.json'])['units'][0],day)
    validation = inspect_blob(corrected,target)
    _need(validation['status'] == 'PASS' and validation['records'] == u['rows'],
          'ZIP_CORRECTED_VALIDATION')
    return dict(newmeta, status='CORRECTED', reason='ZIP_MANIFEST_BYTES_ONLY',
                original_sha256=sha(blob), payload_sha256=sha(raw), source_date=u['period'],
                old_bytes=before, new_bytes=len(raw), validation=validation,
                original_modified=False, numeric_verified=False, pit_verified=False,
                activated=False, admissible=False), corrected


def repair_zip(blob: bytes, x: dict) -> tuple[dict,bytes]:
    """Return metadata and an isolated ZIP, or a stable review code with no bytes."""
    try:
        return _correct(blob,x)
    except (_Review,refetch._Review) as e:
        code = str(e)
    except Exception:
        code = 'ZIP_INCOMPLETE_OR_UNSUPPORTED'
    return dict(status='REVIEW',reason=code),b''
