"""Evidence-backed available-source coverage, using only the Python standard library.

A source partition is the exact endpoint/mode/market/session/unit/schema/period/entity
scope. Its population means the records that endpoint actually made available in the
sealed response. It does not assert all datasets on a provider have been enrolled.
The controller must enroll the catalog separately and pass every enrolled scope to
rollup. Source contracts are reviewed adapter configuration, never response text.

Minimal published JSON example::

    scope = dict(provider='TWSE', dataset='prices', api_mode='MARKET_DAY',
                 market='TSE', session='regular', unit='native', schema='quotes',
                 frequency='DAY', period='2026-12-16', entity='all')
    contract = {**{k: scope[k] for k in CONTRACT_SCOPE}, 'format': 'json',
                'records_path': ['data'], 'key_fields': ['code'],
                'required_fields': ['code', 'close'],
                'metadata_date_path': ['date'], 'date_format': '%Y%m%d',
                'success_path': ['stat'], 'success_values': ['OK'],
                'pagination': 'NONE', 'scope_complete': True}
    evidence = {}
    snapshot = build_published_snapshot(scope, raw_http_bytes, contract,
        source_url='https://www.twse.com.tw/exchangeReport/MI_INDEX',
        as_of='2026-12-16T18:00:00+08:00', evidence=evidence)
    population = build_population(scope, snapshot, evidence)
    decisions = compare_published(population, actual_drive_readback_bytes, evidence)
    result = evaluate_partition(population, decisions,
        controls={'ledger': True, 'lineage': True, 'readback': True,
                  'no_systemic_fault': True}, evidence=evidence)

The controller verifies those controls from its independent journal and readback.
Stored source bytes, contract and population are hash-checked and parsed again here.
A string that merely resembles a hash cannot establish availability or correctness.
"""
from __future__ import annotations

import calendar
import csv
import datetime as dt
import hashlib
import html
import io
import json
import posixpath
import re
import zipfile
import xml.etree.ElementTree as ET
from collections import Counter
from fractions import Fraction
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from urllib.parse import urlparse

SCOPES = ('provider', 'dataset', 'api_mode', 'market', 'session', 'unit',
          'schema', 'frequency', 'period', 'entity')
CONTRACT_SCOPE = tuple(k for k in SCOPES if k not in ('period', 'entity'))
PROVIDERS = ('TWSE', 'TPEx', 'MOPS', 'TAIFEX', 'TDCC', 'NDC',
             'FinMind_Free', 'FinMind_Backer')
HOSTS = {'TWSE': ('twse.com.tw',), 'TPEx': ('tpex.org.tw',),
         'MOPS': ('twse.com.tw', 'tpex.org.tw'), 'TAIFEX': ('taifex.com.tw',),
         'TDCC': ('tdcc.com.tw',), 'NDC': ('ndc.gov.tw',),
         'FinMind_Free': ('finmindtrade.com',), 'FinMind_Backer': ('finmindtrade.com',)}
AVAILABLE = {'PUBLISHED', 'NOT_YET_PUBLISHED', 'NOT_APPLICABLE',
             'PROVEN_UNAVAILABLE', 'UNKNOWN', 'REQUEST_FAILED'}
EXCLUDED = {'NOT_YET_PUBLISHED', 'NOT_APPLICABLE', 'PROVEN_UNAVAILABLE'}
DISPOSITIONS = {'VERIFIED', 'INVALID', 'CONFLICT', 'MISSING', 'UNVERIFIED'}
CONTROLS = {'ledger', 'lineage', 'readback', 'no_systemic_fault'}


class CoverageError(ValueError):
    """Input evidence or a scope binding failed validation."""


def _need(ok, why):
    if not ok:
        raise CoverageError(why)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'), allow_nan=False).encode('utf-8')


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def _put(evidence, raw):
    _need(isinstance(raw, bytes), 'EVIDENCE_BYTES')
    h = hashlib.sha256(raw).hexdigest()
    if h in evidence:
        _need(evidence[h] == raw, 'EVIDENCE_COLLISION')
    evidence[h] = raw
    return h


def _get(evidence, ref):
    _need(isinstance(ref, str) and re.fullmatch('[0-9a-f]{64}', ref), 'BAD_REFERENCE')
    raw = evidence.get(ref)
    _need(isinstance(raw, bytes) and hashlib.sha256(raw).hexdigest() == ref,
          'MISSING_OR_CHANGED_EVIDENCE')
    return raw


def _unique(pairs):
    out = {}
    for k, v in pairs:
        _need(k not in out, 'DUPLICATE_JSON_KEY')
        out[k] = v
    return out


def _json(raw):
    return json.loads(raw, object_pairs_hook=_unique,
                      parse_constant=lambda _: (_ for _ in ()).throw(CoverageError('NONFINITE')))



def _json_native(raw):
    # Independent financial comparison preserves exact JSON decimal values.
    # A binary float could collapse two different financial values into one.
    def decimal_token(token):
        try:
            value = Decimal(token)
        except InvalidOperation as exc:
            raise CoverageError('NUMERIC_RANGE_REVIEW') from exc
        _need(value.is_finite() and abs(value.as_tuple().exponent) <= 1000
              and len(value.as_tuple().digits) <= 1000, 'NUMERIC_RANGE_REVIEW')
        return value
    return json.loads(raw, object_pairs_hook=_unique, parse_float=decimal_token,
                      parse_constant=lambda _: (_ for _ in ()).throw(CoverageError('NONFINITE')))


def _typed_native(value):
    if value is None:
        return ['null']
    if type(value) is bool:
        return ['bool', value]
    if isinstance(value, Decimal):
        _need(value.is_finite(), 'NONFINITE')
        return ['decimal', str(value)]
    if type(value) is int:
        return ['integer', str(value)]
    if isinstance(value, str):
        return ['text', value]
    if isinstance(value, list):
        return ['array', [_typed_native(v) for v in value]]
    if isinstance(value, dict):
        return ['object', [[k, _typed_native(v)] for k,v in sorted(value.items())]]
    raise CoverageError('NATIVE_VALUE_TYPE')


def _native_digest(value):
    return digest(_typed_native(value))

def normalize_scope(scope):
    _need(isinstance(scope, dict) and set(scope) == set(SCOPES), 'EXACT_SCOPE_REQUIRED')
    _need(scope['provider'] in PROVIDERS, 'PROVIDER')
    for k, v in scope.items():
        _need(isinstance(v, (str, dict, list)) and bool(v), 'SCOPE_' + k)
        if isinstance(v, str):
            _need(v == v.strip(), 'SCOPE_WHITESPACE')
    encode(scope)
    _need(isinstance(scope['period'], str), 'PERIOD')
    _bounds(scope['period'])
    return _json(encode(scope))


def scope_key(scope):
    """Stable source-specific task identity. Run, attempt and revision are rejected."""
    return digest(normalize_scope(scope))


def native_key(scope, values):
    return _native_key_at(scope_key(scope), values)


def _native_key_at(signature, values):
    _need(isinstance(values, (list, tuple)) and values and
          all(v is not None and type(v) is not bool and isinstance(v, (str, int, Decimal)) and str(v).strip()
              for v in values), 'NATIVE_KEY')
    values = [dict(native_decimal=format(v.normalize(), 'f')) if isinstance(v, Decimal) else v for v in values]
    return digest([signature, list(values)])


def _time(value):
    _need(isinstance(value, str), 'TIME')
    t = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    _need(t.utcoffset() is not None, 'TIMEZONE_REQUIRED')
    return t


def _bounds(period):
    if '~' in period:
        parts = period.split('~')
        _need(len(parts) == 2 and all(parts), 'PERIOD_RANGE')
        lo, hi = _bounds(parts[0])[0], _bounds(parts[1])[1]
        _need(lo <= hi, 'PERIOD_RANGE_REVERSED')
        return lo, hi
    if re.fullmatch(r'\d{4}-\d{2}-\d{2}', period):
        a = dt.date.fromisoformat(period)
        return a, a
    if re.fullmatch(r'\d{4}-\d{2}', period):
        y, m = map(int, period.split('-'))
        return dt.date(y, m, 1), dt.date(y, m, calendar.monthrange(y, m)[1])
    if re.fullmatch(r'\d{4}-W\d{2}', period):
        y, w = map(int, period.split('-W'))
        return dt.date.fromisocalendar(y, w, 1), dt.date.fromisocalendar(y, w, 7)
    if re.fullmatch(r'\d{4}-Q[1-4]', period):
        y, q = map(int, period.split('-Q'))
        m = q * 3
        return dt.date(y, m - 2, 1), dt.date(y, m, calendar.monthrange(y, m)[1])
    if re.fullmatch(r'\d{4}', period):
        y = int(period)
        return dt.date(y, 1, 1), dt.date(y, 12, 31)
    raise CoverageError('PERIOD_FORMAT')


def _date(value, fmt):
    v = str(value).strip()
    if fmt == 'ROC_SLASH':
        y, m, d = map(int, v.split('/'))
        return dt.date(y + 1911, m, d)
    if fmt == 'ISO':
        return dt.date.fromisoformat(v)
    if fmt == 'MONTH':
        return dt.datetime.strptime(v, '%Y-%m').date()
    return dt.datetime.strptime(v, fmt).date()


def _path(obj, path):
    _need(isinstance(path, list), 'PATH')
    for k in path:
        obj = obj[k]
    return obj


def _authority(scope, url):
    u = urlparse(url)
    host = (u.hostname or '').lower()
    _need(u.scheme == 'https' and not u.username and not u.password and
          any(host == x or host.endswith('.' + x) for x in HOSTS[scope['provider']]),
          'SOURCE_AUTHORITY')


def _source_contract_url(scope, url, contract):
    if contract.get('format') == 'mops-html':
        year, month = map(int, scope['period'].split('-'))
        expected = f"/nas/t21/{scope['dataset']}/t21sc03_{year-1911}_{month}_{contract.get('partition')}.html"
        _need(urlparse(url).path == expected, 'MOPS_ROUTE_PARTITION')


def _contract(scope, contract):
    # A schema label is lineage metadata; the native key/field/date parser below
    # proves compatibility. A release rename alone cannot invalidate data.
    _need(all(contract.get(k) == scope[k] for k in CONTRACT_SCOPE if k != 'schema'), 'CONTRACT_SCOPE')
    _need(contract.get('scope_complete') is True and contract.get('pagination') == 'NONE',
          'COVERAGE_NOT_PROVEN')
    # A daily response must never be widened into an entire month's population.
    day = r'\d{4}-\d{2}-\d{2}'
    period_patterns = {'DAY': day, 'DAILY': day,
                       'WEEK': day + r'|\d{4}-W\d{2}', 'WEEKLY': day + r'|\d{4}-W\d{2}',
                       'MONTH': day + r'|\d{4}-\d{2}', 'MONTHLY': day + r'|\d{4}-\d{2}',
                       'QUARTER': day + r'|\d{4}-\d{2}|\d{4}-Q[1-4]',
                       'YEAR': day + r'|\d{4}-\d{2}|\d{4}-Q[1-4]|\d{4}'}
    pattern = period_patterns.get(scope['frequency'])
    full_bundle = (contract.get('format') == 'ndc-zip' and contract.get('bundle_full_scope') is True
                   and scope['frequency'] in ('MONTH', 'MONTHLY') and '~' in scope['period'])
    _need(full_bundle or (pattern is not None and re.fullmatch(pattern, scope['period'])), 'FREQUENCY_PERIOD')
    keys = contract.get('key_fields')
    _need(isinstance(keys, list) and keys and len(keys) == len(set(keys)) and
          all(isinstance(x, str) and x for x in keys), 'KEY_FIELDS')


def _records(scope, raw, contract, *, materialized=None):
    """Reproducible key and content extraction from one complete response."""
    _contract(scope, contract)
    if contract.get('format') == 'mops-html':
        return _mops_records(scope, raw, contract)
    if contract.get('format') == 'ndc-zip':
        return _ndc_records(scope, raw, contract)
    lo, hi = _bounds(scope['period'])
    datefield = contract.get('date_field')
    meta = contract.get('metadata_date_path')
    fmt = contract.get('date_format', 'ISO')
    required = contract.get('required_fields', contract['key_fields'])
    _need(set(contract['key_fields']) <= set(required), 'REQUIRED_KEYS')
    mode = contract.get('format')
    obj = None
    metadata_date = None
    if mode == 'json':
        obj = _json_native(raw.decode(contract.get('encoding', 'utf-8-sig')))
        if 'success_path' in contract:
            _need(_path(obj, contract['success_path']) in contract['success_values'], 'SOURCE_ERROR')
        rows = _path(obj, contract.get('records_path', []))
        if 'lending_total' in contract:
            from .performance import lending
            _need(scope['provider']=='TWSE' and scope['dataset']=='lending' and
                  contract['records_path']==['data'] and lending(obj)==contract['lending_total'],'TOTAL_CONTRACT')
            rows=rows[:-1]
        if 'fields_path' in contract:
            fields = _path(obj, contract['fields_path'])
            _need(isinstance(fields, list) and all(isinstance(x, str) for x in fields), 'FIELDS')
            positional = contract.get('fields_mode') == 'POSITIONAL'
            columns = contract.get('columns_mode') == 'POSITIONAL'
            _need(not (positional and columns), 'AMBIGUOUS_FIELDS_MODE')
            if positional:
                fields = [f'{i:03d}:{f}' for i, f in enumerate(fields)]
            elif columns:
                fields = [f'c{i:02d}:{f}' for i, f in enumerate(fields)]
            _need(len(fields) == len(set(fields)), 'DUPLICATE_FIELDS')
            _need(isinstance(rows, list) and all(isinstance(r, list) and len(r) == len(fields)
                                               for r in rows), 'ROW_WIDTH')
            rows = [dict(zip(fields, r)) for r in rows]
        if 'total_count_path' in contract:
            total = _path(obj, contract['total_count_path'])
            if contract.get('total_count_coerce_int') is True and isinstance(total, str):
                _need(re.fullmatch(r'[0-9]+', total), 'TOTAL_COUNT_FORMAT')
                total = int(total)
            _need(type(total) is int and total == len(rows), 'TRUNCATED_RESPONSE')
        if meta:
            metadata_date = _path(obj, meta)
            day = _date(metadata_date, fmt)
            _need(lo <= day <= hi, 'WRONG_RESPONSE_PERIOD')
    elif mode == 'csv':
        text = raw.decode(contract.get('encoding', 'utf-8-sig'))
        reader = csv.DictReader(io.StringIO(text), delimiter=contract.get('delimiter', ','))
        if contract.get('csv_strip_headers') is True and reader.fieldnames:
            reader.fieldnames = [f.strip() for f in reader.fieldnames]
        _need(reader.fieldnames and len(reader.fieldnames) == len(set(reader.fieldnames)), 'CSV_FIELDS')
        rows = list(reader)
        if 'csv_trailing_empty_fields' in contract:
            trailing = contract['csv_trailing_empty_fields']
            _need(type(trailing) is int and trailing == 1, 'CSV_TRAILING_EMPTY_CONTRACT')
            name = '__source_trailing_empty_0'
            _need(name not in reader.fieldnames, 'CSV_RESERVED_TRAILING_FIELD')
            for row in rows:
                _need(row.get(None) == [''], 'CSV_TRAILING_EMPTY_WIDTH_OR_VALUE')
                row[name] = row.pop(None)[0]
        _need(all(None not in r and all(v is not None for v in r.values()) for r in rows), 'ROW_WIDTH')
    else:
        raise CoverageError('UNSUPPORTED_PARSER')
    _need(isinstance(rows, list) and rows, 'EMPTY_IS_NOT_UNAVAILABLE')
    _need(datefield or (mode == 'json' and meta), 'CONTENT_PERIOD_UNPROVEN')
    records = {}
    signature = scope_key(scope)
    for row in rows:
        _need(isinstance(row, dict) and set(required) <= set(row), 'REQUIRED_FIELDS')
        if datefield:
            _need(lo <= _date(row[datefield], fmt) <= hi, 'WRONG_RECORD_PERIOD')
        entity = contract.get('entity_field')
        if scope['entity'] != 'all':
            _need(entity and str(row[entity]) == str(scope['entity']), 'ENTITY_SCOPE')
        key = _native_key_at(signature, [row[f] for f in contract['key_fields']])
        _need(key not in records, 'DUPLICATE_NATIVE_KEY')
        records[key] = _native_digest(dict(row=row, metadata_date=metadata_date))
        if materialized is not None:
            materialized[key] = dict(row)
    return records


def parse_records(scope, raw, contract):
    """Reparse original bytes into native-key -> content-digest, with no network."""
    return _records(normalize_scope(scope), raw, contract)


class _MopsHTML(HTMLParser):
    """Track actual table/cell nesting instead of reusing the download parser."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack, self.rows, self.text = [], [], []
        self.ignored = 0
        self.closed_html = False

    def _finish_cell(self, current):
        if current['cell'] is not None:
            kind, chunks = current['cell']
            current['row'].append((kind, re.sub(r'\s+', ' ', ''.join(chunks)).strip()))
            current['cell'] = None

    def _finish_row(self, current):
        self._finish_cell(current)
        if current['row'] is not None:
            self.rows.append(current['row'])
            current['row'] = None

    def handle_starttag(self, tag, attrs):
        if tag in ('script', 'style'):
            self.ignored += 1
        if tag == 'table':
            self.stack.append({'row': None, 'cell': None})
        elif self.stack:
            current = self.stack[-1]
            if tag == 'tr':
                self._finish_row(current)
                current['row'] = []
            elif tag in ('td', 'th') and current['row'] is not None:
                self._finish_cell(current)
                current['cell'] = [tag, []]

    def handle_endtag(self, tag):
        if tag in ('script', 'style') and self.ignored:
            self.ignored -= 1
        if tag == 'html':
            self.closed_html = True
        if not self.stack:
            return
        current = self.stack[-1]
        if tag in ('td', 'th') and current['cell'] is not None:
            kind, _ = current['cell']
            _need(kind == tag, 'MOPS_CELL_TAG')
            self._finish_cell(current)
        elif tag == 'tr' and current['row'] is not None:
            self._finish_row(current)
        elif tag == 'table':
            # HTML permits implicit cell/row endings; the official totals footer
            # uses </table> without </tr>. Company width is still checked below.
            self._finish_row(current)
            self.stack.pop()

    def handle_data(self, data):
        if self.ignored:
            return
        self.text.append(data)
        if self.stack and self.stack[-1]['cell'] is not None:
            self.stack[-1]['cell'][1].append(data)


_REVENUE_FIELDS = ('公司代號', '公司名稱', '當月營收', '上月營收', '去年當月營收',
                   '上月比較增減(%)', '去年同月增減(%)', '當月累計營收',
                   '去年累計營收', '前期比較增減(%)', '備註')


def _mops_records(scope, raw, contract):
    _need(scope['provider'] == 'MOPS' and scope['dataset'] in ('sii', 'otc'), 'MOPS_SCOPE')
    part = str(contract.get('partition'))
    _need(part in ('0', '1') and scope['api_mode'] == 'MONTH_PARTITION_' + part, 'MOPS_PARTITION')
    _need(scope['unit'] == 'TWD_1000' and scope['entity'] == 'all', 'MOPS_UNIT_OR_ENTITY')
    _need(contract['key_fields'] == ['公司代號'], 'MOPS_NATIVE_KEY')
    source = raw.decode(contract.get('encoding', 'cp950'))
    parser = _MopsHTML()
    parser.feed(source)
    parser.close()
    _need(parser.closed_html and not parser.stack and source.rstrip().lower().endswith('</html>'), 'MOPS_TRUNCATED_HTML')
    plain = re.sub(r'\s+', '', ''.join(parser.text))
    titles = set(re.findall(r'(上市公司|上櫃公司)(\d{2,3})年0?(\d{1,2})月份\(累計與當月\)營業收入統計表', plain))
    _need(len(titles) == 1, 'MOPS_REPORT_TITLE')
    market, year, month = next(iter(titles))
    period = f'{int(year)+1911:04d}-{int(month):02d}'
    _need(period == scope['period'] and market == {'sii':'上市公司','otc':'上櫃公司'}[scope['dataset']], 'MOPS_REPORT_SCOPE')
    partition_labels = set(re.findall(r'全部(國內|國外)(?:上市|上櫃)公司合計', plain))
    if partition_labels:
        _need(partition_labels == ({'國內'} if part == '0' else {'國外'}), 'MOPS_PARTITION_CONTENT')
    _need('單位：千元' in plain and ''.join(_REVENUE_FIELDS[:-1]) in plain, 'MOPS_HEADER_OR_UNIT')
    issued = set(re.findall(r'出表日期：([0-9]{3}/[0-9]{1,2}/[0-9]{1,2})', plain))
    _need(len(issued) == 1, 'MOPS_ISSUE_DATE')
    issued = _date(next(iter(issued)), 'ROC_SLASH').isoformat()
    _need(issued[:7] > period, 'MOPS_ISSUE_PERIOD')
    records, signature = {}, scope_key(scope)
    for cells in parser.rows:
        if any(kind == 'th' for kind, _ in cells) or not cells:
            continue
        values = [value for _, value in cells]
        is_issuer = re.fullmatch(r'[0-9]{4,6}', values[0]) is not None
        if not is_issuer and len(values) != 11:
            continue  # Layout rows, not a hidden company record.
        _need(is_issuer and len(values) == 11 and values[1], 'MOPS_ISSUER_ROW')
        for i in (2, 3, 4, 7, 8):
            _need(re.fullmatch(r'-?(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)', values[i]), 'MOPS_REVENUE_VALUE')
        key = _native_key_at(signature, [values[0]])
        _need(key not in records, 'DUPLICATE_NATIVE_KEY')
        records[key] = digest(dict(values=values, period=period, issued=issued, unit='TWD_1000',
                                   market=market, partition=part))
    _need(records, 'EMPTY_IS_NOT_UNAVAILABLE')
    return records


def _safe_zip(raw):
    archive = zipfile.ZipFile(io.BytesIO(raw))
    info = archive.infolist()
    _need(len(info) <= 300 and sum(x.file_size for x in info) <= 100_000_000, 'ZIP_EXPANSION_LIMIT')
    names = [x.filename for x in info]
    _need(len(names) == len(set(names)), 'DUPLICATE_ZIP_MEMBER')
    _need(all(not x.flag_bits & 1 and x.file_size <= 40_000_000 and
              not x.filename.startswith('/') and '\\' not in x.filename and
              '..' not in x.filename.split('/') for x in info), 'ZIP_MEMBER_LIMIT')
    _need(archive.testzip() is None, 'ZIP_CRC')
    return archive


_XML_NS = '{http://schemas.openxmlformats.org/spreadsheetml/2006/main}'
_REL_NS = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}'


def _xml(raw):
    _need(b'<!DOCTYPE' not in raw.upper() and b'<!ENTITY' not in raw.upper(), 'XML_ENTITY_DECLARATION')
    return ET.fromstring(raw)


def _ndc_month(value, excel=False):
    text = str(value or '').strip()
    if excel and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', text):
        serial = float(text)
        if 10000 <= serial <= 80000:
            return (dt.date(1899,12,30)+dt.timedelta(days=int(serial))).strftime('%Y-%m')
    compact = re.fullmatch(r'(\d{3,4})(\d{2})', text)
    named = re.fullmatch(r'(\d{3,4})[-/年.](\d{1,2})(?:月|[-/.]\d{1,2}日?)?(?:T.*| 00:00:00)?', text)
    match = named or compact
    if not match:
        return None
    year, month = map(int, match.groups())
    if year < 1911:
        year += 1911
    return dt.date(year,month,1).strftime('%Y-%m')


def _xlsx_grids(raw, prefix):
    archive = _safe_zip(raw)
    shared = []
    if 'xl/sharedStrings.xml' in archive.namelist():
        shared = [''.join(si.itertext()) for si in _xml(archive.read('xl/sharedStrings.xml')).findall(_XML_NS+'si')]
    rels = _xml(archive.read('xl/_rels/workbook.xml.rels'))
    targets = {}
    for rel in rels:
        _need(rel.get('Id') not in targets and rel.get('TargetMode') != 'External', 'XLSX_RELATIONSHIP')
        targets[rel.get('Id')] = rel.get('Target')
    book = _xml(archive.read('xl/workbook.xml'))
    prop = book.find(_XML_NS+'workbookPr')
    _need(prop is None or prop.get('date1904') not in ('1','true'), 'XLSX_DATE1904_UNSUPPORTED')
    grids, metadata = [], {}
    seen, paths = set(), set()
    for sheet in book.findall(_XML_NS+'sheets/'+_XML_NS+'sheet'):
        name = sheet.get('name')
        _need(name and name not in seen, 'XLSX_SHEET_IDENTITY')
        seen.add(name)
        target = targets[sheet.get(_REL_NS+'id')]
        path = target.lstrip('/') if target.startswith('/') else posixpath.normpath('xl/'+target)
        _need(path.startswith('xl/worksheets/') and path not in paths, 'XLSX_SHEET_PATH')
        paths.add(path)
        cells = {}
        for row in _xml(archive.read(path)).findall(_XML_NS+'sheetData/'+_XML_NS+'row'):
            for cell in row.findall(_XML_NS+'c'):
                ref = re.fullmatch(r'([A-Z]+)([1-9][0-9]*)', cell.get('r',''))
                _need(ref, 'XLSX_CELL_REFERENCE')
                column = 0
                for letter in ref[1]:
                    column = column*26+ord(letter)-64
                index = (int(ref[2]), column)
                _need(index not in cells, 'DUPLICATE_XLSX_CELL')
                node = cell.find(_XML_NS+'v')
                value = node.text if node is not None else None
                if cell.get('t') == 's':
                    value = shared[int(value)]
                elif cell.get('t') == 'inlineStr':
                    inline = cell.find(_XML_NS+'is')
                    value = ''.join(inline.itertext()) if inline is not None else ''
                _need(cell.get('t') != 'e', 'XLSX_ERROR_CELL')
                formula = cell.find(_XML_NS+'f')
                cells[index] = dict(value=value, type=cell.get('t'), style=cell.get('s'),
                                    formula=formula.text if formula is not None else None,
                                    excel_numeric_date=cell.get('t') not in ('s','inlineStr','str'))
        _need(cells, 'XLSX_EMPTY_SHEET')
        grids.append((prefix+name, cells))
    # Workbook relationships/styles/shared strings are part of the original raw
    # artifact. Preserve their hashes alongside cell-level evidence.
    for member in archive.namelist():
        if not member.endswith('/') and not member.startswith('xl/worksheets/'):
            metadata[prefix+'@'+member] = hashlib.sha256(archive.read(member)).hexdigest()
    archive.close()
    return grids, metadata


def _ndc_records(scope, raw, contract, *, financial_keys=None):
    _need(scope['provider'] == 'NDC' and scope['dataset'] == 'business' and
          scope['entity'] == 'all' and contract.get('bundle_full_scope') is True, 'NDC_SCOPE')
    _need(contract['key_fields'] == ['table','row','column'], 'NDC_NATIVE_KEY')
    try:
        archive = _safe_zip(raw)
        grids, metadata = [], {}
        if 'xl/workbook.xml' in archive.namelist():
            grids, metadata = _xlsx_grids(raw, '')
        else:
            for member in archive.namelist():
                if member.endswith('/'):
                    continue
                body = archive.read(member)
                if member.lower().endswith('.xlsx'):
                    nested, extra = _xlsx_grids(body, member+'::')
                    grids.extend(nested)
                    metadata.update(extra)
                elif member.lower().endswith('.csv'):
                    text = None
                    for encoding in ('utf-8-sig','cp950'):
                        try:
                            text = body.decode(encoding)
                            break
                        except UnicodeError:
                            pass
                    _need(text is not None, 'NDC_CSV_ENCODING')
                    cells = {(r,c):dict(value=value, type='csv', excel_numeric_date=False)
                             for r,row in enumerate(csv.reader(io.StringIO(text)),1)
                             for c,value in enumerate(row,1)}
                    grids.append((member,cells))
                else:
                    metadata[member] = hashlib.sha256(body).hexdigest()
        archive.close()
        _need(grids and len({name for name,_ in grids}) == len(grids), 'NDC_TABLE_IDENTITY')
        periods, has_schema, records = set(), False, {}
        signature = scope_key(scope)
        for table,cells in grids:
            dated_rows, header_columns = {}, {}
            headers = [r for (r,col),cell in cells.items() if col == 1 and
                       str(cell['value']).strip().lower() in ('date','日期','年月','年月別','資料日期')]
            _need(len(headers) <= 1, 'NDC_AMBIGUOUS_DATE_HEADER')
            if headers:
                header = headers[0]
                header_columns = {col:str(cell['value'] or '').strip() for (r,col),cell in cells.items() if r == header}
                fields = list(header_columns.values())
                has_schema |= any('領先指標' in field for field in fields)
                table_months = set()
                for (r,col),cell in sorted(cells.items()):
                    if r <= header or col != 1:
                        continue
                    month = _ndc_month(cell['value'], cell.get('excel_numeric_date',False))
                    if month is not None:
                        _need(month not in table_months, 'NDC_DUPLICATE_MONTH')
                        table_months.add(month)
                        dated_rows[r] = month
                _need(table_months, 'NDC_DATE_TABLE_EMPTY')
                periods.update(table_months)
            for (r,col),cell in cells.items():
                key = _native_key_at(signature,[table,r,col])
                _need(key not in records, 'DUPLICATE_NATIVE_KEY')
                records[key] = digest(cell)
                if financial_keys is not None and r in dated_rows and col > 1 and header_columns.get(col):
                    financial_keys.add(key)
        _need(has_schema and periods, 'NDC_INDICATOR_SCHEMA')
        lo,hi = _bounds(scope['period'])
        _need(_bounds(min(periods))[0] == lo and _bounds(max(periods))[1] == hi, 'NDC_FULL_BUNDLE_PERIOD')
        for member,sha in metadata.items():
            key = _native_key_at(signature,[member,0,0])
            _need(key not in records, 'DUPLICATE_NATIVE_KEY')
            records[key] = digest(dict(member_sha256=sha))
        return records
    except (zipfile.BadZipFile, OSError, ET.ParseError, OverflowError) as exc:
        raise CoverageError('NDC_ARCHIVE_OR_XML') from exc


def build_published_snapshot(scope, response, contract, *, source_url, as_of, evidence,
                             http_status=200):
    """Seal a complete single-response population. Failures never prove absence."""
    s = normalize_scope(scope)
    _authority(s, source_url)
    _time(as_of)
    rawref = _put(evidence, response)
    contractref = _put(evidence, encode(contract))
    proof = dict(version='availability-v1', scope=s, scope_key=scope_key(s),
                 source_url=source_url, as_of=as_of, response_sha256=rawref,
                 contract_sha256=contractref, http_status=http_status)
    if http_status != 200:
        proof.update(state='REQUEST_FAILED', reason='HTTP_' + str(http_status), records=None)
    else:
        try:
            _source_contract_url(s, source_url, contract)
            records = _records(s, response, contract)
            proof.update(state='PUBLISHED', records=records, reason='COMPLETE_SOURCE_RESPONSE')
        except (CoverageError, ValueError, TypeError, KeyError, IndexError, UnicodeError) as e:
            proof.update(state='UNKNOWN', reason=str(e) if isinstance(e, CoverageError) else 'PARSE_REVIEW', records=None)
    ref = _put(evidence, encode(proof))
    return dict(scope_key=scope_key(s), state=proof['state'], as_of=as_of, proof_sha256=ref)


def build_notice_snapshot(scope, response, contract, *, source_url, as_of, evidence,
                          http_status=200):
    """Exclude only a scope-specific machine-readable official rule/notice.

    The reviewed contract requires availability_state, notice_path, notice_values,
    metadata_date_path, date_format, rule_source_url, and rule_sha256. The official rule
    bytes must already be in evidence. This does not convert ordinary empty results
    into a no-data declaration. Future release additionally requires release_path.
    """
    s = normalize_scope(scope)
    _authority(s, source_url)
    now = _time(as_of)
    state = contract.get('availability_state')
    _need(state in EXCLUDED and http_status == 200, 'NOTICE_STATE')
    _need(all(contract.get(k) == s[k] for k in CONTRACT_SCOPE if k != 'schema'), 'CONTRACT_SCOPE')
    _need(contract.get('notice_scope_complete') is True, 'NOTICE_COVERAGE')
    _authority(s, contract['rule_source_url'])
    _need(contract.get('notice_scope') == s, 'EXACT_NOTICE_SCOPE')
    _get(evidence, contract['rule_sha256'])
    obj = _json(response)
    _need(_path(obj, contract['notice_path']) in contract['notice_values'], 'NOTICE_NOT_CONFIRMED')
    lo, hi = _bounds(s['period'])
    day = _date(_path(obj, contract['metadata_date_path']), contract.get('date_format', 'ISO'))
    _need(lo <= day <= hi, 'NOTICE_PERIOD')
    release_at = None
    if state == 'NOT_YET_PUBLISHED':
        release_at = _path(obj, contract['release_path'])
        _need(_time(release_at) > now, 'ALREADY_DUE')
    proof = dict(version='availability-v1', scope=s, scope_key=scope_key(s), state=state,
                 source_url=source_url, as_of=as_of, response_sha256=_put(evidence, response),
                 contract_sha256=_put(evidence, encode(contract)), http_status=http_status,
                 reason='OFFICIAL_SCOPED_NOTICE', records={}, release_at=release_at)
    return dict(scope_key=scope_key(s), state=state, as_of=as_of,
                proof_sha256=_put(evidence, encode(proof)))


def assess_availability(scope, observation, evidence):
    """Read and replay immutable source evidence. Invalid proof becomes UNKNOWN."""
    key = scope_key(scope)
    base = dict(scope_key=key, scope=normalize_scope(scope), state='UNKNOWN', expected=None,
                as_of=observation.get('as_of'),
                reason='PROOF_REQUIRED', proof_sha256=observation.get('proof_sha256'))
    try:
        proof = _json(_get(evidence, observation['proof_sha256']))
        _need(proof['version'] == 'availability-v1' and proof['scope'] == scope and
              proof['scope_key'] == key == observation['scope_key'] and
              proof['state'] == observation['state'] and proof['as_of'] == observation['as_of'], 'SCOPE_PROOF')
        _authority(scope, proof['source_url'])
        _time(proof['as_of'])
        contract = _json(_get(evidence, proof['contract_sha256']))
        raw = _get(evidence, proof['response_sha256'])
        state = proof['state']
        _need(state in AVAILABLE, 'AVAILABILITY_STATE')
        if state == 'PUBLISHED':
            _need(proof['http_status'] == 200, 'SOURCE_STATUS')
            _source_contract_url(scope, proof['source_url'], contract)
            records = _records(scope, raw, contract)
            _need(records == proof['records'], 'POPULATION_CHANGED')
            return dict(base, state=state, expected=len(records), records=records,
                        contract_sha256=proof['contract_sha256'], source_sha256=proof['response_sha256'],
                        reason='SOURCE_RESPONSE_REPLAYED')
        if state in EXCLUDED:
            replay = build_notice_snapshot(scope, raw, contract, source_url=proof['source_url'],
                    as_of=proof['as_of'], evidence=dict(evidence), http_status=proof['http_status'])
            _need(replay['proof_sha256'] == observation['proof_sha256'], 'NOTICE_REPLAY')
            return dict(base, state=state, expected=0, records={},
                        valid_until=proof.get('release_at'), reason='SCOPED_ABSENCE_PROVEN')
        return dict(base, state=state, reason=proof['reason'])
    except (CoverageError, ValueError, TypeError, KeyError, IndexError, UnicodeError):
        return base


def build_population(scope, observation, evidence):
    return assess_availability(scope, observation, evidence)


def compare_published(population, stored_response, evidence):
    """Independently parse bytes read back from storage and compare all source keys."""
    _need(population['state'] == 'PUBLISHED', 'NO_PUBLISHED_POPULATION')
    scope = population['scope']
    contract = _json(_get(evidence, population['contract_sha256']))
    rawref = _put(evidence, stored_response)
    try:
        actual = _records(scope, stored_response, contract)
        error = None
    except (CoverageError, ValueError, TypeError, KeyError, IndexError, UnicodeError) as e:
        actual = {}
        error = str(e) if isinstance(e, CoverageError) else 'STORED_PARSE_REVIEW'
    rows = []
    for key, value in population['records'].items():
        state = ('UNVERIFIED' if error else 'MISSING' if key not in actual else
                 'VERIFIED' if actual[key] == value else 'INVALID')
        rows.append(dict(key=key, state=state, record_sha256=actual.get(key),
                         readback_sha256=rawref, issue='' if state == 'VERIFIED' else (error or state)))
    for key in actual.keys() - population['records'].keys():
        rows.append(dict(key=key, state='CONFLICT', record_sha256=actual[key],
                         readback_sha256=rawref, issue='UNEXPECTED_SOURCE_KEY'))
    return rows


def evaluate_partition(population, decisions, controls, evidence, *, include_keys=False):
    """At least 99% verified source-record coverage, with tracked exceptions."""
    scope = population['scope']
    result = dict(scope_key=scope_key(scope), scope=scope, decision='HOLD',
                  availability=population['state'], expected=None, verified=None,
                  as_of=population.get('as_of'), percent=None, raw_authorized=False, errors=[])
    try:
        observation = _json(_get(evidence, population['proof_sha256']))
    except (CoverageError, ValueError, TypeError, KeyError, UnicodeError):
        return dict(result, errors=['POPULATION_NOT_REPLAYABLE'])
    obs = dict(scope_key=population['scope_key'], state=population['state'],
               as_of=observation.get('as_of'), proof_sha256=population.get('proof_sha256'))
    authoritative = assess_availability(scope, obs, evidence)
    if authoritative['state'] != population['state']:
        return dict(result, errors=['POPULATION_NOT_REPLAYABLE'])
    if population['state'] in EXCLUDED:
        return dict(result, decision='NOT_APPLICABLE', expected=0, verified=0,
                    reason=population['state'], valid_until=authoritative.get('valid_until'))
    if population['state'] != 'PUBLISHED':
        return dict(result, errors=['UNKNOWN_POPULATION'])
    expected = authoritative['records']
    n = len(expected)
    _need(n > 0, 'EMPTY_POPULATION')
    counts = Counter()
    admitted = []
    seen = set()
    unlogged = []
    # One reparse per artifact, never one entire artifact parse per data row.
    parsed_by_sha = {}
    contract = _json(_get(evidence, authoritative['contract_sha256']))
    for row in decisions:
        key = row.get('key')
        if key in seen or key not in expected or row.get('state') not in DISPOSITIONS:
            result['errors'].append('DUPLICATE_OR_UNEXPECTED_DECISION')
            continue
        seen.add(key)
        state = row['state']
        if state == 'VERIFIED':
            try:
                ref = row['readback_sha256']
                if ref not in parsed_by_sha:
                    try:
                        parsed_by_sha[ref] = _records(scope, _get(evidence, ref), contract)
                    except (CoverageError, ValueError, TypeError, KeyError, IndexError, UnicodeError):
                        parsed_by_sha[ref] = None
                records = parsed_by_sha[ref]
                _need(records is not None, 'READBACK_PARSE')
                _need(records.get(key) == expected[key] == row.get('record_sha256') and not row.get('issue'), 'CONTENT_MISMATCH')
                admitted.append(key)
            except (CoverageError, ValueError, TypeError, KeyError, IndexError, UnicodeError):
                state = 'UNVERIFIED'
                result['errors'].append('UNPROVEN_READBACK')
        elif not row.get('issue'):
            unlogged.append(key)
        counts[state] += 1
    omitted = set(expected) - seen
    counts['MISSING'] += len(omitted)
    unlogged += sorted(omitted)
    verified = counts['VERIFIED']
    validation_ref = _put(evidence, encode(dict(population_sha256=population['proof_sha256'],
                          decisions=decisions, admitted=sorted(admitted), unlogged=unlogged)))
    result.update(expected=n, verified=verified,
                  observed=verified+counts['INVALID']+counts['CONFLICT'],
                  counts=dict(counts), validation_sha256=validation_ref,
                  population_sha256=population['proof_sha256'],
                  exception_count=n-verified, unlogged_count=len(unlogged),
                  percent=str(Fraction(100*verified, n)), fraction=str(Fraction(verified,n)))
    present = verified + counts['INVALID'] + counts['CONFLICT']
    result.update(coverage_percent=str(Fraction(100*present, n)),
                  correctness_percent=str(Fraction(100*verified, present)) if present else None,
                  verified_expected_percent=str(Fraction(100*verified, n)),
                  threshold_operator='>=', threshold_percent=99)
    if include_keys:
        result.update(admitted=sorted(admitted), unlogged=unlogged)
    if unlogged:
        result['errors'].append('UNLOGGED_EXCEPTIONS')
    if not CONTROLS <= controls.keys() or any(controls.get(k) is not True for k in CONTROLS):
        result['errors'].append('CONTROL_NOT_VERIFIED')
    if 100*verified < 99*n:
        result['errors'].append('BELOW_99_PERCENT')
    if not result['errors']:
        result['decision'] = 'VERIFIED_SCOPE' if verified == n else 'PASS_WITH_EXCEPTIONS'
    result['threshold_met'] = not result['errors'] and 100*verified >= 99*n
    return result


def rollup(partitions, enrolled_scopes):
    """Gate every enrolled source/dataset contract and the combined population.

    A known, fully logged date-level failure may be a small exception in its
    dataset. Unknown populations, unlogged failures and failed controls cannot.
    An endpoint is not a proxy for all other datasets on the same provider.
    """
    required = [scope_key(s) for s in enrolled_scopes]
    _need(required and len(required) == len(set(required)), 'ENROLLED_CATALOG')
    by = {}
    errors = []
    for p in partitions:
        key = p.get('scope_key')
        try:
            bound = key == scope_key(p['scope'])
        except (CoverageError, ValueError, TypeError, KeyError):
            bound = False
        if not bound or key in by or key not in required:
            errors.append('DUPLICATE_OR_UNENROLLED_PARTITION')
        else:
            by[key] = p
    missing = sorted(set(required) - by.keys())
    if missing:
        errors.append('CATALOG_SCOPE_UNKNOWN')
    groups = {}
    for p in by.values():
        s = p['scope']
        group_scope = {k:s[k] for k in CONTRACT_SCOPE if k != 'schema'}
        group = groups.setdefault(digest(group_scope), dict(scope=group_scope, partitions=[], errors=[]))
        group['partitions'].append(p)
        n, v = p.get('expected'), p.get('verified')
        valid_counts = type(n) is int and type(v) is int and 0 <= v <= n
        _errors = p.get('errors', [])
        threshold_only = p.get('decision') == 'HOLD' and _errors == ['BELOW_99_PERCENT']
        accepted = p.get('decision') in ('VERIFIED_SCOPE','PASS_WITH_EXCEPTIONS','NOT_APPLICABLE')
        if not valid_counts or not (accepted or threshold_only) or (accepted and _errors):
            group['errors'].append('PARTITION_HOLD')
        if valid_counts and ((p.get('decision') == 'VERIFIED_SCOPE' and v != n) or
                (p.get('decision') == 'PASS_WITH_EXCEPTIONS' and 100*v < 99*n) or
                (n == 0 and p.get('availability') not in EXCLUDED)):
            group['errors'].append('INCONSISTENT_PARTITION')
    summaries = {}
    for group_key, group in groups.items():
        ps = group['partitions']
        # A month snapshot and a day snapshot must not count the same population twice.
        scopes = [p['scope'] for p in ps]
        ordered = sorted(((*_bounds(s['period']), s['entity']) for s in scopes), key=lambda x: x[0])
        active = []
        for lo, hi, entity in ordered:
            active = [(end, e) for end, e in active if end >= lo]
            if any(entity == 'all' or e == 'all' or entity == e for _, e in active):
                group['errors'].append('OVERLAPPING_POPULATIONS')
            active.append((hi, entity))
        known_group = all(type(p.get('expected')) is int and type(p.get('verified')) is int for p in ps)
        n = sum(p['expected'] for p in ps) if known_group else None
        v = sum(p['verified'] for p in ps) if known_group else None
        if n and 100*v < 99*n:
            group['errors'].append('BELOW_99_PERCENT')
        if group['errors']:
            errors.append('DATASET_PARTITION_HOLD')
        summaries[group_key] = dict(scope=group['scope'], expected=n, verified=v,
            fraction=str(Fraction(v,n)) if n else None,
            decision=('HOLD' if group['errors'] else 'NOT_APPLICABLE' if n == 0 else
                      'VERIFIED_SCOPE' if n == v else 'PASS_WITH_EXCEPTIONS'),
            errors=sorted(set(group['errors'])), scope_keys=[p['scope_key'] for p in ps])
    known = not missing and all(type(p.get('expected')) is int and type(p.get('verified')) is int for p in by.values())
    e = sum(p['expected'] for p in by.values()) if known else None
    v = sum(p['verified'] for p in by.values()) if known else None
    if e is not None and e and 100*v < 99*e:
        errors.append('BELOW_99_PERCENT')
    return dict(decision=('HOLD' if errors else 'NO_PUBLISHED_RECORDS' if e == 0 else
                          'VERIFIED_SCOPE' if e == v else 'PASS_WITH_EXCEPTIONS'),
                expected=e, verified=v, fraction=str(Fraction(v,e)) if e else None,
                missing_scope_keys=missing, errors=sorted(set(errors)), raw_authorized=False,
                threshold_operator='>=', threshold_percent=99,
                threshold_met=not errors and e is not None and e > 0 and 100*v >= 99*e,
                by_partition=summaries,
                by_provider={s: [p for p in by.values() if p['scope']['provider']==s] for s in PROVIDERS})


# R5 financial validation is intentionally separate from source-byte fidelity.
# Only documented daily unadjusted stock-price fields use this rule. In
# particular, institutional/branch/financial-statement datasets and adjusted
# prices must never inherit a generic OHLC validator.
PRICE_RULE_SOURCES = {
    'TWSE': 'https://www.twse.com.tw/zh/report-index.html',
    'TPEx': 'https://data.gov.tw/dataset/11371',
    'FinMind': 'https://finmind.github.io/DataQuality/TaiwanStockPrice/',
}
PRICE_FIELDS = {
    'open': ('開盤價', '開盤'), 'high': ('最高價', '最高'),
    'low': ('最低價', '最低'), 'close': ('收盤價', '收盤'),
    'volume': ('成交股數',),
}


def native_record_values(scope, raw, contract):
    """Reparse native rows; do not consume the downloading adapter's row list."""
    materialized = {}
    records = _records(normalize_scope(scope), raw, contract, materialized=materialized)
    _need(len(materialized) == len(records), 'FINANCIAL_NATIVE_PARSER_UNIMPLEMENTED')
    return materialized


def _native_number(value, *, integer=False):
    if value is None or type(value) is bool:
        raise CoverageError('NUMERIC_VALUE_UNPROVEN')
    if isinstance(value, str):
        text = value.strip()
        _need(re.fullmatch(r'[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?', text),
              'NUMERIC_VALUE_UNPROVEN')
        text = text.replace(',', '')
    elif type(value) in (int, float) or isinstance(value, Decimal):
        text = str(value)
    else:
        raise CoverageError('NUMERIC_VALUE_UNPROVEN')
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise CoverageError('NUMERIC_VALUE_UNPROVEN') from exc
    _need(number.is_finite(), 'NONFINITE_FINANCIAL_VALUE')
    _need(not integer or number == number.to_integral_value(), 'COUNT_NOT_INTEGER')
    return number


def _price_fields(scope, rows):
    provider, dataset = scope['provider'], scope['dataset']
    if provider.startswith('FinMind_'):
        if dataset != 'TaiwanStockPrice' and not dataset.startswith('price_'):
            return None
        result = dict(open='open', high='max', low='min', close='close', volume='Trading_Volume')
    elif provider in ('TWSE', 'TPEx') and dataset in ('prices', 'prices_indices'):
        fields = set().union(*(r.keys() for r in rows.values()))
        result = {}
        for name, aliases in PRICE_FIELDS.items():
            found = [field for field in fields if re.sub(r'^[0-9]{3}:', '', field).strip() in aliases]
            if len(found) != 1:
                return None
            result[name] = found[0]
    else:
        return None
    if not rows or any(not set(result.values()) <= set(row) for row in rows.values()):
        return None
    return result


def financial_quality(population, stored_response, evidence, *, source_verified_keys=()):
    """Separate Bronze official-native correctness from downstream semantics.

    All supported official native records use independently replayed source
    identity, dates, keys and values. TWSE/TPEx daily price columns additionally
    receive scoped financial consistency checks from actual saved bytes.
    FinMind rows get diagnostic checks, but their official equivalence remains
    UNKNOWN until compared against an official reference. The provider's own QA
    report is not a substitute for checking the user's actual rows.

    Official '--' OHLC is preserved as no regular-session price. Positive total
    volume does not make that impossible. FinMind's documented zero convention
    is likewise a review observation, never a request to fabricate prices.
    """
    scope = population['scope']
    expected = population.get('expected')
    official = scope['provider'] in ('TWSE', 'TPEx', 'MOPS', 'TAIFEX', 'TDCC', 'NDC')
    source_verified = set(source_verified_keys) & set(population.get('records', {}))
    base = dict(scope_key=scope_key(scope), scope=scope, known=False, expected=expected,
        checked=0, correct=None, percent=None, threshold_met=False,
        threshold_operator='>=', threshold_percent=99, decision='UNKNOWN',
        rule='UNIMPLEMENTED_DATASET_SEMANTICS', record_issues=[], observations=[],
        admitted_keys=[], rules_passed_keys=[], source_candidate_keys=[],
        rule_scope=None, authoritative=official, raw_mutated=False,
        basis='OFFICIAL_NATIVE_RECORD_MATCH' if official else 'VENDOR_NATIVE_RECORD_MATCH',
        vendor_native_correct=len(source_verified), native_count_unit='SOURCE_RECORDS',
        source_capture_expected=expected,
        domain_semantics={'status':'UNKNOWN', 'rules':[], 'record_issues':[], 'research_eligible_keys':[]})
    if population.get('state') != 'PUBLISHED' or type(expected) is not int or expected <= 0:
        return dict(base, reason='UNKNOWN_POPULATION')
    if scope['provider'] == 'NDC' and scope['dataset'] == 'business':
        try:
            contract = _json(_get(evidence, population['contract_sha256']))
            financial_keys = set()
            _ndc_records(scope, _get(evidence, population['source_sha256']), contract, financial_keys=financial_keys)
            _need(financial_keys, 'NO_DATED_FINANCIAL_CELLS')
            source_verified &= financial_keys
            expected = len(financial_keys)
            base.update(expected=expected, native_count_unit='DATED_INDICATOR_CELLS',
                financial_keyset_sha256=digest(sorted(financial_keys)))
        except (CoverageError, ValueError, KeyError, TypeError, UnicodeError):
            return dict(base, reason='FINANCIAL_CELL_POPULATION_UNKNOWN')
    if official:
        valid = len(source_verified)
        base.update(known=True, checked=expected, correct=valid, admitted_keys=sorted(source_verified),
            percent=str(Fraction(100*valid, expected)), threshold_met=100*valid >= 99*expected,
            decision='VERIFIED_SCOPE' if valid == expected else
                'PASS_WITH_EXCEPTIONS' if 100*valid >= 99*expected else 'BELOW_THRESHOLD',
            reason='ALL_OFFICIAL_NATIVE_VALUES_INDEPENDENTLY_REPLAYED')
    supported = (scope['provider'] in ('TWSE', 'TPEx') and scope['dataset'] in ('prices', 'prices_indices')) or (
        scope['provider'].startswith('FinMind_') and (scope['dataset'] == 'TaiwanStockPrice' or scope['dataset'].startswith('price_')))
    if not supported:
        return dict(base, domain_semantics={'status':'UNKNOWN',
            'reason':'DATASET_DOMAIN_RULE_UNIMPLEMENTED', 'rules':[], 'record_issues':[], 'research_eligible_keys':[]})
    try:
        contract = _json(_get(evidence, population['contract_sha256']))
        rows = native_record_values(scope, stored_response, contract)
    except (CoverageError, ValueError, TypeError, KeyError, UnicodeError) as exc:
        return dict(base, reason=str(exc) if isinstance(exc, CoverageError) else 'FINANCIAL_PARSER_UNAVAILABLE')
    fields = _price_fields(scope, rows)
    if fields is None:
        return dict(base, domain_semantics={'status':'UNKNOWN',
            'reason':'DATASET_DOMAIN_RULE_UNIMPLEMENTED', 'rules':[], 'record_issues':[], 'research_eligible_keys':[]})
    base.update(rule='DAILY_UNADJUSTED_STOCK_PRICE_NATIVE_V1',
        rule_scope=['open', 'high', 'low', 'close', 'native_share_volume'],
        domain_checked=len(rows), authoritative=official,
        rule_source=PRICE_RULE_SOURCES[scope['provider'] if official else 'FinMind'])
    for key, row in rows.items():
        if key not in population.get('records', {}):
            continue
        problems, observations = [], []
        prices = {}
        native_null = {name: isinstance(row[field], str) and row[field].strip() in ('--', '---', '-')
                       for name, field in fields.items() if name != 'volume'}
        try:
            volume = _native_number(row[fields['volume']], integer=True)
            if volume < 0:
                problems.append('NEGATIVE_SHARE_VOLUME')
        except CoverageError as exc:
            problems.append(str(exc))
            volume = None
        if official and all(native_null.values()):
            observations.append('OFFICIAL_NO_REGULAR_SESSION_PRICE_PRESERVED')
        else:
            for name in ('open', 'high', 'low', 'close'):
                try:
                    prices[name] = _native_number(row[fields[name]])
                    if prices[name] < 0:
                        problems.append('NEGATIVE_STOCK_PRICE')
                except CoverageError:
                    problems.append('PARTIAL_OR_UNPROVEN_PRICE')
            if len(prices) == 4:
                if not official and all(v == 0 for v in prices.values()):
                    observations.append('PROVIDER_ZERO_PRICE_CONVENTION_OFFICIAL_CONFIRMATION_PENDING')
                elif all(v == 0 for v in prices.values()):
                    problems.append('OFFICIAL_ZERO_PRICE_REVIEW')
                elif any(v == 0 for v in prices.values()):
                    problems.append('PARTIAL_ZERO_PRICE_REVIEW')
                else:
                    if prices['low'] > prices['high'] or not prices['low'] <= prices['close'] <= prices['high']:
                        problems.append('HIGH_LOW_CLOSE_INCONSISTENT')
                    # FinMind market-wide responses can include emerging stocks,
                    # whose opening reference may lie outside the trading range.
                    # A dated TSE/OTC cohort is required before applying this rule.
                    regular_market = official or scope['market'] in ('TSE', 'TWSE', 'OTC', 'TPEx')
                    if regular_market and not prices['low'] <= prices['open'] <= prices['high']:
                        problems.append('OPEN_OUTSIDE_TRADING_RANGE')
        if problems:
            base['record_issues'].append(dict(key=key, level='L2', codes=sorted(set(problems)),
                action='QUARANTINE_ROW_AND_COMPARE_OFFICIAL', retry_download=False))
        else:
            base['rules_passed_keys'].append(key)
            if key in source_verified:
                base['source_candidate_keys'].append(key)
        if observations:
            base['observations'].append(dict(key=key, level='L0' if official else 'L2', codes=observations,
                retry_download=False, action='PRESERVE_SOURCE_CONVENTION'))
    base['rules_passed_keys'].sort()
    base['source_candidate_keys'].sort()
    base['domain_semantics'] = dict(status='REVIEW' if base['record_issues'] else 'CHECKED',
        rules=base['rule_scope'], record_issues=list(base['record_issues']),
        research_eligible_keys=list(base['source_candidate_keys']),
        source_values_modified=False, types_units_and_pit_authorized=False)
    if not official:
        return dict(base, decision='RULES_CHECKED_OFFICIAL_COMPARISON_PENDING',
                    reason='FINMIND_NATIVE_VALUES_REQUIRE_OFFICIAL_RECONCILIATION')
    return base


def rollup_financial(parts):
    """Native-record weighted finance metrics. Unknown is never a 100% score."""
    scopes = [p.get('scope_key') for p in parts]
    unique = bool(parts) and len(scopes) == len(set(scopes))
    known = unique and all(p.get('known') and type(p.get('expected')) is int
                           and type(p.get('correct')) is int for p in parts)
    expected = sum(p['expected'] for p in parts) if known else None
    correct = sum(p['correct'] for p in parts) if known else None
    admitted = [key for p in parts for key in p.get('admitted_keys', [])]
    no_duplicate_keys = len(admitted) == len(set(admitted))
    by_dataset = {}
    for p in parts:
        scope = p.get('scope', {})
        group = digest({k:scope.get(k) for k in CONTRACT_SCOPE if k != 'schema'})
        by_dataset.setdefault(group, []).append(p)
    dataset_passed = True
    overlapping = False
    for group in by_dataset.values():
        active = []
        for lo, hi, entity in sorted((*_bounds(p['scope']['period']), p['scope']['entity']) for p in group):
            active = [(end, e) for end, e in active if end >= lo]
            if any(entity == 'all' or e == 'all' or entity == e for _, e in active):
                overlapping = True
            active.append((hi, entity))
        if not all(p.get('known') for p in group):
            dataset_passed = False
            continue
        n, v = sum(p['expected'] for p in group), sum(p['correct'] for p in group)
        if n <= 0 or 100*v < 99*n:
            dataset_passed = False
    threshold = bool(known and no_duplicate_keys and not overlapping and dataset_passed and expected > 0
                     and 100*correct >= 99*expected)
    return dict(known=known, expected=expected, checked=sum(p.get('checked', 0) for p in parts),
        correct=correct, percent=str(Fraction(100*correct, expected)) if expected else None,
        threshold_operator='>=', threshold_percent=99, threshold_met=threshold,
        decision='UNKNOWN' if not known else 'HOLD' if not no_duplicate_keys or overlapping else
                 'VERIFIED_SCOPE' if expected == correct and threshold else
                 'PASS_WITH_EXCEPTIONS' if threshold else 'BELOW_THRESHOLD',
        admitted_keys=sorted(set(admitted)), by_scope=parts,
        record_issues=[issue for p in parts for issue in p.get('record_issues', [])],
        observations=[issue for p in parts for issue in p.get('observations', [])],
        rules_scope='NATIVE_SOURCE_MATCH_WITH_SEPARATE_DOMAIN_CHECKS', raw_mutated=False,
        basis='OFFICIAL_NATIVE_RECORD_MATCH' if all(p.get('authoritative') for p in parts) else 'MIXED_PROVIDER_SCOPE',
        vendor_native_correct=sum(p.get('vendor_native_correct', 0) for p in parts if not p.get('authoritative')),
        domain_semantics=dict(status='CHECKED' if parts and all(
            p.get('domain_semantics', {}).get('status') == 'CHECKED' for p in parts) else 'PARTIAL_OR_REVIEW',
            research_eligible_keys=sorted({key for p in parts for key in p.get('domain_semantics', {}).get('research_eligible_keys', [])}),
            record_issues=[issue for p in parts for issue in p.get('record_issues', [])],
            types_units_and_pit_authorized=False),
        unknown_scopes=[p.get('scope_key') for p in parts if not p.get('known')],
        errors=['OVERLAPPING_POPULATIONS'] if overlapping else [])
