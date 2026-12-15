"""Repair monthly evidence pointers, without creating normalized price data.

A provider ENTITY_RANGE can precede its first MARKET_DAY. Only observed dates
drive comparisons. No inference about exchange calendars or issuer status.
The caller supplies SHA-bound inventory entries and, optionally, a local reader.
Each invocation is deterministic and independent, suitable for per-file resume.
"""
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
import gzip
import io
import re
import zlib

from .finmind import _day as _bound_day
from .inventory import encode, sha
from .market import FM_FIELDS, load

_SOURCE, _DATASET = 'FinMind_Backer', 'TaiwanStockPrice'
_REQUIRED = frozenset(FM_FIELDS) | {'stock_id', 'date', 'spread'}
_TOKEN = re.compile(r'[A-Za-z0-9]{1,64}')
_LIMIT = 24 * 1024 * 1024


class _Issue(Exception):
    """Fixed public-safe issue codes only."""


def _require(ok, code):
    if not ok:
        raise _Issue(code)


def market_index(index):
    """Map days to original request metadata. Duplicate dates are ambiguous."""
    days = {}
    for sid, meta in index.items():
        if (meta.get('source') != _SOURCE or meta.get('dataset') != _DATASET or
                not meta['relative_path'].rsplit('/', 1)[-1].startswith(_DATASET + '__MARKET_DAY__')):
            continue
        d = _bound_day(meta)
        if sid != meta['file_id'] or d in days:
            raise ValueError('AMBIGUOUS_MARKET_DAY')
        days[d] = meta
    return days


def _date(day):
    _require(isinstance(day, str) and date.fromisoformat(day).isoformat() == day, 'INVALID_DATE')
    return day


def _bounds(meta):
    origin, mode, start, end, token, rev = meta['relative_path'].split('__')
    _date(start)
    _date(end)
    expected = f'{start[:4]}/{_SOURCE}/{start[:7]}/{_DATASET}'
    _require(origin == expected and mode == 'ENTITY_RANGE' and meta['folder_period'] == start[:7] and rev == 'r12_1.json.gz'
             and re.fullmatch('[a-f0-9]{64}', token), 'RANGE_PATH')
    _require(start[:7] < end[:7] and (date.fromisoformat(end) - date.fromisoformat(start)).days < 1096,
             'NOT_CROSS_MONTH_RANGE')
    return start, end, token


def _request(code, start, end):
    # Exact request_id from bulk_manifest.py and executable_manifest_v26.py.
    p = dict(dataset=_DATASET, data_id=code, start_date=start, end_date=end)
    return sha(encode(dict(mode='ENTITY_RANGE', capture=None, parameters=p,
                           endpoint='https://api.finmindtrade.com/api/v4/data',
                           source_version='FinMind_v4_native_history_v26')))


def _rows(blob, x, *, entity):
    _require(x['source'] == _SOURCE and x['dataset'] == _DATASET and x['archive_kind'] == 'gzip'
             and x.get('scope', 'frozen') == 'frozen' and not x.get('pre'), 'UNTRUSTED_SCOPE')
    _require(type(blob) is bytes and 0 < len(blob) == int(x['stored_bytes']) <= _LIMIT
             and sha(blob) == x['stored_sha256'], 'STORED_MISMATCH')
    size = int(x['one_level_expanded_bytes'])
    _require(0 < size <= (2 * 1024 * 1024 if entity else _LIMIT), 'SIZE_LIMIT')
    with gzip.GzipFile(fileobj=io.BytesIO(blob)) as f:
        raw = f.read(size + 1)
    _require(len(raw) == size and sha(raw) == x['expanded_sha256'], 'EXPANDED_MISMATCH')
    doc = load(raw)  # Reject duplicate JSON keys and non-finite constants.
    _require(type(doc) is dict and doc.keys() == {'status','msg','data'}
             and type(doc['status']) is int and doc['status'] == 200
             and doc['msg'] == 'success' and type(doc['data']) is list, 'INVALID_ENVELOPE')
    rows = doc['data']
    _require(rows, 'EMPTY_RESPONSE_UNCONFIRMED')
    _require(len(rows) <= (1096 if entity else 120000), 'ROW_LIMIT')
    return rows


def _row(row):
    _require(type(row) is dict and row.keys() == _REQUIRED, 'INVALID_FIELDS')
    day = _date(row['date'])
    code = row['stock_id']
    _require(type(code) is str and _TOKEN.fullmatch(code), 'INVALID_CODE')
    for key in (*FM_FIELDS, 'spread'):
        val = row[key]
        _require(type(val) in (int, Decimal) and len(str(val)) <= 48 and Decimal(val).is_finite()
                 and (not val or -15 <= Decimal(val).adjusted() <= 30)
                 and (key == 'spread' or val >= 0), 'INVALID_VALUE')
        if key in ('Trading_Volume','Trading_turnover'):
            _require(val == int(val), 'INVALID_COUNT')
    return day, code, tuple(row[k] for k in FM_FIELDS)


def _quote_risk(values):
    op, high, low, close, *activity = values
    return (not all((op, high, low, close)) or not low <= min(op,close) <= max(op,close) <= high
            or not all(activity))


def _day_values(day, code, meta, blob):
    _require(_bound_day(meta) == day, 'WRONG_DAY_REQUEST')
    seen, target = set(), None
    for row in _rows(blob, meta, entity=False):
        d, stock, values = _row(row)
        _require(d == day and stock not in seen, 'INVALID_DAY_KEY')
        seen.add(stock)
        if stock == code:
            target = values
    return target


def _partition(blob, x, report):
    start, end, token = _bounds(x)
    report.update(request_from=start, request_to=end, outside_research_window=end < '2000-01-01')
    rows = _rows(blob, x, entity=True)
    ids, positions, values = set(), defaultdict(list), {}
    for pos, row in enumerate(rows, 1):
        d, code, quote = _row(row)
        ids.add(code)
        _require(start <= d <= end and len(ids) == 1, 'ENTITY_OR_DATE_MISMATCH')
        _require(d not in values, 'DUPLICATE_DATE_CODE')
        values[d] = quote
        positions[d[:7]].append(pos)
    _require(_request(code, start, end) == token, 'ENTITY_REQUEST_MISMATCH')
    # Inclusive, 1-based positions in the original JSON data array. Dates may
    # be out of order. Each position is represented exactly once.
    groups = {}
    for month, offsets in sorted(positions.items()):
        runs = []
        for pos in offsets:
            if runs and runs[-1][1] + 1 == pos:
                runs[-1][1] = pos
            else:
                runs.append([pos, pos])
        groups[month] = runs
    _require(sorted(i for runs in groups.values() for a,b in runs for i in range(a,b+1))
             == list(range(1,len(rows)+1)), 'PARTITION_MISMATCH')
    report.update(source_sha256=x['stored_sha256'], records=len(rows), partition_corrected=True,
                  actual_month_row_spans=groups,
                  partition_sha256=sha(encode([x['stored_sha256'], groups])))
    return code, values


def repair_range(blob, x, days, read_day=None):
    """Return an evidence-only result. No writes or network calls in this module.

    days comes from market_index(index). read_day(meta) should only read a verified
    local original. Caller exceptions propagate to the batch controller. Matching
    provider observations never establish official coverage or PIT eligibility.
    """
    report = dict(status='REVIEW', partition_corrected=False, outside_research_window=None,
                  admissible=False, official_verified=False, release_authorized=False,
                  records=0, actual_month_row_spans={})
    errors = (KeyError, TypeError, AttributeError, ValueError, OSError, EOFError,
              ArithmeticError, RecursionError, zlib.error)
    try:
        code, values = _partition(blob, x, report)
    except _Issue as e:
        return dict(report, reason=str(e))
    except errors:
        return dict(report, reason='RANGE_DECODE_OR_BINDING_FAILED')
    counts, conflicts = Counter(), Counter()
    references = []
    for d, expected in sorted(values.items()):
        if _quote_risk(expected):
            counts['quote_review'] += 1
        if d not in days:
            counts['no_day_reference'] += 1
            continue
        if read_day is None:
            counts['reference_not_read'] += 1
            continue
        meta = days[d]
        day_bytes = read_day(meta)
        try:
            other = _day_values(d, code, meta, day_bytes)
        except (_Issue, *errors):
            counts['invalid_reference'] += 1
            continue
        references.append([d, meta['file_id'], meta['stored_sha256']])
        if other is None:
            counts['code_not_seen'] += 1
        elif other != expected:
            counts['disagree'] += 1
            conflicts.update(k for k, a, b in zip(FM_FIELDS, expected, other) if a != b)
        else:
            counts['same_display'] += 1
    report.update(counts=dict(counts), conflicting_fields=dict(conflicts),
                  references_sha256=sha(encode(references)), compared_fields=len(FM_FIELDS))
    reason = next((reason for k,reason in (
        ('invalid_reference','INVALID_DAY_REFERENCE'),
        ('disagree','PROVIDER_VALUE_CONFLICT'),
        ('code_not_seen','DAY_CODE_NOT_SEEN'),
        ('reference_not_read','DAY_REFERENCE_NOT_READ'),
        ('no_day_reference','NO_MARKET_DAY_OVERLAP' if counts['no_day_reference'] == len(values)
         else 'PARTIAL_MARKET_DAY_OVERLAP'),
        ('quote_review','QUOTE_SEMANTICS_UNCONFIRMED')) if counts[k]), None)
    if reason:
        return dict(report, reason=reason)
    return dict(report, status='MATCHED', reason='PROVIDER_ONLY_SEVEN_FIELDS')
