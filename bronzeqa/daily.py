"""Evidence-backed daily refresh queue. Candidates never change source files."""
from datetime import datetime, timezone, timedelta
from decimal import Decimal

from . import coverage, refetch
from .market import FM_TITLE, inspect_market, sha
from .public import PublicUnavailable

ROUTES = {'TWSE': ('2004-02-11', 'prices_indices'), 'TPEx': ('2007-04-21', 'prices')}
BASIS = ('BOTH_CALENDARS', 'PRIOR_OFFICIAL_POSITIVE', 'FM_FULL_AND_OTHER_MARKET')


def _today():
    return datetime.now(timezone(timedelta(hours=8))).date().isoformat()


def pending(compact, round2):
    """A REVIEW can prevent a duplicate request but cannot justify a new one."""
    calendar, prior = coverage._calendar(round2)
    observed, reliable = set(), set()
    full = set()
    today = _today()
    for row in compact:
        src = row.get('source')
        if row.get('status') not in ('PASS', 'REVIEW'):
            continue
        trusted = row['status'] == 'PASS' and not row.get('issues')
        dates = {d for d in (row.get('market_days') or []) if coverage._date(d)}
        if src in ROUTES:
            observed.update((src, d) for d in dates)
            if trusted:
                reliable.update((src, d) for d in dates)
        elif src == coverage.FM and trusted and row.get('dataset') in (None, '', 'TaiwanStockPrice'):
            name = str(row.get('relative_path') or '').rsplit('/', 1)[-1]
            match = FM_TITLE.match(name)
            if match and match[1] == 'MARKET_DAY' and match[2] == match[3] and dates == {match[2]}:
                full.add(match[2])
    planned = {}
    for key, label in calendar.items():
        if label == BASIS[0]:
            planned[key] = BASIS[0]
        elif prior.get(key, 0) > 0:
            planned[key] = BASIS[1]
    for src, d in reliable:
        if d in full:
            other = 'TPEx' if src == 'TWSE' else 'TWSE'
            planned.setdefault((other, d), BASIS[2])
    return [dict(key=src + '_' + d, market=src, date=d, basis=basis)
            for (src, d), basis in sorted(planned.items())
            if (src, d) not in observed and ROUTES[src][0] <= d < today]


def probe(g, net):
    """Fetch a single allowlisted venue/day. Invalid bytes never leave this call."""
    info = {k:g.get(k) for k in ('key', 'market', 'date', 'basis')}
    info.update(admissible=False, status='HOLD', issues=['DAILY_SCOPE'])
    market, d = info['market'], info['date']
    if (market not in ROUTES or not coverage._date(d) or
            not ROUTES[market][0] <= d < _today() or info['key'] != market + '_' + d
            or info['basis'] not in BASIS):
        return info, b''
    cat = ROUTES[market][1]
    try:
        url = refetch._build(market, cat, d)
        if not refetch.is_allowed_url(url):
            return info, b''
    except (refetch._Review, ValueError):
        return info, b''
    info['url'] = url
    try:
        raw = net.get(url)
    except (PublicUnavailable, OSError) as exc:
        code = str(exc) if isinstance(exc, PublicUnavailable) else ''
        info['issues'] = [code if code in {
            'ACCESS_PAUSED','CIRCUIT_OPEN','RETRY_LATER','EXHAUSTED','HTTP_REVIEW','INVALID_SIZE'
        } else 'DAILY_UNAVAILABLE']
        return info, b''
    failure = 'DAILY_INVALID_SIZE'
    if isinstance(raw, bytes) and 0 < len(raw) <= 12000000:
        try:
            failure = 'DAILY_INVALID_RESPONSE'
            refetch._validate(market, cat, d, raw)
            report = inspect_market(raw, {'source':market, 'dataset':cat,
                                         'folder_period':d[:7], 'file_id':info['key']})
            rows = report['rows']
            failure = 'DAILY_MARKET_OR_DATE'
            if not report['issues'] and rows and all(r[0] == d and r[2] == market for r in rows):
                positive = sum(bool(r[8]) and Decimal(r[8]) > 0 for r in rows)
                failure = 'DAILY_NO_POSITIVE_CLOSE'
                if positive:
                    if hasattr(net, 'mark_valid'):
                        net.mark_valid(url)
                    info.update(status='CANDIDATE', issues=['DAILY_REVIEW_REQUIRED'],
                                sha256=sha(raw), bytes=len(raw), positive_rows=positive)
                    return info, raw
        except (refetch._Review, TypeError, ValueError, KeyError, IndexError, AttributeError,
                ArithmeticError, RecursionError):
            pass
    if isinstance(raw,bytes) and raw.lstrip().startswith(b'<') and hasattr(net, 'mark_invalid'):
        net.mark_invalid(url)
    info.update(status='ERROR', issues=[failure])
    return info, b''
