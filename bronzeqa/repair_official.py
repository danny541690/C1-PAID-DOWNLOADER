"""Recheck public evidence after proven transport failures. No publication or paid API."""
from types import SimpleNamespace
import http.client
from . import coverage, daily, history, refetch
from .inventory import need, pinned, sha
from .public import PublicUnavailable

_days = {}
_groups = {}
_identity = frozenset()
_TRANSPORT = {'ACCESS_PAUSED', 'CIRCUIT_OPEN', 'RETRY_LATER', 'EXHAUSTED',
              'HTTP_REVIEW', 'INVALID_SIZE', 'URL_NOT_APPROVED'}


def bind_official(round2, queue, *, verified_identity_days=()):
    """Use immutable reference evidence. No QA003 record itself certifies identity.

    Only a future trusted security-master verifier may supply an independent set
    of (market, code, date) identities. The deployed QA004 caller supplies none.
    """
    global _days, _groups, _identity
    _days, _groups, _identity = {}, {}, frozenset()
    calendar, prior = coverage._calendar(pinned(round2, 'round2'))
    groups = history.groups(pinned(queue, 'queue'))
    need(len(groups) == 7106 and sum(len(g['dates']) for g in groups) == 130747,
         'OFFICIAL_QUEUE_SIZE')
    days = {}
    for pair, basis in calendar.items():
        if basis == 'BOTH_CALENDARS':
            days[pair] = 'BOTH_CALENDARS'
        elif prior.get(pair, 0) > 0:
            days[pair] = 'PRIOR_OFFICIAL_POSITIVE'
    ids = frozenset(verified_identity_days)
    if ids:
        allowed = {(g['market'], g['stock_id'], d) for g in groups for d in g['dates']
                   if (g['market'], d) in days}
        need(ids <= allowed, 'OFFICIAL_IDENTITY_SCOPE')
    _days, _groups, _identity = days, {g['key']: g for g in groups}, ids


def _route(kind, r):
    """Construct a fresh URL, never follow a receipt-supplied route."""
    if not isinstance(r, dict) or r.get('admissible') is not False or r.get('status') != 'HOLD':
        return 'PRIOR_RESULT_OR_SCOPE', None
    if r.get('issues') not in (['EXHAUSTED'], ['DAILY_UNAVAILABLE']):
        return 'PRIOR_NOT_TRANSIENT', None
    base = {'key', 'issues', 'status', 'admissible'}
    if kind == 'daily':
        if set(r) != base | {'date', 'market', 'url', 'basis'}:
            return 'DAILY_RECEIPT_MISMATCH', None
        m, d = r['market'], r['date']
        if (m not in daily.ROUTES or not coverage._date(d) or r['key'] != m + '_' + d
                or not daily.ROUTES[m][0] <= d < daily._today()
                or r['basis'] not in daily.BASIS[:2] or _days.get((m, d)) != r['basis']):
            return 'DAY_PROOF_REQUIRED', None
        url = refetch._build(m, daily.ROUTES[m][1], d)
        if url == r['url'] and refetch.is_allowed_url(url):
            return url, r
        return 'DAILY_URL_MISMATCH', None
    if kind == 'history':
        if (set(r) != base | {'original_dates', 'tier', 'prior_refs', 'utc', 'identity_verified',
                               'pending_dates', 'covered_dates'} or r['identity_verified'] is not False
                or r['issues'] != ['EXHAUSTED'] or r['prior_refs'] != {} or r['covered_dates'] != []):
            return 'HISTORY_RECEIPT_MISMATCH', None
        g = _groups.get(r['key'])
        if not g or g['tier'] != r['tier'] or not g['dates'] == r['original_dates'] == r['pending_dates']:
            return 'HISTORY_KEY_MISMATCH', None
        if not all((g['market'], g['stock_id'], d) in _identity for d in g['dates']):
            return 'HISTORY_IDENTITY_REQUIRED', None
        url = history.url_for(g)
        if history.is_allowed_url(url):
            return url, g
    return 'OFFICIAL_SCOPE', None


def _safe_route(kind, r):
    try:
        return _route(kind, r)
    except (ValueError, TypeError, AttributeError, KeyError, IndexError, refetch._Review):
        return 'OFFICIAL_RECEIPT_INVALID', None


def can_retry(kind, r):
    return _safe_route(kind, r)[1] is not None


def official_retry(kind, r, get):
    """One journalled callback at most. Stop and orchestration exceptions propagate."""
    def review(code):
        return dict(status='REVIEW', reason=code, activated=False, admissible=False,
                    raw_conversion=False), b''

    url, request = _safe_route(kind, r)
    if request is None:
        return review(url)
    try:
        raw = get(url, exact=url) if kind == 'history' else get(url)
    except PublicUnavailable as exc:
        return review(str(exc) if str(exc) in _TRANSPORT else 'PUBLIC_UNAVAILABLE')
    except (OSError, http.client.HTTPException) as exc:
        if getattr(exc, 'code', None) in (401, 403, 429, 451):
            return review('ACCESS_PAUSED')
        return review('PUBLIC_TRANSPORT_FAILURE')
    if not isinstance(raw, bytes) or not 0 < len(raw) <= 12000000:
        return review('PUBLIC_RESPONSE_SIZE')
    if raw.lstrip().startswith(b'<'):
        return review('PUBLIC_HTML_REVIEW')
    if kind == 'daily':
        check, saved = daily.probe(request, SimpleNamespace(get=lambda u: raw if u == url else None))
        if not saved or check['status'] != 'CANDIDATE' or check.get('sha256') != sha(raw):
            return review('DAY_RECHECK_FAILED')
    else:
        check = history.verify(request, raw)
        if (check['status'] not in ('PARTIAL', 'VERIFIED') or not check['covered_dates']
                or check['sha256'] != sha(raw)):
            return review('HISTORY_RECHECK_FAILED')
    return dict(status='CANDIDATE', reason='OFFICIAL_REVIEW_REQUIRED', activated=False,
                admissible=False, raw_conversion=False, source_url=url, key=r['key'],
                bytes=len(raw), sha256=sha(raw), validation=check), raw
