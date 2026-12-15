"""QA004 isolated recovery. No credentials, file writes or retry loops.

The caller binds the frozen ledger, checks the parent and epoch of each receipt,
and enforces access, rate and attempt limits in its callbacks. None is reserved
for a confirmed absence. Control-flow exceptions must reach the controller.
"""
import re

from . import inspect_file, market, refetch
from .baseline import UNCONFIRMED
from .inventory import LANES, encode, quote, sha
from .public import PublicUnavailable

_DENY = {'NOT_PRIVATE_OR_READABLE', 'PATH_CHANGED', 'INCOMPLETE_TREE', 'NO_VERIFIED_ACCESS',
         'LIVE_VERSION_DRIFT', 'SIZE_LIMIT', 'NOT_IN_FROZEN_INDEX', 'RESOURCE_LIMIT_REVIEW',
         'ZIP_UNSAFE_MEMBER', 'ZIP_ENCRYPTED', 'ZIP_NAME_DUPLICATED', 'ZIP_RECEIPT_CONFLICT'}
_DAMAGE = {'MAPPED_MISSING', 'STORED_SHA256_MISMATCH', 'METADATA_MISMATCH',
           'READ_FAILED', 'STORED_BYTES_MISMATCH', 'CONTAINER_KIND_MISMATCH'}
_CONTENT = {'EMPTY_BLOB', 'CONTAINER_CORRUPT', 'EMPTY_ZIP', 'ZIP_TRUNCATED',
            'UPSTREAM_BLOCK_OR_ERROR', 'API_ERROR', 'EMPTY_PAYLOAD', 'PAYLOAD_PARSE_ERROR',
            'MEMBER_PARSE_ERROR', 'ZIP_MEMBER_CORRUPT', 'FINMIND_API_RESPONSE', 'FINMIND_NOT_JSON'}
_HTTP = {'ACCESS_PAUSED', 'CIRCUIT_OPEN', 'EXHAUSTED', 'HTTP_REVIEW',
         'INVALID_SIZE', 'RETRY_LATER', 'URL_NOT_APPROVED'}


def _result(status, reason, raw=b'', **facts):
    if raw:
        facts.update(bytes=len(raw), sha256=sha(raw))
    return dict(facts, status=status, reason=reason, activated=False,
                admissible=False, raw_conversion=False), raw


def _review(reason, **facts):
    return _result('REVIEW', reason, **facts)


def _same(x, b):
    return isinstance(b, bytes) and len(b) == int(x['stored_bytes']) and sha(b) == x['stored_sha256']


def _exact(x, raw, origin):
    """Matching transport bytes alone are not evidence of valid file contents."""
    check = inspect_file.inspect_blob(raw, x)
    if check['status'] != 'ERROR' and quote(x):
        extra = market.inspect_market(raw, x)['issues']
        if extra:
            check.update(status='REVIEW', issues=sorted(set(check['issues'] + extra)))
    facts = dict(origin=origin, byte_exact=True, validation=check)
    if check['status'] == 'PASS' and not check['issues'] and check['records'] > 0:
        return _result('EXACT', 'EXACT_REVERIFIED', raw, **facts)
    return _review('EXACT_CONTENT_ERROR' if check['status'] == 'ERROR'
                   else 'EXACT_CONTENT_PENDING', **facts)


def _bound_fix(x, remedy, info, body):
    if not isinstance(info, dict) or not isinstance(body, bytes) or not body:
        return False
    h = sha(body)
    origin = info.get('recovery_origin')
    if origin not in ('FROZEN_ORIGINAL', 'UPSTREAM'):
        return False
    if origin == 'FROZEN_ORIGINAL':
        if info.get('status') != 'EXACT_RECOVERED_IN_QUARANTINE' or h != x['stored_sha256']:
            return False
    elif (info.get('status') not in ('EXACT', 'CANDIDATE', 'REPEATED_SOURCE_ERROR')
          or info.get('bytes') != len(body)):
        return False
    name = 'fix-' + sha(encode([x['file_id'], origin, h])) + '.zip'
    return (origin == remedy.get('origin')
            and name == remedy.get('archive') == info.get('receipt_name')
            and info.get('original_source') == x['file_id']
            and info.get('original_destination') == x['destination']
            and info.get('frozen_sha256') == x['stored_sha256']
            and info.get('attachment_sha256') == {'response.bin': h}
            and h == remedy.get('response_sha256') == info.get('sha256')
            and info.get('status') == remedy.get('status')
            and all(info.get(k) is False for k in ('activated', 'admissible', 'raw_conversion')))


def _official(x, evidence, get):
    """Resolve one exact historical route before asking for a durable GET."""
    if x['source'] not in ('TWSE', 'TPEx', 'MOPS'):
        return _review('OFFICIAL_REQUEST_NOT_PROVEN')
    try:
        cat, period, url, member = refetch._request(x, evidence)
        if not refetch.is_allowed_url(url):
            return _review('OFFICIAL_ROUTE_DENIED')
        if member:
            members = x.get('zip_members', [])
            payload = [m for m in members if m['member_name'] != 'manifest.json']
            if len(members) != 2 or len(payload) != 1 or payload[0]['sha256'] != member:
                return _review('OFFICIAL_MEMBER_UNBOUND')
    except refetch._Review as exc:
        return _review(str(exc))
    except Exception:
        return _review('OFFICIAL_REQUEST_INVALID')
    # Keep the actual callback outside refetch.refetch's broad transport handler.
    try:
        raw = get(url)
    except PublicUnavailable as exc:
        return _review(str(exc) if str(exc) in _HTTP else 'PUBLIC_UNAVAILABLE')
    except OSError:
        return _review('PUBLIC_TRANSPORT_FAILURE')
    if not isinstance(raw, bytes) or not 0 < len(raw) <= refetch._MAX:
        return _review('PUBLIC_RESPONSE_SIZE')
    try:
        refetch._validate(x['source'], cat, period, raw)
    except refetch._Review as exc:
        return _review(str(exc))
    except Exception:
        return _review('OFFICIAL_RESPONSE_INVALID')
    if not member and _same(x, raw):
        result, valid = _exact(x, raw, 'OFFICIAL')
        result.update(source_url=url, category=cat, period=period)
        return result, valid
    if member and sha(raw) == member:
        return _review('SAME_MEMBER_UNRESOLVED', source_url=url, original_member_sha256=member)
    # A refreshed member is not a repaired ZIP. A new version never becomes EXACT.
    return _result('CANDIDATE', 'NEW_MEMBER_REVIEW' if member else 'NEW_VERSION_REVIEW',
                   raw, byte_exact=False, origin='OFFICIAL', source_url=url,
                   category=cat, period=period, original_member_sha256=member,
                   scope='ZIP_MEMBER_ONLY' if member else 'ORIGINAL_RESPONSE')


def recover(x, r, current, original, candidate, get):
    """Return (safe JSON detail, bytes) for one verified QA003 file receipt.

    current() and original() read the two pinned Drive IDs. candidate() returns
    (unboxed QA003 receipt, response.bin) only for an existing linked fix.
    get(url) is a credential-free, no-redirect, journalled public transport.
    A nonempty result is still isolated and must be written and read back.
    """
    try:
        issues = set(r['issues']) | set(r.get('pre', ())) | set(x.get('pre', ()))
        if ('COPY_RESULT_UNKNOWN' in issues or not x.get('destination') or not x.get('file_id')
                or not isinstance(x['destination'], str)
                or sha(x['file_id'].encode()) == UNCONFIRMED):
            return _review('COPY_RESULT_UNKNOWN')
        keys = ('file_id', 'source', 'destination', 'relative_path', 'folder_period',
                'dataset', 'stored_sha256')
        if (r['scope'] != 'frozen' or x.get('scope', 'frozen') != 'frozen'
                or x['source'] not in LANES or x['destination'] == x['file_id']
                or any(r[k] != x[k] for k in keys)
                or not re.fullmatch('[0-9a-f]{64}', x['stored_sha256'])
                or not 0 <= int(x['stored_bytes']) == int(r['stored_bytes']) <= inspect_file.MAX_ITEM):
            return _review('RECOVERY_BINDING_MISMATCH')
        remedy = r.get('remedy', {})
        if r['status'] not in ('ERROR', 'HOLD') or issues & _DENY:
            return _review('RECOVERY_OUT_OF_SCOPE')
        if not isinstance(remedy, dict):
            return _review('RECOVERY_RECEIPT_INVALID')
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return _review('RECOVERY_RECEIPT_INVALID')

    if 'archive' in remedy:
        if not re.fullmatch(r'fix-[0-9a-f]{64}\.zip', str(remedy['archive'])):
            return _review('QA003_ARCHIVE_INVALID')
        saved = candidate()
        if saved is None:
            return _review('QA003_ARCHIVE_MISSING')
        if not isinstance(saved, tuple) or len(saved) != 2 or not _bound_fix(x, remedy, *saved):
            return _review('QA003_ARCHIVE_MISMATCH')
        info, raw = saved
        if not _same(x, raw):
            # Do not redownload or promote a revised QA003 response.
            return _review('QA003_DIFFERENT_VERSION', byte_exact=False, prior_sha256=sha(raw))
        return _exact(x, raw, 'QA003')

    if not issues & (_DAMAGE | _CONTENT):
        return _review('NO_PHYSICAL_REPAIR_EVIDENCE')
    b = current()
    if b is not None and not isinstance(b, bytes):
        return _review('CURRENT_READ_INVALID')
    if b is not None and r.get('observed_sha256') and sha(b) != r['observed_sha256']:
        return _review('CURRENT_DRIFT')
    origin = 'CURRENT'
    if not _same(x, b):
        origin = 'FROZEN_ORIGINAL'
        b = original()
        if b is not None and not _same(x, b):
            return _review('ORIGINAL_DRIFT')
    if b is not None:
        info, exact = _exact(x, b, origin)
        errors = set(info['validation']['issues'])
        if (info['validation']['status'] != 'ERROR' or not errors & _CONTENT or errors & _DENY):
            return info, exact
    return _official(x, b or b'', get)
