"""Durable attempt budgets and source-account scheduling policy."""
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import re

SOURCES = ('TWSE', 'TPEx', 'MOPS', 'TAIFEX', 'TDCC', 'NDC',
           'FinMind_Free', 'FinMind_Backer')


def encode(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False,
                      separators=(',', ':'), allow_nan=False).encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def stamp(now=None):
    return (now or datetime.now(timezone.utc)).isoformat(timespec='seconds')


def source_account(provider):
    # Deliberately conservative even when two distinct tokens are configured.
    return 'FinMind_shared' if provider.startswith('FinMind_') else provider


def retry_after(value, now):
    try:
        return min(86400, max(0, int(value)))
    except (ValueError, TypeError):
        try:
            t = parsedate_to_datetime(value)
            return min(86400, max(0, int((t - now).total_seconds())))
        except (ValueError, TypeError, OverflowError):
            return 900


def redact(value):
    text = str(value)
    text = re.sub(r'(?i)(bearer\s+)\S+', r'\1[REDACTED]', text)
    text = re.sub(r'(?i)((?:token|secret|api_key|password)[=:\s]+)[^\s&,]+',
                  r'\1[REDACTED]', text)
    return text[:1500]


def new_attempt_state(limit=3, inherited=None):
    if limit not in (3, 5):
        raise ValueError('UNAPPROVED_ATTEMPT_CONTRACT')
    inherited = inherited or {}
    unknown = bool(inherited and (not inherited.get('history_complete') or any(
                  inherited.get(k) is None for k in ('download', 'repair'))))
    def count(name, fallback=0):
        value = inherited.get(name, fallback)
        return None if value is None else int(value)
    return {'generation': count('generation', 0),
            'contract': 'LEGACY_DAILY_5_PLUS_5' if limit == 5 else 'GOV1_NEW_TOTAL_3',
            'incident_download': count('incident_download', inherited.get('download', 0)),
            'incident_repair': count('incident_repair', inherited.get('repair', 0)),
            'cycle_start_download': 0, 'cycle_start_repair': 0,
            'lifetime_download': count('download'),
            'lifetime_repair': count('repair'),
            'limit_download': limit, 'limit_repair': limit,
            'legacy': inherited, 'legacy_unknown': unknown,
            'recovery_evidence': []}


def can_attempt(a, phase):
    if phase not in ('download', 'repair'):
        raise ValueError('ATTEMPT_PHASE')
    if a.get('legacy_unknown'):
        return False
    used = sum(a['incident_' + x] - a.get('cycle_start_' + x, 0) for x in ('download', 'repair'))
    network_ok = (a.get('contract') != 'LEGACY_DAILY_5_PLUS_5' or
                  a['incident_download'] - a.get('cycle_start_download', 0) < a['limit_download'])
    return (not a.get('legacy_unknown') and network_ok and
            (a.get('contract') != 'GOV1_NEW_TOTAL_3' or used < 3) and
            a['incident_' + phase] - a.get('cycle_start_' + phase, 0) < a['limit_' + phase])


def reserve_attempt(a, phase):
    if not can_attempt(a, phase):
        raise ValueError('ATTEMPT_BUDGET_EXHAUSTED_OR_UNKNOWN')
    # In the inherited 5/5 contract, a repair refetch is also an actual
    # download. It spends both caps; five repairs never buy five extra GETs.
    if phase == 'repair' and a.get('contract') == 'LEGACY_DAILY_5_PLUS_5':
        a['incident_download'] += 1
        a['lifetime_download'] += 1
    a['incident_' + phase] += 1
    a['lifetime_' + phase] += 1
    return a['lifetime_' + phase]


def open_recovery(a, evidence, evidence_bytes):
    """An explicit, verified recovery event; a new run/date is never evidence."""
    allowed = {'CREDENTIAL_RECOVERED', 'QUOTA_RECOVERED', 'VALIDATOR_FIXED',
               'OFFICIAL_CORRECTION', 'SOURCE_RECOVERED', 'CAPABILITY_RECOVERED'}
    if (not isinstance(evidence, dict) or evidence.get('kind') not in allowed
            or evidence.get('sha256') != sha(evidence_bytes)
            or evidence.get('independently_verified') is not True
            or evidence['sha256'] in [x['sha256'] for x in a['recovery_evidence']]):
        raise ValueError('RECOVERY_EVIDENCE_REQUIRED')
    # The caller must run the relevant recovery verifier before this binding.
    a['generation'] += 1
    a['cycle_start_download'] = a['incident_download']
    a['cycle_start_repair'] = a['incident_repair']
    a['recovery_evidence'].append(evidence)


def defer_time(now, attempt, header=None):
    delay = max(retry_after(header, now) if header else 0,
                min(3600, 30 * 2 ** max(0, min(attempt - 1, 7))))
    return stamp(now + timedelta(seconds=delay))


def classify_issue(code, phase='', provider=None, *, context=None):
    """Operational severity is separate from financial acceptance.

    L0 proved no-op; L1 bounded auto repair; L2 isolated task; L3 affected
    provider/account paused; L4 unsafe master commit. This never certifies
    financial values or bypasses actual source authentication.
    """
    context = context or {}
    label = str(code).upper()
    if label in ('METADATA_ONLY_REVALIDATED', 'VERSION_METADATA_REVALIDATED',
                 'SAVED_RESULT_RECONCILED', 'EXACT_DUPLICATE_REUSED') and context.get('verified'):
        return dict(level='L0', scope='TASK', automatic=True, action='RECORD_CONTINUE')
    if context.get('master_ledger') or any(word in label for word in
        ('CHECKPOINT_CHAIN', 'WRITER_FENCE', 'STALE_WRITER', 'MASTER_LEDGER',
         'MULTIPLE_ROOTS', 'SUCCESSOR_SLOT_WON', 'STATE_REGRESSION',
         'CRITICAL_STATE', 'STATE_MANIFEST', 'ROOT_BINDING')):
        return dict(level='L4', scope='SYSTEM_COMMIT', automatic=False, action='RECONCILE_BEFORE_COMMIT')
    if label in ('SOURCE_HTTP_401', 'SOURCE_HTTP_403', 'CREDENTIAL_INVALID',
                 'FINMIND_AUTH_REQUIRED', 'BACKER_CAPABILITY_INVALID'):
        return dict(level='L3', scope='PROVIDER', automatic=False,
                    action='PAUSE_PROVIDER_UNTIL_RECOVERY_EVIDENCE')
    if label == 'SOURCE_HTTP_429' or 'RATE_LIMIT' in label:
        return dict(level='L1', scope='ACCOUNT', automatic=True, action='BOUNDED_BACKOFF')
    if 'BUDGET_EXHAUSTED' in label:
        return dict(level='L2', scope='TASK_OR_PARTITION', automatic=False,
                    action='PRESERVE_EXHAUSTED_INCIDENT_UNTIL_NEW_RECOVERY_EVIDENCE')
    transient_http = False
    if label.startswith('SOURCE_HTTP_'):
        try:
            http = int(label.rsplit('_', 1)[1])
            transient_http = http in (0, 408, 425) or 500 <= http <= 599
        except ValueError:
            pass
    if transient_http or any(word in label for word in
        ('TIMEOUT', 'TRANSPORT', 'CONNECTION', 'TRUNCATED', 'JSONDECODE',
         'CANDIDATE_READBACK_FAILED', 'ENCODING_RETRY', 'DOCUMENTED_ALIAS',
         'INTENT_RESULT_UNKNOWN', 'NATIVE_PUBLISH_DEFERRED')):
        return dict(level='L1', scope='TASK', automatic=True, action='BOUNDED_REPAIR')
    return dict(level='L2', scope='TASK_OR_PARTITION', automatic=False,
                action='QUARANTINE_PRESERVE_CONTINUE')
