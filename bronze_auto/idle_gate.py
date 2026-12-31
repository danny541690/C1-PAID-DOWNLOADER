"""Conservative no-work decision after the real planner and intent reconciliation.

A successful history scan of *this sealed register* is only a routing fact. It
does not accept Bronze or suppress the Investment V1 inventory consumer.
"""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from .policy import encode, sha, stamp
from .scheduler import lane_for


def history_done(state):
    legacy = state.get('imports', {}).get('legacy', {})
    total = state.get('imports', {}).get('campaign_migration', {}).get('total')
    return (bool(legacy.get('ordered_register')) and not state.get('pending_history_batch')
            and type(total) is int and total >= 0 and state.get('history_cursor') == total
            and state.get('history_summary', {}).get('total') == total)


def review_due(c):
    if not (c.repair_enabled and c.history_enabled and
            c.lanes.get('history_repair', {}).get('enabled', True)):
        return False
    plan = c.state.get('price_review_v1')
    return plan is None or plan['cursor'] < plan['end']


def window(now):
    # All current provider cutoff_for() times are whole hours in Taipei.
    return now.astimezone(ZoneInfo('Asia/Taipei')).strftime('%Y-%m-%dT%H')


def work_reason(c, reconciliation, planned_at):
    """Return None only when no dispatch, recovery or acceptance is due."""
    s = c.state
    now = c.clock()
    if not planned_at or window(now) != window(planned_at):
        return 'REPLAN'
    if (not reconciliation or reconciliation.get('requires_reconciliation', True)
            or any(reconciliation.get(k) for k in ('pending_write', 'unresolved_intents',
                                                   'unlinked_events', 'artifact_issues'))
            or s.get('pending_history_batch') or s.get('current_artifact_issues')):
        return 'RECONCILE'
    for row in s['tasks'].values():
        status = row.get('status')
        if status in ('IN_FLIGHT', 'UNRESOLVED_INTENT') or row.get('publication_pending'):
            return 'RECONCILE'
        if status == 'CAPTURED':
            return 'ACCEPT'
        if status == 'CAPTURED_HOLD' and row.get('pending_ref') and row.get('last_validation_revision') != c.revision:
            return 'REVALIDATE'
        if status not in ('PENDING', 'RETRY'):
            continue
        task = row['task']
        provider = task['provider']
        if (s['provider_circuit'].get(provider, {}).get('state') == 'PAUSED' or
                s['dataset_circuit'].get(provider + '|' + task['dataset'], {}).get('state') == 'PAUSED'):
            continue
        lane = lane_for(row, now)
        if (not c.lanes.get(lane, {}).get('enabled', True)
                or (lane.startswith('latest_') and not c.daily_enabled)
                or (lane.startswith('history_') and not c.history_enabled)
                or (lane.endswith('_repair') and not c.repair_enabled)):
            continue
        if row.get('next_due'):
            try:
                if datetime.fromisoformat(row['next_due'].replace('Z', '+00:00')) > now:
                    continue
            except (AttributeError, ValueError, TypeError):
                return 'UNPROVEN_DUE'
        return 'DISPATCH'
    if not getattr(c, 'inheritance', None) and not getattr(c, 'prefix_deferred', False):
        return 'ADOPTION'
    if c.history_enabled and not s.get('maintenance', {}).get('history_paused'):
        if not history_done(s) or not s.get('historical_planning', {}).get('completed'):
            return 'HISTORY'
        ref = s['historical_planning'].get('receipt')
        if not ref or s.get('route_consumer', {}).get('revision') != sha(encode([ref['sha256'], c.revision])):
            return 'ROUTES'
    if review_due(c):
        return 'PRICE_REVIEW'
    return None


def business_digest(c):
    """Exclude runner timestamps and progress views. Include changed task inputs."""
    state = c.state
    ctx = state['startup_context']
    return sha(encode([c.revision, ctx['rules_sha256'], ctx['config_sha256'],
                       [(x['name'], x['original_id'], x['sha256']) for x in ctx['documents']],
                       {key: state.get(key) for key in (
                           'tasks', 'attempts', 'backlog', 'acceptance', 'catalog', 'catalog_resolutions',
                           'epochs', 'published', 'manifests', 'receipts', 'downstream_manifests',
                           'history_cursor', 'gap_receipts', 'provider_circuit', 'dataset_circuit',
                           'active_controls', 'dataset_report', 'ledger_views', 'last_report', 'maintenance')}]))


def can_reuse(c, event, closed_before, reconciliation, planned_at):
    if (event != 'schedule' or not closed_before or not c.state.get('last_report')
            or work_reason(c, reconciliation, planned_at)):
        return False
    anchor = c.state.get('idle_baseline') or {}
    try:
        age = c.clock() - datetime.fromisoformat(anchor['checked_at'])
    except (KeyError, ValueError, TypeError):
        return False
    # Never slide the time window on an idle run. The existing official
    # publication projection expires after six hours.
    return (timedelta(0) <= age < timedelta(hours=6)
            and anchor.get('business_sha256') == business_digest(c))


def set_baseline(c, checked_at):
    c.state['idle_baseline'] = dict(checked_at=stamp(checked_at), business_sha256=business_digest(c))


def counters(state):
    """Reservations and acceptance attempts are work, never rows accepted."""
    return {'source_reservations': state.get('dispatch_sequence', 0),
            'acceptance_starts': sum(n for lane, n in state.get('lane_served', {}).items()
                                     if lane.endswith('_acceptance')),
            'health_reservations': sum(x.get('attempts', 0)
                                       for x in state.get('capability_health', {}).values())}


def backer_paused(state):
    if state.get('provider_circuit', {}).get('FinMind_Backer', {}).get('state') == 'PAUSED':
        return True
    return any(k.startswith('FinMind_Backer|') and v.get('state') == 'PAUSED'
               for k, v in state.get('dataset_circuit', {}).items())
