"""Pure planning helpers; no permissions or network operations."""
from datetime import datetime
from .verify import require

def routing(*,manual=False,unknown_write=False,valid_local=False,receipt=False,
            changed=False,gap_proven=False,checkpoint=False,attempts=0,limit=3):
    if unknown_write:return 'RESOLVE_RECEIPT'
    if valid_local:
        if changed or not receipt:return 'VERIFY_LOCAL'
        return 'SKIP' if checkpoint else 'COMMIT_RECEIPT_ONLY'
    if not gap_proven:return 'CHECK_EXPECTATION'
    if manual:return 'WAIT_MANUAL'
    if attempts>=limit:return 'HOLD_BUDGET'
    return 'REQUEST_HUB_ONLY'

def impact(days,changed_day,window,kind='rolling'):
    require(days==sorted(set(days)) and changed_day in days and window>0,'INVALID_CALENDAR_OR_WINDOW')
    for d in days: datetime.strptime(d,'%Y%m%d')
    i=days.index(changed_day)
    require(kind in ('rolling','rank','recursive'),'UNKNOWN_FEATURE')
    end=len(days) if kind=='recursive' else min(i+window,len(days))
    return dict(context=days[max(0,i-window+1):i], outputs=days[i:end],
                universe='ALL_ELIGIBLE' if kind=='rank' else 'AFFECTED_KEYS',
                insufficient_history=i<window-1)

def visible(versions,asof):
    def stamp(s):
        dt=datetime.fromisoformat(s)
        require(dt.tzinfo is not None,'TIMEZONE_REQUIRED')
        return dt
    cut=stamp(asof)
    rows=[x for x in versions if x.get('accepted') and x.get('known_at') and stamp(x['known_at'])<=cut]
    if not rows:return None
    latest=max(stamp(x['known_at']) for x in rows)
    winners=[x for x in rows if stamp(x['known_at'])==latest]
    require(len(winners)==1,'REVISION_TIE')
    return winners[0]

def threshold(expected,matched,critical=False):
    if expected is None or not expected:return 'UNKNOWN'
    e,m=set(expected),set(matched)
    require(m<=e,'OUTSIDE_DENOMINATOR')
    if critical:return 'HOLD'
    if len(m)==len(e):return 'PASS_SCOPE'
    return 'PARTIAL_DEFER' if 100*len(m)>=99*len(e) else 'PARTIAL_REPAIR'
