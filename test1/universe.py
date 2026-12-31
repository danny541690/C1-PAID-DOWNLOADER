"""Conservative local expectations. Observed periods are NOT trading calendars."""
from collections import Counter
from datetime import date,datetime
from .jarvis.plan import threshold
from .jarvis.verify import require

BLOCKS = {
    'TWSE': ('trading_sessions','listed_security_intervals','native_units'),
    'TPEx': ('trading_sessions','otc_security_intervals','native_units'),
    'TAIFEX': ('session_calendar','contract_intervals','expiry_and_session'),
    'TDCC': ('weekly_release_calendar','dated_security_and_tier_definition'),
    'MOPS': ('filing_due_dates','issuer_intervals','amendments'),
    'NDC': ('indicator_release_calendar','vintage','native_units'),
    'FinMind_Backer': ('entitled_dataset_mode','official_or_vendor_universe','unit_bridge'),
    'FinMind_Free': ('confirmed_official_gaps','unit_bridge'),
    'XQ_Manual': ('manual_export_scope','dated_stock_lot_units','trading_sessions')
}


def expected(calendar, identities, market, fields, observed, critical=False):
    """Inputs must be pre-verified against frozen, authoritative references."""
    if not calendar or not identities or not fields or not all(
            r.get('verified') is True and r.get('evidence') for r in calendar+identities):
        return dict(E=None,V=None,decision='UNKNOWN',research='HOLD')
    keys=set()
    days=set()
    for c in calendar:
        if c['market']!=market:
            continue
        d=date.fromisoformat(c['day'])
        require(d not in days and type(c['open']) is bool,'CALENDAR_CONFLICT')
        days.add(d)
        if not c['open']:
            continue
        for r in identities:
            if r['market']!=market:
                continue
            start=date.fromisoformat(r['start'])
            end=date.max if r['end'] is None else date.fromisoformat(r['end'])
            require(start<=end,'INTERVAL')
            if start<=d<=end:
                for f in fields:
                    key=(c['day'],market,r['security'],f)
                    require(key not in keys,'IDENTITY_OVERLAP')
                    keys.add(key)
    if not keys:
        return dict(E=None,V=None,decision='UNKNOWN',research='HOLD')
    freq=Counter(observed)
    good={k for k,v in freq.items() if v==1 and k in keys}
    return dict(E=len(keys),V=len(good),missing_or_invalid=sorted(keys-good),
                decision=threshold(keys,good,critical or len(good)!=len(freq)),
                research='HOLD')


def pit(row, as_of):
    if not all(row.get(k) for k in ('observed','published','received','accepted','evidence','unit_proof','identity_proof')):
        return False
    times=[datetime.fromisoformat(t) for t in [row[k] for k in ('observed','published','received','accepted')]+[as_of]]
    return all(t.utcoffset() is not None for t in times) and all(a<=b for a,b in zip(times,times[1:]))
