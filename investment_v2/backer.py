"""Durable Backer-only circuit. No purchase API and no token substitution."""
import datetime as dt
import time
from . import finmind as fm
from .ledger import canonical,digest,stamp
from .startup import POLICY
from bronze_auto.policy import open_recovery
from bronze_auto.journal import StaleWriter,JournalError
from bronze_auto.sources import HttpClient

def closed(state):
    return state.get('backer',{}).get('state') in ('PAUSED','PROBING')

def due(state):
    return closed(state) and time.time()>=state['backer'].get('next_check',0)

def pause(b,reason,delay=None,task=None):
    gate=b.state.setdefault('backer',{})
    seconds=delay if delay is not None else POLICY['backer_probe_hours']*3600
    if not closed(b.state):
        gate['episode']=gate.get('episode',0)+1
        gate['since']=stamp()
    gate.update(state='PAUSED',reason=reason,next_check=time.time()+seconds)
    if task is not None:
        b.state['jobs'][task]['gate_episode']=gate['episode']
    b.commit('BACKER_PAUSED',reason=reason,episode=gate['episode'],key=task,
             next_check=gate['next_check'],level='L3')

def _canary():
    # Previously verified, small market-wide dataset. Never use a free single-ID call.
    day=POLICY['backer_probe_day']
    tasks,_=fm.plan(day,dt.datetime.fromisoformat(day+'T22:00:00'))
    t,=[t for t in tasks if t['dataset']=='TaiwanStockPER' and t['provider']==fm.BACK]
    if t['api_mode']!='MARKET_DAY' or t['entity']!='all' or 'data_id=' in t['request_url']:
        raise ValueError('NOT_A_PAID_PROBE')
    return t

def check(b,client=None,account=None):
    """A timed health observation, never a retry of a business task.
    Persist the next observation time before touching the provider. A lost reply
    leaves the gate closed. Recovery applies only to tasks held by this episode.
    """
    if not due(b.state):
        return not closed(b.state)
    from .engine import quota
    g=b.state['backer']
    g.update(state='PROBING',checked_at=stamp(),next_check=time.time()+POLICY['backer_probe_hours']*3600)
    g['observations']=g.get('observations',0)+1
    if not quota(b.state,'FinMind_shared'):
        pause(b,'PROBE_QUOTA_WAIT',3600)
        return False
    b.commit('BACKER_CHECK_INTENT',episode=g['episode'],observation=g['observations'])
    try:
        usage=(account or fm.account)(fm.BACK)
    except Exception:
        usage={'state':'UNKNOWN','reason':'USAGE_UNAVAILABLE'}
    if usage['state']!='OK' or (usage.get('remaining') or 0)<2:
        pause(b,usage.get('reason','UNPROVEN') if usage['state']!='OK' else 'CAPACITY_LOW',
              3600 if usage['state']=='QUOTA' else None)
        if usage['state']=='QUOTA':
            b.state['fm_wait_until']=time.time()+3600
            b.commit('FINMIND_ACCOUNT_COOLDOWN')
        return False
    if not quota(b.state,'FinMind_shared'):
        pause(b,'PROBE_QUOTA_WAIT',3600)
        return False
    b.commit('CAPABILITY_INTENT',episode=g['episode'],observation=g['observations'])
    try:
        t=_canary()
        reply=fm.prepare(t,(client or HttpClient(timeout=20)).request(t))
        validated=fm.verify(t,reply,reply['body'])
        if validated['status']!='ACCEPTED' or validated['row_count']<2:
            if validated['status']=='QUOTA':
                b.state['fm_wait_until']=time.time()+3600
            pause(b,validated['reason'],3600 if validated['status']=='QUOTA' else None)
            return False
        proof=dict(dataset=t['dataset'],period=t['period'],account=fm.BACK,
                   observed_at=stamp(),rows=validated['row_count'],response=digest(reply['body']),
                   keys=validated['meta']['native_key_sha256'],episode=g['episode'])
    except (StaleWriter,JournalError):
        raise
    except Exception:
        pause(b,'PROBE_UNPROVEN')
        return False
    # No body is published or used for research. A paid response proves this capability only.
    proof_bytes=canonical(proof)
    evidence=dict(kind='CAPABILITY_RECOVERED',sha256=digest(proof_bytes),independently_verified=True)
    resumed=0
    for k,r in b.state['jobs'].items():
        if r['provider']!=fm.BACK or r.get('gate_episode')!=g['episode']:
            continue
        if r['status']=='DEFERRED' and r.get('error',{}).get('stage') in ('FETCH','ACCOUNT'):
            a=b.state['attempts'][k]
            if r['error']['stage']=='FETCH' and not a.get('legacy_unknown'):
                open_recovery(a,evidence,proof_bytes)
            r.update(status='BRONZE' if r.get('bronze') else 'READY',after=0)
            resumed+=1
    g.update(state='ACTIVE',last_proof=proof,next_check=None,reason='PAID_ROUTE_CONFIRMED')
    b.commit('BACKER_RECOVERED',evidence=evidence,proof=proof,resumed=resumed)
    return True
