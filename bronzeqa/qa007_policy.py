"""QA007 reference policy. Inputs are already authenticated, normalized evidence.
No I/O. Does not itself attest a source document, run a download or authorize RAW.
"""
from collections import Counter
from datetime import datetime,date
from decimal import Decimal
from dataclasses import dataclass
from hashlib import sha256
import re,json
OFFICIAL=frozenset(('TWSE','TPEx','TAIFEX','NDC','MOPS','TDCC'))
VENDORS=frozenset(('FinMind_Free','FinMind_Backer'))
LANES=OFFICIAL|VENDORS
CHECKS=frozenset(('inventory','contract','universe','identity','units','pit','lineage','stable_snapshot','replay','exceptions_accounted'))
def digest(obj):
    return sha256(json.dumps(obj,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def valid_hash(x):
    return isinstance(x,str) and bool(re.fullmatch('[0-9a-f]{64}',x))
def ticket(batch,kind,key):
    return digest(['qa004',batch,kind,key])
def intake(path,actual_sha):
    """Classify D1 additions, preserve non-D1 legacy and hold unknown paths."""
    p=path.split('/')
    if len(p)!=4 or p[1] not in LANES or not re.fullmatch(r'[0-9]{4}',p[0]) or not re.fullmatch(p[0]+r'-(0[1-9]|1[0-2])',p[2]):
        return 'UNKNOWN_PATH'
    if not p[-1].startswith('D1_'):return 'LEGACY_CHECK'
    r=re.fullmatch(r'D1_([A-Za-z0-9_]+)_(\d{4}-\d\d(?:-\d\d)?)_([a-f0-9]{64})\.(json|csv|html|zip)',p[-1])
    if not r or r[3]!=actual_sha or r[2][:7]!=p[2]:return 'D1_HOLD'
    try:date.fromisoformat(r[2]+('-01' if len(r[2])==7 else ''))
    except ValueError:return 'D1_HOLD'
    if p[1]=='FinMind_Free' and not re.fullmatch(r'price_[0-9]{4,6}',r[1]):return 'D1_HOLD'
    if p[1]=='FinMind_Backer' and not r[1].startswith('Taiwan'):return 'D1_HOLD'
    return 'D1_CONTENT_CHECK'
def schedule(reason,*,local=False,attempts=0,confirmed=False,allowlisted=False):
    """Calls, including failures, count across runs. Caller must persist intent before sending."""
    if reason in {'COPY_RESULT_UNKNOWN','REQUEST_RESULT_UNKNOWN','PERSISTENCE_UNKNOWN'}:return 'HOLD_NO_RESEND'
    if reason in {'401','403','429','SOURCE_BLOCK','CREDENTIALS'}:return 'PAUSE_SOURCE'
    if reason in {'OFFICIAL_VERIFIED','NOT_DUE','NOT_APPLICABLE'}:return 'NO_REQUEST'
    if local is True:return 'CHECK_LOCAL_FIRST'
    if reason in {'TIMEOUT','TEMPORARY_5XX','CORRUPT','CONFIRMED_MISSING','WRONG_PERIOD'}:
        if confirmed is not True or allowlisted is not True:return 'REVIEW'
        if type(attempts)!=int or attempts<0 or attempts>=3:return 'HOLD_LIMIT'
        return 'OFFICIAL_CANDIDATE_ONLY'
    return 'REVIEW'

@dataclass(frozen=True)
class Key:
    dataset:str
    market:str
    identity:str
    period:str
    field:str
    basis:str
    unit:str
    use:str
    schema:str
    def partition(self):
        return (self.dataset,self.market,self.period[:7],self.field,self.basis,self.unit,self.use,self.schema)

@dataclass(frozen=True)
class Evidence:
    key:Key
    source:str
    sha:str
    value_hash:str
    available:datetime
    validated:bool
    binding:str
def valid_time(t):
    return isinstance(t,datetime) and t.utcoffset() is not None

def decide(expected,exempt,observations,*,asof,official,checks,supplement_allowed=False):
    """Expected is an independent population. Each required key has a history cutoff.
    Exempt is {key: verified exception evidence digest}. Observations are as-of winners
    selected by upstream version lineage. Different unresolved values block that key.
    """
    if official not in OFFICIAL or not valid_time(asof):raise ValueError('invalid authority or cutoff')
    if not isinstance(expected,dict) or not isinstance(exempt,dict) or not isinstance(checks,dict):raise ValueError('invalid inputs')
    if not set(exempt)<=expected.keys() or not all(valid_hash(v)for v in exempt.values()):raise ValueError('exemption')
    if not all(isinstance(k,Key) and all(type(v)==str and v.strip() for v in vars(k).values()) and
          valid_time(t) and t<=asof for k,t in expected.items()):raise ValueError('incomplete key or future cutoff')
    if len({k.partition()for k in expected})>1:raise ValueError('mixed partition')
    if official in {'TWSE','TPEx'} and any(k.market!=official for k in expected):raise ValueError('wrong equity authority')
    for k in expected:
        if re.fullmatch(r'\d{4}-\d{2}(-\d{2})?',k.period) is None:raise ValueError('period')
        date.fromisoformat(k.period+('-01' if len(k.period)==7 else ''))
    errors=Counter();obs={};states={}
    for r in observations:
        if not isinstance(r,Evidence) or r.key not in expected or r.key in exempt:
            errors['EXTRA_OR_EXEMPT_OBSERVATION']+=1;continue
        if r.source not in VENDORS|{official} or not all(valid_hash(h)for h in (r.sha,r.value_hash,r.binding)) or r.validated is not True:
            errors['UNVERIFIED']+=1;continue
        if not valid_time(r.available) or r.available>expected[r.key]:
            errors['NOT_KNOWN_AT_CUTOFF']+=1;continue
        obs.setdefault(r.key,{}).setdefault(r.value_hash,set()).add(r.source)
    for k in expected:
        v=obs.get(k,{})
        if k in exempt:status='EXEMPT'
        elif not v:status='UNRESOLVED'
        elif len(v)>1:status='CONFLICT'
        elif official in next(iter(v.values())):status='OFFICIAL'
        elif supplement_allowed is True:status='VALIDATED_SUPPLEMENT'
        else:status='SUPPLEMENT_REVIEW'
        states[k]=status
    c=Counter(states.values());n=len(expected)-len(exempt);ok=c['OFFICIAL']+c['VALIDATED_SUPPLEMENT']
    missing=sorted(name for name in CHECKS if checks.get(name) is not True)
    if errors or missing or n!=ok or not expected:decision='HOLD'
    elif n==0:decision='NOT_APPLICABLE'
    else:decision='ELIGIBLE_FOR_REVIEW'
    return dict(decision=decision,raw_authorized=False,counts=dict(c),issues=dict(errors),unverified=missing,
                required=n,covered=ok,coverage=None if not n or 'universe' in missing else str(Decimal(ok)/n))
