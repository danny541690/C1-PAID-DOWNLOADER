"""JARVIS QA007. Evaluate one frozen logical partition. No I/O and no RAW authority.
The caller MUST independently verify the frozen population, dispositions, receipts and
control gates. A digest's shape is checked here, its provenance is checked upstream.
Keys contain all identity, as-of and scope dimensions, excluding run and revision IDs.
"""
import re
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction
CHECKS=frozenset(('all_pages','frozen_expected','identity','format_units','source_scope',
                  'time_policy','lineage','replay','ledger','no_systemic_fault','writer_fence'))
STATES=frozenset(('VERIFIED','INVALID','CONFLICT','UNVERIFIED','MISSING'))
def digest(x):
    return isinstance(x,str) and bool(re.fullmatch('[a-f0-9]{64}',x))
@dataclass(frozen=True)
class Decision:
    key:str
    state:str
    proof:str
    issue:str=''
def gate(population, rows, controls, *, exclusions=None, population_proof=None):
    """Controls map gate names to receipt hashes for successfully verified controls.
    All accepted rows are only review candidates. Missing expected keys are never dropped.
    """
    result=dict(raw_authorized=False,admit=(),decision='HOLD',expected=None,
                verified_ratio=None,observed_ratio=None,coverage=None)
    if population is None or not digest(population_proof):
        return dict(result,reason='UNKNOWN_POPULATION')
    values=list(population)
    keys=set(values)
    if len(keys)!=len(values) or any(not isinstance(k,str) or not k.strip() for k in keys):
        return dict(result,reason='BAD_POPULATION')
    exclusions={} if exclusions is None else exclusions
    if not isinstance(exclusions,dict) or not set(exclusions)<=keys or not all(map(digest,exclusions.values())):
        return dict(result,reason='EXEMPTION_UNPROVEN')
    needed=keys-set(exclusions)
    out={}
    for r in rows:
        if r.key not in needed or r.key in out:
            return dict(result,reason='UNRECONCILED_UNEXPECTED_OR_DUPLICATE')
        if r.state not in STATES or not digest(r.proof) or ((r.state=='VERIFIED')==bool(r.issue.strip())):
            return dict(result,reason='INVALID_DECISION_OR_ISSUE')
        out[r.key]=r.state
    if not isinstance(controls,dict) or any(not digest(controls.get(k)) for k in CHECKS):
        return dict(result,reason='CONTROL_NOT_VERIFIED')
    if not needed:
        return dict(result,decision='NOT_APPLICABLE' if keys else 'HOLD',
                    reason='ALL_EXEMPT' if keys else 'EMPTY_WITHOUT_PROOF_OF_APPLICABILITY')
    omitted=needed-out.keys()
    counts=Counter(out.values())
    counts['MISSING']+=len(omitted)
    n=len(needed)
    v=counts['VERIFIED']
    o=n-counts['MISSING']
    result.update(expected=n,observed=o,verified=v,counts=dict(counts),excluded=len(exclusions),
                  verified_ratio=str(Fraction(v,n)),observed_ratio=str(Fraction(v,o)) if o else None,
                  coverage=str(Fraction(o,n)),remaining_budget=(n-1)//100-(n-v))
    if omitted:
        return dict(result,reason='CREATE_MISSING_ISSUES',unlogged=tuple(sorted(omitted)))
    if 100*v<=99*n:
        return dict(result,reason='NOT_STRICTLY_ABOVE_99')
    return dict(result,decision='VERIFIED_SCOPE' if v==n else 'PASS_WITH_EXCEPTIONS',
                reason='REVIEW_ONLY',admit=tuple(sorted(k for k,s in out.items() if s=='VERIFIED')))
