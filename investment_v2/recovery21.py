"""Bounded, evidence-based recovery for prior transport failures.

A successful probe for the same route permits a new attempt, never acceptance
of another date. An access denial is never retried through a different host.
"""
import datetime as dt
from urllib.parse import urlsplit, parse_qsl
from bronze_auto.controller import task_identity
from bronze_auto.sources import SourceRegistry
from bronze_auto.journal import StaleWriter
from bronze_auto.policy import open_recovery
from .ledger import checked, require
from . import official


def _instant(value):
    t = dt.datetime.fromisoformat(value)
    require(t.tzinfo is not None, 'TIMEZONE_REQUIRED')
    return t


def _route(task):
    u = urlsplit(task['request_url'])
    return (task['provider'], task['dataset'], task['request']['method'],
            u.scheme, u.netloc, u.path,
            tuple(sorted((k,v) for k,v in parse_qsl(u.query,keep_blank_values=True) if k!='date')))


def _bound_tpex(k, job):
    t=job['task']
    require(job['provider']==t['provider']=='TPEx' and job['dataset']==t['dataset']
            and t['dataset'] in ('prices','margin','institutional')
            and job['requested']==t['period'] and task_identity(t)==k, 'UNBOUND_TASK')
    p,=SourceRegistry().plan(dict(provider='TPEx',dataset=t['dataset']),t['period'],t['period'])['tasks']
    require(task_identity(p)==k and t['request_url']==p['request_url']
            and t['request']==p['request'], 'ROUTE_CHANGED')
    return _route(t)


def recover_tpex(b, keys):
    """One-time migration of exhausted QA007 transient transport incidents.

    Require a later independent same-route readback in a verified scope, not
    just a network status. Never spend that evidence on another generation.
    """
    s=b.state
    jobs=s['jobs']
    eligible=set(keys)
    verified={k for v in s.get('publish_checks',{}).values() for k in v.get('verified',[])}
    refs=s.get('publish_references',{})
    cached={}
    for k in sorted(eligible):
        r=jobs[k]
        if r['provider']!='TPEx' or r['status']!='EXHAUSTED' or r.get('bronze'):
            continue
        a=s['attempts'][k]
        if (r.get('prior_http') not in (0,522,525) or r.get('error',{}).get('reason')!='BUDGET_REACHED'
                or a.get('generation')!=0 or a.get('legacy_unknown') or a.get('recovery_evidence')
                or k in s.get('native_pending',{}) or k in s.get('uncertain',{})):
            continue
        try:
            route=_bound_tpex(k,r)
            failed=_instant(r['error']['time'])
            candidates=[]
            for q in verified.intersection(eligible,refs):
                other=jobs[q]
                if (other['provider']!='TPEx' or other['dataset']!=r['dataset']
                        or q in s.get('publish_errors',{}) or q in s.get('publish_pending',{})
                        or other.get('bronze',{}).get('status')!='ACCEPTED'):
                    continue
                info=refs[q]['info']
                if (info.get('independent_fetch') is True and info.get('complete') is True
                        and not info.get('truncated') and info.get('status')==200
                        and _instant(info['observed_at'])>failed and info['request_url']==other['task']['request_url']
                        and _bound_tpex(q,other)==route):
                    candidates.append((info['observed_at'],q))
            if not candidates:
                continue
            at,q=max(candidates)
            ref=refs[q]['ref']
            if q not in cached:
                raw=checked(b.store,ref)
                status=official.verify(jobs[q]['task'],dict(refs[q]['info'],body=raw),raw)
                require(status['status']=='ACCEPTED' and status.get('row_count',0)>0
                        and status.get('period')==jobs[q]['requested'],'UNPROVEN_PROVIDER')
                cached[q]=raw
            proof=dict(kind='SOURCE_RECOVERED',sha256=ref['sha256'],independently_verified=True,
                       reference=ref,verified_key=q,observed_at=at)
            open_recovery(a,proof,cached[q])
            b.log('TRANSPORT_RECOVERED',key=k,evidence=proof,prior_error=r['error'],
                  generation=a['generation'])
            r.update(status='READY')
        except StaleWriter:
            raise
        except Exception as exc:
            b.log('RECOVERY_EVIDENCE_HOLD',key=k,reason=type(exc).__name__,level='L2')


def resume_taifex(b, k):
    """Release a prior denied reference only after new, valid same-route data."""
    s=b.state
    job=s['jobs'][k]
    if job['provider']!='TAIFEX' or job.get('bronze',{}).get('status')!='ACCEPTED':
        return
    for q,rec in s.get('publish_attempts',{}).items():
        if rec.get('terminal')!='HTTP_403' or rec.get('inflight') or rec.get('count',0)>=3:
            continue
        if q not in s['jobs'] or q in s.get('publish_pending',{}):
            continue
        target=s['jobs'][q]
        try:
            if (_route(target['task'])!=_route(job['task'])
                    or _instant(job['observed_at'])<=_instant(rec['at'])):
                continue
        except (TypeError,KeyError,ValueError):
            continue
        # Original denial and attempts survive, only unspent reference attempts can run.
        proof=dict(key=k,observed_at=job['observed_at'],ref=job['raw_ref'],prior=rec['terminal'])
        rec.setdefault('recovered',[]).append(proof)
        del rec['terminal']
        b.log('REFERENCE_ROUTE_RECOVERED',key=q,evidence=proof,attempt_count=rec['count'])
