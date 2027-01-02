"""Apply only corroborated official revisions; never edit a prior raw file."""
import time
from datetime import datetime
from bronze_auto.journal import StaleWriter,digest
from bronze_auto.policy import reserve_attempt,can_attempt
from bronze_auto.sources import HttpClient
from . import engine,official,publish,reference,native_check
from .ledger import require,checked,put


def _resume_revision(b, k, entry):
    """An uncertain write must be reconciled by the ordinary Hub before repair."""
    replacement = entry.get('replacement')
    if (not replacement or entry.get('status') not in ('SAVE_PENDING', 'REVALIDATE')
            or replacement != b.state['jobs'][k].get('raw_ref') or entry.get('validation_run') == b.run):
        return False
    entry.update(status='REVALIDATE', validation_run=b.run)
    b.log('REVISION_READBACK_RECOVERED', key=k, ref=replacement)
    return True


def _can_resume_read(entry, current, run):
    if not entry:
        return True
    # V2.0 INTENT persisted before the fresh HTTP read; a write would also have
    # a native_pending reservation, screened out by the caller. Never reset counters.
    return (entry.get('status') in ('INTENT', 'READ_RETRY') and entry.get('previous') == current
            and entry.get('run') != run and not entry.get('replacement')
            and time.time() >= entry.get('after', 0))


def _new_enough(proof, job):
    old, new = job.get('observed_at'), proof['info'].get('observed_at')
    if old and old != new:
        require(datetime.fromisoformat(new.replace('Z', '+00:00')) >=
                datetime.fromisoformat(old.replace('Z', '+00:00')), 'STALE_CORRECTION_EVIDENCE')

def reconcile(ctx,b,keys,deadline):
    s=b.state
    repaired=[]
    for k in keys:
        if time.monotonic()>=deadline-35:
            break
        if any(k in s.get(q,{}) for q in ('native_pending','uncertain','pending','publish_pending')):
            continue
        if any(_resume_revision(b,k,entry) for entry in s.get('revisions',{}).get(k,{}).values()):
            repaired.append(k)
            continue
        fault=s.get('publish_errors',{}).get(k,{})
        if fault.get('reason') not in ('REFERENCE_VALUE_OR_UNIT_DIFFERENCE','REFERENCE_KEY_DIFFERENCE',
                                       'NATIVE_KEY_DIFFERENCE','NATIVE_VALUE_DIFFERENCE',
                                       'NATIVE_CONTENT_OR_PERIOD_CHANGED'):
            continue
        intent=None
        try:
            r=publish._accepted_input(b,k)
            t=r['task']
            price=(t['provider'],t['dataset']) in publish._PAIRS
            # Validate the exact registered route even when reusing an old mismatch.
            if price:
                publish._inputs(b,k)
            else:
                native_check._input(b,k)
            if publish._paused(b,t['provider']):
                continue
            proof=s.get('publish_references',{}).get(k)
            require(proof and proof['ref']['id']!=r['raw_ref']['id'],'INDEPENDENT_REFERENCE_REQUIRED')
            seen=s.setdefault('revisions',{}).setdefault(k,{})
            evidence=proof['ref']['sha256']
            previous_intent=seen.get(evidence)
            if evidence==r['raw_ref']['sha256'] or not _can_resume_read(previous_intent,r['raw_ref'],b.run):
                continue
            a=s['attempts'][k]
            _new_enough(proof,r)
            source=checked(b.store,proof['ref'])
            frozen=dict(proof['info'],body=source)
            native_check._check_reference(t,frozen)
            old=ctx.read(r['raw_ref'])
            require(digest(old)==r['raw_ref']['sha256'] and len(old)==int(r['raw_ref']['size']),
                    'ORIGINAL_REVISION')
            if price:
                truth=reference._extract(t,frozen)
                previous=reference._extract(t,dict(frozen,body=old))
                changed=sum(truth[x]!=previous.get(x) for x in truth)+len(previous.keys()-truth.keys())
                require(changed>0,'TRANSFORM_ONLY_DIFFERENCE')
            else:
                actual,a1=native_check._records(t,frozen)
                require(proof['population']==actual,'NATIVE_REFERENCE_DRIFT')
                before,a0=native_check._records(t,dict(frozen,body=old))
                require(before['period']==actual['period'],'CHANGED_SNAPSHOT_PERIOD')
                changed=sum(a1[x]!=a0.get(x) for x in a1)+len(a0.keys()-a1.keys())
                require(changed>0,'NATIVE_FILE_DRIFT')
            require(can_attempt(a,'repair'),'REPAIR_BUDGET_REACHED')
            if not engine.quota(s,t['provider']):
                continue
            reserve_attempt(a,'repair')
            if previous_intent:
                b.log('REVISION_READ_RETRY',key=k,prior=previous_intent,evidence=evidence)
            intent=seen[evidence]=dict(status='INTENT',changed=changed,previous=r['raw_ref'],
                                       run=b.run,attempt=a['lifetime_repair'],partition=r.get('partition'),
                                       prior_acceptance=r.get('bronze'))
            b.commit('REPAIR_INTENT',key=k,changed=changed,evidence=evidence)
            fresh=HttpClient(timeout=28,environment={}).request(t)
            if fresh.get('status') in (401,403,429):
                publish._cooldown(b,t['provider'])
                raise ValueError('HTTP_'+str(fresh['status']))
            preview=official.inspect(t,fresh)
            require(preview['status']=='ACCEPTED' and r['period']==preview['period'],'NEW_CAPTURE_HOLD')
            if price:
                require(reference._extract(t,dict(fresh,independent_fetch=True))==truth,'NOT_CORROBORATED')
            else:
                require(digest(fresh['body'])==evidence,'NOT_CORROBORATED')
            store,ref,existing=engine.native_ref(ctx,r,fresh,preview)
            require(ref['id']!=proof['ref']['id'],'SAME_SOURCE_REFERENCE')
            intent.update(status='SAVE_PENDING',replacement=ref)
            if not existing:
                s.setdefault('native_pending',{})[k]=dict(ref=ref,metadata={x:fresh.get(x) for x in
                    ('status','request_url','observed_at','complete','truncated')})
                b.commit('REVISION_SAVE_INTENT',key=k,ref=ref)
                put(store,ref,fresh['body'])
            engine.install(b,k,ref,fresh,checked(store,ref))
            s.get('native_pending',{}).pop(k,None)
            intent.update(status='REVALIDATE',validation_run=b.run)
            b.commit('CORROBORATED_REVISION',key=k,ref=ref)
        except StaleWriter:
            raise
        except Exception as exc:
            reason=publish._error(exc)
            if intent is not None and intent['status']=='INTENT':
                retryable=isinstance(exc,(TimeoutError,ConnectionError))
                intent.update(status='READ_RETRY' if retryable else 'READ_HOLD',reason=reason,
                              after=time.time()+60 if retryable else 0)
            publish._fail(b,k,'CORRECTION',reason)
            b.commit('CORRECTION_HELD',key=k)
            continue
        engine.layers(ctx,b,[k])
        repaired.append(k)
    return repaired
