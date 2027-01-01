"""Apply only corroborated official revisions; never edit a prior raw file."""
import time
from bronze_auto.journal import StaleWriter,digest
from bronze_auto.policy import reserve_attempt,can_attempt,open_recovery
from bronze_auto.sources import HttpClient
from . import engine,official,publish,reference,native_check
from .ledger import require,checked,canonical,put

def reconcile(ctx,b,keys,deadline):
    s=b.state
    repaired=[]
    for k in keys:
        if time.monotonic()>=deadline-35:
            break
        fault=s.get('publish_errors',{}).get(k,{})
        if fault.get('reason') not in ('REFERENCE_VALUE_OR_UNIT_DIFFERENCE','REFERENCE_KEY_DIFFERENCE',
                                        'NATIVE_CONTENT_OR_PERIOD_CHANGED'):
            continue
        if k in s.get('native_pending',{}) or k in s.get('uncertain',{}):
            continue
        r=s['jobs'][k]
        t=r['task']
        proof=s['publish_references'][k]
        seen=s.setdefault('revisions',{}).setdefault(k,{})
        evidence=proof['ref']['sha256']
        if evidence==r['raw_ref']['sha256'] or evidence in seen:
            continue
        if not engine.quota(s,t['provider']):
            continue
        a=s['attempts'][k]
        try:
            source=checked(b.store,proof['ref'])
            frozen=dict(proof['info'],body=source)
            require(proof['info']['independent_fetch'] and t['request_url']==frozen['request_url'],
                    'INDEPENDENT_REFERENCE_REQUIRED')
            old=ctx.read(r['raw_ref'])
            price=(t['provider'],t['dataset']) in publish._PAIRS
            if price:
                truth=reference._extract(t,frozen)
                previous=reference._extract(t,dict(frozen,body=old))
                changed=sum(truth[x]!=previous.get(x) for x in truth)+len(previous.keys()-truth.keys())
                require(changed>0,'TRANSFORM_ONLY_DIFFERENCE')
            else:
                actual,a1=native_check._records(t,frozen)
                before,a0=native_check._records(t,dict(frozen,body=old))
                require(before['period']==actual['period'],'CHANGED_SNAPSHOT_PERIOD')
                changed=sum(a1[x]!=a0.get(x) for x in a1)+len(a0.keys()-a1.keys())
                require(changed>0,'METADATA_ONLY_DRIFT')
            if not can_attempt(a,'repair'):
                open_recovery(a,dict(kind='OFFICIAL_CORRECTION',sha256=evidence,
                                    independently_verified=True,reference=proof['ref']),source)
            reserve_attempt(a,'repair')
            seen[evidence]=dict(status='INTENT',changed=changed,previous=r['raw_ref'],
                                partition=r.get('partition'),prior_acceptance=r.get('bronze'))
            b.commit('REPAIR_INTENT',key=k,changed=changed,evidence=evidence)
            fresh=HttpClient(timeout=28,environment={}).request(t)
            preview=official.inspect(t,fresh)
            require(preview['status']=='ACCEPTED' and r['period']==preview['period'],'NEW_CAPTURE_HOLD')
            if price:
                require(reference._extract(t,dict(fresh,independent_fetch=True))==truth,'NOT_CORROBORATED')
            else:
                require(digest(fresh['body'])==evidence,'NOT_CORROBORATED')
            store,ref,existing=engine.native_ref(ctx,r,fresh,preview)
            require(ref['id']!=proof['ref']['id'],'SAME_SOURCE_REFERENCE')
            if not existing:
                s.setdefault('native_pending',{})[k]=dict(ref=ref,metadata={x:fresh.get(x) for x in
                    ('status','request_url','observed_at','complete','truncated')})
                b.commit('REVISION_SAVE_INTENT',key=k,ref=ref)
                put(store,ref,fresh['body'])
            engine.install(b,k,ref,fresh,checked(store,ref))
            s.get('native_pending',{}).pop(k,None)
            seen[evidence].update(status='REVALIDATE',replacement=ref)
            b.commit('CORROBORATED_REVISION',key=k,ref=ref)
        except StaleWriter:
            raise
        except Exception as exc:
            publish._fail(b,k,'CORRECTION',publish._error(exc))
            b.commit('CORRECTION_HELD',key=k)
            continue
        engine.layers(ctx,b,[k])
        repaired.append(k)
    return repaired
