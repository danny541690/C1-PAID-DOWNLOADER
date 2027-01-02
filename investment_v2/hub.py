"""Investment V2.0. Single entry for explicit, testable operations on C1."""
import os
import time
import datetime as dt
from collections import defaultdict
from zoneinfo import ZoneInfo
from bronze_auto.journal import digest,canonical,MissingObject
from bronze_auto.policy import can_attempt,open_recovery
from . import engine,history,publish,correction,native_check,backer,recovery21
from .startup import start,probe,POLICY
from .ledger import pack,checked,reserve,put,summary,require,stamp

MODES=('pilot','sample','plan','catchup','incremental','repair','history','verify','publish','full','enable','disable','tick')

def quality(expected,matched,*,critical=0):
    """Only for a frozen historical population. Never a release decision."""
    if not expected or expected<0 or matched is None:
        return dict(status='UNKNOWN',rate=None,pause=False)
    require(0<=matched<=expected and critical>=0,'BAD_DENOMINATOR')
    rate=matched/expected
    return dict(status='MATCHED' if matched==expected and not critical else 'PARTIAL',
                rate=rate,pause=not critical and rate>=POLICY['history_pause'])

def scope(s,keys):
    return sorted(k for k in keys if [s['jobs'][k]['provider'],s['jobs'][k]['dataset']] in POLICY['prices_release'])

def recover(ctx,b):
    s=b.state
    if s.get('pending') or s.get('uncertain'):
        b.recover(lambda *args:engine.apply(ctx,b,*args))
    if s.get('native_pending'):
        engine.reconcile_native(ctx,b)
    if s.get('report_pending'):
        ref=s['report_pending']
        checked(ctx.audit,ref)
        s['report']=s.pop('report_pending')
    for k,r in s['jobs'].items():
        if r['status']=='INTENT' and k not in s.get('native_pending',{}):
            b.log('INTERRUPTED_READ',key=k,level='L1')
            r['status']='READY'
    if s.get('pilot',{}).get('status')=='ACCEPTED' and not s.get('pilot_accounted'):
        # Pilot predates hourly rolling reservation. Conservatively carry its two calls once.
        s['quota'].append(['FinMind_shared',time.time(),2])
        s['pilot_accounted']=True
    b.commit('RECONCILED',prior=b.seq)

def repair(ctx,b,keys):
    s=b.state
    if b.scope=='repair' and POLICY['single_transport_recovery']:
        recovery21.recover_tpex(b,keys)
    for k in keys:
        r=s['jobs'][k]
        if r['provider']==engine.finmind.BACK and backer.closed(s):
            continue
        if k in s.get('native_pending',{}) or k in s.get('uncertain',{}):
            continue
        attempt=s['attempts'][k]
        if r['status']=='AUDIT_HOLD' and r.get('audit_retry'):
            if r.get('audit_count',1)>=3:
                continue
            r['audit_count']=r.get('audit_count',1)+1
            b.commit('AUDIT_REPLAY_INTENT',key=k)
            item=r['audit_retry']
            try:
                engine.apply(ctx,b,k,item,checked(b.store,item['ref']))
            except Exception as exc:
                engine.error(b,k,'AUDIT',type(exc).__name__,'L2','AUDIT_HOLD')
        elif r['status']=='READ_HOLD' and r.get('replay') and r.get('read_count',1)<3:
            r['read_count']=r.get('read_count',1)+1
            r['status']='READY'
        elif r['status'] in ('HOLD','CONVERSION_HOLD','QUARANTINE','PARTIAL_CANDIDATE'):
            last=r.get('error',{}).get('revision')
            if r.get('bronze'):
                # Do not spend a network attempt for an unbound formula.
                issues=r.get('error',{}).get('observed',{}).get('issues',[])
                upgrade=(r['status']=='QUARANTINE' and 'MARKET_CONTRACT_REQUIRED' in issues
                         and (r['provider'],r['dataset']) in engine.market21.SUPPORTED
                         and r.get('market_rule')!=engine.market21.RULE
                         and r['bronze'].get('status')=='ACCEPTED' and r.get('raw_ref'))
                if upgrade:
                    previous={p:r.get(p) for p in ('partition','validation','error','raw_ref')}
                    r.setdefault('layer_history',[]).append(previous)
                    b.log('UPGRADE_MARKET_RULE',key=k,previous=previous,rule=engine.market21.RULE)
                    r.pop('partition',None)
                    r.pop('validation',None)
                    r.update(market_rule=engine.market21.RULE,status='BRONZE')
                elif (r['status']=='CONVERSION_HOLD' and last and last!=b.rev
                      and r.get('convert_count',1)<3):
                    r['convert_count']=r.get('convert_count',1)+1
                    r['status']='BRONZE'
            elif can_attempt(attempt,'download'):
                r['status']='REDOWNLOAD'
        elif r['status']=='DEFERRED' and r.get('after',0)<=time.time():
            r['status']='READY'
    b.commit('REPAIR_PLAN',keys=keys)

def finish(ctx,b,mode,runinfo):
    s=b.state
    view=summary(s)
    view['run']=b.run
    view['history_lanes']=s.get('history_lanes',{})
    view['history_backer_pending']=s.get('history_backer_pending',0)
    view['remaining_history']=205857-s['cursor']+view['history_backer_pending']
    view['rev']=b.rev
    view['mode']=mode
    view['backer']=s.get('backer',{'state':'NO_ACTIVE_HOLD'})
    view['paid_deferred']=sum(1 for r in s['jobs'].values() if backer.closed(s)
                              and r['provider']==engine.finmind.BACK and not r.get('bronze'))
    view['info']=runinfo
    view['checkpoint']=b.head
    for field in ('before','targets','unknown','history_counts','native_pending','uncertain',
                  'publish_errors','publish_checks','publish_pending','control'):
        view[field]=s.get(field)
    view['lanes']={p:view['lanes'].get(p,{}) for p in POLICY['sources']}
    dates=defaultdict(list)
    view['files']={}
    for k,r in s['jobs'].items():
        if r.get('raw_ref'):
            view['files'][k]=dict(raw=r['raw_ref'],partition=r.get('partition'),audit=r.get('validation'))
        if r['task']['api_mode']=='MARKET_DAY':
            dates[r['provider']+'/'+r['dataset']].append((r['requested'],r.get('period') if r.get('bronze') else None))
    view['continuous_from_incremental_start']={}
    for key,values in dates.items():
        latest=None
        for requested,actual in sorted(values):
            if requested!=actual:
                break
            latest=actual
        view['continuous_from_incremental_start'][key]=latest
    view['completeness']=quality(None,None)
    view['revisions']=s.get('revisions',{})
    view['by_dataset']={}
    for k in s.get('frozen',[]):
        row=s['jobs'][k]
        target=view['by_dataset'].setdefault(row['provider']+'/'+row['dataset'],
                                             dict(planned=0,readback=0,requested=[],actual=[],hold=[]))
        target['planned']+=1
        target['requested'].append(row['requested'])
        if row.get('bronze'):
            target['readback']+=1
            target['actual'].append(row.get('period'))
        if row.get('error') or k in s.get('publish_errors',{}):
            target['hold'].append(dict(key=k,period=row['requested'],stage=row['status']))
    # Orthogonal measures: a raw file can be available AND waiting for a formula.
    from collections import Counter
    frozen=set(s.get('frozen',[]))
    sub={k:s['jobs'][k] for k in frozen}
    bronze={k for k,r in sub.items() if r.get('bronze',{}).get('status')=='ACCEPTED'}
    issues=Counter(code for r in sub.values() for code in
        r.get('error',{}).get('observed',{}).get('issues',[]) if isinstance(code,str))
    view['progress']=dict(frozen=len(frozen),bronze=len(bronze),source_gaps=sorted(frozen-bronze),
        layer_issues=dict(issues),verification_overlap=sorted((frozen-bronze)&set(s.get('publish_errors',{}))),
        layers={field:sum(bool(r.get('validation',{}).get('counts',{}).get(field,0)) for r in sub.values())
                for field in ('raw','silver','gold')},
        pending_revisions=[k for k,entries in s.get('revisions',{}).items()
            if any(e.get('status') in ('INTENT','REVALIDATE','READ_RETRY','SAVE_PENDING') for e in entries.values())],
        gold_unbound=[k for k,r in sub.items() if 'NO_BOUND_GOLD_FORMULA' in
                      r.get('error',{}).get('observed',{}).get('issues',[])],
        market_rules={k:r['market_rule'] for k,r in sub.items() if r.get('market_rule')},
        provisional_mops=[k for k,r in sub.items() if r['provider']=='MOPS'
                          and r.get('bronze',{}).get('row_count')==1])
    view['source_cooldown']=s.get('source_cooldown',{})
    view['scope_quality']={}
    for scope_id,outcome in s.get('publish_checks',{}).items():
        if outcome.get('verified_run')!=b.run or outcome.get('verified_revision')!=b.rev:
            continue
        counts=outcome.get('counts',{})
        if counts and len(counts)==len(outcome['required']):
            for unit in {i['unit'] for i in counts.values()}:
                parts=[c for c in counts.values() if c['unit']==unit]
                view['scope_quality'][scope_id+'/'+unit]=quality(
                    sum(c['expected'] for c in parts),sum(c['verified'] for c in parts),
                    critical=sum(not c['accepted'] for c in parts))
        elif outcome.get('complete') and outcome.get('rows'):
            view['scope_quality'][scope_id+'/OHLCV']=quality(outcome['rows'],outcome['rows'])
        else:
            view['scope_quality'][scope_id]=quality(None,None)
    view['execution']='PARTIAL' if (s.get('unknown') or view['open_errors'] or
        s.get('publish_errors') or view['progress']['pending_revisions'] or
        s.get('uncertain') or s.get('native_pending') or s.get('publish_pending') or
        view['history_issues'] or view['remaining_history'] or any(not r.get('bronze')
        and r.get('status')!='DISCOVERED' for r in s['jobs'].values())) else 'PROCESSED'
    payload=pack(view)
    ref=reserve(ctx.audit,'IV2-result-'+b.run+'.json.gz',payload)
    s['report_pending']=ref
    b.commit('REPORT_INTENT',ref=ref)
    put(ctx.audit,ref,payload)
    s['report']=s.pop('report_pending')
    s['last_run']=runinfo
    s['next_check']=time.time()+60
    b.commit('CLOSED',report=ref,research='HOLD',execution=view['execution'])
    return view

def due(s,keys,now):
    if backer.due(s):
        return True
    for k in keys:
        job=s['jobs'].get(k)
        if (job and job.get('status')!='BRONZE' and not job.get('replay')
                and s.get('source_cooldown',{}).get(job['provider'],0)>now):
            continue
        if job and job['provider']==engine.finmind.BACK and backer.closed(s):
            continue
        if not job or job['status']=='BRONZE':
            return True
        if job['status'] in engine.READY and job.get('after',0)<=now:
            if job.get('replay') or can_attempt(s['attempts'][k],'download'):
                return True
        if job.get('bronze') and job['provider'] not in engine.FM:
            rec=s.get('publish_attempts',{}).get(k,{})
            if (k not in s.get('publish_references',{}) and not rec.get('terminal')
                    and rec.get('count',0)<3 and rec.get('after',0)<=now):
                return True
    return False

def execute(ctx,b,mode,workers,now,deadline):
    s=b.state
    if mode=='pilot':
        return {'pilot':probe(ctx,b)}
    if mode=='tick' and (not s['control']['auto'] or time.time()<s.get('next_check',0)):
        return {'execution':'IDLE'}
    cached=None
    if mode=='tick' and not any(s.get(f) for f in ('pending','native_pending','uncertain','report_pending','publish_pending')):
        cached=engine.planner(ctx,now)
        active=[engine.task_identity(t) for t in cached[0]]
        if not due(s,active,time.time()):
            return {'execution':'IDLE'}
    recover(ctx,b)
    if mode in ('enable','disable'):
        s['control']['auto']=mode=='enable'
        b.commit('CONTROL',auto=s['control']['auto'])
        return {'execution':'CONTROL_RECORDED'}
    result={}
    if mode in ('catchup','incremental','sample','repair','tick','full','history') and backer.closed(s):
        backer.check(b)
    if mode!='history':
        if mode=='repair' and POLICY['reuse_repair_scope'] and s.get('frozen'):
            # Preserve yesterday's unprocessed routes even if the planner has rolled over.
            require(len(set(s['frozen']))==len(s['frozen']) and all(
                engine.task_identity(s['jobs'][k]['task'])==k for k in s['frozen']), 'REPAIR_KEY_DRIFT')
            tasks=[dict(s['jobs'][k]['task']) for k in s['frozen']]
            for t in tasks:
                if t['provider']=='MOPS':
                    t['publication_cutoff']=now.date().isoformat()
            unknown=s.get('unknown',[])
        else:
            tasks,unknown=cached or engine.planner(ctx,now)
        if mode=='sample':
            # One verified TWSE object, one formerly quarantined TPEx and one paid day.
            tasks=[t for t in tasks if t['period']=='2026-12-23' and (t['provider'],t['dataset']) in
                {('TWSE','prices_indices'),('TPEx','prices'),('FinMind_Backer','TaiwanStockPrice')}]
            require(len(tasks)==3 and s.get('pilot',{}).get('status')=='ACCEPTED','SAMPLE_SCOPE')
        keys=engine.freeze(ctx,b,tasks,unknown)
        for key in list(keys):
            keys.extend(k for k in s['jobs'][key].get('children',[]) if k not in keys)
        s['frozen']=sorted(keys)
        prices=scope(s,keys)
        if mode in ('catchup','incremental','sample','full','repair','tick'):
            repair(ctx,b,keys)
            until=deadline-120 if mode in ('catchup','full','sample','repair','tick') else deadline
            result['daily']=engine.daily(ctx,b,keys,workers,until,limit=3 if mode=='sample' else None)
        if mode in ('catchup','sample','verify','publish','full','repair','tick') and time.monotonic()<deadline:
            release=mode in ('publish','full')
            if mode in ('catchup','full','sample','repair','tick'):
                result['repaired']=correction.reconcile(ctx,b,keys,deadline)
            result['official']=publish.run(ctx,b,prices,deadline,release=release)
            others=[k for k in keys if k not in prices and s['jobs'][k]['provider'] not in engine.FM
                    and s['jobs'][k]['dataset']!='publication_catalog']
            unresolved_catalog=any(s['jobs'][k]['dataset']=='publication_catalog' and
                                   not s['jobs'][k].get('children') for k in keys)
            if others and time.monotonic()<deadline:
                result['native']=native_check.run(ctx,b,others,deadline,release=release and not unresolved_catalog)
            if unresolved_catalog:
                result['catalog']='NDC_UNRESOLVED'
            if mode in ('catchup','full','sample','repair','tick'):
                fixed=correction.reconcile(ctx,b,keys,deadline)
                result['repaired']+=fixed
                if set(fixed)&set(prices):
                    result['official']=publish.run(ctx,b,prices,deadline,release=release)
                if set(fixed)&set(others):
                    result['native']=native_check.run(ctx,b,others,deadline,release=release and not unresolved_catalog)
                for k in result['repaired']:
                    if publish.currently_verified(b,k):
                        for row in s['revisions'][k].values():
                            if row['status']=='REVALIDATE' and row.get('replacement')==s['jobs'][k]['raw_ref']:
                                row.update(status='VERIFIED',verified_run=b.run)
                                b.log('CLOSED_CORRECTION',key=k,evidence=row)

    if mode in ('history','full','sample') and time.monotonic()<deadline:
        result['history']=history.run(ctx,b,workers,deadline,limit=811 if mode=='sample' and
                                      s['cursor']==0 else 0 if mode=='sample' else None)
    return finish(ctx,b,mode,result)

def main():
    mode=os.getenv('MODE') or 'pilot'
    step='START'
    try:
        require(mode in MODES,'MODE')
        workers=int(os.getenv('WORKERS') or POLICY['workers'])
        require(1<=workers<=POLICY['worker_max'],'WORKERS')
        if os.getenv('GITHUB_EVENT_NAME')=='schedule':
            require(mode=='tick','TICK_ONLY')
        deadline=time.monotonic()+60*(12 if mode=='sample' else 11 if mode=='tick' else POLICY['minutes'])
        ctx,b=start(mode)
        step='RUN'
        view=execute(ctx,b,mode,workers,dt.datetime.now(ZoneInfo('Asia/Taipei')),deadline)
        print('IV2 RESULT',mode,view.get('execution',view.get('pilot',{}).get('status','HOLD')),
              'official',view.get('info',{}).get('official',{}).get('status','NOT_RELEASED'))
        if mode=='pilot' and view['pilot']['status']!='ACCEPTED':
            raise SystemExit(2)
        if mode in ('publish','full') and (view.get('info',{}).get('official',{}).get('status')!='COMMITTED' or view.get('info',{}).get('native',{}).get('status')!='COMMITTED'):
            raise SystemExit(2)
    except Exception as exc:
        print('HUB HOLD',step,type(exc).__name__)
        raise SystemExit(1) from None

if __name__=='__main__':
    main()
