"""Production policy. Publication candidates do not define the official population."""
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
import gzip
import json
import re
from urllib.parse import urlencode
from . import coverage, admission
from .controller import task_identity
from .sources import SourceRegistry, default_specs
from .policy import encode, sha, stamp, SOURCES
from .quality_projection import project_state_parts, ACCEPTED_STATES
from .operations import OFFICIAL
from .journal import JournalError


def save(c, kind, doc):
    raw = encode(doc)
    ref = c.journal.put_blob(raw,kind=kind)
    c.state['evidence'][sha(raw)] = ref
    return ref


def budget(c):
    """Require a role-specific token and a current positive account balance.
    An available quota is not a dataset grant. The first permitted actual
    request must still prove the mode, dataset and dates independently.
    """
    from bronze_daily.access import account
    import os
    enabled = {}
    hour = c.clock().strftime('%Y-%m-%dT%H')
    accounts = c.state.setdefault('account_probes',{})
    for role in ('FinMind_Backer','FinMind_Free'):
        if role.endswith('Free') and not c.state.get('gap_receipts'):
            continue
        token = os.getenv('FINMIND_'+role.split('_')[1].upper()+'_TOKEN','').strip()
        if not token or (role.endswith('Free') and token==os.getenv('FINMIND_BACKER_TOKEN','').strip()):
            accounts[role] = dict(state='MISSING_ROLE_CREDENTIAL',hour=hour)
            continue
        prior = accounts.get(role,{})
        if prior.get('hour') != hour or prior.get('state') == 'MISSING_ROLE_CREDENTIAL':
            q = c.state['quotas'].setdefault('FinMind_shared',{})
            used = q.get('used',0) if q.get('hour') == hour else 0
            if used >= c.per_hour['FinMind_shared']:
                continue
            q.update(hour=hour,used=used+1)
            accounts[role] = dict(hour=hour,state='PROBE_RESERVED')
            c.commit([dict(type='QUOTA_PROBE_RESERVED',provider=role,hour=hour)])
            accounts[role] = dict(hour=hour,**account(role))
            c.commit([dict(type='QUOTA_PROBE',provider=role,observation=accounts[role])])
        p = accounts[role]
        if p['state']=='PENDING_CAPABILITY_CHECK' and p['limit']>p['used']:
            enabled[role] = p['limit']-p['used']
    c.allowed_roles = set(enabled)
    if enabled:
        c.per_hour['FinMind_shared'] = min(c.per_hour['FinMind_shared'],min(enabled.values()))
    return enabled


def cutoff_for(spec,now):
    # Taipei probe windows only. An endpoint response must prove the period.
    day = now.date()
    provider, dataset = spec['provider'],spec['dataset']
    if provider=='MOPS':
        month = day.replace(day=1)-timedelta(days=1)
        if day.day < 10:
            month = month.replace(day=1)-timedelta(days=1)
        return month
    if provider=='TDCC':
        if day.weekday()==4 and now.hour<18:
            day -= timedelta(days=1)
        return day-timedelta(days=(day.weekday()-4)%7)
    hours = {'TWSE':16,'TPEx':17,'TAIFEX':18,'FinMind_Backer':21,'NDC':16}
    hour = 20 if dataset in ('margin','lending','foreign_holdings') else hours.get(provider,20)
    return day if now.hour>=hour else day-timedelta(days=1)


def latest(c,config,now):
    if not config.get('daily_enabled',True):
        return
    roles = budget(c)
    gaps(c)
    registry = SourceRegistry()
    specs = default_specs()
    catalog = default_specs(True)
    proposals, unknown = [], []
    cutoff = date.fromisoformat(config['legacy_scope_end'])
    for spec in catalog:
        provider, dataset = spec['provider'],spec['dataset']
        if any(s in dataset.lower() for s in ('tick','minute','intraday')):
            c.state.setdefault('excluded_by_user',{})[sha(encode(spec))] = dict(spec=spec,reason='DAILY_OR_LONGER')
        elif spec not in specs or spec.get('entity')=='UNBOUND':
            unknown.append(dict(spec=spec,code='DATED_COHORT_OR_PROVEN_GAP_REQUIRED' if
                spec.get('entity')=='UNBOUND' else 'ROUTE_OR_NATIVE_EVIDENCE_REQUIRED'))
    for spec in specs+registry.discovery_specs():
        provider, dataset = spec['provider'],spec['dataset']
        if spec.get('entity')=='UNBOUND' or dataset=='business':
            continue
        if provider.startswith('FinMind') and provider not in roles:
            unknown.append(dict(spec=spec,code='CAPABILITY_OR_QUOTA_UNAVAILABLE'))
            continue
        upper = cutoff_for(spec,now)
        plan = c.state['planning'].setdefault(sha(encode(spec)),{})
        begin = date.fromisoformat(plan.get('next_period',str(cutoff+timedelta(days=1))))
        if begin>upper:
            continue
        end = min(upper,begin+timedelta(days=30))
        if provider in ('NDC','TDCC'):
            begin=end=upper
        if provider=='MOPS':
            begin = begin.replace(day=1)
            end = upper
            if end <= cutoff:
                continue
        result = registry.plan(spec,str(begin),str(end))
        for task in result['tasks']:
            if task['period_end']<=str(cutoff):
                continue
            if provider in ('TWSE','TPEx','TAIFEX','FinMind_Backer') and date.fromisoformat(task['period_end']).weekday()>4:
                unknown.append(dict(provider=provider,dataset=dataset,period=task['period'],
                                    code='NON_WEEKDAY_CALENDAR_NOT_ESTABLISHED'))
                continue
            task.update(window='latest',work_kind='download')
            proposals.append(task)
        unknown.extend(result['unknown'])
        plan.update(latest_candidate=str(upper),next_period=str(end+timedelta(days=1)),last_planned_at=stamp(now))
    # Discovery runs independently, with primary price reports first.
    proposals.sort(key=lambda t:t['dataset'] not in ('prices_indices','prices','fut','TaiwanStockPrice'))
    c.enroll(proposals,unknown,epoch=dict(cutoff=str(now.date()),catalog_sha256=sha(encode(catalog))))
    return len(proposals)


def historical(c,config,now):
    """Use actual registered periods. Do not turn a route into a missing file."""
    if not c.history_enabled or not getattr(c,'inheritance',None):
        return
    if c.state.get('maintenance',{}).get('history_paused'):
        return
    from bronze_daily.catalog import request, REPORT
    from bronze_daily.adapters import route
    legacy = c.inheritance['daily']
    periods = legacy['periods']
    index = c.state.setdefault('historical_planning',{})
    if index.get('completed'):
        return
    catalog = []
    for x in periods:
        p,ds,period,scope = (x[k] for k in ('source','dataset','period','scope'))
        item = dict(key=x['key'],provider=p,dataset=ds,period=period,
            prior=x['after'],reason=x['reason'],attempts=x['attempts'],repairs=x['repairs'],
            based_on=legacy['tip']['latest']['report']['sha256'],scope=scope)
        try:
            if p=='MOPS' and ds in REPORT and not scope:
                raise ValueError('DATED_COMPANY_COHORT')
            if p=='TDCC' and ds=='distribution':
                item.update(route='https://www.tdcc.com.tw/portal/zh/smWeb/qryStock',
                            dependency='HISTORIC_WEEK_AND_SECURITIES_REQUIRED')
            elif p=='NDC':
                item.update(route=SourceRegistry.discovery_specs()[0]['request_url'],
                            dependency='ANNOUNCEMENT_AND_SERIES_DATES')
            elif p=='TPEx' and ds=='prices' and period<'2007':
                if not re.fullmatch(r'[0-9]{4,6}',scope):
                    raise ValueError('DATED_STOCK_REQUIRED')
                item['route']='https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock?'+urlencode(
                    dict(code=scope,date=period[:7].replace('-','/')+'/01',response='json'))
            elif p in OFFICIAL:
                url,body=route(p,ds,period.replace('-Q',''),scope)
                item.update(route=url,body_sha256=sha(body or b''))
            else:
                item['dependency']='PROVEN_GAP_OR_ENTITLEMENT'
        except Exception as exc:
            item['dependency']='UNBOUND_HISTORICAL_CONTRACT'
        catalog.append(item)
    for year in sorted({x['period'][:4] for x in periods if x['source']=='TAIFEX'}):
        for ds in ('annual_futures','annual_options'):
            if year.isdigit() and year<str(now.year):
                url,body=request('TAIFEX',ds,year)
                catalog.append(dict(provider='TAIFEX',dataset=ds,period=year,route=url,body_sha256=sha(body),
                                   dependency='YEAR_SESSION_AND_CONTRACT_CENSUS'))
    ref=c.journal.put_blob(gzip.compress(encode(catalog),mtime=0),kind='routes')
    index.update(receipt=ref,completed=True,slots=len(periods),
                 open_by_reason=dict(Counter(x['after'] for x in periods)),availability_complete=False)
    c.commit([dict(type='HISTORICAL_ROUTES',slots=len(periods),receipt=ref,
                   source_requests=0,verified_missing=sum(x['after']=='MISSING' for x in periods))],[ref])


def matched_prices(official, vendor, market, day, security, *, session, units, basis):
    """Require an unambiguous same-day security and comparable daily fields."""
    if (market not in ('TWSE','TPEx') or session!='ALL_REPORTED' or units!='TWD_SHARES'
        or basis!='UNADJUSTED' or not re.fullmatch('[1-9][0-9]{3}',security)
        or vendor.get('date')!=day or str(vendor.get('stock_id'))!=security):
        return {}
    names={re.sub(r'^\d{3}:','',k).strip():v for k,v in official.items()}
    if [str(names[k]).strip() for k in ('證券代號','代號','股票代號') if k in names]!=[security]:
        return {}
    checks={}
    for field,aliases in coverage.PRICE_FIELDS.items():
        vals=[names[k] for k in aliases if k in names]
        if len(vals)!=1:
            continue
        try:
            v=vendor.get(dict(high='max',low='min',volume='Trading_Volume').get(field,field))
            a,b=(coverage._native_number(z,integer=field=='volume') for z in (vals[0],v))
            if a>0 and b>0:
                checks[field]='MATCH' if a==b else 'CONFLICT'
        except ValueError:
            continue
    return checks



def security_of(row):
    codes = [str(v).strip() for k,v in row.items()
             if re.sub(r'^\d{3}:','',k).strip() in ('證券代號','代號','股票代號')]
    return codes[0] if len(codes)==1 and re.fullmatch('[1-9][0-9]{3}',codes[0]) else None


def price_difference(c,key,pop,values,comparisons,ref):
    s = pop['scope']
    if (s['provider'],s['dataset']) not in (('TWSE','prices_indices'),('TPEx','prices')):
        return
    if s['market']!=s['provider'] or s['session']!='ALL_REPORTED':
        return
    # Never infer a missing date or security from a failed source call.
    missing = {x['key'] for x in comparisons if x['state'] in ('MISSING','INVALID')}
    if not missing:
        return
    if len(missing)>20:
        c.issue(key,'DIFFERENCE','BULK_LOSS_RESTORE_NATIVE_FIRST',ref)
        return
    for k in sorted(missing & set(pop['records'])):
        entity = security_of(values[k])
        if not entity or s['period']<='2026-12-16':
            continue
        day=s['period']
        proof=dict(kind='OFFICIAL_GAP',official_provider=s['provider'],population_known=True,
            availability='AVAILABLE',status='MISSING',missing_native_keys=[k],entity=entity,
            target_dataset='TaiwanStockPrice',period_start=day,period_end=day,
            basis_evidence=[ref,c.state['evidence'][pop['source_sha256']]],market=s['market'],
            session=s['session'],original=s,source_task=key)
        proof_ref=save(c,'gap',proof)
        c.state.setdefault('gap_receipts',{})[k]=proof_ref


def gaps(c):
    if 'FinMind_Free' not in getattr(c,'allowed_roles',set()):
        return
    todo=[]
    for k,ref in c.state.get('gap_receipts',{}).items():
        x=json.loads(c._read(ref))
        r=c.state['tasks'].get(x['source_task'],{})
        if r.get('acceptance') != x['basis_evidence'][0] or r.get('status') in ACCEPTED_STATES:
            continue
        env=dict(provider='FinMind_Free',dataset=x['target_dataset'],market=x['market'],
                 entity=x['entity'],gap_evidence=ref,frequency='DAY')
        for t in SourceRegistry().plan(env,x['period_start'],x['period_end'])['tasks']:
            t.update(window=r['task'].get('window','latest'),work_kind='gap')
            if c._proven_free_gap(t):
                todo.append(t)
    if todo:
        c.enroll(todo)


def cross(c,day):
    paired=c.state.setdefault('price_proofs',{}).get(day,{})
    official=defaultdict(list)
    vendor=[]
    for key,rec in paired.items():
        row=c.state['tasks'][key]
        if row['status'] not in ACCEPTED_STATES or row['acceptance']!=rec['receipt']:
            continue
        s=rec['scope']
        contract=json.loads(c._read(rec['receipt']))['contract']
        values=coverage.native_record_values(s,c._read(rec['raw']),contract)
        if s['provider'] in OFFICIAL:
            for v in values.values():
                code=security_of(v)
                if code:
                    official[code].append((s,v,key))
        elif s['dataset']=='TaiwanStockPrice':
            vendor.extend((s,k,r,key) for k,r in values.items())
    if not vendor or not official:
        return
    rows=[]
    for s,k,r,key in vendor:
        code=str(r.get('stock_id'))
        options=official.get(code,[])
        if len(options)!=1:
            rows.append(dict(key=k,decision='UNPROVEN_DATED_MARKET'))
            continue
        scope,o,original=options[0]
        if (s['market'] not in ('TAIWAN',scope['market']) or scope['session']!=s['session']
            or scope['period']!=s['period'] or s['unit']!='NATIVE_FIELDS' or scope['unit']!='NATIVE_FIELDS'):
            continue
        matches=matched_prices(o,r,scope['market'],day,code,session=s['session'],
                               units='TWD_SHARES',basis='UNADJUSTED')
        rows.append(dict(key=k,official_task=original,vendor_task=key,security=code,fields=matches,
                         decision='FIELD_EVIDENCE_ONLY' if matches else 'UNPROVEN_UNITS_OR_FIELDS'))
    result=save(c,'comparison',dict(period=day,bindings=paired,rows=rows,automatic_substitution=False))
    c.state.setdefault('comparisons',{})[day]=result


def observe(c,key,validated,receipt,parsed,evidence):
    row=c.state['tasks'][key]
    for pop,ob,comp in zip(validated['populations'],validated['observations'],validated['comparisons']):
        if pop['state']!='PUBLISHED' or pop['scope_key']!=ob['scope_key'] or comp['scope_key']!=pop['scope_key']:
            continue
        scope=pop['scope']
        day=scope['period']
        src=scope['provider']
        ds=scope['dataset']
        price=(src,ds) in (('TWSE','prices_indices'),('TPEx','prices'),
                           ('FinMind_Backer','TaiwanStockPrice'),('FinMind_Free','TaiwanStockPrice'))
        if price:
            c.state.setdefault('price_proofs',{}).setdefault(day,{})[key]=dict(
                scope=scope,receipt=receipt,raw=row['pending_ref'])
            values=coverage.native_record_values(scope,evidence[pop['source_sha256']],
                                               json.loads(evidence[pop['contract_sha256']]))
            price_difference(c,key,pop,values,comp['decisions'],receipt)
            roles={x['scope']['provider'] for x in c.state['price_proofs'][day].values()}
            if roles.intersection(SOURCES[6:]) and roles.intersection(OFFICIAL):
                cross(c,day)
        if src not in OFFICIAL:
            continue
        pair=dict(scope=scope,observation=ob)
        entry=dict(scope=scope,provider=src,dataset=ds,code='EXACT_PUBLISHED_SCOPE')
        ident=sha(encode(entry))
        c.state['catalog'][ident]=entry
        doc=dict(kind='CATALOG_RESOLUTION_V1',catalog_key=ident,catalog_entry_sha256=admission._digest(entry),
                 epoch_id=c.state['epoch_family'],checked_at=stamp(c.clock()),availability=[pair])
        proof=save(c,'resolution',doc)
        admission.record_catalog_resolution(c.state,ident,proof,{**evidence,proof['sha256']:c._read(proof)},as_of=c.clock())
        rec=dict(pair=pair,receipt=receipt,key=key,actual=comp['actual_count'],
                 native=pop['expected'],sha256=pop['source_sha256'],as_of=ob['as_of'])
        if src=='NDC':
            rec['series']=parsed.get('series',[])
            rec['release_period']=parsed.get('published_period_hint')
        index=c.state.setdefault('published',{})
        old=index.get(pop['scope_key'])
        if not old or old['as_of']<=ob['as_of']:
            index[pop['scope_key']]=rec
        if row['status'] in ACCEPTED_STATES:
            for prevkey,prev in list(index.items()):
                if prevkey==pop['scope_key']:
                    continue
                s=prev['pair']['scope']
                if any(s.get(k)!=scope.get(k) for k in coverage.SCOPES if k not in ('period','schema')):
                    continue
                lo,hi=coverage._bounds(day)
                start,end=coverage._bounds(s['period'])
                if lo<=start<=end<=hi and prev['as_of']<ob['as_of']:
                    if src=='NDC':
                        covered={(a['table'],a['column_index'],a['series']):a for a in rec['series']}
                        if not prev['series'] or any(not a.get('first') or
                            not (new:=covered.get((a['table'],a['column_index'],a['series']))) or
                            not new.get('first') or new['first']>a['first'] or new['last']<a['last']
                            for a in prev['series']):
                            continue
                    c.state.setdefault('superseded_scopes',{})[prevkey]=dict(
                        current=pop['scope_key'],prior=prev['receipt'],replacement=receipt)


def report(c,config):
    from .runtime import public_report
    now=c.clock()
    epoch=c.state['epoch_family']
    catalog=default_specs(True)
    original=getattr(c,'inheritance',{}).get('daily',{}).get('datasets',[])
    roster={(i['來源'],i['資料集']):i for i in original}
    seen=defaultdict(list)
    current={x['scope_key']:x for x in project_state_parts(c.state)}
    providers={}
    latest_refs={}
    refs=[]
    for src in OFFICIAL:
        pairs=[]
        by_family=defaultdict(list)
        for sk,rec in c.state.get('published',{}).items():
            if sk in c.state.get('superseded_scopes',{}):
                continue
            pair=rec['pair']
            s=pair['scope']
            if s['provider']!=src:
                continue
            pairs.append(pair)
            seen[(src,s['dataset'])].append((rec,current.get(sk,{})))
            group=sha(encode({k:s[k] for k in coverage.SCOPES if k not in ('period','schema')}))
            by_family[group].append(pair)
        keys=sorted(x['observation']['scope_key'] for x in pairs)
        inventory=dict(kind='OFFICIAL_CATALOG_CENSUS_V1',provider=src,epoch_id=epoch,
            availability=pairs,scope_keys=keys,complete=False,
            registry=[s for s in catalog if s['provider']==src],reason='FULL_HISTORICAL_BOUNDARIES_UNPROVEN')
        cat=save(c,'census',inventory)
        refs.append(cat)
        bounds=[coverage._bounds(x['scope']['period']) for x in pairs]
        latest=str(max(y for x,y in bounds)) if bounds else None
        providers[src]=dict(catalog_receipt=cat,scope_keys=keys,availability=pairs,
                            earliest_downloadable=None,latest_published=latest,historical_inventory_complete=False)
        front=[max(v,key=lambda p:coverage._bounds(p['scope']['period'])[1]) for v in by_family.values()]
        publication=dict(kind='LATEST_OFFICIAL_PUBLICATION_V1',provider=src,availability=front,
            latest_published=latest,observed_at=stamp(now),next_check_at=stamp(now+timedelta(hours=6)),
            latest_guaranteed=False,basis='LATEST_OBSERVED_IN_CAPTURE_ONLY')
        latest_refs[src]=save(c,'latest',publication)
        refs.append(latest_refs[src])
    frozen=save(c,'epoch',dict(kind='OFFICIAL_FULL_SCOPE_EPOCH_V1',epoch_id=epoch,scope_complete=False,
        frozen_at=stamp(now),providers=providers,catalog_bindings={k:r['scope_keys'] for k,r in
        c.state.get('catalog_resolutions',{}).items()}))
    refs.append(frozen)
    c.state.update(official_scope_epoch=frozen,latest_publications=latest_refs)
    rows=[]
    for src,ds in sorted(set(roster)|{(s['provider'],s['dataset']) for s in catalog}|set(seen)):
        before=roster.get((src,ds),{})
        tasks=[r for r in c.state['tasks'].values() if (r['task']['provider'],r['task']['dataset'])==(src,ds)]
        periods=[t['parsed_summary']['period_end'] for t in tasks if t['status'] in ACCEPTED_STATES]
        verified=[t['parsed_summary']['period_end'] for t in tasks if t['status'] in ('VERIFIED','ADMITTED_99')]
        entries=seen[(src,ds)]
        parts=[p for r,p in entries if p.get('known')]
        roll=coverage.rollup_financial(parts)
        eligible=bool(parts) and len(parts)==len(entries) and not roll['errors']
        e=roll.get('expected') if eligible else None
        v=roll.get('correct') if eligible else None
        stored=sum(min(p['expected'],r['actual'] or 0) for r,p in entries) if eligible else None
        prior=before.get('最後觀察期_後')
        dates=[r['pair']['scope']['period'].split('~')[-1] for r,p in entries]
        rows.append(dict(source=src,dataset=ds,legacy=before,last_observed_official=max(dates,default=None),
            prior_observation=prior,newest_saved=max(periods,default=None),newest_accepted=max(verified,default=None),
            last_contiguous=None,E=e,P=stored,V=v,capture_ratio=stored/e if e else None,
            validity=v/stored if stored else None,correct_coverage=v/e if e else None,
            residual=e-v if e else None,full_range_known=False,scope='PUBLISHED_RESPONSE_ONLY',
            task_states=dict(Counter(r['status'] for r in tasks)),versions=sum(len(r['accepted_versions']) for r in tasks)))
    stats=dict(as_of=stamp(now),writer=c.state['stage']['writer'],worker=c.revision,rows=rows,
        requests_reserved=c.state['dispatch_sequence'],history=c.state.get('history_summary'),
        summary=public_report(c.report()),history_routes=c.state.get('historical_planning'),
        intents_unresolved=sum(r['status']=='UNRESOLVED_INTENT' for r in c.state['tasks'].values()),
        ledger=c.state.get('ledger_views'),account=c.state.get('account_probes'),release=frozen,raw='HOLD')
    snapshot=c.journal.put_blob(gzip.compress(encode(stats),mtime=0),kind='datasets')
    c.state['dataset_report']=snapshot
    c.commit([dict(type='DATASETS_READBACK',receipt=snapshot,epoch=frozen)],[*refs,snapshot])



def restrict_mask(validation):
    """Preserve the native fidelity metric while excluding semantic exceptions."""
    from fractions import Fraction
    financial=validation['financial_quality']
    changed=False
    for part in financial['by_scope']:
        if not part.get('authoritative') or not part.get('expected') or not part.get('record_issues'):
            continue
        keys=set(part['admitted_keys'])
        for issue in part['record_issues']:
            keys.discard(issue['key'])
        n=len(keys)
        part.update(native_value_matches=part['correct'],correct=n,admitted_keys=sorted(keys),
            percent=str(Fraction(100*n,part['expected'])),threshold_met=100*n>=99*part['expected'],
            decision='PASS_WITH_EXCEPTIONS' if 100*n>=99*part['expected'] else 'BELOW_THRESHOLD')
        changed=True
    if changed:
        updated=coverage.rollup_financial(financial['by_scope'])
        ok=validation['verified_all'] and updated['threshold_met']
        validation.update(financial_quality=updated,admitted_keys=updated['admitted_keys'],
                          bronze_eligible=ok,threshold_met=ok)
        validation['admission'].update(native_keys=updated['admitted_keys'],
            accepted=len(updated['admitted_keys']),artifact_fully_accepted=False)

