"""Compile eligible units by joining independent release, inventory and pilot evidence."""
from .access import require,sha,readback,one,FREE,BACK
import json,datetime as dt
def index(rows):
    out={}
    for x in rows:
        key=tuple(x[k]for k in ('source','dataset','period','scope'))
        require(key not in out,'DUPLICATE_EVIDENCE')
        out[key]=x
    return out

def link(release,inventory,trial,asof):
    date=str(asof)
    require(release['as_of']==inventory['as_of']==date,'STALE_EVIDENCE')
    require(inventory['denominator']==205077 and inventory['complete'] is True,'PARTIAL_INDEX')
    require(trial['raw']=='HOLD' and trial['gate']=='PASS','TEST_GATE')
    seen=index(inventory['units']);out=[];review=[]
    records=index(release['units'])
    pilot=index(trial['units'])
    for key,r in records.items():
        e=seen.get(key)
        if r['state']!='PUBLISHED' or not r.get('published')or r['published']>date:
            review.append([*key,'NOT_RELEASED']);continue
        if not e or e.get('version_checked') is not True or e['state'] not in ('VERIFIED','ABSENT'):
            review.append([*key,'UNRESOLVED_HISTORY']);continue
        row={k:r[k]for k in ('source','dataset','period','scope','target_period','published','publication_sha256')}
        row.update(legacy_checked=True,version_checked=True,market_open=r.get('market_open') is True)
        if key[0]==FREE:
            if not r.get('official_gap') or not 1<=r.get('daily_gap_count',0)<=50:
                review.append([*key,'UNVERIFIED_FREE_GAP']);continue
            row.update(official_gap=True,daily_gap_count=r['daily_gap_count'])
        if e['state']=='VERIFIED' or key in pilot:
            match=e if e['state']=='VERIFIED' else pilot[key]
            if match['target_period']!=row['target_period'] or match.get('accepted') is not True:
                review.append([*key,'VERSION_REVIEW']);continue
            row.update(state='VERIFIED' if e['state']=='VERIFIED' else 'REUSE_PILOT',file=match['file'],bytes=match['bytes'],sha256=match['sha256'])
        else:row.update(state='PUBLISHED_GAP',repair=bool(e.get('repair')))
        out.append(row)
    require(len(out)+len(review)==len(records),'JOIN_TOTAL')
    return dict(trial['checks'],as_of=date,history_count=inventory['denominator'],gate=trial['gate'],
                sources=trial['sources'],raw='HOLD',units=out,review=review)

def read_plan(d,p,asof):
    documents=[];hashes={}
    for n in ('RELEASE-'+str(asof),'COVERAGE-'+str(asof),'PILOT_ACCEPTED'):
        row=one(d,p,n+'.json');b=readback(d,row)
        hashes[n]=sha(b);documents.append(json.loads(b))
    return link(*documents,asof),hashes
