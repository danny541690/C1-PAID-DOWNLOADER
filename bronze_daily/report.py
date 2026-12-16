"""Receipt roll-up. An unknown expected denominator stays null."""
import collections
def summarize(plan,rows,run,links):
    groups=collections.defaultdict(list);done=collections.defaultdict(list)
    for item in plan:groups[item['source'],item['dataset']].append(item)
    for r in rows:done[r['source'],r['dataset']].append(r)
    out=[]
    for key,units in groups.items():
        detail=done[key];valid=[r for r in detail if r['status']in ('EXISTING','NEW')]
        counts=collections.Counter(r['status']for r in detail)
        wanted=len(units);good=len(valid)
        fixed=[r for r in detail if r.get('repair') and r['status']=='NEW']
        failures=[r for r in detail if r.get('repair') and r['status']in ('REVIEW','HOLD')]
        out.append(dict(source=key[0],dataset=key[1],last_success=max([x.get('target_period','') for x in valid],default=None),
            published=max(u['target_period'] for u in units),expected=wanted,existing=counts['EXISTING'],new=counts['NEW'],
            gap=wanted-good,repair_ok=len(fixed),repair_failed=len(failures),deferred=wanted-len(detail),
            calls=None if any(r.get('calls')is None for r in detail)else sum(r['calls']for r in detail),
            bytes=sum(r.get('bytes',0) for r in valid),seconds=round(sum(r['seconds'] for r in detail),3),
            completion=good/wanted if wanted else None,run=run,drive=links[key[0]]))
    return out
