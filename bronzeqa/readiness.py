"""Per-file recovery chain and downstream prerequisite checks. No price/export tables."""
from collections import defaultdict,Counter
from .inventory import encode,need,sha
import gzip,io

USES={
    'equity_price_and_volume':(('TWSE','TPEx'),('TaiwanStockPrice',),
       ('LISTING_AND_SUSPENSION_PER_DAY','EX_DATE_ADJUSTMENT_BASIS','MATCH_TRADE_SCOPE_AND_EXACT_UNITS')),
    'relative_strength':(('TWSE','TPEx'),('TaiwanStockPrice','TaiwanStockInfo'),
       ('PIT_UNIVERSE','BENCHMARK_AND_MARKET_CALENDAR','NO_SURVIVOR_SELECTION')),
    'institutional_flows':(('TWSE','TPEx'),('TaiwanStockInstitutionalInvestorsBuySell','TaiwanStockMarginPurchaseShortSale'),
       ('CLASSIFICATION_BY_ERA','BUY_SELL_NET_RECONCILIATION','SHARE_AND_LOT_UNITS')),
    'revenue_and_financials':(('MOPS',),('TaiwanStockMonthRevenue','TaiwanStockFinancialStatements','TaiwanStockBalanceSheet','TaiwanStockCashFlowsStatement'),
       ('ANNOUNCEMENT_TIMESTAMP','FILING_REVISION','CONSOLIDATION_AND_CUMULATIVE_PERIOD')),
    'ownership':(('TDCC',),('TaiwanStockHoldingSharesPer',),('REPORT_WEEK','BUCKETS_AND_TOTALS','SIGN_OF_ADJUSTMENTS')),
    'derivatives':(('TAIFEX',),('TaiwanFuturesDaily','TaiwanOptionDaily'),('DAY_AND_NIGHT_SESSION','EXPIRY_AND_ROLLOVER','CONTRACT_MULTIPLIER')),
    'macro':(('NDC',),('TaiwanBusinessIndicator',),('OFFICIAL_ATTACHMENT','ORIGINAL_PUBLICATION_AND_REVISION')),
}
def gates(items,blocked=False):
    """No provider can independently prove the security universe or PIT validity."""
    counts=Counter();seen=set()
    sources=defaultdict(Counter)
    bio=io.BytesIO()
    with gzip.GzipFile(fileobj=bio,mode='wb',mtime=0)as gz:
        for x in items:
            sid=x['file_id']
            need(sid not in seen,'REPEAT_GATE_ID')
            seen.add(sid)
            base=(x.get('scope')=='frozen' and not blocked)
            eligible=base and x['status']=='PASS' and not x.get('issues') and x.get('destination') and x.get('stored_sha256') and x.get('stored_sha256')==x.get('observed_sha256')
            if eligible:
                state='FILE_CHECKS_PASSED'
            elif base and x.get('exact_restore'):
                state='RESTORED_COPY_VERIFIED_ISOLATED'
            elif x.get('fix_archive'):
                state='REPLACEMENT_REVIEW'
            else:
                state='BLOCKED' if blocked or x['status'] in ('ERROR','HOLD') else 'REVIEW'
            counts[state]+=1
            sources[x['source']][state]+=1
            if x['source']=='FinMind_Backer':
                sources['FM/'+str(x.get('dataset',''))][state]+=1
            row={k:x.get(k)for k in ('file_id','destination','stored_sha256','observed_sha256','source','dataset','folder_period',
                'scope','status','issues','receipt','fix_archive','remedy_status','reason','replacement_sha256')}
            row.update(file_gate=state,conversion_authorized=False)
            gz.write(encode(row)+b'\n')
    need(sum(counts.values())==len(items),'GATE_TOTALS')
    uses={}
    for use,(lanes,labels,deps)in USES.items():
        keys=(*lanes,*('FM/'+s for s in labels))
        uses[use]=dict(file_counts={k:dict(sources[k]) for k in keys},
            absent_sources_or_labels=[k for k in keys if not sources[k]],unverified=deps,
            verdict='HOLD',coverage_basis='source_or_provider_label_only_not_semantic_equivalence')
    return dict(counts=counts,uses=uses),bio.getvalue()
