"""Bounded, read-only coverage diagnostics. A file is not a trading-day roster.

A calendar can signal missing evidence; it cannot establish an expected security
for every date. No provider's rows certify the existence of an official quote.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date
from pathlib import Path
import csv
import gzip
import hashlib
import io
import json
import re
import zipfile

from .inventory import LANES, PIN, need, sha

FM = 'FinMind_Backer'
MKTS = ('TWSE', 'TPEx')
CASE = '1999-06-15'
MONTHS = tuple(f'{y}-{m:02}' for y in range(2000, 2027) for m in range(1, 13))
# Labels from the frozen container catalog. A label is NOT proof of cadence.
LABELS = frozenset('''
CnnFearGreedIndex
CrudeOilPrices
GovernmentBondsYield
InterestRate
TaiwanAssetSwapFixedIncomeDaily
TaiwanAssetSwapOptionDaily
TaiwanBusinessIndicator
TaiwanDailyShortSaleBalances
TaiwanExchangeRate
TaiwanFutOptDailyInfo
TaiwanFuturesDaily
TaiwanFuturesDealerTradingVolumeDaily
TaiwanFuturesFinalSettlementPrice
TaiwanFuturesInstitutionalInvestors
TaiwanFuturesInstitutionalInvestorsAfterHours
TaiwanFuturesOpenInterestLargeTraders
TaiwanFuturesSpreadTrading
TaiwanOptionDaily
TaiwanOptionDealerTradingVolumeDaily
TaiwanOptionFinalSettlementPrice
TaiwanOptionInstitutionalInvestors
TaiwanOptionInstitutionalInvestorsAfterHours
TaiwanOptionOpenInterestLargeTraders
TaiwanSecuritiesTraderInfo
TaiwanStock10Year
TaiwanStockActiveETFInfo
TaiwanStockAfterHoursFixedPriceTrading
TaiwanStockBalanceSheet
TaiwanStockCapitalReductionReferencePrice
TaiwanStockCashFlowsStatement
TaiwanStockConvertibleBondDaily
TaiwanStockConvertibleBondDailyOverview
TaiwanStockConvertibleBondInfo
TaiwanStockConvertibleBondInstitutionalInvestors
TaiwanStockConvertibleBondMonthlyAnalysis
TaiwanStockConvertibleBondPutProvision
TaiwanStockDayTrading
TaiwanStockDayTradingBorrowingFeeRate
TaiwanStockDayTradingSuspension
TaiwanStockDelisting
TaiwanStockDispositionSecuritiesPeriod
TaiwanStockDividend
TaiwanStockDividendResult
TaiwanStockFinancialStatements
TaiwanStockHoldingSharesPer
TaiwanStockIndustryChain
TaiwanStockInfo
TaiwanStockInstitutionalInvestorsBuySell
TaiwanStockInstitutionalInvestorsBuySellWide
TaiwanStockMarginPurchaseShortSale
TaiwanStockMarginShortSaleSuspension
TaiwanStockMarketValue
TaiwanStockMarketValueWeight
TaiwanStockMonthPrice
TaiwanStockMonthRevenue
TaiwanStockPER
TaiwanStockParValueChange
TaiwanStockPrice
TaiwanStockPriceAdj
TaiwanStockPriceLimit
TaiwanStockSecuritiesLending
TaiwanStockShareholding
TaiwanStockSplitPrice
TaiwanStockSuspended
TaiwanStockTotalInstitutionalInvestors
TaiwanStockTotalMarginPurchaseShortSale
TaiwanStockTotalReturnIndex
TaiwanStockTradingDate
TaiwanStockWeekPrice
TaiwanTotalExchangeMarginMaintenance
'''.split())

CADENCE = {
    'TWSE': 'mixed_daily_monthly_events', 'TPEx': 'mixed_daily_monthly_events',
    'TDCC': 'holding_distribution_weekly_and_other', 'MOPS': 'monthly_quarterly_events',
    'TAIFEX': 'sessions_contracts_annual_bundles', 'NDC': 'monthly_releases_revisions',
    FM: 'per_dataset_and_request_scope',
}
ERA = {2000:271, 2001:244, 2002:248, 2003:249, 2004:250,
       2005:109, 2010:108, 2015:106, 2020:102, 2025:100}


def _date(s):
    try:
        d = date.fromisoformat(str(s))
        return d.isoformat() if d.isoformat() == s else ''
    except (TypeError, ValueError):
        return ''


def _read(z, name):
    with z.open(name) as fd:
        yield from csv.DictReader(io.TextIOWrapper(fd, encoding='utf-8-sig', newline=''))


def _calendar(data):
    """The final table omits dates with no assigned observations in one market."""
    need(sha(data) == PIN['round2'], 'ROUND2_DIGEST')
    expected = {(m, CASE):'CASE41' for m in MKTS}
    counts = {}
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for year in range(2000, 2005):
            for rec in _read(z, f'parsed/{year}/calendar_check.csv'):
                m, d = rec['market'], _date(rec['date'])
                need(m in MKTS and d.startswith(str(year)) and (m,d) not in expected,
                     'CALENDAR_KEY')
                expected[m,d] = 'BOTH_CALENDARS'
        for rec in _read(z, 'final_daily/daily_final.csv'):
            m, d = rec['market'], _date(rec['date'])
            if m == 'unassigned':
                continue
            need(m in MKTS and d and int(d[:4]) in ERA and (m,d) not in counts, 'DAILY_KEY')
            if d[:4] > '2004':
                need(d[5:7] in ('01','03','06','09','12'), 'DAILY_SCOPE')
                expected[m,d] = 'OBSERVED_SAMPLE_DAY'
            need((m,d) in expected and int(rec['P']) >= 0, 'DAILY_OUTSIDE_CALENDAR')
            counts[m,d] = int(rec['P'])
        for m in MKTS:
            size = Counter(int(d[:4]) for src,d in expected if src == m and d != CASE)
            need(size == Counter(ERA), 'EXPECTED_DAY_COUNTS')
    return expected, counts


def _csv(path, fields, rows):
    with path.open('xb') as fp, gzip.GzipFile(fileobj=fp, filename='', mode='wb', mtime=0) as gz:
        with io.TextIOWrapper(gz, encoding='utf-8-sig', newline='') as out:
            writer = csv.writer(out)
            writer.writerow(fields.split())
            writer.writerows(rows)
    with path.open('rb') as fp:
        return hashlib.file_digest(fp,'sha256').hexdigest()


def _cadence(ds):
    if ds == 'TaiwanStockPrice':
        return 'DAILY_BY_MARKET_OR_ENTITY'
    if ds in {'TaiwanStockFinancialStatements','TaiwanStockCashFlowsStatement','TaiwanStockBalanceSheet'}:
        return 'FILING_REVISIONS'
    if ds in {'TaiwanStockMonthRevenue','TaiwanStockMonthPrice','TaiwanBusinessIndicator'}:
        return 'MONTHLY'
    if ds in {'TaiwanStockWeekPrice','TaiwanStockHoldingSharesPer'}:
        return 'WEEKLY'
    if any(x in ds for x in ('Delisting','Dividend','Suspended','Suspension','SplitPrice','CapitalReduction')):
        return 'EVENT'
    return 'CONTRACT_NEEDED'


def assess(records, round2: bytes, outdir: Path) -> dict:
    """Audit received-file months, observed quote days and unbound research uses.

    Caller passes a stream of file receipts. No access to source row values.
    Unknown periods and partially reviewed files may explain gaps, never certify
    coverage. A positive day means at least one candidate, not a market total.
    """
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    expected, prior = _calendar(round2)
    counts = defaultdict(Counter)
    sources = defaultdict(Counter)
    dataset = defaultdict(Counter)
    periods = defaultdict(set)
    earliest, latest = {}, {}
    days, declared = defaultdict(set), set()
    extra = Counter()
    seen = set()
    risk = Counter()
    for item in records:
        fid = item.get('file_id')
        if not fid or fid in seen:
            risk['DUPLICATE_OR_UNBOUND_ID'] += 1
            continue
        seen.add(fid)
        m = item.get('source')
        if m not in LANES:
            risk['UNCLASSIFIED_SOURCE'] += 1
            continue
        scope = item.get('scope')
        if scope not in ('frozen','delta'):
            risk['UNCLASSIFIED_SCOPE'] += 1
            continue
        period = str(item.get('folder_period') or '')
        name = str(item.get('relative_path') or '').rsplit('/',1)[-1]
        ds = str(item.get('dataset') or name.split('__')[0]) if m == FM else ''
        # The same label may occur at several extraction granularities.
        if m == FM and ds not in LABELS:
            risk['UNKNOWN_BACKER_DATASET'] += 1
            ds = 'UNCLASSIFIED'
        status = item.get('status')
        quality = 'pass' if status == 'PASS' and not item.get('issues') else (
            'review' if status in ('REVIEW','PASS') else 'unresolved')
        c = Counter({scope:1, quality:1, 'files':1})
        if item.get('records') == 0:
            c['zero_record_receipts'] += 1
        sources[m].update(c)
        if re.fullmatch(r'[0-9]{4}-(?:0[1-9]|1[0-2])', period):
            counts[m,period].update(c)
            periods[m].add(period)
            if ds:
                periods[(m,ds)].add(period)
        else:
            extra[m] += 1
        if ds:
            dataset[ds].update(c)
        for slot, bounds, fn in [('date_min', earliest, min), ('date_max', latest, max)]:
            d = _date(item.get(slot))
            if d and ds:
                bounds[ds] = fn(d, bounds.get(ds, d))
        if item.get('date_min') and item.get('date_max') and str(item['date_min']) > str(item['date_max']):
            risk['INVERTED_RANGE'] += 1
        for flag in set(item.get('issues') or []):
            for pattern in ('UNIT','PRECISION','LARGE','LIMIT','ADJUST','ENCODING','SCHEMA','FORMAT','DATE','COLUMN','EMPTY'):
                if pattern in str(flag).upper():
                    risk['ISSUE_' + pattern] += 1
        if m not in MKTS and not (m == FM and ds == 'TaiwanStockPrice'):
            continue
        full = m == FM and name.startswith('TaiwanStockPrice__MARKET_DAY__')
        if full:
            match = re.match(r'TaiwanStockPrice__MARKET_DAY__([0-9-]{10})__\1(?:__|\.)',name)
            if match and _date(match[1]):
                declared.add(match[1])
            else:
                risk['FM_DAY_FILENAME_UNBOUND'] += 1
                full = False
        for dt in set(item.get('market_days') or []):
            d = _date(dt)
            if not d or (full and d != match[1]):
                risk['INVALID_QUOTE_DATE'] += 1
                continue
            if quality != 'pass':
                days[m,'pending'].add(d)
                continue
            days[m,'positive'].add(d)
            if full:
                days[FM,'full'].add(d)
    need(len(LABELS) == 70, 'DATASET_LABEL_COUNT')
    sums = {}
    def month_rows():
        for m in LANES:
            for mo in MONTHS:
                c = counts[m,mo]
                flag = ('NO_MONTH_FOLDER_OCCURRENCE' if not c['files'] else
                        'NO_PASS' if not c['pass'] else
                        'PARTIAL_REVIEW' if c['review'] or c['unresolved'] else 'OBSERVED_ONLY')
                yield [m,mo,CADENCE[m],c['frozen'],c['delta'],c['pass'],c['review'],c['unresolved'],flag]
    sums['coverage_months.csv.gz'] = _csv(outdir/'coverage_months.csv.gz',
        'source month cadence_hint frozen delta file_pass review unresolved disposition', month_rows())
    def dataset_rows():
        for key in sorted(LABELS | set(dataset)):
            c = dataset[key]
            months = sorted(periods[(FM,key)])
            yield [key,_cadence(key),c['frozen'],c['delta'],c['pass'],c['review'],c['unresolved'],
                   c['zero_record_receipts'],earliest.get(key,''),latest.get(key,''),
                   ' '.join(months), 'OBSERVED_ONLY' if c['files'] else 'NOT_SEEN']
    sums['coverage_finmind.csv.gz'] = _csv(outdir/'coverage_finmind.csv.gz',
        'dataset frequency_hint frozen delta file_pass review unresolved zero_record_files min_observed max_observed folder_months disposition',
        dataset_rows())
    outcomes = Counter()
    def day_rows():
        for (m,d), basis in sorted(expected.items(), key=lambda pair: pair[0][::-1]):
            off = d in days[m,'positive']
            full = d in days[FM,'full']
            label = ('BOTH_STREAMS_OBSERVED' if off and full else
                     'FULL_PROVIDER_DAY_UNVERIFIED' if off else
                     'OFFICIAL_DAY_UNVERIFIED' if full else 'BOTH_DAY_STREAMS_UNVERIFIED')
            outcomes[label] += 1
            yield [d,m,basis,prior.get((m,d),''),int(off),int(d in days[m,'pending']),
                   int(d in declared),int(full),int(d in days[FM,'positive']),
                   int(d in days[FM,'pending']),label]
    sums['coverage_days.csv.gz'] = _csv(outdir/'coverage_days.csv.gz',
        'date market day_basis prior_priced_candidate_count official_any_positive official_review fm_full_day_filename fm_full_day_positive fm_any_positive fm_review disposition',
        day_rows())
    # A declared FinMind full-day filename is evidence that a query was
    # attempted. It is not an exchange trading calendar, especially on days
    # when a vendor returns an empty holiday response.
    declared_review = Counter()
    reference_dates = {d for _, d in expected}
    def request_rows():
        for d in sorted(declared):
            fmt = ('REFERENCE_DATE' if d in reference_dates else 'FILENAME_ONLY')
            key = ('FULL_DAY_OBSERVED' if d in days[FM,'full'] else 'FULL_DAY_UNVERIFIED')
            declared_review[key] += 1
            yield [d,fmt,key,int(d in days['TWSE','positive']),int(d in days['TPEx','positive'])]
    sums['coverage_fm_requests.csv.gz'] = _csv(outdir/'coverage_fm_requests.csv.gz',
        'request_date date_basis finmind_state twse_observed tpex_observed',request_rows())
    summary = {
        'declared_market_day_keys': len(declared), 'declared_days_review': dict(declared_review),
        'status': 'REVIEW', 'release_authorized': False, 'true_missing_rate': None,
        'basis': 'month_folder_and_at_least_one_quote_not_an_expected_security_universe',
        'unique_file_receipts': len(seen), 'reference_market_days': len(expected),
        'reference_distinct_dates': len({d for m,d in expected}),
        'calendar_market_days_without_round2_summary': len(set(expected)-set(prior))-2,
        'date_stream_states': dict(outcomes), 'risk_flags': dict(risk),
        'reference_months_per_source':len(MONTHS),
        'sources': {m:{**sources[m], 'non_month_folder': extra[m],
                       'empty_month_candidates':len(set(MONTHS)-periods[m]),
                       'latest_folder_month':max(periods[m],default=None)}
                    for m in LANES},
        'backer_dataset_labels_expected':len(LABELS),
        'backer_dataset_labels_observed':sum(bool(dataset[x]['files']) for x in LABELS),
        'dependencies_not_certified': [
            'DAILY_SECURITY_MASTER_LISTING_AND_SUSPENSION',
            'PRICE_SCOPE_UNIT_VOLUME_AND_CORPORATE_ACTIONS',
            'PIT_RELEASE_AND_REVISION_TIMESTAMPS',
            'MOPS_FILING_PERIOD_AND_CONSOLIDATION',
            'NDC_ATTACHMENT_VS_TRANSCRIPTION',
            'TAIFEX_CONTRACT_SESSION_LARGE_JSON_RPT',
            'TDCC_ADJUSTMENT_SIGN_20261002_00919',
            'SILVER_GOLD_FORMULAS_AND_BACKTESTS_NOT_EXECUTED',
        ],
        'output_sha256': sums,
    }
    with (outdir/'coverage_summary.json').open('x',encoding='utf-8') as f:
        json.dump(summary,f,sort_keys=True,ensure_ascii=False,indent=2)
        f.write('\n')
    return summary
