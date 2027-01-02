"""Investment V2.0 local transformation. Accepted projections are still research HOLD.

The caller owns I/O, input identity and locking. For each immutable partition,
convert(group, bodies), persist privately, then audit(group, read_back, bodies).
Only that last call replays the original input. No network, writes or publication.
"""
from collections import Counter
from decimal import localcontext, ROUND_HALF_EVEN
from fractions import Fraction
import csv
import re

from test1 import layers
from test1.catalog import digest, encode

RULE = 'J099_V2_LOCAL_1'
FORMULAS = dict(layers.FORMULAS)
_LIMIT = 10**12


def _need(test, code):
    if not test:
        raise ValueError(code)


def _inputs(group, bodies=None):
    _need(len(group) in (1, 2), 'INPUT_COUNT')
    if bodies is not None:
        _need(len(group) == len(bodies), 'BODY_COUNT')
    rows = []
    for i, meta in enumerate(group):
        _need(all(isinstance(meta.get(k), str) and meta[k].strip()
                  for k in ('id', 'provider', 'dataset_hint', 'revision')), 'MISSING_METADATA')
        _need(re.fullmatch('[0-9a-f]{64}', meta['revision']), 'NOT_SHA256')
        row = dict(meta)
        row['size'] = int(row['size'])
        _need(row['size'] >= 0, 'INVALID_SIZE')
        row.setdefault('task', digest(encode(['BRONZE', row['id']])))
        row.setdefault('parent', '')
        row.setdefault('lane', 'history_acceptance')
        row.setdefault('observed', 'NOT_PROBED')
        row.setdefault('used', 0)
        if bodies is not None:
            b = bodies[i]
            _need(isinstance(b, bytes) and len(b) == row['size'] and
                  digest(b) == row['revision'], 'BRONZE_DRIFT')
        rows.append(row)
    if len(rows) == 2:
        _need(len({r['id'] for r in rows}) == 2 and
              all(r['provider'] == 'XQ_Manual' and r['dataset_hint'] == 'X17'
                  for r in rows), 'X17_PAIR_REQUIRED')
        if any(r.get('name') for r in rows):
            left = re.fullmatch(r'R12_X17_DATA_(.+)\.csv', rows[0].get('name', ''))
            _need(left and rows[1].get('name') == f'R12_X17_RUN_{left[1]}.csv',
                  'X17_ROLE_OR_PERIOD')
    return rows


def _project(rows, bodies):
    if len(rows) == 1 and rows[0]['dataset_hint'] == 'X17':
        return layers.isolate(rows, 'X17_MISSING_COMPANION')
    try:
        with localcontext() as ctx:
            ctx.rounding = ROUND_HALF_EVEN
            return layers.convert(rows, bodies)
    except (ValueError, csv.Error, KeyError, IndexError, StopIteration, ArithmeticError) as exc:
        reason = str(exc) if re.fullmatch('[A-Z0-9_]{3,90}', str(exc)) else 'INVALID_INPUT'
        return layers.isolate(rows, reason)


def _verify_gold(s):
    """Independent arithmetic on exact rational numbers, including half-even ties."""
    counts = Counter()
    silver = s['silver']
    for parents, metric, value, unit in s['gold']:
        _need(all(type(i) is int and 0 <= i < len(silver) for i in parents), 'EDGE')
        _, day, key, values = silver[parents[0]]
        if metric == 'NET_LOTS':
            _need(len(parents) == 1 and key.startswith('XQ:') and unit == 'LOT', 'X17_UNIT')
            _need(Fraction(values[0]) - Fraction(values[1]) == Fraction(value), 'X17_NET')
        elif metric == 'INTRADAY_RETURN':
            _need(len(parents) == 1 and key.startswith(('TSE:', 'OTC:')) and
                  values['OPEN'][1] == values['CLOSE'][1] == 'NATIVE_PER_SHARE', 'PRICE_UNIT')
            opening = Fraction(values['OPEN'][0])
            ratio = (Fraction(values['CLOSE'][0]) - opening) / opening
        elif metric == 'HOLDING_SHARE':
            tiers, quantities, units = set(), [], set()
            for i in parents:
                _, own_day, own_key, facts = silver[i]
                base, tier = own_key.rsplit(':', 1)
                _need(own_day == day and base == key.rsplit(':', 1)[0]
                      and base.startswith('TDCC:'), 'TIER_GROUP')
                tiers.add(int(tier))
                amount, measure = facts['TDCC_HOLDING']
                quantities.append(Fraction(amount))
                units.add(measure)
            _need(len(parents) == 15 and tiers == set(range(1, 16)) and
                  len(units) == 1 and min(quantities) >= 0 and sum(quantities) > 0, 'TIER_INPUT')
            ratio = quantities[0] / sum(quantities)
        else:
            raise ValueError('UNRECOGNIZED_GOLD')
        if metric != 'NET_LOTS':
            _need(unit == 'RATIO' and round(ratio * _LIMIT) == Fraction(value) * _LIMIT,
                  'GOLD_RATIO')
        counts[metric] += 1
    return dict(counts)


def _receipt(rows, s):
    days = {r[1] for r in s['silver']}
    identity = [[t['id'], t['revision'], t['provider'], t['dataset_hint'],
                 t.get('expected_day'), t.get('name'), t.get('path')] for t in rows]
    rule = RULE
    if any(row.get('market_rule') for row in rows):
        from test1.market21 import RULE as rule, SUPPORTED
        _need(len(rows)==1 and rows[0]['market_rule']==rule and
              (rows[0]['provider'],rows[0]['dataset_hint']) in SUPPORTED, 'MARKET_SCOPE')
    content = {k: v for k, v in s.items() if k != 'verification'}
    return dict(rule=rule, partition=digest(encode([rule, identity])),
                payload_sha256=digest(encode(content)), status=s['status'],
                counts={k: len(s[k]) for k in ('bronze', 'raw', 'silver', 'gold')},
                source_rows=s['raw_rows'], first_day=min(days, default=None),
                last_day=max(days, default=None), distinct_days=len(days),
                formulas=_verify_gold(s), financial_coverage=None, publication=False)


def convert(group, bodies):
    """One native object or one XQ pair [DATA,RUN]. Revision = exact body sha256."""
    rows = _inputs(group, bodies)
    s = _project(rows, bodies)
    s['verification'] = _receipt(rows, s)
    return s


def audit(group, saved, bodies=None):
    """Validate a decoded private readback. A valid quarantine remains a quarantine."""
    try:
        rows = _inputs(group, bodies)
        with localcontext() as ctx:
            ctx.rounding = ROUND_HALF_EVEN
            layers.audit(rows, saved)
        receipt = _receipt(rows, saved)
        _need(receipt == saved['verification'], 'RECEIPT_DRIFT')
        if bodies is not None:
            replay = _project(rows, bodies)
            _need(digest(encode(replay)) == receipt['payload_sha256'], 'BRONZE_REPLAY_MISMATCH')
        return dict(receipt, bronze_replayed=bodies is not None, research='HOLD',
                    candidate_only=True, financial_verified=False, pit_ready=False)
    except (KeyError, TypeError, IndexError, ArithmeticError, AttributeError) as exc:
        raise ValueError('MALFORMED_PARTITION') from exc


def trace(saved, raw=None, gold=None):
    """Zero-based edges. Always scoped to one audited partition."""
    return dict(layers.trace(saved, raw=raw, gold=gold),
                partition=saved['verification']['partition'])
