"""Eight logical work lanes share one bounded executor and durable budgets."""
from collections import Counter
from datetime import timedelta
from zoneinfo import ZoneInfo

LANES = ('history_download', 'latest_download', 'history_gap', 'latest_gap',
         'history_repair', 'latest_repair', 'history_acceptance', 'latest_acceptance')
DEFAULT_WEIGHTS = dict(zip(LANES, (20, 20, 10, 10, 10, 10, 10, 10)))


def weights(value=None):
    """Every lane has a positive share; empty lanes donate their capacity."""
    out = {**DEFAULT_WEIGHTS, **(value or {})}
    if set(out) != set(LANES) or any(type(x) is not int or x < 1 or x > 1000 for x in out.values()):
        raise ValueError('LANE_WEIGHTS_REQUIRE_EIGHT_POSITIVE_INTEGERS')
    return out


def lane_for(row, now, *, acceptance=False):
    task = row['task']
    window = task.get('window')
    if window not in ('history', 'latest'):
        window = ('history' if str(task.get('period_end', '')) <
                  str(now.astimezone(ZoneInfo('Asia/Taipei')).date() - timedelta(days=7)) else 'latest')
    if acceptance or row.get('status') == 'CAPTURED':
        kind = 'acceptance'
    elif row.get('phase') == 'repair':
        kind = 'repair'
    else:
        kind = 'gap' if task.get('work_kind') == 'gap' or task.get('proven_official_gap') else 'download'
    return window + '_' + kind


def select(candidates, rows, now, served, lane_weights, account_fn, account_limits,
           remaining, *, limit, daily_enabled=True, acceptance=False, options=None):
    """Pure weighted fair selection. Writer persists reservations before I/O.

    Free and Backer share one account. Acceptance has no provider quota and
    continues when daily mode is off. Eight lanes are not thread multipliers.
    """
    selected, used, virtual = [], Counter(), Counter(served)
    available = list(dict.fromkeys(candidates))
    active = Counter()
    options = options or {}
    while available and len(selected) < max(0, limit):
        eligible = []
        for index, key in enumerate(available):
            row = rows[key]; lane = lane_for(row, now, acceptance=acceptance)
            if not acceptance and not daily_enabled and lane.startswith('latest_'):
                continue
            opt = options.get(lane,{})
            if not opt.get('enabled',True) or active[lane]>=opt.get('max_inflight',16):
                continue
            account = account_fn(row['task']['provider'])
            if not acceptance and (used[account] >= account_limits.get(account, 1)
                                   or used[account] >= remaining.get(account, 0)):
                continue
            due = row.get('next_due')
            bonus = 0
            if due:
                try:
                    from datetime import datetime
                    bonus = min(1, max(0,(now-datetime.fromisoformat(due.replace('Z','+00:00'))).total_seconds())/3600)
                except (TypeError,ValueError,AttributeError):
                    pass
            eligible.append(((virtual[lane]-bonus) / lane_weights[lane], index, key, lane, account))
        if not eligible:
            break
        _, index, key, lane, account = min(eligible)
        active[lane]+=1
        selected.append(key); virtual[lane] += 1; used[account] += 1
        available.pop(index)
    return selected
