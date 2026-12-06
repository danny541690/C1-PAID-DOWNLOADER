"""Obtain official TXO daily date/row witnesses for the two unresolved parents."""

from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import argparse
import calendar
import csv
from datetime import date
from hashlib import sha256
import io
import json
from pathlib import Path
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


PAGE = "https://www.taifex.com.tw/cht/3/optDailyMarketView"
ENDPOINT = "https://www.taifex.com.tw/cht/3/optDataDown"
FIRST = date(2022, 12, 3)
LAST = date(2026, 11, 27)
LIMIT = 32 * 1024 * 1024


def months(first, last):
    year, month = first.year, first.month
    while (year, month) <= (last.year, last.month):
        yield max(first, date(year, month, 1)), min(last, date(year, month, calendar.monthrange(year, month)[1]))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)


def parse(raw, first, last):
    if len(raw) > LIMIT:
        raise ValueError("TAIFEX_DAILY_RESPONSE_LIMIT")
    parsed = csv.DictReader(io.StringIO(raw.decode("cp950")))
    needed = {"交易日期", "契約", "到期月份(週別)", "履約價", "買賣權", "交易時段"}
    if not needed <= set(parsed.fieldnames or ()):
        raise ValueError("TAIFEX_DAILY_CSV_SCHEMA")
    keys, counts = Counter(), Counter()
    for row in parsed:
        product = row["契約"].strip()
        if product != "TXO":
            continue
        day = date.fromisoformat(row["交易日期"].strip().replace("/", "-"))
        if not first <= day <= last:
            raise ValueError("TAIFEX_OUTSIDE_REQUEST")
        values = [row[key].strip() for key in ("到期月份(週別)", "履約價", "買賣權", "交易時段")]
        if not all(values):
            raise ValueError("TAIFEX_TXO_NATIVE_KEY")
        ymd = day.isoformat()
        counts[ymd] += 1
        keys[(ymd, *values)] += 1
    if not counts:
        raise ValueError("TAIFEX_EMPTY_MONTH")
    return dict(sorted(counts.items())), sha256(json.dumps(sorted(keys.items()), ensure_ascii=False).encode()).hexdigest()


def fetch(first, last, cache):
    fmt = lambda day: day.strftime("%Y/%m/%d")
    path = cache / f"TXO_{first.isoformat()}_{last.isoformat()}.csv"
    if path.exists():
        raw = path.read_bytes()
        days, native = parse(raw, first, last)
    else:
        payload = {"down_type": "1", "commodity_id": "TXO", "commodity_id2": "",
                   "queryStartDate": fmt(first), "queryEndDate": fmt(last)}
        request = Request(ENDPOINT, data=urlencode(payload).encode(), headers={"Referer": PAGE})
        for attempt in range(3):
            try:
                with urlopen(request, timeout=55) as response:
                    if response.geturl() != ENDPOINT:
                        raise ValueError("TAIFEX_UNEXPECTED_REDIRECT")
                    raw = response.read(LIMIT + 1)
                days, native = parse(raw, first, last)
                path.write_bytes(raw)
                break
            except (URLError, TimeoutError, ValueError) as error:
                if isinstance(error, HTTPError) and error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                    raise
                sleep(2 ** attempt)
    return {"start": str(first), "end": str(last), "content_sha256": sha256(raw).hexdigest(),
            "raw_bytes": len(raw), "daily_native_key_multiset_sha256": native, "days": days}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    windows = list(months(FIRST, LAST))
    def each(window):
        try:
            return fetch(*window, args.cache)
        except (OSError, ValueError, TypeError, KeyError) as exc:
            return {"start": str(window[0]), "end": str(window[1]), "error": str(exc)}
    with ThreadPoolExecutor(max_workers=4) as pool:
        reports = list(pool.map(each, windows))
    value = {"source": PAGE, "endpoint": ENDPOINT, "dataset": "TaiwanOptionDaily", "data_id": "TXO",
             "first": str(FIRST), "last": str(LAST), "windows": reports,
             "valid_months": sum("days" in month for month in reports),
             "official_dates": sum(len(month.get("days", {})) for month in reports)}
    args.output.write_text(json.dumps(value, sort_keys=True, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print({key: value[key] for key in ("valid_months", "official_dates")})


if __name__ == "__main__":
    main()
