"""Read-only format profiles for the six named Bronze sample files.

This helper does not certify the source, download missing data, compute Gold
or assign publication dates. A REVIEW result is evidence to investigate.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
import hashlib
from html.parser import HTMLParser
import io
import json
from pathlib import Path
import re
import sys


def _text(blob):
    try:
        return blob.decode("utf-8-sig")
    except UnicodeDecodeError:
        return blob.decode("cp950")


@lru_cache(maxsize=512)
def _day(s, fmt):
    return datetime.strptime(s, fmt).date().isoformat()


def taifex(blob):
    records = csv.reader(io.StringIO(_text(blob), newline=""), strict=True)
    header = [x.strip() for x in next(records)]
    keys = [header.index(x) for x in ("交易日期", "契約", "到期月份(週別)", "交易時段")]
    if len(header) != 19 or len(set(header)) != len(header):
        raise ValueError("HEADER")
    fixed = malformed = 0
    counts, sessions = Counter(), Counter()
    for row in records:
        if not any(row):
            continue
        if len(row) == len(header) + 1 and not row[-1].strip():
            row = row[:-1]
            fixed += 1
        if len(row) != len(header) or not all(row[k].strip() for k in keys):
            malformed += 1
            continue
        stamp, contract, expiry, session = (row[k].strip() for k in keys)
        counts[_day(stamp, "%Y/%m/%d"), contract, expiry, session] += 1
        sessions[session] += 1
    duplicates = sum(counts.values()) - len(counts)
    return dict(header_columns=len(header), valid_width_rows=sum(counts.values()),
                trailing_empty_trimmed=fixed, rejected=malformed, duplicate_keys=duplicates,
                dates=sorted({k[0] for k in counts}), sessions=dict(sessions),
                review=bool(malformed or duplicates or not counts))


def tdcc(blob):
    groups = defaultdict(dict)
    bom = duplicates = 0
    for raw in json.loads(blob):
        row = {k.strip().lstrip("\ufeff"): str(v).strip() for k, v in raw.items()}
        if len(row) != len(raw):
            raise ValueError("COLLIDING_HEADERS")
        bom += int("\ufeff資料日期" in raw)
        code = row["證券代號"]
        if not code:
            raise ValueError("EMPTY_CODE")
        key = _day(row["資料日期"], "%Y%m%d"), code
        level = int(row["持股分級"])
        if level in groups[key]:
            duplicates += 1
            groups[key][level] = None
        else:
            groups[key][level] = tuple(int(row[field].replace(",", "")) for field in ("人數", "股數"))

    # Compare hypotheses only. Signed corrections and historical contracts
    # cannot be decided from this file alone. Never overwrite the source.
    incomplete = nonzero = naive = alternate = 0
    for g in groups.values():
        if set(g) != set(range(1, 18)) or None in g.values():
            incomplete += 1
            continue
        nonzero += int(g[16] != (0, 0))
        people, shares = (sum(g[i][j] for i in range(1, 16)) for j in (0, 1))
        naive += int((people + g[16][0], shares + g[16][1]) != g[17])
        alternate += int((people, shares - g[16][1]) != g[17])
    return dict(dates=sorted({k[0] for k in groups}), code_dates=len(groups), bom_rows=bom,
                rows=sum(map(len, groups.values())) + duplicates, duplicate_keys=duplicates,
                not_complete_17=incomplete, level16_nonzero=nonzero,
                additive_mismatches=naive, observed_people_1_15_shares_1_15_minus16_mismatches=alternate,
                level16_semantics="UNVERIFIED", review=True)


class _Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.result = []
        self.skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("style", "script"):
            self.skip += 1

    def handle_endtag(self, tag):
        if tag in ("style", "script"):
            self.skip = max(0, self.skip - 1)

    def handle_data(self, data):
        if not self.skip:
            self.result.append(data)


def mops(blob):
    parser = _Text()
    parser.feed(_text(blob))
    parser.close()
    doc = re.sub(r"\s+", "", "".join(parser.result))
    periods = set(re.findall(r"(\d{2,3})年(\d{1,2})月份.{0,24}?營業收入統計表", doc))
    printed = set(re.findall(r"出表日期[：:](\d{2,3})/(\d{1,2})/(\d{1,2})", doc))
    units = set(re.findall(r"單位[：:]([億千百萬]*元)", doc))
    if len(periods) != 1 or len(printed) != 1 or units != {"千元"}:
        raise ValueError("MOPS_METADATA")
    year, month = map(int, next(iter(periods)))
    y, m, d = map(int, next(iter(printed)))
    return dict(observation_month=date(year + 1911, month, 1).isoformat()[:7],
                printed_date=date(y + 1911, m, d).isoformat(), unit="千元", to_ntd_factor=1000,
                first_publication=None, pit_ready=False, review=True)


def ndc(blob):
    doc = json.loads(blob)
    flags = {k: doc[k] for k in ("coverage_certified", "numeric_verified", "pit_verified")}
    if not all(type(v) is bool for v in flags.values()):
        raise ValueError("NDC_FLAGS")
    month = _day(doc["month"], "%Y-%m")[:7]
    states = Counter(c["status"] for t in doc["tables"] for c in t["cells"])
    return dict(month=month, flags=flags, cells=sum(states.values()), status_counts=dict(states),
                review=not all(flags.values()) or not states or set(states) != {"VALUE_PRESENT"})


def backer(blob):
    doc = json.loads(blob)
    if doc["status"] != 200 or doc["msg"] != "success":
        raise ValueError("BACKER_STATUS")
    keys = Counter()
    invalid_numeric = 0
    for row in doc["data"]:
        code = row["stock_id"]
        if not isinstance(code, str) or not code.strip():
            raise ValueError("BACKER_CODE")
        keys[_day(row["date"], "%Y-%m-%d"), code.strip()] += 1
        volume, close = Decimal(str(row["Trading_Volume"])), Decimal(str(row["close"]))
        if not volume.is_finite() or not close.is_finite() or volume < 0 or close < 0 or volume % 1:
            invalid_numeric += 1
    duplicates = sum(keys.values()) - len(keys)
    return dict(rows=sum(keys.values()), date_code_keys=len(keys), duplicate_keys=duplicates,
                dates=sorted({k[0] for k in keys}), invalid_numeric=invalid_numeric,
                review=bool(invalid_numeric or duplicates or not keys))


def workbook(blob):
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(blob), read_only=True, data_only=True, keep_links=False)
    try:
        rows = iter(wb["總覽"].values)
        for r in rows:
            if len(r) > 6 and (r[1], r[6]) == ("代號", "筆數"):
                break
        else:
            raise ValueError("OVERVIEW_HEADER")
        counts = {}
        for row in rows:
            if len(row) < 2 or not re.fullmatch(r"[A-Z][0-9]{2}", str(row[1])):
                continue
            if row[1] in counts or len(row) < 7 or type(row[6]) is not int or row[6] < 0:
                raise ValueError("OVERVIEW_KEY_OR_COUNT")
            counts[row[1]] = row[6]
        return dict(scope="OVERVIEW_ONLY", worksheets=len(wb.sheetnames), categories=len(counts),
                    zero=sorted(k for k, v in counts.items() if v == 0),
                    one_or_two={k: v for k, v in counts.items() if 0 < v <= 2},
                    declared_counts=counts, review=True)
    finally:
        wb.close()


SAMPLES = {"fut22.csv": taifex, "tdcc18.json": tdcc, "mops11.html": mops,
           "ndc08.json": ndc, "backer22.json": backer, "other.xlsx": workbook}


def inspect_folder(folder):
    results = {}
    for name, parse in SAMPLES.items():
        item = results[name] = {"source": parse.__name__}
        try:
            blob = (Path(folder) / name).read_bytes()
            item["sha256"] = hashlib.sha256(blob).hexdigest()
            metrics = parse(blob)
            item.update(status="REVIEW" if metrics.pop("review") else "PROFILE_ONLY", metrics=metrics)
        except Exception as error:
            # An unsupported format or missing dependency blocks only this source.
            item.update(status="HOLD", reason=type(error).__name__,
                        detail=str(error) if isinstance(error, ValueError) and str(error).isidentifier() else "CHECK_SOURCE_OR_DEPENDENCY")
    return {"scope": "FORMAT_PROFILE_ONLY", "production_release": False, "files": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", required=True, type=Path)
    args = parser.parse_args()
    report = inspect_folder(args.folder)
    sys.stdout.buffer.write((json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8"))
    return 2 if any(r["status"] == "HOLD" for r in report["files"].values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
