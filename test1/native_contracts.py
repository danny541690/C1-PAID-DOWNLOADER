"""Content-based Investment V1 candidates. No I/O, provider requests or publication.

VERIFIED means only that the named projections satisfy their native contracts.
It says nothing about completeness, point-in-time access, identity through time or
the other columns. The parent verifies source identity and immutable revision.
A row is one-based within a member/table (physical line in CSV), table zero-based.
Keep the provider, object and revision in lineage even for identical content.
"""
from __future__ import annotations

import csv
import calendar
import html
import gzip
import hashlib
import io
import json
import re
import stat
import unicodedata
import zipfile
import zlib
from collections import defaultdict
from datetime import date
from decimal import Decimal
from functools import lru_cache

RULE = "J099_NATIVE_1"
MAX_BODY = 64 * 1024**2
MAX_EXPANDED = 48 * 1024**2
MAX_MEMBERS = 128
MAX_RATIO = 200
MAX_FACTS = 200_000
NUMERIC = re.compile(r"-?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:[.][0-9]+)?")
NOCLOSE = {"--", "---", "----"}
TDCC_TIERS = ("1-999", "1000-5000", "5001-10000", "10001-15000", "15001-20000",
              "20001-30000", "30001-40000", "40001-50000", "50001-100000", "100001-200000",
              "200001-400000", "400001-600000", "600001-800000", "800001-1000000", "1000001以上")


class Invalid(ValueError):
    """A non-sensitive reason valid for the ledger."""


def require(ok, code):
    if not ok:
        raise Invalid(code)


def _parts(body):
    """Never extract. Reject ambiguous archive entries before reading content."""
    require(isinstance(body, bytes) and 0 < len(body) <= MAX_BODY, "BODY_LIMIT")
    limit = min(MAX_EXPANDED, MAX_RATIO * len(body))
    if body.startswith(b"\x1f\x8b"):
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as reader:
            data = reader.read(limit + 1)
        require(0 < len(data) <= limit, "GZIP_LIMIT")
        yield "", data
    elif body.startswith(b"PK"):
        require(body.count(b"PK\x01\x02") <= MAX_MEMBERS, "MEMBER_COUNT")
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            members = z.infolist()
            require(0 < len(members) <= MAX_MEMBERS, "MEMBER_COUNT")
            require(sum(i.file_size for i in members) <= limit, "ARCHIVE_LIMIT")
            names = set()
            for i in members:
                normal = unicodedata.normalize("NFKC", i.orig_filename).casefold()
                require(i.orig_filename == i.filename and normal not in names
                        and not re.search(r"[\\:\x00-\x1f]", normal)
                        and not set(normal.removesuffix("/").split("/")) & {"", ".", ".."}
                        and stat.S_IFMT(i.external_attr >> 16) in (0, stat.S_IFREG, stat.S_IFDIR),
                        "UNSAFE_ARCHIVE_NAME")
                names.add(normal)
                require(not i.flag_bits & 1 and i.compress_type in
                        (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED), "UNSUPPORTED_ARCHIVE")
                if i.is_dir():
                    require(i.file_size == 0, "INVALID_DIRECTORY")
                    continue
                require(0 < i.file_size <= i.compress_size * MAX_RATIO, "MEMBER_LIMIT")
            for i in members:
                if i.is_dir():
                    continue
                with z.open(i) as reader:
                    data = reader.read(i.file_size + 1)
                require(len(data) == i.file_size, "MEMBER_LENGTH")
                yield i.filename, data
    else:
        require(len(body) <= MAX_EXPANDED, "BODY_LIMIT")
        yield "", body


def _object(fields):
    out = {}
    for name, value in fields:
        name = name.lstrip("\ufeff").strip()
        require(name and name not in out, "DUPLICATE_JSON_FIELD")
        out[name] = value
    return out


def _bad_number(_):
    raise Invalid("NONFINITE_NUMBER")


def _json(text):
    return json.loads(text, object_pairs_hook=_object, parse_float=Decimal,
                      parse_constant=_bad_number)


@lru_cache(maxsize=1024)
def _day(text):
    if re.fullmatch(r"[0-9]{8}", text):
        y, m, d = int(text[:4]), int(text[4:6]), int(text[6:])
    else:
        fields = re.fullmatch(r"([0-9]{2,4})([-/])([0-9]{1,2})\2([0-9]{1,2})", text)
        require(fields, "DATE_FORMAT")
        y, m, d = map(int, fields.group(1, 3, 4))
        if len(fields[1]) < 4:
            y += 1911
    require(y > 1911, "YEAR_RANGE")
    return date(y, m, d).strftime("%Y%m%d")


def _code(v):
    require(isinstance(v, str) and re.fullmatch(r"[A-Z0-9]{2,12}", v.strip()), "CODE")
    return v.strip()


def _number(v, *, integer=False, signed=False):
    text = str(v).strip()
    require(len(text) <= 32 and NUMERIC.fullmatch(text), "INVALID_NUMERIC")
    n = Decimal(text.replace(",", ""))
    require(signed or n >= 0, "NEGATIVE_VALUE")
    require(not integer or n == n.to_integral_value(), "NONINTEGRAL_COUNT")
    return n


def _count(v, *, signed=False):
    return int(_number(v, integer=True, signed=signed))


def _validated_parts(body, provider):
    parts = dict(_parts(body))
    metadata = {"manifest.json", "capture_receipts.json"} & parts.keys()
    require(len(metadata) <= 1, "CONFLICTING_MANIFESTS")
    if not metadata:
        require(len(parts) == 1, "MEMBER_BINDING_REQUIRED")
        return parts, {}
    metadata_name = metadata.pop()
    manifest = _json(parts.pop(metadata_name).decode("utf-8-sig"))
    entries = manifest["units"] if metadata_name == "manifest.json" else manifest
    require(isinstance(entries, list) and entries and len(entries) == len(parts), "MANIFEST_COUNT")
    dates = {}
    for entry in entries:
        name = entry["file"]
        require(entry["source"] == provider and name in parts and name not in dates, "MEMBER_BINDING")
        require(entry["bytes"] == len(parts[name])
                and hashlib.sha256(parts[name]).hexdigest() == entry["sha256"], "MEMBER_HASH")
        declared = entry.get("content_dates")
        if declared is not None:
            require(isinstance(declared, list) and len(declared) == 1, "MEMBER_DATES")
            dates[name] = _day(declared[0])
        elif provider in ("TWSE", "TPEx"):
            dates[name] = _day(entry["period"])
        else:
            dates[name] = None
    return parts, dates


class Candidates:
    def __init__(self, item):
        self.provider = item["provider"]
        self.hint = item.get("dataset_hint")
        self.market_rule = item.get("market_rule")
        self.source_name = item.get("name", "")
        self.expected_day = _day(str(item["expected_day"])) if item.get("expected_day") else None
        self.expected_prefix = ""
        path = item.get("path")
        if path:
            require(isinstance(path, list) and len(path) >= 3 and path[1] == self.provider,
                    "PROVIDER_PATH")
            if re.fullmatch(r"[0-9]{4}", path[0]):
                self.expected_prefix = path[0]
                if re.fullmatch(r"[0-9]{4}-[0-9]{2}", path[2]):
                    require(path[2][:4] == path[0], "MONTH_PATH")
                    self.expected_prefix = path[2].replace("-", "")
        self.expected_symbol = None
        self.vendor_range = None
        name = item.get("name", "")
        if self.provider == "TDCC":
            token = re.match(r"distribution_([0-9]{8})_([0-9A-Z]{2,12})_", name)
            if token:
                require(not self.expected_day or self.expected_day == token[1], "REQUESTED_DAY_DRIFT")
                self.expected_day, self.expected_symbol = _day(token[1]), token[2]
        if self.provider.startswith("FinMind_"):
            token = re.match(r"[^_]+__([A-Za-z0-9_]+?)__([0-9-]{10})__([0-9-]{10})__", name)
            if token:
                self.vendor_range = (_day(token[2]), _day(token[3]))
                if token[1] != "MARKET_DAY":
                    self.expected_symbol = token[1]
        self.rows = 0
        self.silver = []
        self.seen = set()
        self.missing_close = 0
        self.notes = set()
        self.unmapped = set()
        self.members = 0
        self.unconverted = []
        self.inferred_days = {}

    def emit(self, key, day, value, unit, metric, row, table=0):
        require(not self.expected_day or self.expected_day == day, "REQUESTED_DAY_DRIFT")
        require(day.startswith(self.expected_prefix), "OBSERVED_PERIOD_OUTSIDE_FOLDER")
        if self.expected_symbol:
            require(key.split(":")[1] == self.expected_symbol, "REQUESTED_SYMBOL_DRIFT")
        fact = (key, day, metric)
        require(fact not in self.seen, "DUPLICATE_NATIVE_KEY")
        require(len(self.seen) < MAX_FACTS, "FACT_LIMIT")
        self.seen.add(fact)
        self.silver.append(dict(key=key, day=day, value=str(value), metric=metric,
                                unit=unit, row=row, table=table, member=self.member))

    def market(self, obj):
        require(str(obj.get("stat")).upper() == "OK", "MARKET_STATUS")
        tables = obj.get("tables", [obj])
        require(isinstance(tables, list) and tables, "MARKET_TABLES")
        day = _day(str(obj["date"]))
        self.inferred_days[self.member] = day
        if isinstance(obj.get("params"), dict) and obj["params"].get("date"):
            require(_day(str(obj["params"]["date"])) == day, "REQUEST_DATE")
        if self.market_rule is not None:
            # Only new, explicitly versioned partitions use these projections.
            # Old receipts must remain reproducible under their original rules.
            if __package__:
                from .market21 import project
            else:
                from market21 import project
            return project(self, obj, tables, day)
        tse = self.provider == "TWSE"
        market, symbol, close = ("TSE", "證券代號", "收盤價") if tse else ("OTC", "代號", "收盤")
        matches = []
        for index, table in enumerate(tables):
            if not table.get("data"):
                continue
            columns = [name.strip() for name in table.get("fields", [])]
            title = table.get("title", "")
            if "每日收盤行情" in title or (not tse and title == "上櫃股票行情"):
                kind = "PRICE"
                required = (symbol, close, "成交股數")
            elif not tse and title == "三大法人買賣明細資訊":
                kind = "FLOW"
                required = (symbol, "三大法人買賣超股數合計")
            elif tse and "三大法人買賣超日報" in title:
                kind = "FLOW"
                required = (symbol, "三大法人買賣超股數")
            elif tse and "投資持股統計" in title:
                kind = "FOREIGN"
                required = (symbol, "全體外資及陸資持有股數" if "陸資" in title else "全體外資持有股數")
            elif not tse and title == "個股市值排行":
                kind = "CAP"
                required = ("股票代號", "市值(佰萬元)")
            elif not tse and title == "上櫃股票融資融券餘額":
                kind = "MARGIN"
                required = (symbol, "資餘額", "券餘額", "前資餘額(張)", "前券餘額(張)")
            else:
                self.notes.add("NON_TARGET_TABLES_UNCONVERTED")
                continue
            require(all(columns.count(c) == 1 for c in required), "MARKET_FIELDS")
            matches.append((kind, index, table, columns, required))
        if not matches:
            self.unmapped.add("MARKET_CONTRACT_REQUIRED")
            return
        require(len(matches) == 1, "AMBIGUOUS_MARKET_TABLE")
        kind, index, table, columns, required = matches[0]
        if "date" in table:
            require(day == _day(str(table["date"])), "TABLE_DATE")
        for attr in ("title", "subtitle"):
            for y, m, d in re.findall(r"([0-9]{2,4})年([0-9]{1,2})月([0-9]{1,2})日", table.get(attr, "")):
                require(day == _day(f"{y}/{m}/{d}"), "TITLE_DATE")
        data = table["data"]
        require(isinstance(data, list) and data, "EMPTY_TABLE")
        if "totalCount" in table:
            require(len(data) == _count(table["totalCount"]), "ROW_COUNT")
        positions = [columns.index(c) for c in required]
        ohl = ("開盤價", "最高價", "最低價") if tse else ("開盤", "最高", "最低")
        if kind == "PRICE":
            require(all(columns.count(c) == 1 for c in ohl) or
                    all(c not in columns for c in ohl), "OHLC_FIELDS")
        for row, values in enumerate(data, 1):
            require(isinstance(values, list) and len(values) == len(columns), "ROW_WIDTH")
            self.rows += 1
            key = market + ":" + _code(values[positions[0]])
            raw = values[positions[1]]
            if kind == "FLOW":
                self.emit(key, day, _count(raw, signed=True), "SHARE", "INSTITUTION_NET", row, index)
            elif kind == "FOREIGN":
                metric = "FOREIGN_PLUS_CN_HOLDING" if "陸資" in required[1] else "FOREIGN_HOLDING"
                self.emit(key, day, _count(raw), "SHARE", metric, row, index)
            elif kind == "CAP":
                self.emit(key, day, _count(raw) * 1_000_000, "TWD", "MARKET_CAP", row, index)
            elif kind == "MARGIN":
                self.emit(key, day, _count(raw), "LOT", "MARGIN_BALANCE", row, index)
                self.emit(key, day, _count(values[positions[2]]), "LOT", "SHORT_BALANCE", row, index)
            else:
                self.emit(key, day, _count(values[positions[2]]), "SHARE", "VOLUME", row, index)
                prices = [str(values[columns.index(c)]).strip() for c in ohl if c in columns]
                if str(raw).strip() in NOCLOSE:
                    require(all(p in NOCLOSE for p in prices), "MIXED_OHLC_MISSING")
                    self.missing_close += 1
                    continue
                value = _number(raw)
                require(value > 0, "CLOSE_RANGE")
                if prices:
                    opening, high, low = map(_number, prices)
                    require(0 < low <= opening <= high and low <= value <= high, "OHLC_RANGE")
                    for metric, price in zip(("OPEN", "HIGH", "LOW"), (opening, high, low)):
                        self.emit(key, day, format(price, "f"), "NATIVE_PER_SHARE", metric, row, index)
                self.emit(key, day, format(value, "f"), "NATIVE_PER_SHARE", "CLOSE", row, index)

    def tdcc(self, rows):
        require(isinstance(rows, list) and rows, "TDCC_TABLE")
        groups = defaultdict(set)
        days = set()
        for row, item in enumerate(rows, 1):
            self.rows += 1
            day = _day(str(item["資料日期"]))
            days.add(day)
            symbol = _code(item["證券代號"])
            level = _count(item["持股分級"])
            require(1 <= level <= 17 and level not in groups[symbol], "TDCC_LEVEL")
            groups[symbol].add(level)
            _count(item["人數"], signed=level == 16)
            shares = _count(item["股數"], signed=level == 16)
            # Never count adjustment or total as a holding bucket.
            if level <= 15:
                self.emit(f"TDCC:{symbol}:{level}", day, shares, "SHARE", "TDCC_HOLDING", row)
        require(len(days) == 1 and all(len(g) == 17 for g in groups.values()), "TDCC_INCOMPLETE")
        self.inferred_days[self.member] = next(iter(days))
        self.notes.add("TDCC_LEVEL16_AND_TOTAL_NOT_AGGREGATED")

    def tdcc_html(self, text):
        # A result page includes a dropdown of other dates. Read only the
        # printed observation label. HTML row 16 is total, not JSON level 16.
        require(len(text) <= 2_000_000, "TDCC_PAGE_LIMIT")
        ids = re.findall(r"證券代號：\s*([0-9A-Z]{2,12})\s*<", text)
        dates = re.findall(r"資料日期：\s*([0-9]{2,3})年([0-9]{1,2})月([0-9]{1,2})日", text)
        require(len(ids) == len(dates) == 1, "TDCC_HEADER")
        day = _day("/".join(dates[0]))
        tables = [(idx, t) for idx, t in enumerate(re.findall(r"<table\b[^>]*>(.*?)</table>", text, re.S | re.I))
                  if "持股/單位數分級" in t]
        require(len(tables) == 1, "TDCC_TABLE_COUNT")
        index, table = tables[0]
        head = [x.strip() for x in re.findall(r"<th\b[^>]*>([^<]+)</th>", table, re.I)]
        require(head[:4] == ["序", "持股/單位數分級", "人數", "股數/單位數"] and len(head) == 5,
                "TDCC_HEADER")
        rows = re.findall(r"<tr\b[^>]*>(.*?)</tr>", table, re.S | re.I)
        require(len(rows) == 17 and "<th" in rows[0], "TDCC_LEVELS")
        people = shares = 0
        for level, row in enumerate(rows[1:], 1):
            cells = [x.strip() for x in re.findall(r"<td\b[^>]*>([^<]*)</td>", row, re.I)]
            require(len(cells) == 5 and cells[0] == str(level), "TDCC_ROW")
            count, volume = _count(cells[2]), _count(cells[3])
            self.rows += 1
            if level == 16:
                require("".join(cells[1].split()) == "合計" and (count, volume) == (people, shares),
                        "TDCC_HTML_TOTAL")
                continue
            require(cells[1].replace(",", "") == TDCC_TIERS[level - 1], "TDCC_BUCKET_DRIFT")
            people += count
            shares += volume
            self.emit(f"TDCC:{ids[0]}:{level}", day, volume, "SHARE_OR_UNIT", "TDCC_HOLDING", level, index)

    def vendor(self, obj):
        require(obj["status"] == 200 and obj.get("msg") == "success", "VENDOR_STATUS")
        data = obj["data"]
        require(isinstance(data, list) and data and all(isinstance(v, dict) for v in data),
                "VENDOR_TABLE")
        self.rows += len(data)
        # Retain the vendor namespace. A column set cannot prove price
        # adjustment, currency, exchange, or an official missing observation.
        prices = {"open", "max", "min", "close", "Trading_Volume"}
        limits = {"reference_price", "limit_up", "limit_down"}
        # Preserve native measures where currency, scale, exchange or shares/lot
        # are unproven. Do not turn a vendor projection into an official fact.
        vendor_fields = {
            "TaiwanStockMarketValue": (("market_value","NATIVE_AMOUNT"),),
            "TaiwanStockPER": (("PER","NATIVE_MULTIPLE"),("PBR","NATIVE_MULTIPLE"),
                               ("dividend_yield","NATIVE_YIELD")),
            "TaiwanStockShareholding": (("ForeignInvestmentShares","SHARE"),
                                        ("NumberOfSharesIssued","SHARE")),
            "TaiwanStockDayTrading": (("Volume","NATIVE_VOLUME"),("BuyAmount","NATIVE_AMOUNT"),
                                      ("SellAmount","NATIVE_AMOUNT")),
            "TaiwanStockMarginPurchaseShortSale": (("MarginPurchaseTodayBalance","NATIVE_BALANCE"),
                                                    ("ShortSaleTodayBalance","NATIVE_BALANCE")),
        }
        if prices <= data[0].keys() and self.hint == "TaiwanStockPrice":
            category = "PRICE"
            self.notes.add("FINMIND_PRICE_ADJUSTMENT_UNPROVEN")
        elif (self.hint == "TaiwanStockPriceAdj" and prices <= data[0].keys()
              and self.source_name.startswith(("TaiwanStockPriceAdj__", "TaiwanStockPriceAdj-"))):
            category = "ADJ"
            self.notes.add("VENDOR_ADJUSTED_LABEL_NOT_PIT_OR_OFFICIAL")
        elif self.hint in vendor_fields:
            category = "VENDOR_NATIVE"
            self.notes.add("VENDOR_NATIVE_SCALE_NOT_CROSS_SOURCE_NORMALIZED")
        elif limits <= data[0].keys() and self.hint == "TaiwanStockPriceLimit":
            category = "LIMIT"
        else:
            self.unmapped.add("VENDOR_SEMANTICS_UNPROVEN")
            return
        self.notes.add("VENDOR_ONLY_NO_OFFICIAL_SUBSTITUTION")
        seen = set()
        for n, row in enumerate(data, 1):
            day, symbol = _day(row["date"]), row["stock_id"]
            require(isinstance(symbol, str) and re.fullmatch("[A-Za-z0-9_]{2,80}", symbol), "VENDOR_SYMBOL")
            if self.vendor_range:
                require(self.vendor_range[0] <= day <= self.vendor_range[1], "VENDOR_PERIOD")
            if self.expected_symbol:
                require(self.expected_symbol == symbol, "REQUESTED_SYMBOL_DRIFT")
            key = "FM:" + symbol
            require((key, day) not in seen, "DUPLICATE_VENDOR_KEY")
            seen.add((key, day))
            if category == "VENDOR_NATIVE":
                for field, unit in vendor_fields[self.hint]:
                    amount = _number(row[field], integer=unit in ("NATIVE_VOLUME","SHARE","NATIVE_BALANCE"))
                    self.emit(key, day, format(amount,"f"), unit, "FM_" + field, n)
                continue
            if category == "LIMIT":
                ref, up, down = [_number(row[k]) for k in ("reference_price", "limit_up", "limit_down")]
                if not up and not down:
                    self.notes.add("ZERO_LIMITS_OMITTED")
                    continue
                require(0 < down <= ref <= up, "VENDOR_LIMITS")
                fields = (("REFERENCE", ref), ("LIMIT_UP", up), ("LIMIT_DOWN", down))
            else:
                op, high, low, close = [_number(row[k]) for k in ("open", "max", "min", "close")]
                volume = _count(row["Trading_Volume"])
                prefix = "FM_ADJ_" if category == "ADJ" else "FM_"
                self.emit(key, day, volume, "NATIVE_VOLUME", prefix + "VOLUME", n)
                if not any((op, high, low, close)):
                    self.missing_close += 1
                    continue
                if not (0 < low <= op <= high and low <= close <= high):
                    # Do not publish suspect prices. Retain the independent
                    # volume and the exact native row address for repair.
                    self.notes.add(f"VENDOR_OHLC_HELD_ROW_{n}")
                    continue
                fields = (("OPEN", op), ("HIGH", high), ("LOW", low), ("CLOSE", close))
            for label, value in fields:
                label_prefix = "FM_ADJ_" if category == "ADJ" else "FM_"
                self.emit(key, day, format(value, "f"), "NATIVE", label_prefix + label, n)

    def futures(self, text):
        stream = csv.reader(io.StringIO(text, newline=""), strict=True)
        header = [x.strip() for x in next(stream)]
        option = ("交易日期,契約,到期月份(週別),履約價,買賣權,開盤價,最高價,最低價,收盤價,成交量,"
                  "結算價,未沖銷契約數,最後最佳買價,最後最佳賣價,歷史最高價,歷史最低價,"
                  "是否因訊息面暫停交易,交易時段,漲跌價,漲跌%,契約到期日").split(",")
        if header in (option, option + [""]):
            require(self.hint != "fut", "TAIFEX_KIND_MISMATCH")
            self.notes.add("OPTIONS_VOLUME_ONLY")
            if header != option:
                self.notes.add("OPTION_TRAILING_HEADER_CELL")
            for values in stream:
                if not any(values):
                    continue
                require(len(values) == len(option), "OPTION_WIDTH")
                day = _day(values[0].strip())
                contract, expiry, strike, side = (v.strip() for v in values[1:5])
                session, maturity = values[17].strip(), _day(values[20].strip())
                require(re.fullmatch(r"[A-Z0-9]+", contract)
                        and re.fullmatch(r"[0-9]{4}(?:0[1-9]|1[0-2])(?:[WF][1-5])?", expiry)
                        and maturity[:6] == expiry[:6] and maturity >= day
                        and side in ("買權","賣權") and session in ("一般","盤後"), "OPTION_IDENTITY")
                price = _number(strike)
                require(price > 0, "OPTION_STRIKE")
                normalized = format(price,"f")
                if "." in normalized:
                    normalized = normalized.rstrip("0").rstrip(".")
                key = f"TAIFEX:OPT:{contract}:{expiry}:{normalized}:{side}:{session}"
                self.rows += 1
                self.emit(key, day, _count(values[9]), "CONTRACT", "OPTIONS_VOLUME", stream.line_num)
            return
        if header == ["日期", "賣權成交量", "買權成交量", "買賣權成交量比率%",
                      "賣權未平倉量", "買權未平倉量", "買賣權未平倉量比率%"]:
            for values in stream:
                if not any(values):
                    continue
                if len(values) == 8 and not values[-1].strip():
                    values.pop()
                require(len(values) == 7, "PC_WIDTH")
                day = _day(values[0])
                self.rows += 1
                for start, label in ((1, "VOLUME"), (4, "OI")):
                    put, call = _count(values[start]), _count(values[start + 1])
                    ratio = _number(values[start + 2])
                    require(call > 0 and abs(ratio * call - put * 100) <= Decimal("0.01") * call,
                            "PC_RATIO_MISMATCH")
                    self.emit("TAIFEX:PC", day, format(ratio, "f"), "PERCENT", "PC_" + label, stream.line_num)
            return
        if header[:3] == ["日期", "美元／新台幣", "人民幣／新台幣"]:
            for values in stream:
                if not any(values):
                    continue
                require(len(values) == len(header), "FX_WIDTH")
                day = _day(values[0])
                rate = _number(values[1])
                require(rate > 0, "FX_RANGE")
                self.rows += 1
                self.emit("TAIFEX:USD_TWD", day, format(rate, "f"), "TWD_PER_USD", "FX", stream.line_num)
            return
        required = ("交易日期", "契約", "到期月份(週別)", "交易時段", "成交量")
        if "履約價" in header or not all(c in header for c in required):
            self.unmapped.add("DERIVATIVE_CONTRACT_REQUIRED")
            return
        require(len(header) == len(set(header)) and len(header) == 19, "FUTURES_SCHEMA")
        idx = [header.index(c) for c in required]
        for values in stream:
            if not any(values):
                continue
            if len(values) == len(header) + 1 and not values[-1].strip():
                values.pop()
            require(len(values) == len(header), "FUTURES_WIDTH")
            stamp, contract, expiry, session, volume = [values[i].strip() for i in idx]
            require(re.fullmatch(r"[A-Z0-9]+", contract) and session in ("一般", "盤後")
                    and re.fullmatch(r"[0-9]{4}(?:0[1-9]|1[0-2])(?:[A-Z][0-9])?"
                                     r"(?:/[0-9]{4}(?:0[1-9]|1[0-2])(?:[A-Z][0-9])?)?", expiry),
                    "FUTURES_IDENTITY")
            self.rows += 1
            key = f"TAIFEX:{contract}:{expiry}:{session}"
            self.emit(key, _day(stamp), _count(volume), "CONTRACT", "FUTURES_VOLUME", stream.line_num)

    def mops_monthly(self, text, receipt):
        # A calendar month-end is a period identifier only. The displayed
        # print date is not the date on which the figures were first available.
        def clean(raw):
            return re.sub(r"\s", "", html.unescape(re.sub("<[^>]*>", " ", raw)))
        plain = clean(text)
        month = receipt["observation_month"]
        year, num = map(int, month.split("-"))
        title = re.match(rf"(上市|上櫃)公司{year-1911}年0?{num}月份\(累計與當月\)營業收入統計表", plain)
        require(title and text.strip().lower().endswith("</html>")
                and receipt["printed_date"][:7] > month, "MOPS_TITLE_OR_ISSUE")
        board = {"上市":"sii","上櫃":"otc"}[title[1]]
        require(self.hint in (board, "archive_pending", "unclassified", None), "MOPS_MARKET")
        totals = re.findall(r"全部(國內|國外)(上市|上櫃)公司合計", plain)
        require(len(totals) == 1 and totals[0][1] == title[1], "MOPS_PARTITION_UNPROVEN")
        partition = totals[0][0]
        required = ("公司代號公司名稱當月營收上月營收去年當月營收上月比較增減(%)"
                    "去年同月增減(%)當月累計營收去年累計營收前期比較增減(%)")
        require(required in plain, "MOPS_HEADERS")
        end = date(year,num,calendar.monthrange(year,num)[1]).strftime("%Y%m%d")
        data = []
        grand = None
        for position, row in enumerate(re.findall(r"<tr\b[^>]*>(.*?)</tr>",text,re.S|re.I),1):
            cells = [clean(v) for v in re.findall(r"<td\b[^>]*>(.*?)</td>",row,re.S|re.I)]
            if "全部"+partition+title[1]+"公司合計" in clean(row):
                require(grand is None and len(cells) in (8,9), "MOPS_GRAND_TOTAL")
                grand = [_count(cells[i],signed=True) for i in (0,1,2,5,6)]
                continue
            if not cells or "<th" in row.lower():
                continue
            require(len(cells) == 11 and re.fullmatch("[0-9]{4,6}",cells[0])
                    and cells[1] and grand is None, "MOPS_ISSUER")
            values = [_count(cells[i],signed=True) for i in (2,3,4,7,8)]
            data.append((position,cells[0],values))
        require(data and grand == [sum(row[2][i] for row in data) for i in range(5)],
                "MOPS_AMOUNT_RECONCILIATION")
        self.notes.update(("MOPS_MONTH_END_NOT_PUBLICATION", "MOPS_PRINTED_"+receipt["printed_date"],
                           "MOPS_PARTITION_"+partition))
        for position, symbol, values in data:
            self.rows += 1
            key = f"MOPS:{board}:{partition}:{symbol}"
            for value, metric in ((values[0],"MONTH_REVENUE"),(values[3],"YTD_REVENUE")):
                self.emit(key,end,value,"TWD_1000",metric,position)

    def read(self, data):
        require(not data.startswith((b"PK", b"\x1f\x8b")), "NESTED_ARCHIVE")
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("cp950")
        require(text.strip() and "\x00" not in text, "NON_TEXT_CONTENT")
        is_json = text.lstrip().startswith(("[", "{"))
        if self.provider == "TAIFEX" and not is_json:
            self.futures(text)
        elif self.provider in ("TWSE", "TPEx") and is_json:
            self.market(_json(text))
        elif self.provider == "TDCC" and is_json:
            self.tdcc(_json(text))
        elif self.provider == "TDCC" and text.lstrip().startswith("<"):
            self.tdcc_html(text)
        elif self.provider == "TDCC" and text.startswith("資料日期,證券代號,"):
            reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
            require(len(reader.fieldnames) == len(set(reader.fieldnames)), "CSV_HEADER")
            self.tdcc(list(reader))
        elif self.provider in ("FinMind_Backer", "FinMind_Free") and is_json:
            self.vendor(_json(text))
        elif self.provider in ("MOPS", "NDC"):
            if __package__:
                from .jarvis import profiles
            else:
                from jarvis import profiles
            if self.provider == "MOPS":
                if "營業收入統計表" in text:
                    self.mops_monthly(text, profiles.mops(data))
                else:
                    self.unmapped.add("MOPS_PARTITION_UNPROVEN")
            else:
                self.rows += profiles.ndc(data)["cells"]
                self.unmapped.add("NDC_UNIT_OR_PUBLICATION_UNPROVEN")
        else:
            raise Invalid("SOURCE_CONTRACT_REQUIRED")


def inspect_native(item: dict, body: bytes) -> dict:
    """Return bounded observations only. A verified slice never releases a partition."""
    result = dict(rule=RULE, status="QUARANTINE", raw_rows=0, silver=[],
                  pit_ready=False, financial_acceptance=False)
    try:
        c = Candidates(item)
        if c.provider == "XQ_Manual":
            return dict(result, reason="XQ_PAIR_OR_WORKBOOK_REQUIRED")
        parts, days = _validated_parts(body, c.provider)
        for name, payload in parts.items():
            c.member = name
            c.members += 1
            before = len(c.silver)
            c.read(payload)
            if c.inferred_days.get(name) and days.get(name):
                require(days[name] == c.inferred_days[name], "MEMBER_DATE")
            if name and len(c.silver) == before:
                c.unconverted.append(name)
        require(c.members > 0, "EMPTY_ARCHIVE")
        if c.unconverted:
            c.notes.add(f"UNCONVERTED_MEMBERS_{len(c.unconverted)}")
        if c.missing_close:
            c.notes.add(f"MISSING_CLOSE_{c.missing_close}")
        result.update(raw_rows=c.rows, members=c.members, missing_close=c.missing_close,
                      notes=sorted(c.notes))
        result["unconverted_members"] = c.unconverted
        if c.unmapped and not c.silver:
            result.update(status="STRUCTURE_ONLY", reason=",".join(sorted(c.unmapped)))
        else:
            # The leaf projections are candidates only. A manifest assures
            # identity of siblings, never their financial coverage.
            require(c.silver, "NO_FACTS")
            result["notes"] = sorted(c.notes | c.unmapped)
            result.update(status="VERIFIED", reason="PROJECTED_FIELDS_ONLY", silver=c.silver)
    except Invalid as exc:
        result.update(reason=str(exc))
    except (ValueError, TypeError, KeyError, IndexError, StopIteration, OverflowError,
            AttributeError, csv.Error, EOFError, OSError, zipfile.BadZipFile, zlib.error,
            RecursionError, RuntimeError, NotImplementedError):
        result.update(reason="CONTENT_OR_CONTAINER_INVALID")
    return result
