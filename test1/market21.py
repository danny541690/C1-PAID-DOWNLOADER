"""Bound V2.1 daily market projections. Never authorize PIT, research or publication.

Use ordered field names and native groups because labels like 當日餘額 repeat.
Each fact retains its physical table/row. Summary rows check detail but never
become securities. Unavailable financial ratios stay absent, never zero.
"""
import re

if __package__:
    from .native_contracts import _code, _count, _day, _number, require
else:
    from native_contracts import _code, _count, _day, _number, require

RULE = "J099_MARKET_21"
_FIELDS = {
    ("TWSE", "margin"): "代號 名稱 買進 賣出 現金償還 前日餘額 今日餘額 次一營業日限額 買進 賣出 現券償還 前日餘額 今日餘額 次一營業日限額 資券互抵 註記",
    ("TWSE", "lending"): "代號 名稱 前日餘額 賣出 買進 現券 今日餘額 次一營業日限額 前日餘額 當日賣出 當日還券 當日調整 當日餘額 次一營業日可限額 備註",
    ("TWSE", "valuation"): "證券代號 證券名稱 收盤價 殖利率(%) 股利年度 本益比 股價淨值比 財報年/季",
    ("TPEx", "margin"): "代號 名稱 前資餘額(張) 資買 資賣 現償 資餘額 資屬證金 資使用率(%) 資限額 前券餘額(張) 券賣 券買 券償 券餘額 券屬證金 券使用率(%) 券限額 資券相抵(張) 備註",
    ("TPEx", "lending"): "股票代號 股票名稱 前日餘額 賣出 買進 現券 當日餘額 限額 前日餘額 當日賣出 當日還券 當日調整數額 當日餘額 次一營業日可借券賣出限額 備註",
    ("TPEx", "valuation"): "股票代號 公司名稱 本益比 每股股利 股利年度 殖利率(%) 股價淨值比 財報年/季",
    ("TPEx", "indices"): "指數 收市指數 漲跌 漲跌幅度(%) 大盤資訊連結",
    ("TPEx", "foreign_holdings"): "排行 代號 名稱 發行股數(A) 僑外資及陸資尚可投資股數B=A*F-C 僑外資及陸資持有股數(C) 僑外資及陸資尚可投資比率(D=B/A) 僑外資及陸資持股比率(E=C/A) 法令投資上限比率(F) 備註",
}
SUPPORTED = frozenset(_FIELDS)
_TITLES = {
    ("TWSE", "margin"): ("融資融券彙總 (全部)",),
    ("TWSE", "lending"): ("信用額度總量管制餘額表",),
    ("TWSE", "valuation"): ("個股日本益比、殖利率及股價淨值比",),
    ("TPEx", "margin"): ("融資融券餘額", "上櫃股票融資融券餘額"),
    ("TPEx", "lending"): ("信用額度總量管制餘額表",),
    ("TPEx", "valuation"): ("",),
    ("TPEx", "indices"): ("上櫃股價指數收盤行情",),
    ("TPEx", "foreign_holdings"): ("櫃檯買賣股票僑外資及陸資持股比例排行表",)
}
_GROUPS = {
    ("TWSE", "margin"): [("股票", 2), ("融資", 6), ("融券", 6), ("", 1), ("", 1)],
    ("TWSE", "lending"): [("股票", 2), ("融券", 6), ("借券賣出", 6), ("", 1)],
}


def _check_table(table, day):
    title = table["title"]
    if "date" in table:
        require(day == _day(str(table["date"])), "TABLE_DATE")
    for label in (title, table.get("subtitle", "")):
        for y, m, d in re.findall(r"([0-9]{2,4})年([0-9]{1,2})月([0-9]{1,2})日", label):
            require(day == _day(f"{y}/{m}/{d}"), "TITLE_DATE")
    rows = table["data"]
    require(isinstance(rows, list) and rows, "EMPTY_TABLE")
    for attr in ("totalCount", "total"):
        if attr in table:
            require(_count(table[attr]) == len(rows), "ROW_COUNT")
    return re.sub(r"^\d{2,4}年\d{1,2}月\d{1,2}日\s*", "", title)


def _margin_totals(tse, tables, rows):
    """The monetary summary is not measured in lots and must not be added."""
    if tse:
        summary = tables[0]
        require(summary["fields"] == "項目 買進 賣出 現金(券)償還 前日餘額 今日餘額".split()
                and [r[0] for r in summary["data"]] ==
                ["融資(交易單位)", "融券(交易單位)", "融資金額(仟元)"], "MARGIN_SUMMARY")
        for i, start in enumerate((2, 8)):
            actual = [sum(_count(r[j]) for r in rows) for j in range(start, start + 5)]
            require(actual == [_count(n) for n in summary["data"][i][1:]], "MARGIN_TOTAL")
        return "TRADING_UNIT"
    totals = tables[0]["summary"]
    require(len(totals) == 2 and totals[0][:2] == ["", "合計(張)"]
            and totals[1][:2] == ["", "融資金(仟元)"], "MARGIN_SUMMARY")
    for j in (*range(2, 7), *range(10, 15)):
        require(sum(_count(r[j]) for r in rows) == _count(totals[0][j]), "MARGIN_TOTAL")
    return "LOT"


def _details(c, tables, day):
    pair = c.provider, c.hint
    require(c.market_rule == RULE and pair in SUPPORTED, "MARKET_RULE_MISMATCH")
    require(c.expected_day == day, "REQUESTED_DAY_DRIFT")
    tse = c.provider == "TWSE"
    titles = [_check_table(t, day) for t in tables]
    i = int(pair == ("TWSE", "margin"))
    if i == 1:
        require(len(tables) == 2 and titles[0] == "信用交易統計", "MARGIN_TABLES")
    elif c.hint == "indices":
        # The Bronze population covers price indices only. Never merge return indices.
        require(len(tables) == 2 and tables[1]["fields"][0] == "報酬指數", "INDEX_TABLES")
        c.notes.add("PRICE_INDICES_ONLY_RETURN_TABLE_NOT_PROJECTED")
    else:
        require(len(tables) == 1, "AMBIGUOUS_MARKET_TABLE")
    t = tables[i]
    require(titles[i] in _TITLES[pair] and t["fields"] == _FIELDS[pair].split(), "MARKET_SCHEMA")
    require([(g["title"], g["span"]) for g in t.get("groups", [])] ==
            _GROUPS.get(pair, []), "MARKET_GROUPS")
    rows = t["data"]
    require(all(isinstance(r, list) and len(r) == len(t["fields"]) for r in rows), "ROW_WIDTH")
    unit = None
    if c.hint == "margin":
        unit = _margin_totals(tse, tables, rows)
    elif c.hint == "lending":
        if tse:
            # R5.2 also reconciles the two non-additive next-day limits.
            from bronze_auto.performance import lending
            lending(t)
            rows = rows[:-1]
            unit = "SHARE"
        else:
            require(not t.get("hints"), "UNRECOGNIZED_LENDING_UNIT")
            unit = "TPEX_LENDING_NATIVE"
            c.notes.add("TPEX_LENDING_UNIT_UNCONFIRMED")
    return rows, i, unit


def _balances(r, tse, margin):
    if margin:
        if tse:
            positions = (5, 2, 3, 4, 6, 11, 9, 8, 10, 12)
        else:
            positions = (2, 3, 4, 5, 6, 10, 11, 12, 13, 14)
        a, b, d, e, cash, f, g, h, k, short = (_count(r[j]) for j in positions)
        require(a + b - d - e == cash and f + g - h - k == short, "MARGIN_RECONCILE")
        return {"MARGIN_BALANCE": cash, "SHORT_BALANCE": short}
    a, b, d, e, short, f, g, h, change, loan = (
        _count(r[j], signed=(j == 11)) for j in (2, 3, 4, 5, 6, 8, 9, 10, 11, 12))
    require(a + b - d - e == short and f + g - h + change == loan, "LENDING_RECONCILE")
    return {"CREDIT_SHORT_OUTSTANDING": short, "BORROWED_SALE_OUTSTANDING": loan}


def project(c, obj, tables, day):
    """Select only the requested primary population. Every source row needs a fact."""
    rows, table, unit = _details(c, tables, day)
    tse = c.provider == "TWSE"
    c.notes.add("NATIVE_PROJECTION_ONLY")
    seen = set()
    for pos, r in enumerate(rows, 1):
        if c.hint == "indices":
            name = r[0].strip()
            require(name and not re.search(r"[<>:\x00-\x1f]", name), "INDEX_NAME")
            key = "OTC_INDEX:" + name
        else:
            key = ("TSE:" if tse else "OTC:") + _code(r[int(c.hint == "foreign_holdings")])
        require(key not in seen, "DUPLICATE_NATIVE_KEY")
        seen.add(key)
        c.rows += 1

        def emit(metric, value, measure):
            c.emit(key, day, value, measure, metric, pos, table)

        if c.hint in ("margin", "lending"):
            for metric, value in _balances(r, tse, c.hint == "margin").items():
                emit(metric, value, unit)
        elif c.hint == "valuation":
            projections = [(5 if tse else 2, "PE", "MULTIPLE"),
                           (3 if tse else 5, "DIVIDEND_YIELD", "PERCENT"),
                           (6, "PRICE_TO_BOOK", "MULTIPLE")]
            start = len(c.silver)
            for j, metric, measure in projections:
                if r[j] in ("-", "N/A", "--"):
                    c.notes.add("MISSING_" + metric)
                    continue
                emit(metric, format(_number(r[j], signed=metric == "PRICE_TO_BOOK"), "f"), measure)
            require(len(c.silver) > start, "NO_PROJECTABLE_VALUATION")
        elif c.hint == "indices":
            value = _number(r[1])
            require(value > 0, "INDEX_VALUE")
            emit("PRICE_INDEX_CLOSE", format(value, "f"), "INDEX_POINT")
            emit("PRICE_INDEX_CHANGE", format(_number(r[2], signed=True), "f"), "INDEX_POINT")
            emit("PRICE_INDEX_CHANGE_PCT", format(_number(r[3], signed=True), "f"), "PERCENT")
        elif c.hint == "foreign_holdings":
            issued, held = _count(r[3]), _count(r[5])
            require(0 < issued and held <= issued and r[7].endswith("%"), "HOLDING_RANGE")
            pct = _number(r[7][:-1])
            # The published percentage may be truncated to two decimals.
            require(pct <= 100 and abs(pct * issued - held * 100) * 100 < issued,
                    "HOLDING_RECONCILE")
            emit("SHARES_ISSUED", issued, "SHARE")
            emit("FOREIGN_PLUS_CN_HOLDING", held, "SHARE")
            emit("FOREIGN_PLUS_CN_PCT", format(pct, "f"), "PERCENT")
