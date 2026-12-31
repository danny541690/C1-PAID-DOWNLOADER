"""Private frozen R12 workbook. The runner checks the whole-file revision.

Read only literal values in three named daily sheets. Sheet ordinals are
zero-based, row numbers are worksheet numbers. No formulas or links run.
Publication, other frequencies and overlap resolution remain on hold.
"""
import io
import re
import zipfile
import zlib
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from xml.etree import ElementTree as ET

from .native_contracts import _parts, require, Invalid

SERIES = {
    "美股收盤": ("U01 標普500", "U02 那斯達克100", "U03 費城半導體", "U12 VIX"),
    "利率與美元": ("U07 實質10年 %", "U08 投資級 %", "U09 高收益 %", "U10 廣義美元", "U11 聯邦基金 %"),
    "乾散貨": ("S03 BDI", "S04 BCI", "S05 BPI", "S06 BSI"),
}
X = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
R = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
SCOPE = {name[:3] for headers in SERIES.values() for name in headers}


def _date(v):
    require(re.fullmatch("[0-9]{2,5}", v) and 60 < int(v) <= 99999, "BOOK_DATE")
    return (date(1899, 12, 30) + timedelta(days=int(v))).strftime("%Y%m%d")


def _xml(body):
    require(len(body) <= 10 * 1024**2 and b'<!' not in body and b'\x00' not in body, "BOOK_XML")
    return ET.fromstring(body.decode("utf-8-sig"))


def _rows(body):
    data = _xml(body).find(X + "sheetData")
    require(data is not None and len(data) <= 25000, "BOOK_ROWS")
    previous = 0
    for row in data:
        number = int(row.attrib["r"])
        require(previous < number <= 25000 and len(row) <= 32, "BOOK_ORDER")
        previous = number
        if number < 6:
            continue
        values = {}
        for cell in row:
            a = re.fullmatch("([A-Z])([0-9]+)", cell.attrib["r"])
            require(a and int(a[2]) == number and a[1] not in values and
                    cell.find(X+"f") is None and cell.get("t","n") in ("n","str"), "BOOK_CELL")
            values[a[1]] = cell.findtext(X+"v") or ""
        yield number, values


def _read(body):
    require(body[:2] == b"PK", "BOOK_CONTAINER")
    files = dict(_parts(body))
    book = _xml(files["xl/workbook.xml"])
    settings = book.find(X+"workbookPr")
    require(settings is None or settings.get("date1904","0") in ("false","0"), "BOOK_EPOCH")
    rels = _xml(files["xl/_rels/workbook.xml.rels"])
    paths = {r.attrib["Id"]: r.attrib["Target"] for r in rels if "TargetMode" not in r.attrib}
    require(len(rels) == len(paths), "BOOK_RELATIONS")
    sheets = {}
    for n, sheet in enumerate(book.find(X+"sheets")):
        title = sheet.attrib["name"]
        path = paths[sheet.attrib[R+"id"]]
        require(title not in sheets and re.fullmatch(r"/xl/worksheets/sheet[1-9][0-9]?\.xml", path)
                and path[1:] in files, "BOOK_SHEET")
        sheets[title] = (n, path[1:])
    require(len(sheets) == len(set(p for n,p in sheets.values())) == 15, "BOOK_REVISION")
    catalogue = {}
    for n, r in _rows(files[sheets["總覽"][1]]):
        if n == 6:
            require(r["B"] == "代號" and r["G"] == "筆數", "OVERVIEW_FIELDS")
            continue
        code = r["B"]
        require(re.fullmatch("[A-Z][0-9]{2}", code) and code not in catalogue, "OVERVIEW_KEY")
        catalogue[code] = r
    require(len(catalogue) == 33 and SCOPE <= catalogue.keys(), "BOOK_SCOPE")
    silver = []
    gaps = {}
    count = 0
    for title, names in SERIES.items():
        n, member = sheets[title]
        columns = dict(zip("CDEFG", names))
        rows = _rows(files[member])
        idx, header = next(rows)
        require(idx == 6 and header["B"] == "資料日期" and all(header[c] == name
                for c, name in columns.items()), "SERIES_HEADER")
        actual = {k: [] for k in columns}
        last = ""
        length = 0
        for row, values in rows:
            day = _date(values["B"])
            require(day > last, "SERIES_DATE_ORDER")
            last = day
            count += 1
            length += 1
            for col, name in columns.items():
                raw = values.get(col)
                if not raw:
                    continue
                code = name[:3]
                require(re.fullmatch(r"-?[0-9]{1,16}(?:\.[0-9]{1,16})?", raw), "SERIES_VALUE")
                value = Decimal(raw)
                require(value != -99999999, "SERIES_SENTINEL")
                if code in {"U01","U02","U03","U10","U12"}:
                    require(value > 0, "SERIES_RANGE")
                unit = "PERCENT_POINT" if name.endswith(" %") else "INDEX_POINT"
                silver.append(dict(key="R12:"+code, day=day, value=format(value,"f"), metric=code,
                                   unit=unit, row=row, table=n, member=member, column=col))
                actual[col].append(day)
        for col, days in actual.items():
            code = columns[col][:3]
            expected = catalogue[code]
            require(days and expected["H"] == title and len(days) == int(expected["G"])
                    and days[0] == _date(expected["E"]) and days[-1] == _date(expected["F"]),
                    "OVERVIEW_MISMATCH")
            gaps[code] = length - len(days)
    return dict(status="VERIFIED", raw_rows=count, silver=silver, reason="R12_DAILY_FIELDS_ONLY",
                notes=[{"empty_cells_by_series": gaps, "pending_series": sorted(catalogue.keys()-SCOPE)},
                       "NO_FILL_OR_CALENDAR_INFERENCE", "US_COMPARISON_DIFFERENCES_PENDING",
                       "WEIGHTS_SNAPSHOTS_AND_OTHER_SHEETS_HELD", "PUBLICATION_AND_PIT_UNPROVEN"])


def inspect_book(body: bytes):
    flags = dict(rule="J099_R12_BOOK_1", pit_ready=False, financial_acceptance=False)
    try:
        return dict(flags, **_read(body))
    except (ValueError, TypeError, AttributeError, KeyError, IndexError, StopIteration, InvalidOperation,
            ET.ParseError, OSError, EOFError, zlib.error, zipfile.BadZipFile, RuntimeError) as exc:
        return dict(flags, status="QUARANTINE", reason=str(exc) if isinstance(exc, Invalid)
                    else "INVALID_R12_BOOK", raw_rows=0, silver=[], notes=[])
