"""Read-only, byte-bound Bronze checks. No fetches, transformations or commits.

One file cannot prove that an independent reference and its complete population
exist. Even a successful native parse is pending that separate reconciliation.
"""
import csv
import gzip
import hashlib
import json
import re
import zipfile
import zlib
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation
from xml.etree.ElementTree import ParseError

from bronze_auto import sources
from bronzeqa import inspect_file as legacy, qa007_checks as qa
from bronzeqa.inventory import Stop
from test1 import r12book
from test1.jarvis import finance
from test1.native_contracts import Invalid, _parts
from . import official

_RULE = "IV22_BRONZE_CONTENT_1"
_X17 = re.compile(r"R12_X17_(DATA|RUN)_(\d{4}\.\d\d?_\d{4}\.\d\d?)\.csv", re.I)
_IV2 = re.compile(r"(\w+)__(\d{4}-\d\d(?:-\d\d)?)--(\d{4}-\d\d(?:-\d\d)?)__[^/]+")
_SPECS = {(s["provider"], s["dataset"], s.get("route_scope", "")): s
          for s in sources.default_specs() if s["provider"] in sources.PROVIDERS[:6]}


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _require(ok, code):
    if not ok:
        raise Invalid(code)


def _x17(data, match, out):
    """The RUN summary is independent of DATA. Only hashes leave the parser."""
    role, period = match[1].upper(), match[2]
    out.update(dataset="X17", x17_role=role, x17_period=period)
    start, end = [date(*map(int, p.split(".")), 1).strftime("%Y%m") for p in period.split("_")]
    _require(start <= end, "X17_PERIOD")
    totals, seen, open_runs, closed = {}, set(), set(), set()
    bounds = set()
    header = finance.XQ_HEADER if role == "DATA" else finance.RUN_HEADER
    quality = Counter()
    for line, record in finance._csv(data, header):
        symbol = record[0]
        finance._symbol(symbol)
        out["rows"] += 1
        if role == "DATA":
            day = record[1]
            finance._date(day)
            _require(start <= day[:6] <= end, "X17_PERIOD_MISMATCH")
            key = (symbol, day)
            _require(key not in seen, "X17_DUPLICATE_KEY")
            seen.add(key)
            s = totals.setdefault(symbol, [day, day, 0, 0, 0])
            s[0], s[1] = min(s[0], day), max(s[1], day)
            missing = 0
            for i, token in enumerate(record[2:], 1):
                # R12 range and integer rules only. Never persist normalized values.
                _, reason = finance._number(token, f"X{i:02}")
                if reason == "MISSING":
                    if not token or finance.MISSING.fullmatch(token):
                        missing += 1
                    else:
                        quality["X17_MISSING_TOKEN"] += 1
                elif reason:
                    # A suspect value does not erase the rest of this file's
                    # census or license a replacement for the original cell.
                    quality["X17_" + reason] += 1
                    out.setdefault("first_suspect", dict(line=line, field=f"X{i:02}"))
            s[2] += 1
            s[3] += missing
            s[4] += int(missing > 0)
        else:
            phase, lo, hi, first, last = record[1:6]
            _require(record[10] == "R12" and finance._date(lo) <= finance._date(hi)
                     and (lo[:6], hi[:6]) == (start, end), "X17_RUN_RANGE")
            bounds.add((lo, hi))
            _require(len(bounds) == 1 and symbol not in closed, "X17_RUN_SEQUENCE")
            if phase == "START":
                _require(symbol not in open_runs, "X17_RUN_SEQUENCE")
                open_runs.add(symbol)
                continue
            _require(symbol in open_runs and phase in ("END", "NO_ROWS"), "X17_RUN_SEQUENCE")
            open_runs.remove(symbol)
            closed.add(symbol)
            n, misses, incomplete, wrong = map(int, record[6:10])
            _require(wrong == 0 and 0 <= incomplete <= n and incomplete <= misses <= incomplete * 17,
                     "X17_RUN_TOTALS")
            if phase == "NO_ROWS":
                _require(n == 0 and not first and not last, "X17_NO_ROWS")
                continue
            _require(n > 0 and finance._date(first) <= finance._date(last)
                     and lo <= first <= last <= hi, "X17_RUN_DATES")
            totals[symbol] = [first, last, n, misses, incomplete]
    _require(not open_runs and out["rows"], "X17_INCOMPLETE")
    out.update(x17_summary_sha256=_digest(totals), x17_data_rows=sum(x[2] for x in totals.values()),
               missing_cells=sum(x[3] for x in totals.values()), symbols=len(totals))
    if totals:
        out.update(first=legacy._date(min(v[0] for v in totals.values())),
                   last=legacy._date(max(v[1] for v in totals.values())))
    if quality:
        out.update(issue_counts=dict(quality))
        out["issues"].extend(quality)
    if out["missing_cells"]:
        out["issues"].append("X17_MISSING_APPLICABILITY")
    out["issues"].append("X17_PAIR_REQUIRED")
    out["checks"].append("X17_NATIVE_SUMMARY")


def compare_x17(data_result, run_result):
    """Both original file receipts remain required; matching is not release."""
    a, b = data_result, run_result
    fields = ("x17_period", "x17_summary_sha256", "x17_data_rows", "first", "last")
    ok = (a.get("x17_role") == "DATA" and b.get("x17_role") == "RUN"
          and all(x.get("status") == "REVIEW" and "X17_NATIVE_SUMMARY" in x.get("checks", [])
                  and x.get("metadata_bound") for x in (a, b))
          and all(a.get(k) and a[k] == b.get(k) for k in fields))
    issues = {"INDEPENDENT_REFERENCE_REQUIRED"} if ok else {"X17_RUN_MISMATCH"}
    for source in (a, b):
        issues.update(set(source.get("issues", [])) - {"X17_PAIR_REQUIRED"})
    return dict(status="REVIEW" if ok else "HOLD", pair_match=bool(ok), issues=sorted(issues),
                run_rows=b.get("x17_data_rows", 0),
                rows=a.get("x17_data_rows", 0), first=a.get("first", ""), last=a.get("last", ""),
                x17_period=a.get("x17_period", ""))


def _x33(data, out):
    """Read literal XML cells only. No workbook execution or candidate generation."""
    out["dataset"] = "X33"
    files = dict(_parts(data))
    book = r12book._xml(files["xl/workbook.xml"])
    settings = book.find(r12book.X + "workbookPr")
    _require(settings is None or settings.get("date1904", "0") in ("false", "0"), "BOOK_EPOCH")
    rels = r12book._xml(files["xl/_rels/workbook.xml.rels"])
    paths = {r.attrib["Id"]: r.attrib["Target"] for r in rels if "TargetMode" not in r.attrib}
    _require(len(paths) == len(rels), "BOOK_RELATIONS")
    sheets = {}
    for tag in book.find(r12book.X + "sheets"):
        title = tag.attrib["name"]
        path = paths[tag.attrib[r12book.R + "id"]].removeprefix("/")
        _require(title not in sheets and re.fullmatch(r"xl/worksheets/sheet[1-9]\d?\.xml", path)
                 and path in files, "BOOK_SHEET")
        sheets[title] = path
    _require(len(sheets) == len(set(sheets.values())) == 15, "BOOK_REVISION")
    catalogue = {}
    for n, row in r12book._rows(files[sheets["總覽"]]):
        if n == 6:
            _require(row["B"] == "代號" and row["G"] == "筆數", "BOOK_HEADER")
            continue
        code = row["B"]
        _require(re.fullmatch("[A-Z][0-9]{2}", code) and code not in catalogue, "BOOK_CODE")
        catalogue[code] = row
    _require(len(catalogue) == 33 and r12book.SCOPE <= catalogue.keys(), "BOOK_SCOPE")
    out.update(catalogue_count=33, sheets=len(sheets))
    observations = {}
    for title, path in sheets.items():
        if title != "總覽":
            _x33_sheet(title, files[path], catalogue, observations, out)
    missing, conflicts = [], []
    for code, ref in catalogue.items():
        days = observations.get(code, [])
        if not days:
            missing.append(code)
            if int(ref["G"]) or ref.get("E") or ref.get("F"):
                conflicts.append(code)
        elif (len(days) != int(ref["G"]) or min(days) != r12book._date(ref["E"])
              or max(days) != r12book._date(ref["F"])):
            conflicts.append(code)
    days = [d for group in observations.values() for d in group]
    _require(days, "BOOK_NO_OBSERVATIONS")
    out.update(first=legacy._date(min(days)), last=legacy._date(max(days)),
               dates_sha256=_digest(observations), series_checked=len(observations),
               missing_series=sorted(missing), catalogue_mismatches=sorted(conflicts),
               pending_series=sorted(catalogue.keys() - r12book.SCOPE))
    out["checks"].append("X33_CATALOGUE_AND_DAILY")
    if missing:
        out["issues"].append("X33_MANUAL_REQUIRED")
    if conflicts:
        out["issues"].append("X33_CATALOGUE_MISMATCH")
    out["issues"].append("X33_NONDAILY_SEMANTICS_UNPROVEN")


# B is the observation date except in the source receipt sheet. Multiple
# price sources are distinct editions, never alternative zero-fill inputs.
_X33_LAYOUT = {
    "金銀價格": ("資料日期", "CDEF", "B", {"C01": "CD", "C02": "EF"}),
    "月度總經": ("資料月", "CEFH", "B", {"U13": "C", "U14": "F"}),
    "石化週報": ("價格日期", "CDEF", "B", {"C06": "C", "C07": "D", "C09": "E", "C10": "F"}),
    "報價快照": ("資料日期", "E", "BCDFG", {}),
    "台灣50": ("交易日", "CD", "B", {"E05": "CD"}),
    "台灣持倉": ("交易日", "G", "BCDE", {"E07": "G"}),
    "政策事件": ("事件日", "E", "BCDF", {"N02": ""}),
    "八源補查": ("資料日期", "CDEFG", "B", {}),
    "美債ETF參考": ("資料日", "D", "BC", {}),  # Not the absent Taiwan series.
    "差異表": ("資料日", "CDE", "BFG", {}),
    "下載紀錄": ("來源鍵", "", "B", {}),
}


def _x33_sheet(title, body, catalogue, observations, out):
    rows = r12book._rows(body)
    number, header = next(rows)
    if title in r12book.SERIES:
        columns = dict(zip("CDEFG", r12book.SERIES[title]))
        _require(all(header[c] == name for c, name in columns.items()), "BOOK_FIELDS")
        date_header, numeric, key = "資料日期", "".join(columns), "B"
        metrics = {label[:3]: c for c, label in columns.items()}
    else:
        _require(title in _X33_LAYOUT, "BOOK_UNKNOWN_SHEET")
        date_header, numeric, key, metrics = _X33_LAYOUT[title]
    _require(number == 6 and header["B"] == date_header and all(header.get(c) for c in key + numeric),
             "BOOK_HEADER")
    if title == "報價快照":
        _require(header["C"] == "代號" and header["F"] == "單位", "BOOK_UNITS")
    if title == "台灣持倉":
        _require(header["G"] == "E07 權重 %", "BOOK_UNITS")
    for code, cols in metrics.items():
        if cols and code != "E05":
            _require(header[cols[0]].startswith(code + " "), "BOOK_METRIC")
    seen, previous = set(), ""
    for _, row in rows:
        native = tuple(row.get(c) for c in key)
        _require(all(native) and native not in seen, "BOOK_DUPLICATE_OR_KEY")
        seen.add(native)
        if title == "下載紀錄":
            _require(int(row["C"]) > 0 and re.fullmatch("[a-fA-F0-9]{64}", row["D"])
                     and row["E"], "BOOK_ORIGIN")
            continue
        day = r12book._date(row["B"])
        if title in r12book.SERIES:
            _require(previous < day, "BOOK_ORDER")
        previous = day
        for col in numeric:
            value = row.get(col)
            if not value:
                out["missing_cells"] = out.get("missing_cells", 0) + 1
                continue
            _require(re.fullmatch(r"-?[0-9]{1,16}(?:\.[0-9]{1,16})?", value)
                     and Decimal(value) != -99999999, "BOOK_NUMBER")
            if header[col][:3] in {"U01", "U02", "U03", "U10", "U12"}:
                _require(Decimal(value) > 0, "BOOK_RANGE")
        if title == "月度總經":
            for stamp, value in (("D", "E"), ("G", "H")):
                _require(bool(row.get(stamp)) == bool(row.get(value))
                         and (not row.get(stamp) or r12book._date(row[stamp]) >= day), "BOOK_VINTAGE")
        if title == "報價快照":
            metrics = {row["C"]: "E"}
        if metrics:
            out["rows"] += 1
        else:
            out["supplemental_rows"] = out.get("supplemental_rows", 0) + 1
        for code, cols in metrics.items():
            _require(catalogue[code]["H"] == title, "BOOK_SHEET_BINDING")
            if not cols or any(row.get(c) for c in cols):
                observations.setdefault(code, []).append(day)
    if title == "下載紀錄":
        out["source_receipts"] = len(seen)


class _Audit(legacy._Scan):
    """Reuse bounded QA member/manifest/CRC checks, add per-member native keys."""

    def __init__(self, row, provider, path, out):
        name = row["name"]
        match, old = _IV2.fullmatch(name), qa.PAIR.fullmatch(name)
        ds = (match[1] if match else old[2] if old else
              name.split("__")[0] if "__" in name else row.get("dataset_hint"))
        if provider == "TDCC" and name.startswith("distribution_"):
            ds = "distribution"
        if provider == "TAIFEX" and not ds:
            ds = next((d for d in ("fut", "opt") if d in name.lower()), None)
        out["dataset"] = ds or "UNKNOWN"
        expected = match[2] if match and match[2] == match[3] else old[3] if old else ""
        month = next((s for s in path.split("/") if legacy._MONTH.fullmatch(s)), "")
        kind = "gzip" if name.lower().endswith((".gz", ".gzip")) else (
            "zip" if name.lower().endswith((".zip", ".xlsx")) else "")
        super().__init__(dict(source="FinMind" if provider == "FinMind_Free" else provider,
                             dataset=out["dataset"], relative_path=path, folder_period=month,
                             stored_bytes=row.get("size"), stored_sha256=row.get("sha256"),
                             archive_kind=kind, zip_members=row.get("zip_members")))
        self.out, self.expected = out, expected
        self.days, self.keys, self.counts = set(), [], Counter()
        self.units, self.variants = set(), set()
        self.task = row.get("task") or {}
        self.member_index = hashlib.sha256()
        self.member_digests = set()
        self.member_days = set()
        self.scopes = set()
        if old and old[5] != out["sha256"]:
            self.note("NAME_SHA256_MISMATCH", True)

    def day(self, s, expected=""):
        value = super().day(s, expected)
        if value:
            self.days.add(value)
            self.member_days.add(value)
        return value

    def _vendor(self, body, name, ds, expected):
        if ds not in qa.qa006.KEYS:
            self.note("FINMIND_KEY_CONTRACT_REQUIRED")
            return
        check = qa.check_fm(dict(dataset=ds, relative_path=name, expected_date=expected), body)
        self.counts.update(check["diagnostics"])
        self.days.update(check["observed"])
        self.keys.append(check["key_hash"])
        self.out["distinct_keys"] = check["distinct"]
        self.out["checks"].append("FINMIND_NATIVE_KEYS")
        if check["rows"] != self.records:
            self.note("FINMIND_ROW_COUNT")
        if ds == "TaiwanStockPriceAdj":
            self.note("ADJUSTED_NOT_NATIVE_PRICE")

    def _native(self, body, ds, period):
        # Local schema selection, never a claim that the historical request ran.
        task = self.task if self.current < 0 else {}
        if task:
            if (task.get("provider"), task.get("dataset")) != (self.source, ds):
                self.note("TASK_SCOPE_MISMATCH")
                return
        else:
            if self.source == "MOPS":
                self.note("MOPS_PARTITION_UNCONFIRMED")
            spec = _SPECS.get((self.source, ds, "0" if self.source == "MOPS" else ""))
            if not spec or not period:
                self.note("NATIVE_CONTRACT_OR_PERIOD_REQUIRED")
                return
            tasks = sources.SourceRegistry().plan(spec, period, period)["tasks"]
            if len(tasks) != 1:
                self.note("NATIVE_ROUTE_UNPROVEN")
                return
            task = tasks[0]
        parsed, variant = official._parse(task, body, None)
        for diagnostic in parsed["diagnostics"]:
            if diagnostic["severity"] != "INFO":
                self.note(diagnostic["code"])
        if parsed["status"] != "PARSED":
            self.note("NATIVE_REVIEW")
            return
        self.days.update(parsed["actual_periods"])
        self.keys.append(parsed["native_key_sha256"])
        self.variants.add(variant)
        self.units.add(task["unit"])
        self.out["primary_rows"] = self.out.get("primary_rows", 0) + parsed["row_count"]
        self.out["side_tables"] = self.out.get("side_tables", 0) + len(parsed.get("raw_capture_tables", []))
        if parsed.get("raw_capture_tables"):
            self.note("SECONDARY_TABLE_SEMANTICS_REQUIRED")
        if parsed.get("lending_total") and not parsed.get("raw_capture_tables"):
            # The exact TWSE schema, all twelve totals and every remaining
            # distinct security key were reconciled by performance.lending.
            self.out["checks"].append("TWSE_LENDING_TOTAL_V1")
            if self.counts["SYMBOL_DIMENSION"] > 0:
                self.counts.subtract({"SYMBOL_DIMENSION": 1})
        if self.source == "TDCC":
            self.note("TDCC_LEVEL16_SIGN_CONTRACT_REQUIRED")
        if self.source == "TAIFEX":
            self._contracts(parsed)
        if self.source == "MOPS":
            self.out["latest_issued"] = max(self.out.get("latest_issued", ""), parsed["issued"])
            if task.get("publication_cutoff") and parsed["issued"] > task["publication_cutoff"]:
                self.note("MOPS_FUTURE_ISSUE", True)
        elif variant == "OPT_HEADER_ONLY_TRAILING_COMMA":
            official._read_opt(body, parsed, parsed["observed_latest"])
        scope = (ds, parsed.get("partition"), parsed["native_key_sha256"])
        if scope in self.scopes:
            self.note("OVERLAPPING_MEMBER_KEYS_OR_REVISION")
        self.scopes.add(scope)
        if "OFFICIAL_NATIVE_KEYS" not in self.out["checks"]:
            self.out["checks"].append("OFFICIAL_NATIVE_KEYS")

    def _contracts(self, parsed):
        required = ["開盤價", "最高價", "最低價", "收盤價", "成交量"]
        if not all(f in parsed["fields"] for f in required):
            self.note("TAIFEX_NUMERIC_CONTRACT_REQUIRED")
            return
        for row in parsed["rows"]:
            try:
                op, hi, lo, close, volume = (legacy._num(row[k]) for k in required)
                if volume is None or volume < 0 or int(volume) != volume:
                    self.note("TAIFEX_VOLUME")
                if None in (op, hi, lo, close):
                    self.note("TAIFEX_NULL_OHLC_APPLICABILITY")
                elif not lo <= min(op, close) <= max(op, close) <= hi:
                    self.note("TAIFEX_OHLC")
            except (ValueError, InvalidOperation):
                self.note("TAIFEX_NUMBER")

    def payload(self, b, name, unit=None):
        slot = unit or {}
        period = slot.get("period") or slot.get("date") or (self.expected if self.current < 0 else "")
        ds = slot.get("category") or slot.get("dataset") or self.out["dataset"]
        self.member_days.clear()
        if self.current >= 0:
            digest = legacy._sha(b)
            self.member_index.update(bytes.fromhex(_digest([self.current, name, len(b), digest])))
            if digest in self.member_digests:
                self.note("REPEATED_MEMBER_BYTES")
            self.member_digests.add(digest)
        before = sum(self.alerts[k] for k in self.hard)
        super().payload(b, name, dict(slot, period=period, category=ds))
        if self.hard and before < sum(self.alerts[k] for k in self.hard):
            return
        if not period and len(self.member_days) == 1:
            # A content observation can select a parser, never a published window.
            period = next(iter(self.member_days))
            self.note("REQUEST_PERIOD_UNBOUND")
        if len(b) > legacy.MAX_JSON or b.startswith((b"PK", b"\x1f\x8b")):
            self.note("NATIVE_REVIEW")
            return
        if self.source in ("FinMind", "FinMind_Backer"):
            self._vendor(b, name, ds, period)
        elif self.source in ("TWSE", "TPEx", "TAIFEX"):
            item = dict(source=self.source, dataset=ds, expected_date=period)
            check = qa.official(item, b)
            self.counts.update(check.get("issues", []))
            if check.get("checks"):
                self.out["net_checks"] = self.out.get("net_checks", 0) + check["checks"].get("net_checked", 0)
            if check.get("contract_days"):
                self.days.update(x.split("/")[0] for x in check["contract_days"])
            self._native(b, ds, period)
        elif self.source == "MOPS" or (self.source == "TDCC" and b.lstrip(b"\xef\xbb\xbf \n\t\r").startswith(b"[")):
            self._native(b, ds, period)
        elif self.source == "NDC" and b.lstrip().startswith(b"{"):
            obj = qa.strict(b)
            if legacy._MONTH.fullmatch(str(obj.get("month", ""))):
                self.days.add(obj["month"])
            for table in obj.get("tables", []):
                fields = [v["field"] for v in table["cells"]]
                if len(fields) != len(set(fields)):
                    self.note("NDC_FIELD_DIMENSION")
                if any(v["native_value"] in ("", None, "-") for v in table["cells"]):
                    self.note("NDC_MISSING_APPLICABILITY")

    def finish(self, data):
        self.scan(data)
        if self.source == "NDC" and data.startswith(b"PK") and not self.hard:
            if self.task:
                self._native(data, self.out["dataset"], self.expected)
            else:
                # Read the actual bundle without inventing a publication/cutoff.
                tables = sources._module("ndc").parse_bundle(data)
                cells = Counter()
                for table in tables:
                    for period, values in table["rows"].items():
                        for index, field in enumerate(table["header"][1:], 1):
                            if field and values[index] not in ("", None, "-", "--", "…", "..."):
                                cells[period] += 1
                self.days.update(cells)
                self.out["nonempty_cells"] = sum(cells.values())
                self.out["checks"].append("NDC_BUNDLE")
                self.note("NDC_PUBLICATION_UNPROVEN")
        result = self.result()
        self.counts.update(self.alerts)
        self.counts = +self.counts
        if self.member_digests:
            self.out["member_index_sha256"] = self.member_index.hexdigest()
        if self.source == "TDCC" and "TDCC_DATE_UNCONFIRMED" in self.alerts:
            self.days.clear()
        self.out.update(rows=self.records, members=self.members, expanded_bytes=self.expanded,
                        schema_sha256=result["schema_sha256"], formats=result["formats"],
                        native_units=sorted(self.units), variants=sorted(self.variants),
                        issue_counts=dict(self.counts), periods=len(self.days))
        if self.days:
            self.out.update(first=min(self.days), last=max(self.days),
                            periods_sha256=_digest(sorted(self.days)),
                            cross_month=min(self.days)[:7] != max(self.days)[:7])
        if self.keys:
            self.out["native_key_sha256"] = self.keys[0] if len(self.keys) == 1 else _digest(self.keys)
        if self.hard:
            self.out["status"] = "ERROR"
        self.out["issues"].extend(self.counts)
        self.out["checks"].append("CONTAINER_AND_PAYLOAD")


def inspect_item(row: dict, data: bytes) -> dict:
    """Inspect an original in memory. A receipt never authorizes a re-download."""
    out = dict(status="REVIEW", rule=_RULE, rows=0, first="", last="", issues=[], checks=[],
               metadata_bound=False, independent_reference_verified=False, financial_coverage=None,
               dataset=row.get("dataset_hint") or "UNKNOWN", provider=row.get("provider") or "UNKNOWN")
    try:
        if not isinstance(data, bytes) or not data:
            out.update(status="ERROR", issues=["EMPTY_BLOB"])
            return out
        out["sha256"] = legacy._sha(data)
        _require(len(data) <= legacy.MAX_ITEM, "RESOURCE_LIMIT")
        name, path = row["name"], row.get("path") or row["name"]
        _require(path.split("/")[-1] == name, "PATH_NAME_MISMATCH")
        expected = (row.get("sha256") or "").lower()
        if expected and expected != out["sha256"] or row.get("size") is not None and int(row["size"]) != len(data):
            out.update(status="ERROR", issues=["CONTENT_BINDING_MISMATCH"])
            return out
        out["metadata_bound"] = bool(expected and row.get("size") is not None
                                     and row.get("id") and row.get("parent"))
        if out["metadata_bound"]:
            out["checks"].append("ID_PARENT_SIZE_SHA256")
        else:
            out["issues"].append("SOURCE_BINDING_INCOMPLETE")
        if out["provider"].upper() == "XQ_MANUAL" or "XQ_MANUAL" in path.upper().split("/"):
            _require(out["provider"].upper() in ("XQ_MANUAL", "UNKNOWN"), "XQ_PROVIDER_CONFLICT")
            out["provider"] = "XQ_Manual"
            match = _X17.fullmatch(name)
            if match:
                _x17(data, match, out)
            elif name.lower().endswith(".xlsx"):
                _x33(data, out)
            else:
                raise Invalid("XQ_MANUAL_CONTRACT_REQUIRED")
        else:
            _Audit(row, out["provider"], path, out).finish(data)
        if not out["first"] or not out["last"]:
            out["issues"].append("OBSERVATION_DATE_UNPROVEN")
        out["issues"].append("INDEPENDENT_REFERENCE_REQUIRED")
    except Invalid as exc:
        out["status"] = "HOLD"
        out["issues"].append(str(exc) if re.fullmatch("[A-Z0-9_]{1,64}", str(exc)) else "CONTRACT_HOLD")
    except (legacy._Limit, MemoryError, RecursionError):
        out["status"] = "HOLD"
        out["issues"].append("RESOURCE_LIMIT_REVIEW")
    except (zipfile.BadZipFile, gzip.BadGzipFile, zlib.error, EOFError):
        out["status"] = "ERROR"
        out["issues"].append("CONTAINER_CORRUPT")
    except (json.JSONDecodeError, csv.Error, ParseError, UnicodeError, InvalidOperation):
        out["status"] = "ERROR"
        out["issues"].append("PAYLOAD_PARSE_ERROR")
    except (ValueError, Stop) as exc:
        out["status"] = "HOLD"
        out["issues"].append(str(exc) if re.fullmatch("[A-Z0-9_]{1,64}", str(exc)) else "LAYOUT_HOLD")
    except Exception as exc:
        # Isolate unfamiliar historical schemas. Never echo payloads or paths.
        out["status"] = "HOLD"
        out["issues"].append("LAYOUT_OR_CONTRACT_" + type(exc).__name__)
    out["issues"] = sorted(set(out["issues"]))
    return out
