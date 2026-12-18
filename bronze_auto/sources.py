"""Evidence preserving bridges for eight Bronze providers.

This module does not commit data, retry a request, spend an account budget, or
decide historical completeness.  The coordinator owns those responsibilities.
``PARSED`` means the specified native partition was decoded; independent
coverage/readback verification is still required before a Bronze commit.
"""
from __future__ import annotations

import calendar
import csv
import datetime as dt
import hashlib
import html
import http.client
import importlib
import io
import json
import math
import os
import re
from collections.abc import Mapping
from html.parser import HTMLParser
from urllib.parse import parse_qsl, urlsplit, urljoin


PROVIDERS = ("TWSE", "TPEx", "TAIFEX", "MOPS", "TDCC", "NDC",
             "FinMind_Free", "FinMind_Backer")
HOSTS = frozenset(("www.twse.com.tw", "www.tpex.org.tw", "www.taifex.com.tw",
                  "mopsov.twse.com.tw", "openapi.tdcc.com.tw", "openapi.taifex.com.tw",
                  "mopsfin.twse.com.tw", "ws.ndc.gov.tw", "www.ndc.gov.tw", "api.finmindtrade.com"))
NDC_PUBLICATION_INDEX = "https://www.ndc.gov.tw/News.aspx?n=257D28E6C2DCC0F8"
SCOPE_FIELDS = ("provider", "dataset", "api_mode", "market", "session", "unit",
                "schema", "frequency", "period", "entity")
MARKET_CUES = {
    "prices_indices": r"收盤|收市", "prices": r"收盤|收市", "indices": r"指數",
    "institutional": r"買賣超", "margin": r"融資|資餘額", "lending": r"借券|信用額度",
    "foreign_holdings": r"持有股數|持股比率", "marketcap": r"市值", "valuation": r"本益比",
}
SNAPSHOT_DATASETS = {("TDCC", "distribution"), ("NDC", "business")}

# These describe the selected endpoint, never the entire institution's history.
# Earlier alternatives remain UNKNOWN/adapter backlog; they are not exclusions.
ENDPOINT_HINTS = {
    ("TWSE", "prices_indices"): {"endpoint_first": "2004-02-11",
        "earlier": "ALTERNATIVE_ENDPOINT_DISCOVERY_REQUIRED"},
    ("TWSE", "institutional"): {"endpoint_first": "2012-05-02",
        "earlier": "ALTERNATIVE_ENDPOINT_DISCOVERY_REQUIRED"},
    ("TPEx", "prices"): {"endpoint_first": "2007-01-01",
        "earlier": "PER_STOCK_MONTH_HISTORY_EXISTS_FROM_1994_REQUIRES_ADAPTER"},
    ("TPEx", "margin"): {"endpoint_first": "2007-01-01",
        "earlier": "LINKED_2003_08_TO_2006_12_HISTORY_REQUIRES_ADAPTER"},
    ("TDCC", "distribution"): {"retention": "LATEST_RESPONSE_ONLY",
        "earlier": "HISTORICAL_SNAPSHOT_OR_QRY_STOCK_DISCOVERY_REQUIRED"},
    ("NDC", "business"): {"retention": "ACTUAL_BUNDLE_PERIODS_PER_SERIES",
        "earlier": "NO_ARBITRARY_2000_FLOOR", "vintage": "CURRENT_PUBLISHED_REVISION"},
}


def _encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _stamp():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _need(condition, code):
    if not condition:
        raise ValueError(code)


def _module(name):
    # Import the preserved request/parser implementation, never the old Hub.
    return importlib.import_module("bronze_daily." + name)


def _json(raw):
    def unique(pairs):
        out = {}
        for k, v in pairs:
            _need(k not in out, "DUPLICATE_JSON_FIELD")
            out[k] = v
        return out
    def finite(value):
        raise ValueError("NONFINITE_JSON_NUMBER")
    def number(value):
        result = float(value)
        _need(math.isfinite(result), "NONFINITE_JSON_NUMBER")
        return result
    return json.loads(_decode(raw)[0], object_pairs_hook=unique,
                      parse_constant=finite, parse_float=number)


def _decode(raw):
    for enc in ("utf-8-sig", "cp950", "big5hkscs"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    raise ValueError("ENCODING_UNSUPPORTED")


def _clean(value):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]*>", "", str(value)))).strip()


def _day(value):
    text = str(value).strip()
    if re.fullmatch(r"\d{7,8}", text):
        y, m, d = int(text[:-4]), int(text[-4:-2]), int(text[-2:])
    else:
        m = re.fullmatch(r"(\d{2,4})[年/.-](\d{1,2})[月/.-](\d{1,2})日?", text)
        _need(m is not None, "CONTENT_DATE_FORMAT")
        y, m, d = map(int, m.groups())
    if y < 1911:
        y += 1911
    return dt.date(y, m, d).isoformat()


def _date_format(value):
    text = str(value).strip()
    if re.fullmatch(r"\d{8}", text):
        return "%Y%m%d"
    if re.fullmatch(r"\d{3}/\d{1,2}/\d{1,2}", text):
        return "ROC_SLASH"
    if re.fullmatch(r"\d{4}/\d{1,2}/\d{1,2}", text):
        return "%Y/%m/%d"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return "ISO"
    return None  # e.g. Chinese title dates need a reviewed independent parser.


def _period_bounds(value):
    value = str(value)
    if re.fullmatch(r"\d{4}-\d{2}", value):
        y, m = map(int, value.split("-"))
        return dt.date(y, m, 1), dt.date(y, m, calendar.monthrange(y, m)[1])
    if re.fullmatch(r"\d{4}-Q[1-4]", value):
        y, q = int(value[:4]), int(value[-1]); m = q * 3
        return dt.date(y, m - 2, 1), dt.date(y, m, calendar.monthrange(y, m)[1])
    if re.fullmatch(r"\d{4}", value):
        return dt.date(int(value), 1, 1), dt.date(int(value), 12, 31)
    return dt.date.fromisoformat(value), dt.date.fromisoformat(value)


def _periods(start, cutoff, frequency):
    lo, hi = _period_bounds(start)[0], _period_bounds(cutoff)[1]
    _need(lo <= hi, "RANGE_REVERSED")
    if frequency == "MONTH":
        cur = lo.replace(day=1)
        while cur <= hi:
            yield cur.strftime("%Y-%m")
            cur = (cur.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    elif frequency == "QUARTER":
        cur = dt.date(lo.year, (lo.month - 1) // 3 * 3 + 1, 1)
        while cur <= hi:
            yield f"{cur.year}-Q{(cur.month - 1) // 3 + 1}"
            cur = dt.date(cur.year + (cur.month == 10), cur.month % 12 + 3 if cur.month != 10 else 1, 1)
    elif frequency == "YEAR":
        yield from (str(y) for y in range(lo.year, hi.year + 1))
    else:
        while lo <= hi:
            yield lo.isoformat()
            lo += dt.timedelta(days=1)


def _scope(task, period=None):
    out = {k: task[k] for k in SCOPE_FIELDS}
    if period is not None:
        out["period"] = period
    return out


def _provider(name):
    aliases = {p.lower().replace("_", ""): p for p in PROVIDERS}
    key = str(name).lower().replace("_", "").replace("-", "")
    _need(key in aliases, "PROVIDER_UNSUPPORTED")
    return aliases[key]


def default_specs(include_catalog=False):
    """Enrol all eight providers without inventing unverified start dates.

    The optional complete catalog includes explicit RAW_CAPTURE/UNBOUND scopes;
    their presence is a backlog declaration, not a promise of historical support.
    Entity-range datasets need a dated issuer/contract cohort supplied by root.
    """
    old = _module("adapters"); catalog = _module("catalog")
    pairs = [(s, k) for s, defs in old.DAILY.items() for k, _, _ in defs]
    pairs += [("TAIFEX", "fut"), ("TAIFEX", "opt"), ("MOPS", "sii"), ("MOPS", "otc"),
              ("TDCC", "distribution"), ("NDC", "business")]
    pairs += [("FinMind_Backer", k) for k in old.SETS]
    pairs += [("FinMind_Free", "TaiwanStockPrice")]
    if include_catalog:
        pairs = list(dict.fromkeys(pairs + [(s, k) for s, k, _ in catalog.catalog()]))
    result = []
    for provider, dataset in pairs:
        hint = ENDPOINT_HINTS.get((provider, dataset), {})
        known_daily = provider in old.DAILY and dataset in {k for k, _, _ in old.DAILY[provider]}
        fm = catalog.FM.get(dataset) if provider.startswith("FinMind_") else None
        parsed = known_daily or (provider == "TAIFEX" and dataset in ("fut", "opt")) or \
            (provider == "MOPS" and dataset in ("sii", "otc")) or (provider, dataset) in SNAPSHOT_DATASETS or \
            (fm is not None and "date" in fm[2])
        spec = {"provider": provider, "dataset": dataset, "history_start": hint.get("endpoint_first"),
                "history_start_status": "ENDPOINT_ONLY" if hint.get("endpoint_first") else "UNKNOWN",
                "bridge_support": "PARSED" if parsed else "RAW_CAPTURE", "endpoint_hints": hint}
        if provider == "FinMind_Free":
            spec.update(policy="PROVEN_OFFICIAL_GAPS_ONLY", entity="UNBOUND", frequency="DAY")
        elif fm and fm[1] == "ENTITY_RANGE":
            spec.update(api_mode="ENTITY_RANGE", entity="UNBOUND", policy="DATED_ENTITY_COHORT_REQUIRED")
        if provider == "NDC":
            spec["frequency"] = "MONTH"
        if provider == "MOPS" and dataset in ("sii", "otc"):
            result.extend([dict(spec, route_scope="0", frequency="MONTH"),
                           dict(spec, route_scope="1", frequency="MONTH")])
        else:
            result.append(spec)
    return result


class SourceRegistry:
    """Build candidates from existing routes without claiming an expected census.

    ``availability`` may contain an explicit ``periods`` iterable and
    ``population_frozen``.  Proven exclusions are merged by coverage.py, not here.
    Free requests require ``gap_evidence`` supplied by the coordinator.  Planning
    performs no network calls and does not inspect or create credentials.
    """

    @staticmethod
    def discovery_specs():
        return [{"provider": "NDC", "dataset": "publication_catalog", "frequency": "DAY",
                 "api_mode": "CATALOG_DISCOVERY", "entity": "index", "history_start": None,
                 "request_url": NDC_PUBLICATION_INDEX, "bridge_support": "CATALOG"}]

    def plan(self, spec, start, cutoff, availability=None):
        spec = dict(spec); availability = dict(availability or {})
        unknown, tasks = [], []
        try:
            provider = _provider(spec["provider"]); dataset = str(spec["dataset"])
            old = _module("adapters"); catalog = _module("catalog")
            known = {(s, k): f for s, k, f in catalog.catalog()}
            free_price = provider == "FinMind_Free" and (dataset == "TaiwanStockPrice" or
                        re.fullmatch(r"price_[A-Za-z0-9]{4,6}", dataset))
            catalog_discovery = provider == "NDC" and dataset == "publication_catalog"
            _need((provider, dataset) in known or free_price or catalog_discovery, "DATASET_UNSUPPORTED")
            is_snapshot = (provider, dataset) in SNAPSHOT_DATASETS or known.get((provider, dataset)) in (
                "OBSERVED_SNAPSHOT", "CATALOG_ONLY")
            family = known.get((provider, dataset), "GAPS_ONLY")
            frequency = spec.get("frequency") or ("MONTH" if family in (
                "MONTHLY_REPORT", "MONTHLY", "MONTHLY_REVISION", "EVENT_MONTH") else
                "QUARTER" if family == "FILING_BY_COMPANY" else
                "YEAR" if family == "ANNUAL_ARCHIVE" else "WEEK" if provider == "TDCC" or family == "WEEKLY" else "DAY")
            frequency = {"DAILY": "DAY", "MONTHLY": "MONTH", "WEEKLY": "WEEK"}.get(frequency, frequency)
            if frequency == "SNAPSHOT":
                frequency = "MONTH" if provider == "NDC" else "WEEK" if provider == "TDCC" else "DAY"
            # FinMind's native weekly/monthly data may still be queried by an
            # ISO date. Do not pass a YYYY-MM label into a date-range API.
            query_frequency = spec.get("query_frequency", "DAY" if provider.startswith("FinMind_") else frequency)
            entity = str(spec.get("entity", spec.get("entity_scope", "all")))
            if free_price and dataset.startswith("price_"):
                entity = dataset[6:]
            if provider == "FinMind_Free":
                _need(spec.get("gap_evidence") or availability.get("gap_evidence"), "FREE_REQUIRES_PROVEN_OFFICIAL_GAP")
                _need(entity not in ("all", "UNBOUND"), "FREE_ENTITY_REQUIRED")
            fm_contract = catalog.FM.get(dataset) if provider.startswith("FinMind_") else None
            mode = spec.get("api_mode") or (fm_contract[1] if fm_contract else
                "LATEST_SNAPSHOT" if is_snapshot else "MONTH_PARTITION" if provider == "MOPS" and dataset in ("sii", "otc")
                else "MARKET_DAY" if provider in ("TWSE", "TPEx", "TAIFEX") else "ENTITY_DAY")
            if provider == "FinMind_Free":
                mode = "ENTITY_DAY"
            if mode == "ENTITY_RANGE":
                _need(entity not in ("all", "UNBOUND"), "ENTITY_COHORT_REQUIRED")
            route_scope = str(spec.get("route_scope", spec.get("scope", "")))
            if provider == "MOPS" and dataset in ("sii", "otc") and route_scope == "0":
                route_scope = ""
            if provider == "MOPS" and dataset in ("sii", "otc"):
                mode = "MONTH_PARTITION_" + (route_scope or "0")
            market = spec.get("market") or ({"TWSE": "TWSE", "TPEx": "TPEx", "TAIFEX": "TAIFEX",
                "MOPS": dataset, "TDCC": "TAIWAN", "NDC": "TAIWAN"}.get(provider, "TAIWAN"))
            if provider == "TPEx" and route_scope in ("EW", "EW_EX_FIXED"):
                # EW is an existing route selector, not proof that the market is
                # emerging. Preserve its identity pending documented semantics.
                mode = "MARKET_DAY_" + route_scope
                unknown.append({"code": "TPEX_ROUTE_SELECTOR_SEMANTICS_REVIEW", "provider": provider,
                                "dataset": dataset, "route_scope": route_scope})
            schema = spec.get("schema") or f"{provider}.{dataset}.native.v1"
            if provider == "TWSE" and dataset == "prices_indices" and "security_rows" not in schema:
                schema += ".security_rows"
            base = dict(provider=provider, dataset=dataset, api_mode=mode, market=market,
                session=spec.get("session", "ALL_REPORTED"), unit=spec.get("unit", "TWD_1000" if provider == "MOPS" and dataset in ("sii", "otc") else "NATIVE_FIELDS"),
                schema=schema, frequency=frequency, entity=entity,
                query_frequency=query_frequency,
                route_scope=route_scope, requested_start=str(start), requested_cutoff=str(cutoff),
                endpoint_hints=ENDPOINT_HINTS.get((provider, dataset), {}),
                official_population_frozen=availability.get("population_frozen") is True)
            for name in ("expected_fields", "key_fields", "date_field", "gap_evidence", "capability_evidence",
                         "trading_session_field", "scope_complete_evidence", "request_url", "catalog_evidence",
                         "catalog_entry_id", "published_period_hint"):
                if name in spec:
                    base[name] = spec[name]
            if not base["official_population_frozen"]:
                unknown.append({"code": "OFFICIAL_POPULATION_NOT_FROZEN", "provider": provider,
                    "dataset": dataset, "start": str(start), "cutoff": str(cutoff)})
            first = base["endpoint_hints"].get("endpoint_first")
            if first and _period_bounds(start)[0] < dt.date.fromisoformat(first):
                unknown.append({"code": "EARLIER_ALTERNATIVE_ROUTE_REQUIRED", "provider": provider,
                    "dataset": dataset, "start": str(start), "before": first,
                    "detail": base["endpoint_hints"]["earlier"]})
            selected = availability.get("periods", spec.get("periods"))
            if is_snapshot:
                selected = [str(cutoff)[:10]]
                if provider == "TDCC":
                    unknown.append({"code": "SNAPSHOT_ENDPOINT_CANNOT_BACKFILL_HISTORY",
                        "provider": provider, "dataset": dataset, "start": str(start), "cutoff": str(cutoff)})
                if provider == "NDC" and not spec.get("request_url"):
                    unknown.append({"code": "NDC_CURRENT_PUBLICATION_LINK_RECHECK_REQUIRED",
                        "provider": provider, "dataset": dataset})
            if selected is None:
                lo = max(_period_bounds(start)[0], dt.date.fromisoformat(first)) if first else _period_bounds(start)[0]
                selected = _periods(str(lo), cutoff, query_frequency) if lo <= _period_bounds(cutoff)[1] else []
            for item in selected:
                period = str(item.get("period")) if isinstance(item, Mapping) else str(item)
                task = dict(base, period=period, period_start=str(_period_bounds(period)[0]),
                            period_end=str(_period_bounds(period)[1]), period_mode="CONTENT_OBSERVED" if is_snapshot else "REQUESTED")
                try:
                    route_period = period.replace("-Q", "") if provider == "MOPS" and dataset in catalog.REPORT else period
                    if catalog_discovery:
                        url, payload = spec.get("request_url", NDC_PUBLICATION_INDEX), None
                    elif provider == "FinMind_Free" and dataset == "TaiwanStockPrice":
                        url, payload = old.route(provider, "price_" + entity, period)
                    elif provider == "FinMind_Backer" and dataset in catalog.FM:
                        url, payload = catalog.request(provider, dataset, period, entity if mode == "ENTITY_RANGE" else "")
                    else:
                        url, payload = old.route(provider, dataset, route_period, route_scope)
                    if spec.get("request_url"):
                        permitted = "www.ndc.gov.tw" if catalog_discovery else "ws.ndc.gov.tw"
                        _need(provider == "NDC" and urlsplit(spec["request_url"]).hostname == permitted, "URL_OVERRIDE_SCOPE")
                        url = spec["request_url"]
                    _checked_url(url)
                    task["request"] = {"url": url, "method": "POST" if payload else "GET",
                        "body": payload.decode("utf-8") if payload else None}
                    task["request_url"] = url
                    tasks.append(task)
                except (ValueError, KeyError, StopIteration) as exc:
                    unknown.append({"code": _error_code(exc), "provider": provider, "dataset": dataset, "period": period})
        except (ValueError, KeyError, ImportError, AttributeError) as exc:
            unknown.append({"code": _error_code(exc), "provider": spec.get("provider"), "dataset": spec.get("dataset")})
        return {"tasks": tasks, "unknown": unknown}


def _checked_url(url):
    u = urlsplit(url)
    _need(u.scheme == "https" and u.hostname in HOSTS and not u.username and not u.password
          and u.port in (None, 443), "REQUEST_HOST_NOT_APPROVED")
    _need(not any(k.lower() in ("token", "access_token", "authorization", "api_key")
                  for k, _ in parse_qsl(u.query)), "TOKEN_IN_URL_FORBIDDEN")
    return u


def _token(provider, environment):
    # Preserve all previously used optional Secret names; no new credential is
    # required. A token's name never proves its current paid capabilities.
    choices = (("FINMIND_BACKER_TOKEN",) if provider == "FinMind_Backer"
               else ("FINMIND_FREE_TOKEN",))
    if not environment.get("GITHUB_ACTIONS"):
        choices += ("FINMIND_TOKEN", "FINMIND_API_TOKEN")
    return next((environment.get(name, "").strip() for name in choices
                 if environment.get(name, "").strip()), "")


class HttpClient:
    """One bounded attempt, no hidden retries or redirects; retain error bodies.

    Root must debit the shared FinMind account before calling this method.  A
    Backer role is not permission evidence: the per-dataset response is inspected.
    ``connection_factory`` is injectable for deterministic, network-free tests.
    """

    def __init__(self, *, timeout=40, max_bytes=100_000_000, environment=None, connection_factory=None):
        self.timeout = timeout; self.max_bytes = max_bytes
        self.environment = os.environ if environment is None else environment
        self.connection_factory = connection_factory or http.client.HTTPSConnection

    def request(self, task):
        req = task["request"]; url = req["url"]; u = _checked_url(url)
        headers = {"User-Agent": "Mozilla/5.0 (compatible; JarvisBronzeR5/1.0)", "Accept-Encoding": "identity"}
        payload = req.get("body")
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        if payload is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        if u.hostname == "mopsfin.twse.com.tw":
            headers["Referer"] = "https://mopsfin.twse.com.tw/"
        token = ""
        if task["provider"] in ("FinMind_Free", "FinMind_Backer"):
            _need(u.hostname == "api.finmindtrade.com", "FINMIND_HOST_MISMATCH")
            token = _token(task["provider"], self.environment)
            _need(token, "TOKEN_MISSING_EXISTING_CREDENTIAL_REQUIRED")
            headers["Authorization"] = "Bearer " + token
        connection = self.connection_factory(u.hostname, timeout=self.timeout)
        try:
            connection.request(req.get("method", "GET"), u.path + (("?" + u.query) if u.query else ""),
                               body=payload, headers=headers)
            response = connection.getresponse()
            body = response.read(self.max_bytes + 1)
            # Never place an echoed credential in a general evidence artifact.
            if token and token.encode() in body:
                raise ValueError("SENSITIVE_RESPONSE_REQUIRES_RESTRICTED_QUARANTINE")
            safe_headers = {k.lower(): v for k, v in response.getheaders()
                            if k.lower() in ("content-type", "content-length", "last-modified", "etag",
                                             "date", "retry-after", "content-encoding")}
            complete = len(body) <= self.max_bytes
            if safe_headers.get("content-length", "").isdigit():
                complete = complete and int(safe_headers["content-length"]) == len(body)
            return {"status": response.status, "headers": safe_headers, "body": body,
                    "request_url": url, "observed_at": _stamp(), "complete": complete,
                    "truncated": len(body) > self.max_bytes}
        finally:
            connection.close()


def _error_code(exc):
    value = str(exc)
    if isinstance(exc, ImportError):
        return "VENDOR_IMPORT_UNAVAILABLE"
    return value if re.fullmatch(r"[A-Z][A-Z_0-9]{1,90}", value) else type(exc).__name__.upper()


def _result(task, body):
    return {"provider": task.get("provider"), "dataset": task.get("dataset"), "support": "RAW_CAPTURE",
        "status": "ISSUE", "eligible_for_acceptance": False, "rows": [], "row_count": 0,
        "key_fields": [], "date_field": "__period", "actual_periods": [],
        "content_sha256": _sha(body), "raw_sha256": _sha(body), "diagnostics": [],
        "request_period": task.get("period"), "raw_preservation_required": True,
        "global_completeness": "NOT_EVALUATED", "pit_verified": False}


def _finish(out, rows, keys, *, periods, evidence, transform_ready=True):
    _need(rows, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
    _need(keys and all(all(k in row and row[k] not in (None, "") for k in keys) for row in rows), "NATIVE_KEY_MISSING")
    tuples = [tuple(str(row[k]) for k in keys) for row in rows]
    _need(len(set(tuples)) == len(tuples), "DUPLICATE_NATIVE_KEY")
    _need(periods, "CONTENT_PERIOD_UNPROVEN")
    out.update(status="PARSED", support="PARSED", eligible_for_acceptance=True, rows=rows,
        row_count=len(rows), key_fields=keys, actual_periods=sorted(set(periods)),
        period_start=min(periods), period_end=max(periods), observed_latest=max(periods),
        native_key_sha256=_sha(_encode(sorted(tuples))), scope_evidence=evidence,
        transform_ready=transform_ready)
    return out


def _check_requested(task, dates):
    if task.get("period_mode") == "CONTENT_OBSERVED":
        cutoff = _period_bounds(str(task.get("requested_cutoff", task["period"]))[:10])[1]
        _need(all(_period_bounds(str(d))[0] <= cutoff for d in dates), "CONTENT_AFTER_CUTOFF")
    else:
        lo, hi = _period_bounds(task["period"])
        _need(all(lo <= dt.date.fromisoformat(d if len(d) == 10 else d + "-01") <= hi for d in dates), "CONTENT_PERIOD_MISMATCH")


def _column_names(fields):
    return [f"{i:03d}:{field}" for i, field in enumerate(fields)]


def _market(task, body, out):
    obj = _json(body); _need(isinstance(obj, dict), "MARKET_JSON_OBJECT_REQUIRED")
    _need(obj.get("stat") in (None, "ok", "OK"), "OFFICIAL_ERROR_OR_EMPTY_UNPROVEN")
    tables = obj.get("tables")
    if tables is None:
        # Explicit labelled fields/data variants only. Historical aaData without
        # its official field contract remains raw evidence, not guessed columns.
        _need("fields" in obj and "data" in obj, "HISTORICAL_LAYOUT_REQUIRES_CONTRACT")
        tables = [obj]
    _need(isinstance(tables, list), "TABLES_FORMAT")
    choices = []
    for i, table in enumerate(tables):
        if not isinstance(table, dict):
            continue
        fields = table.get("fields", [])
        if not isinstance(fields, list) or not all(isinstance(f, str) for f in fields):
            continue
        signature = " ".join(fields) + " " + str(table.get("title", ""))
        if not re.search(MARKET_CUES[task["dataset"]], signature):
            continue
        code_index = next((n for n, f in enumerate(fields) if re.search("代號|代碼", _clean(f))), None)
        if task["dataset"] == "indices":
            code_index = next((n for n, f in enumerate(fields) if _clean(f) in ("指數", "指數名稱")), None)
        if code_index is None:
            continue
        choices.append((i, table, fields, code_index))
    _need(len(choices) == 1, "PRIMARY_TABLE_MISSING_OR_AMBIGUOUS")
    i, table, fields, code_index = choices[0]
    native_rows = table.get("data")
    _need(isinstance(native_rows, list) and native_rows, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
    _need(all(isinstance(r, list) and len(r) == len(fields) and
              all(v is None or isinstance(v, (str, int, float, bool)) for v in r) for r in native_rows), "ROW_WIDTH_OR_CELL")
    if "totalCount" in table:
        _need(str(table["totalCount"]).isdigit() and int(table["totalCount"]) == len(native_rows), "TRUNCATED_RESPONSE")
    groups = table.get("groups") or []
    if groups:
        _need(all(isinstance(g, dict) and isinstance(g.get("span"), int) and g["span"] > 0 for g in groups)
              and sum(g["span"] for g in groups) == len(fields), "COLUMN_GROUPS")
    paths, dates = [], []
    prefix = ["tables", i] if "tables" in obj else []
    for path, value in ((prefix + ["date"], table.get("date")), (["date"], obj.get("date"))):
        if value:
            dates.append(_day(value)); paths.append((path, value))
    for title in (table.get("title", ""), obj.get("title", "")):
        found = re.search(r"(\d{2,4}[年/.-]\d{1,2}[月/.-]\d{1,2}日?)", _clean(title))
        if found:
            dates.append(_day(found.group(1)))
    _need(len(set(dates)) == 1, "CONTENT_DATE_MISSING_OR_CONFLICT")
    period = dates[0]; _check_requested(task, [period])
    if (task['provider']=='TWSE' and task['dataset']=='lending' and not _clean(native_rows[-1][0])):
        from .performance import lending
        out['lending_total']=lending(table)
        native_rows=native_rows[:-1]
    names = _column_names(fields)
    rows = [dict(zip(names, r), __period=period) for r in native_rows]
    codefield = names[code_index]
    _need(all(_clean(row[codefield]) for row in rows), "NATIVE_KEY_EMPTY")
    out.update(raw_fields=fields, fields=names, column_groups=groups,
        records_path=prefix + ["data"], fields_path=prefix + ["fields"],
        raw_key_fields=[codefield], raw_capture_tables=[n for n in range(len(tables)) if n != i],
        parsed_scope="SECURITY_ROWS" if task["dataset"] == "prices_indices" else "PRIMARY_NATIVE_TABLE")
    if paths:
        out["metadata_date_path"], rawdate = paths[0]
        out["date_format"] = _date_format(rawdate)
    if "totalCount" in table:
        out["total_count_path"] = prefix + ["totalCount"]
        out["total_count_coerce_int"] = True
    if "stat" in obj:
        out.update(success_path=["stat"], success_values=["ok", "OK"])
    semantic = len(fields) == len(set(fields)) or bool(groups)
    if not semantic:
        out["diagnostics"].append({"code": "POSITIONAL_FIELDS_RETAINED_SEMANTIC_GROUPS_UNVERIFIED", "severity": "DOWNSTREAM_HOLD"})
    return _finish(out, rows, ["__period", codefield], periods=[period],
        evidence={"format": "JSON_TABLE", "table_index": i, "date_source": "RESPONSE_METADATA_OR_TITLE",
                  "group_labels": groups, "complete_table_count": len(native_rows)}, transform_ready=semantic)


def _taifex(task, body, out):
    _need(task["dataset"] in ("fut", "opt"), "TAIFEX_EXTRA_REQUIRES_NATIVE_CONTRACT")
    text, encoding = _decode(body)
    raw = [r for r in csv.reader(io.StringIO(text)) if any(str(c).strip() for c in r)]
    _need(len(raw) >= 2, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
    raw_fields = raw[0]; fields = [f.strip().lstrip("\ufeff") for f in raw_fields]
    _need(len(fields) == len(set(fields)) and all(fields), "CSV_HEADER_DUPLICATE")
    trailing_empty = (all(len(r) == len(fields) + 1 and r[-1] == "" for r in raw[1:]))
    if trailing_empty:
        # An observed TAIFEX format ends every data row with one extra comma.
        # Preserve the extra empty source cell and record the contract variant.
        fields.append("__source_trailing_empty_0")
    _need(all(len(r) == len(fields) for r in raw[1:]), "CSV_ROW_WIDTH")
    def find(pattern, required=True):
        found = [f for f in fields if re.fullmatch(pattern, f)]
        _need(len(found) <= 1 and (bool(found) or not required), "TAIFEX_NATIVE_FIELD_REQUIRED")
        return found[0] if found else None
    day = find(r"(?:交易)?日期|Date")
    contract = find(r"契約(?:代號)?|商品(?:代號)?|Contract")
    maturity = find(r"到期月份(?:\(週別\))?|契約月份(?:\(週別\))?|ContractMonth\(Week\)")
    session = find(r"交易時段|交易盤別|TradingSession", required=False)
    keys = [day, contract, maturity]
    if task["dataset"] == "opt":
        keys.extend((find(r"履約價|StrikePrice"), find(r"買賣權|Call/?Put")))
    else:
        _need(not any("履約價" in f for f in fields), "TAIFEX_CONTRACT_KIND_MISMATCH")
    if session:
        keys.append(session)
    elif not task.get("scope_complete_evidence"):
        out["diagnostics"].append({"code": "HISTORICAL_SESSION_SEMANTICS_UNPROVEN", "severity": "HOLD"})
    rows = [dict(zip(fields, r)) for r in raw[1:]]
    dates = []
    for row in rows:
        row["__period"] = _day(row[day]); dates.append(row["__period"])
    _check_requested(task, dates)
    out.update(fields=fields, raw_key_fields=keys, raw_date_field=day, date_format=_date_format(rows[0][day]),
               encoding=encoding, csv_strip_headers=True, actual_sessions=sorted({r[session].strip() for r in rows}) if session else [],
               trading_day_rule="USE_SOURCE_TRADING_DATE_NEVER_CALENDAR_REALLOCATION")
    if trailing_empty:
        out["csv_trailing_empty_fields"] = 1
    _finish(out, rows, keys, periods=dates, evidence={"format": "CSV", "date_field": day,
        "session_field": session, "source_session_values_preserved": True})
    if not session and not task.get("scope_complete_evidence"):
        out["eligible_for_acceptance"] = False
    return out


def _mops(task, body, out):
    _need(task["dataset"] in ("sii", "otc"), "MOPS_FILING_NATIVE_LINES_REQUIRE_CONTRACT")
    _need(task.get("unit") == "TWD_1000", "MOPS_NATIVE_UNIT_MISMATCH")
    revenue = _module("revenue"); text, encoding = _decode(body)
    receipt = revenue.monthly(task["dataset"], task["period"], text, task.get("route_scope", ""))
    rows = []
    for tr in re.findall(r"<tr\b[^>]*>(.*?)</tr>", text, re.S | re.I):
        cells = [revenue.text(v) for v in re.findall(r"<td\b[^>]*>(.*?)</td>", tr, re.S | re.I)]
        if len(cells) == len(revenue.HEAD) and re.fullmatch(r"[0-9]{4,6}", cells[0]):
            rows.append(dict(zip(revenue.HEAD, cells), __period=receipt["period"]))
    _need(len(rows) == receipt["rows"], "MOPS_EXTRACTION_DISAGREEMENT")
    out.update(fields=revenue.HEAD, unit="TWD_1000", issued=receipt["issued"],
        partition=receipt["partition"], encoding=encoding, vendor_content_sha256=receipt["content_sha"])
    return _finish(out, rows, ["__period", "公司代號"], periods=[receipt["period"]],
        evidence={"format": "MOPS_REVENUE_HTML", "market": task["dataset"], "partition": receipt["partition"],
                  "issued": receipt["issued"], "period_in_title": True, "unit_in_content": "TWD_1000"})


def _tdcc(task, body, out):
    _need(task["dataset"] == "distribution", "TDCC_EXTRA_REQUIRES_NATIVE_CONTRACT")
    native = _json(body); _need(isinstance(native, list) and native, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
    rows, dates = [], []
    needed = {"資料日期", "證券代號", "持股分級", "人數", "股數"}
    raw_date = None
    for raw in native:
        _need(isinstance(raw, dict), "TDCC_ROW_SHAPE")
        row = {k.lstrip("\ufeff"): v for k, v in raw.items()}
        _need(len(row) == len(raw) and needed <= set(row), "TDCC_FIELDS")
        for field in ("人數", "股數"):
            _need(re.fullmatch(r"[+-]?\d+(?:,\d{3})*", str(row[field]).strip()) is not None, "TDCC_INTEGER")
        _need(str(row["證券代號"]).strip(), "TDCC_SECURITY_MISSING")
        _need(str(row["持股分級"]).strip().isdigit() and 1 <= int(row["持股分級"]) <= 17, "TDCC_LEVEL")
        row["__period"] = _day(row["資料日期"]); dates.append(row["__period"])
        rows.append(row)
        raw_date = raw_date or next(k for k in raw if k.lstrip("\ufeff") == "資料日期")
    _need(len(set(dates)) == 1, "TDCC_MIXED_SNAPSHOT_DATES")
    _check_requested(dict(task, period_mode="CONTENT_OBSERVED"), dates)
    levels = {}
    for row in rows:
        levels.setdefault(str(row["證券代號"]).strip(), []).append(int(row["持股分級"]))
    _need(all(set(v) == set(range(1, 18)) and len(v) == 17 for v in levels.values()), "TDCC_LEVELS_INCOMPLETE")
    # Retain level 16 adjustment. Its sign equation must be independently
    # established; never change it to force an assumed sum formula to pass.
    out.update(fields=list(native[0]), raw_key_fields=["證券代號", "持股分級"],
        raw_date_field=raw_date, date_format=_date_format(native[0][raw_date]),
        actual_snapshot_date=dates[0], raw_capture_history="NOT_PROVEN_BY_LATEST_ENDPOINT",
        aggregate_reconciliation="LEVEL16_SIGN_CONTRACT_REQUIRED")
    return _finish(out, rows, ["__period", "證券代號", "持股分級"], periods=dates,
        evidence={"format": "JSON_LIST", "date_field": raw_date, "levels": list(range(1, 18)),
                  "query_date_is_not_data_date": True})


def _ndc(task, body, out):
    _need(task["dataset"] == "business", "NDC_DATASET_UNSUPPORTED")
    ndc = _module("ndc"); tables = ndc.parse_bundle(body)
    rows, series, periods, bundle_periods = [], [], [], []
    for table in tables:
        bundle_periods.extend(table["rows"])
        for index, field in enumerate(table["header"][1:], 1):
            if not field:
                continue
            present = []
            for period, values in sorted(table["rows"].items()):
                value = values[index]
                if value in (None, "", "-", "--", "…", "..."):
                    continue
                rows.append({"table": table["name"], "column_index": index, "series": field,
                             "value": value, "__period": period, "parser_row": table["row_numbers"][period]})
                present.append(period); periods.append(period)
            series.append({"table": table["name"], "column_index": index, "series": field,
                           "first": min(present) if present else None, "last": max(present) if present else None})
    _check_requested(dict(task, period_mode="CONTENT_OBSERVED"), bundle_periods)
    out.update(series=series, vintage="CURRENT_PUBLISHED_VALUES_MAY_BE_REVISED",
               historical_vintages_reconstructed=False, fixed_2000_floor_applied=False,
               bundle_period_start=min(bundle_periods), bundle_period_end=max(bundle_periods),
               coverage_periods=sorted(set(bundle_periods)),
               native_count_unit="SOURCE_CELLS", parser_count_unit="NONEMPTY_MONTH_SERIES_CELLS")
    _finish(out, rows, ["table", "column_index", "__period"], periods=periods,
        evidence={"format": "NDC_ZIP_XLSX_CSV", "period_source": "ACTUAL_NONEMPTY_CELLS", "series": series})
    hint = task.get("published_period_hint")
    out["publication_freshness"] = "UNKNOWN_NO_PUBLICATION_EVIDENCE"
    if hint:
        out["publication_freshness"] = "MATCHES_LATEST_OBSERVED_ANNOUNCEMENT" if max(periods) >= hint else "BEHIND_OBSERVED_ANNOUNCEMENT"
        out["published_period_hint"] = hint
        if max(periods) < hint:
            out["diagnostics"].append({"code": "ANNOUNCEMENT_AHEAD_OF_BUNDLE", "severity": "HOLD"})
    return out


class _NdcLinks(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.links = []; self.current = None; self.page_text = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "a":
            fields = dict(attrs)
            self.current = [fields.get("href", ""), [], fields.get("title", "")]

    def handle_data(self, data):
        self.page_text.append(data)
        if self.current is not None:
            self.current[1].append(data)

    def handle_endtag(self, tag):
        if tag.lower() == "a" and self.current is not None:
            href, chunks, title = self.current
            self.links.append((href, _clean(" ".join(chunks) + " " + title)))
            self.current = None


def _announcement_period(text):
    match = re.search(r"(?<!\d)(\d{3,4})年\s*(\d{1,2})月", text)
    if not match:
        return None
    y, month = map(int, match.groups())
    if y < 1911:
        y += 1911
    try:
        return dt.date(y, month, 1).strftime("%Y-%m")
    except ValueError:
        return None


def discover_ndc_downloads(raw, page_url):
    """Discover only links actually present in an official NDC page, without I/O.

    Index and article visits are separate coordinator tasks. Ambiguous attachment
    choices remain a listed backlog; URLs/query tokens are never reconstructed.
    """
    u = _checked_url(page_url)
    _need(u.hostname == "www.ndc.gov.tw", "NDC_CATALOG_AUTHORITY")
    text, encoding = _decode(raw); parser = _NdcLinks(); parser.feed(text)
    page_text = _clean(" ".join(parser.page_text))
    _need("景氣" in page_text, "NDC_CATALOG_CONTEXT_UNPROVEN")
    articles, downloads, unsupported = [], [], []
    seen = set()
    for href, title in parser.links:
        if not href:
            continue
        url = urljoin(page_url, href); p = urlsplit(url)
        if url in seen or p.scheme != "https" or p.username or p.password:
            continue
        seen.add(url)
        if p.hostname == "www.ndc.gov.tw" and (re.fullmatch(r"/nc_332_\d+", p.path) or
                                                 p.path.lower().endswith("/news_content.aspx")) and "景氣" in title:
            articles.append({"url": url, "title": title, "period_hint": _announcement_period(title)})
        if p.hostname != "ws.ndc.gov.tw":
            continue
        attrs = dict(parse_qsl(p.query)); icon = attrs.get("icon", "").lower()
        extension = (re.search(r"\.(zip|xlsx|ods|pdf)$", p.path, re.I) or
                     re.fullmatch(r"\.(zip|xlsx|ods|pdf)", icon, re.I))
        if not extension:
            continue
        record = {"url": url, "title": title, "extension": extension.group(1).lower(),
                  "period_hint": _announcement_period(title) or _announcement_period(page_text)}
        if record["extension"] in ("zip", "xlsx") and re.search(r"景氣|指標|數列|數據|資料|附件", title):
            downloads.append(record)
        else:
            unsupported.append(record)
    return {"source_url": page_url, "source_sha256": _sha(raw), "encoding": encoding,
            "articles": articles, "downloads": downloads, "unsupported_attachments": unsupported,
            "observed_page_period_hint": _announcement_period(page_text)}


def _ndc_catalog(task, body, out):
    url = task["request"]["url"]
    catalog = discover_ndc_downloads(body, url)
    registry = SourceRegistry(); cutoff = task["requested_cutoff"]
    evidence = {"source_url": url, "source_sha256": _sha(body), "parent": task.get("catalog_evidence")}
    articles = catalog["articles"]
    dated = [x for x in articles if x["period_hint"]]
    if dated:
        latest = max(x["period_hint"] for x in dated)
        selected = [x for x in dated if x["period_hint"] == latest]
    else:
        selected = articles
    discovery_tasks, download_tasks = [], []
    for article in selected:
        spec = {"provider": "NDC", "dataset": "publication_catalog", "frequency": "DAY",
                "api_mode": "CATALOG_DISCOVERY", "entity": _sha(article["url"].encode())[:20],
                "request_url": article["url"], "catalog_evidence": evidence,
                "published_period_hint": article["period_hint"]}
        discovery_tasks.extend(registry.plan(spec, cutoff, cutoff)["tasks"])
    if len(catalog["downloads"]) == 1:
        entry = catalog["downloads"][0]
        spec = {"provider": "NDC", "dataset": "business", "frequency": "MONTH",
                "api_mode": "PUBLISHED_BUNDLE", "entity": "all", "request_url": entry["url"],
                "catalog_evidence": evidence, "catalog_entry_id": _sha(entry["url"].encode()),
                "published_period_hint": task.get("published_period_hint") or entry["period_hint"]}
        download_tasks.extend(registry.plan(spec, cutoff, cutoff)["tasks"])
    elif len(catalog["downloads"]) > 1:
        out["diagnostics"].append({"code": "NDC_ATTACHMENT_CHOICE_AMBIGUOUS", "severity": "HOLD"})
    _need(articles or catalog["downloads"] or catalog["unsupported_attachments"], "NDC_PUBLICATION_LINKS_NOT_FOUND")
    out.update(status="DISCOVERED", support="CATALOG", catalog_evidence=evidence,
               discovered_catalog_tasks=discovery_tasks, discovered_download_tasks=download_tasks,
               observed_links=catalog, global_completeness="NOT_EVALUATED")
    return out


def _finmind(task, body, out):
    obj = _json(body); _need(isinstance(obj, dict) and obj.get("status") == 200, "FINMIND_API_ERROR_OR_CAPABILITY_UNPROVEN")
    native = obj.get("data"); _need(isinstance(native, list) and native, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
    dataset = task["dataset"]
    if dataset.startswith("price_"):
        dataset = "TaiwanStockPrice"
    catalog = _module("catalog"); contract = catalog.FM.get(dataset)
    _need(contract is not None, "FINMIND_NATIVE_CONTRACT_MISSING")
    family, mode, keys = contract
    _need(all(isinstance(r, dict) and set(keys) <= set(r) for r in native), "FINMIND_NATIVE_FIELDS")
    _need("date" in keys, "FINMIND_NONDATE_PERIOD_REQUIRES_CONTRACT")
    if dataset in ("TaiwanStockPrice", "TaiwanStockPriceAdj"):
        _need(all("close" in r for r in native), "FINMIND_PRICE_FIELD")
    rows, dates = [], []
    for raw in native:
        row = dict(raw); row["__period"] = _day(row["date"])
        dates.append(row["__period"]); rows.append(row)
    if mode != "SNAPSHOT":
        _check_requested(task, dates)
    else:
        _check_requested(dict(task, period_mode="CONTENT_OBSERVED"), dates)
    entityfield = next((k for k in ("stock_id", "futures_id", "option_id", "name") if k in keys), None)
    if task.get("entity", "all") != "all":
        _need(entityfield is not None and all(str(r[entityfield]) == str(task["entity"]) for r in rows), "FINMIND_ENTITY_MISMATCH")
    if task["provider"] == "FinMind_Free":
        _need(task.get("entity", "all") != "all", "FREE_ENTITY_REQUIRED")
    out.update(fields=sorted(set().union(*(r.keys() for r in native))), raw_key_fields=keys,
        raw_date_field="date", date_format="ISO", records_path=["data"], success_path=["status"],
        success_values=[200], entity_field=entityfield, shared_account_quota_required=True,
        effective_dataset=dataset, capability="RESPONSE_PROVES_ONLY_THIS_DATASET_AND_SCOPE")
    if family == "adjusted":
        out.update(vintage="CURRENT_ADJUSTED_HISTORY", pit_verified=False)
        out["diagnostics"].append({"code": "BACK_ADJUSTED_VALUES_NOT_HISTORICAL_PIT_PRICES", "severity": "DOWNSTREAM_HOLD"})
    return _finish(out, rows, keys, periods=dates, evidence={"format": "FINMIND_JSON",
        "api_mode": mode, "dataset": dataset, "entity": task.get("entity", "all")},
        transform_ready=family != "adjusted")


def inspect_payload(task, body, response=None):
    """Inspect bytes while preserving unsupported/failed payloads for quarantine.

    Pass the HttpClient response as ``response`` so HTTP/truncation failures are
    explicitly rejected. An offline legacy object may omit this metadata; that
    does not supply provenance or an official expected population.
    """
    _need(isinstance(body, bytes), "BODY_BYTES_REQUIRED")
    out = _result(task, body)
    try:
        response = response or {}
        status = response.get("status", task.get("http_status", 200))
        _need(status == 200, "HTTP_" + str(status))
        _need(response.get("complete", task.get("response_complete", True)) is True, "TRUNCATED_HTTP_RESPONSE")
        _need(body, "EMPTY_IS_NOT_OFFICIAL_UNAVAILABLE")
        provider = _provider(task["provider"])
        if provider == "NDC" and task["dataset"] == "publication_catalog":
            return _ndc_catalog(task, body, out)
        parsers = {"TWSE": _market, "TPEx": _market, "TAIFEX": _taifex, "MOPS": _mops,
                   "TDCC": _tdcc, "NDC": _ndc, "FinMind_Free": _finmind, "FinMind_Backer": _finmind}
        parsed = parsers[provider](task, body, out)
        if provider in ("TWSE", "TPEx", "TDCC", "FinMind_Free", "FinMind_Backer"):
            parsed["encoding"] = _decode(body)[1]
            if parsed["encoding"] != "utf-8-sig":
                parsed["diagnostics"].append({"code": "NATIVE_ENCODING_RECOGNIZED", "severity": "INFO",
                    "level": "L1", "encoding": parsed["encoding"], "raw_mutated": False})
        parsed["coverage_contract"] = coverage_contract(task, body, parsed)
        parsed["coverage_partitions"] = ([{"scope": parsed["coverage_scope"], "contract": parsed["coverage_contract"]}]
                                         if parsed["coverage_contract"] is not None else [])
        if parsed["coverage_contract"] is None:
            parsed["diagnostics"].append({"code": "INDEPENDENT_COVERAGE_PARSER_NOT_AVAILABLE", "severity": "HOLD"})
            parsed["eligible_for_acceptance"] = False
        return parsed
    except Exception as exc:
        out["diagnostics"].append({"code": _error_code(exc), "severity": "HOLD"})
        out.update(status="ISSUE", eligible_for_acceptance=False)
        return out


def coverage_contract(task, body, parsed):
    """Contract for coverage.py to independently re-read *original* response bytes.

    Coverage independently decodes HTML/XLSX/ZIP from the preserved raw bytes.
    Title-only JSON dates return None until there is a reviewed decoder.
    A result's contract never proves historical
    retention, full-source coverage, latest publication, or downstream readiness.
    """
    if parsed.get("status") != "PARSED" or not parsed.get("eligible_for_acceptance"):
        return None
    provider = task["provider"]
    base = {k: task[k] for k in SCOPE_FIELDS if k not in ("period", "entity")}
    if provider == "MOPS":
        base.update(format="mops-html", scope_complete=True, pagination="NONE",
                    partition=parsed["partition"], key_fields=["公司代號"], required_fields=["公司代號"],
                    date_field="__period", date_format="MONTH", encoding=parsed["encoding"], raw_sha256=_sha(body))
        parsed["coverage_scope"] = _scope(task, parsed["actual_periods"][0])
        return base
    if provider == "NDC":
        base.update(format="ndc-zip", scope_complete=True, pagination="NONE", bundle_full_scope=True,
                    key_fields=["table", "row", "column"], required_fields=["table", "row", "column"],
                    raw_sha256=_sha(body))
        parsed["coverage_scope"] = _scope(task, parsed["bundle_period_start"] + "~" + parsed["bundle_period_end"])
        return base
    if not parsed.get("date_format"):
        return None
    actual = parsed["actual_periods"]
    if len(actual) != 1:
        return None  # split/review multi-period files before scalar partition acceptance.
    contract = base
    contract.update(scope_complete=True, pagination="NONE", format="csv" if provider == "TAIFEX" else "json",
                    key_fields=list(parsed["raw_key_fields"]), required_fields=list(parsed["raw_key_fields"]),
                    date_format=parsed["date_format"], records_path=parsed.get("records_path", []))
    if provider in ("TWSE", "TPEx"):
        if not parsed.get("metadata_date_path"):
            return None
        if parsed.get('lending_total'):
            contract['lending_total']=parsed['lending_total']
        contract.update(fields_path=parsed["fields_path"], fields_mode="POSITIONAL",
                        metadata_date_path=parsed["metadata_date_path"])
    else:
        contract["date_field"] = parsed["raw_date_field"]
        if contract["date_field"] not in contract["required_fields"]:
            contract["required_fields"].append(contract["date_field"])
    for name in ("total_count_path", "total_count_coerce_int", "success_path", "success_values", "entity_field", "encoding", "csv_strip_headers", "csv_trailing_empty_fields"):
        if name in parsed and parsed[name] is not None:
            contract[name] = parsed[name]
    # Every native column/value is covered by the independent row hash. Native
    # fields are not substituted with the adapter's derived/normalized records.
    contract["raw_sha256"] = _sha(body)
    parsed["coverage_scope"] = _scope(task, actual[0])
    return contract


def provider_failure(task, body, response):
    """Classify provider transport/API errors without changing response bytes.

    FinMind documents 402 as a shared quota limit, not an expired subscription.
    A 403 'ip banned' has a temporary 30-minute origin/IP scope. TokenIllegal and
    TokenLevelTooLow must not be blindly retried. Unrecognized 4xx remain a
    request-level review; never label absence from an HTTP code.
    """
    provider = task.get('provider', '')
    status = response.get('status', 0)
    error = dict(http_status=status, effective_status=status, code=None, level=None,
                 scope='TASK', action=None, retry_after_seconds=None,
                 official_absence=False)
    payload = {}
    if provider.startswith('FinMind_') and isinstance(body, bytes) and len(body) <= 32768:
        try:
            parsed = _json(body)
            if isinstance(parsed, dict):
                payload = parsed
        except (ValueError, UnicodeError):
            pass
    api_status = payload.get('status')
    if type(api_status) is int and api_status != 200:
        error['effective_status'] = api_status
    effective = error['effective_status']
    # Only use known, provider-published messages. Never persist an arbitrary
    # echoed error text that could contain credentials.
    message = str(payload.get('msg', ''))
    if provider.startswith('FinMind_'):
        if 'TokenIllegal' in message:
            return dict(error, code='FINMIND_TOKEN_INVALID', level='L3', scope='PROVIDER',
                        action='PAUSE_PROVIDER_UNTIL_EXISTING_CREDENTIAL_RECOVERED')
        if 'TokenLevelTooLow' in message:
            return dict(error, code='FINMIND_DATASET_CAPABILITY_INSUFFICIENT', level='L3', scope='DATASET',
                        action='PAUSE_DATASET_KEEP_OTHER_CAPABILITIES')
        if effective == 402:
            return dict(error, code='FINMIND_SHARED_QUOTA', level='L1', scope='FinMind_shared',
                        action='DEFER_SHARED_ACCOUNT', retry_after_seconds=3600)
        if effective == 403 and message.strip().lower() == 'ip banned':
            return dict(error, code='FINMIND_IP_TEMPORARILY_BANNED', level='L1', scope='FinMind_shared',
                        action='DEFER_SHARED_ACCOUNT', retry_after_seconds=1800)
    if effective in (401, 403):
        return dict(error, code='SOURCE_AUTH_OR_ACCESS_DENIED', level='L3', scope='PROVIDER',
                    action='PAUSE_AFFECTED_PROVIDER')
    if effective == 429:
        return dict(error, code='SOURCE_RATE_LIMIT', level='L1',
                    scope='FinMind_shared' if provider.startswith('FinMind_') else 'PROVIDER',
                    action='BOUNDED_BACKOFF', retry_after_seconds=900)
    if effective == 0 or (type(effective) is int and effective >= 500):
        return dict(error, code='SOURCE_TEMPORARY_FAILURE', level='L1', action='BOUNDED_BACKOFF')
    if effective != 200:
        return dict(error, code='SOURCE_REQUEST_REVIEW', level='L2', action='QUARANTINE_TASK')
    return error
