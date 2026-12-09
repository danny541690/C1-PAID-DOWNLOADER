"""Typed evidence replay. Search candidates and authentic original bytes are separate."""
from collections import Counter, defaultdict
from datetime import date, timedelta
from io import BytesIO
from zipfile import ZipFile
import gzip
import json
import re

from . import r125_controller as io, r125_index, r125_p4_evidence as p4, r125_p4_rules, r125_p5_rules as rules
from . import r125_p2_rules, r125_p3_contracts as bronze
from .integration_pilot import digest, encode
from .r122_intake import require

FEE = r125_p2_rules.FEE
FEE_DATES = ("2026-09-19", "2026-10-20")


def document(drive, ref):
    raw = io.exact_bytes(drive, ref)
    return json.loads(gzip.decompress(raw) if raw.startswith(b"\x1f\x8b") else raw)


class Originals:
    def __init__(self, drive, roster):
        self.drive = drive
        self.roster = {r["evidence_id"]: r for r in roster}
        require(len(self.roster) == len(roster), "P5_DUPLICATE_ARCHIVE_EVIDENCE_ID")
        self.archives = {}
        self.read_ids = set()

    def get(self, ident):
        entry = self.roster[ident]
        ref = entry["archive"]
        if ref["id"] not in self.archives:
            self.archives[ref["id"]] = (ref, ZipFile(BytesIO(io.exact_bytes(self.drive, ref))))
        held, archive = self.archives[ref["id"]]
        require(held == ref, "P5_OFFICIAL_ARCHIVE_REF_CHANGED")
        raw = archive.read(entry["member"])
        require(digest(raw) == entry["member_sha256"] and ref["sha256"] == entry["archive_sha256"],
                "P5_OFFICIAL_MEMBER_CHANGED")
        self.read_ids.add(ident)
        return entry, raw

    def named(self, key):
        return [self.get(r["evidence_id"]) for r in self.roster.values() if r["source_key"] == key]

    def records(self):
        return [self.roster[k] for k in sorted(self.read_ids)]


def post_section(raw, day):
    text = raw.decode("utf-8")
    match = re.search(r'<h4[^>]* id="' + re.escape(day) + r'"[^>]*>.*?(?=<h[234][\s>]|</article>)', text, re.S)
    return p4.text(match[0].encode()) if match else ""


def fee_publications(originals):
    for ref, body in originals.named("finmind_correction_publication"):
        first, second = (post_section(body, d) for d in FEE_DATES)
        if (FEE in first and "所有原始資料列" in first and "回補歷史" in first and
                FEE in second and "新增" in second and "TPEX" in second):
            return {"archive": ref, "multiset_notice": FEE_DATES[0], "tpex_notice": FEE_DATES[1],
                    "native_row_multiset_required": True, "precise_historical_scope_disclosed": False,
                    "effective_at": None, "version_source": "FINMIND_DATED_OFFICIAL_CHANGELOG"}
    return None


def tdcc_publication(entries):
    """Look for a documented month/frequency pair, never infer an exact switch date."""
    pairs = (("2005-03", 94, 2005, 3, "月"), ("2015-02", 104, 2015, 2, "月"),
             ("2015-05", 104, 2015, 5, "週"))
    facts = {}
    for ref, raw in entries:
        text = p4.text(raw)
        for label, roc, greg, month, word in pairs:
            when = rf"(?:(?:民國)?{roc}|{greg})\s*[年./\-]\s*0?{month}\s*(?:月|\b)"
            for match in re.finditer(when, text):
                around = text[max(0, match.start()-42):match.end()+130]
                if "集保" in around and ("股權分散" in around or "股權分佈" in around) and re.search(
                        rf"(?:每|按|以|為|由)\s*{word}|{word}(?:底|頻|公布|更新)", around):
                    facts[label] = {"source": ref, "text": around[:172], "frequency": "weekly" if word == "週" else "monthly"}
                    break
    return {"frequency_evidence": facts, "exact_switch_date": None,
            "status": "OFFICIAL_MONTH_SPECIFIC_VERIFIED" if len(facts) == 3 else "PARTIAL_ORIGINAL_EVIDENCE",
            "user_supplied_anchors": {label: "weekly" if w == "週" else "monthly" for label, _, _, _, w in pairs}}


def public_native(raw, schema, expected):
    """Read an approved publisher's structured payload using a finite native schema."""
    try:
        root = json.loads(raw)
        if not isinstance(root, dict) or root.get(schema["status_field"]) != schema["success"]:
            return None
        observed = root[schema["observed_field"]]
        names = root[schema["columns_field"]]
        rows = root[schema["rows_field"]]
        count = root[schema["total_field"]]
        if (root.get(schema["dataset_field"]) != schema["dataset_value"] or observed != expected or
                names != schema["columns"] or len(set(names)) != len(names) or type(count) is not int or
                not isinstance(rows, list) or len(rows) != count or set(root) & p4.PAGINATION):
            return None
        result = []
        for row in rows:
            if not isinstance(row, list) or len(row) != len(names):
                return None
            result.append(dict(zip(names, row, strict=True)))
        return {"observed": observed, "native": result, "count": count}
    except (KeyError, TypeError, ValueError):
        return None


def claim_capture(drive, indexed):
    rows = r125_index.read_native(drive, indexed)
    require(all(isinstance(x, dict) for x in rows), "P5_UNRECOGNIZABLE_NATIVE_ROWS")
    return {"receipt_id": indexed["receipt_id"], "request_id": indexed["request_id"],
            "refs": indexed["files"], "params": indexed["query"], "count": len(rows),
            "raw_row_multiset_sha256": rules.canonical(sorted(rules.multiset(rows).items()))}, rows


def sibling_candidates(scope, actual_days):
    start, end = scope["target_start"], scope["target_end"]
    if not start or not end:
        return {"status": "TARGET_RANGE_UNKNOWN"}
    kind = "daily"
    values = "/".join(scope["frequency"]).lower()
    if scope["dataset"] == rules.HOLDINGS:
        applicable = rules.tdcc_frequency(start, end)
        if applicable == "SPLIT_OR_UNCERTAIN_TRANSITION":
            return {"status": applicable, "before": rules.neighbors(start,"monthly"),
                    "after": rules.neighbors(end, "weekly", actual_days), "target_range": [start, end]}
        kind = "monthly" if applicable == "MONTHLY_BEFORE_TRANSITION" else "weekly"
    elif "month" in values:
        kind = "monthly"
    elif "week" in values:
        kind = "weekly"
    elif "quarter" in values:
        kind = "quarterly"
    elif "event" in values or "snapshot" in values:
        return {"status": "NATIVE_EVENT_OR_VINTAGE_SEARCH", "target_range": [start, end]}
    return {"status": "DIAGNOSTIC_ONLY", "native_frequency": kind, "target_range": [start, end],
            "left": rules.neighbors(start, kind, actual_days), "right": rules.neighbors(end, kind, actual_days)}



def compatible_captures(catalog, params, fields, *, selectors=None, contract_versions=None):
    """Consider compatible exact-day and wider captures, then select actual native scope."""
    dataset, first, last = params["dataset"], params.get("start_date"), params.get("end_date")
    query_entity = params.get("data_id")
    for entry in catalog.get(dataset, ()):
        if not entry["row_count"]:
            continue
        if contract_versions and entry.get("contract_version") not in contract_versions:
            continue
        source = entry["query"]
        if source.get("data_id") is not None and query_entity is not None and source["data_id"]!=query_entity:
            continue
        if query_entity is not None and source.get("data_id") is None and not selectors:
            continue  # The caller must provide a native identity predicate for a broad response.
        if not fields:
            continue
        lo = entry.get("actual_start") or source.get("start_date")
        hi = entry.get("actual_end") or source.get("end_date") or lo
        if first and last and (not lo or not hi or hi<first or lo>last):
            continue
        yield entry


def capture_keys(rows, params, fields, *, selectors=None, date_field="date"):
    lo, hi = params.get("start_date"), params.get("end_date")
    native = rules.selected_rows(rows, selectors or {})
    return {tuple(row[k] for k in fields) for row in native if all(k in row and row[k] is not None for k in fields)
            and (not (lo and hi) or bronze.day(row.get(date_field)) and lo<=row[date_field]<=hi)}


def incremental_key_counts(native_rows, fields, compatible_existing, *, null_fields=(), revised=()):
    """Measure physical rows, distinct keys, exact difference and explicit revisions separately."""
    seen = Counter(tuple(row[k] for k in fields) for row in native_rows if all(k in row and row[k] is not None for k in fields))
    old = set(map(tuple, compatible_existing))
    keys = set(seen)
    revisions = set(map(tuple, revised))
    return {"response_rows":len(native_rows),"unique_native_keys":len(keys),"net_new_keys":len(keys-old),
            "keys_already_captured":len(keys & old),"native_row_multiplicity":sum(seen.values())-len(keys),
            "same_key_revisions":len(keys & old & revisions),
            "native_null_rows":sum(any(k in row and row[k] in rules.NULLS for k in null_fields) for row in native_rows),
            "net_keys":sorted(keys-old),"repeat_keys":sorted(keys & old)}

def read_receipts(catalog, ids):
    return {row["receipt_id"]: row for group in catalog.values() for row in group if row["receipt_id"] in ids}


def actual_target_notes(scope, p4bundle, original_data, originals):
    """Existing publishers' exact scope parsers. Preserve adjacent evidence as diagnostic."""
    prior = p4bundle["observation"]
    target = scope["target_start"]
    exact = []
    if scope["dataset"] == bronze.STOCK and scope["venue_platform"] == "TPEx" and scope["entity"] in {"5301","5302"}:
        months = r125_p4_rules.overlapping_months(target,scope["target_end"])
        for month in months:
            records = originals.named("tpex_" + scope["entity"] + "_" + month.replace("-",""))
            for ref, raw in records:
                parsed = p4.exact_tpex_month(raw,scope["entity"],month)
                if not parsed:
                    continue
                dates = [d for d in parsed["positive_dates"] if target <= d <= scope["target_end"]]
                exact.append({"original":ref,"target_month":month,"official_count":parsed["rows"],
                              "positive_count":len(dates),"official_keys":dates,"native_period":"TPEx_DATED_STOCK_MONTH",
                              "units":[parsed["volume_unit"],parsed["turnover_unit"]],
                              "observed_saturdays":parsed["saturday_dates"]})
    if scope["dataset"] == FEE and target:
        for item in prior.get("platform_months", ()):
            if item.get("month") != target[:7]:
                continue
            proof = item.get("source_id") or item.get("source_evidence_id")
            if proof and proof in originals.roster:
                ref, raw = originals.get(proof)
                parsed = p4.fee_month(raw, target[:7])
                if parsed:
                    native_rows = parsed["days"].get(target, [])
                    exact.append({"original": ref, "target_date": target, "native_fields": parsed["fields"],
                                  "native_rows": native_rows, "row_multiset": sorted(rules.multiset(native_rows).items()),
                                  "venue": "TWSE", "provider_scope_proven": False})
    return exact


def historical_request_links(scopes):
    """M27 keeps prefixed case IDs while B09 stores their verified legacy identity."""
    links = {}
    for scope in scopes:
        case_id = scope["case_id"]
        native_id = case_id.partition("_")[2]
        if native_id:
            links[scope["dataset"],native_id] = case_id
        if old_request := scope["original_claim"].get("request_id"):
            links[scope["dataset"],old_request] = case_id
    return links


def reconcile_history(drive, refs, originals, scopes, approved_sets, catalog):
    """Index the historical ledgers at their recorded grain; keep unmatched follow-ups separate."""
    per_case = {s["case_id"]: s for s in scopes}
    by_request = historical_request_links(scopes)
    downloads = {r["request_id"]: r for values in catalog.values() for r in values}
    scan = {}
    new = {}
    known = set()

    def issue(role, ref, row, reason):
        ds = row.get("dataset") or (row.get("query") or {}).get("dataset")
        request = row.get("request_id") or row.get("task_id")
        if ds not in approved_sets:
            return False
        case = row.get("case_id") or by_request.get((ds,request))
        if case in per_case and per_case[case]["dataset"] == ds:
            known.add((case, role))
            return True
        key = rules.canonical([ds, request, row.get("query") or row.get("range"), reason, role if not request else None])
        new.setdefault(key, {"cohort": "P5_ADDITIONAL_FINDINGS", "id": key, "dataset": ds, "request_id": request,
                             "query_or_range": row.get("query") or row.get("range"), "reason": reason,
                             "source_ref": ref, "ledger": role, "state": "REQUIRES_SCOPE_AND_ORIGINAL_REPLAY"})
        return True

    for role, ref in sorted(refs.items()):
        if role in {"EMPTY_LEDGER", "QUALITY_LEDGER"}:
            body = io.exact_bytes(drive, ref)
            counts = Counter()
            with gzip.GzipFile(fileobj=BytesIO(body)) as f:
                for line in f:
                    row = json.loads(line)
                    counts["rows"] += 1
                    counts[str(row.get("state") or row.get("r122_classification") or row.get("category") or row.get("disposition") or "UNCLASSIFIED")] += 1
                    if role == "EMPTY_LEDGER":
                        req = row.get("request_id")
                        counts["accepted_receipt_joined"] += req in downloads
                        state = row.get("state","")
                        if ("UNKNOWN" in state or "UNCONFIRMED" in state or "NO_INDEPENDENT" in state or
                                "BOUNDARY_UNPROVEN" in state or "REQUIRES" in state):
                            issue(role, ref, row, state)
                    else:
                        # Payload differences and nulls are tracked, even when they do not establish missing keys.
                        req = row.get("request_id") or (row.get("finding") or {}).get("request_id")
                        counts["matched_existing_case"] += (row.get("dataset"),req) in by_request
                        counts["accepted_receipt_joined"] += req in downloads
                        label = str(row.get("disposition") or row.get("state") or row.get("r122_classification") or "").upper()
                        if label in {"CONFIRMED_DOWNLOAD_GAP", "UNRESOLVED_CONTRACT_MAPPING", "RECEIPT_UNREADABLE"}:
                            issue(role, ref, row, label)
                        if row.get("code"):
                            counts["code:" + row["code"]] += 1
                        if row.get("code") in {"OFFICIAL_COVERAGE_DIFFERS","OFFICIAL_ROW_COUNT_DIFFERS"}:
                            issue(role,ref,row,"PUBLISHER_COVERAGE_DIFFERENCE_REQUIRES_NATIVE_KEY_REPLAY")
            scan[role] = {"reference": ref, "census": dict(counts)}
            continue
        data = document(drive, ref)
        if role == "B09" or role == "BOUNDARIES":
            leaves = data.values()
        elif role == "MIGRATION":
            leaves = [data.get("archive_readback", ()), data.get("run_history", ())]
        elif role == "DOWNLOAD_REPAIR":
            leaves = [data]
        elif role == "CLOSURE_QUALITY":
            leaves = [list(data["findings"].values())]
        elif isinstance(data, dict):
            leaves = [v for v in data.values() if isinstance(v, list)]
        else:
            leaves = [data]
        rows = [row for group in leaves if isinstance(group, (list, tuple)) for row in group if isinstance(row, dict)]
        state_counts = Counter(str(r.get("reason") or r.get("state") or r.get("disposition") or r.get("outcome") or "INDEXED") for r in rows)
        for row in rows:
            label = row.get("reason") or row.get("state") or row.get("disposition") or row.get("outcome") or ""
            if role in {"B09", "BOUNDARIES"} and label and not str(label).startswith(("VERIFIED", "EXCLUDED")):
                issue(role, ref, row, label)
        scan[role] = {"reference": ref, "rows": len(rows), "states": dict(state_counts)}
    return {"ledger_census": scan, "legacy_link_rules":"DATASET_AND_EXACT_NATIVE_OR_PREFIXED_CASE_ID",
            "immutable_download_receipts": len(downloads),
            "accepted_datasets": len(catalog), "case_link_count": len(known),
            "additional": list(new.values()), "official_originals_reused": len(originals.read_ids)}


def scoped_proof(raw, original, scope, binding):
    """Recompute a certificate from an approved native publisher schema and its exact scope."""
    schema = binding["schema"]
    parsed = public_native(raw, schema, binding["observed"])
    if parsed is None or binding["case_id"] != scope["case_id"]:
        return None
    try:
        doc = json.loads(raw)
        dimensions = (doc[schema["scope_field"]], doc[schema["entity_field"]], doc[schema["market_field"]],
                      doc[schema["start_field"]], doc[schema["end_field"]], doc[schema["frequency_field"]])
        expected = rules.scope_identity(scope)
        if list(dimensions) != expected or doc[schema["complete_field"]] is not True:
            return None
        result = {"role": binding["role"], "upstream": binding["upstream"], "original": original,
                  "scope": expected, "complete_for_scope": True}
        role = binding["role"]
        if role == "provider_expected":
            if binding["upstream"] != "FinMind Backer" or not parsed["native"]:
                return None
            fields = schema["native_key"]
            keys = [rules.tagged_key(row, fields) for row in parsed["native"]]
            if not all(keys):
                return None
            return result | {"provider_population_proven": True, "fields": fields, "keys": keys,
                             "requires_native_null_proof": binding.get("requires_native_null_proof", False)}
        if role == "complete_authoritative_no_data":
            return result | {"published_complete_native_zero": parsed["count"] == 0}
        if role == "native_null_rule":
            marker = doc[schema["null_symbol_field"]]
            column = doc[schema["null_column_field"]]
            if marker in rules.NULLS and column in schema["columns"]:
                return result | {"column": column, "token": marker}
            return None
        if role in {"provider_limit", "independent_boundary", "provider_no_data_rule"}:
            limitation = doc[schema["limitation_field"]]
            if role.startswith("provider_") and binding["upstream"] != "FinMind Backer":
                return None
            return result | {"bounded_explicit_negative": parsed["count"] == 0 and
                             limitation in {"NOT_PUBLISHED_IN_WINDOW", "OUTSIDE_PROVIDER_ENTITLEMENT", "NATIVE_NO_OBSERVATION"}}
        return None
    except (TypeError, ValueError, KeyError):
        return None


def weight_query_contract(raw):
    """Read FinMind's dated diagnostic example and the report's sampled observation bounds."""
    article = re.search(rb"<article\b[^>]*>(.*?)</article>",raw,re.S)
    if article is None:
        return None
    words = p4.text(article[1])
    name = "TaiwanStockMarketValueWeight"
    date_range = re.search(r"資料期間\s*(\d{4}-\d{2}-\d{2})\s*[～~]\s*(\d{4}-\d{2}-\d{2})",words)
    params = re.search(r"dataset="+name+r"&start_date=(\d{4}-\d{2}-\d{2})&end_date=\1(?:\s|$)",words)
    if (not date_range or not params or name not in words or "日頻（交易日）" not in words or
            "單日、區間、指定代號查詢結果一致" not in words or "採抽樣方式" not in words):
        return None
    return {"supported_exact_day":True,"sample_observed_bounds":list(date_range.groups()),
            "reproduction_date":params[1],"proof_grade":"PUBLISHER_SAMPLED_QUERY_CONTRACT",
            "provider_complete_population":False}
