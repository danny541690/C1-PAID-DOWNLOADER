"""Read-only reconciliation of retained Bronze objects and independently fetched originals.

Evidence is scoped to two editions of one route. No population, publication or
pending-write decisions are made here. An L1 finding never retires a prior intent.
"""
import datetime as dt
import json
import re
from zoneinfo import ZoneInfo

from bronze_auto import coverage, sources
from bronze_auto.controller import task_identity
from bronze_auto.journal import canonical, digest, StaleWriter
from . import official, reference
from .ledger import require

RULE = "IV22_BRONZE_PAIR_1"
_AUTHORITIES = {"TWSE", "TPEx", "MOPS", "TAIFEX", "TDCC", "NDC"}
_PRICE = {("TWSE", "prices_indices"), ("TPEx", "prices")}
_EXCLUDE = "本統計資訊含一般、零股、盤後定價，不含鉅額、拍賣、標購。"
_INCLUDE = "本統計資訊含一般、零股、盤後定價、鉅額，不含拍賣、標購。"
_TITLES = {"上櫃股票融資融券餘額", "融資融券餘額"}
_CLOSED = {"VERIFIED"}


def _hash(value):
    return digest(canonical(value))


def _open(s, k):
    return sorted([h, item.get("status", "UNKNOWN")] for h, item in
                  s.get("revisions", {}).get(k, {}).items() if item.get("status") not in _CLOSED)


def eligible(s):
    """Prioritize inherited discrepancies. Include unpaired keys for explicit HOLDs."""
    def rank(k):
        row = s["jobs"].get(k) or {}
        task = row.get("task") or {}
        pair = (task.get("provider"), task.get("dataset"))
        hit = pair == ("TPEx", "prices") and task.get("period") in {
            "2026-12-21", "2026-12-22", "2026-12-28"}
        return (not hit, not _open(s, k), pair[0] != "MOPS",
                k not in s.get("publish_errors", {}), k)
    return sorted({k for k in s.get("frozen", ()) if
                   (s["jobs"].get(k) or {}).get("provider") in _AUTHORITIES}, key=rank)


def _read(ctx, ref):
    require(all(ref.get(n) for n in ("id", "parent", "name", "size", "sha256")), "UNBOUND_OBJECT")
    body = ctx.read(ref)
    require(isinstance(body, bytes) and len(body) == int(ref["size"])
            and digest(body) == ref["sha256"], "OBJECT_DRIFT")
    return body


def _route(task, key):
    p, ds = task["provider"], task["dataset"]
    require(p in _AUTHORITIES and task_identity(task) == key, "BAD_TASK_BINDING")
    part = task.get("route_scope") or "0"
    spec, = [x for x in sources.default_specs() if (x["provider"], x["dataset"]) == (p, ds)
             and (x.get("route_scope") or "0") == part]
    if p == "NDC":
        catalog = task["catalog_evidence"]
        require(ds == "business" and catalog["source_url"] == official.NDC_INDEX and
                re.fullmatch("[a-f0-9]{64}", catalog["source_sha256"]) and
                task["catalog_entry_id"] == digest(task["request_url"].encode()), "UNBOUND_CATALOG")
        # Discovery has its own evidence gate. This comparison never fetches a URL.
        require(task["request"]["url"] == task["request_url"], "NDC_ROUTE")
        spec.update(api_mode="PUBLISHED_BUNDLE", request_url=task["request_url"])
    actual, = sources.SourceRegistry().plan(spec, task["period"], task["period"])["tasks"]
    require(task_identity(actual) == key and task["request"] == actual["request"]
            and task["request_url"] == actual["request_url"], "UNBOUND_ROUTE")


def _native(task, body):
    """Reconstruct the native reference-population receipt using original bytes."""
    parsed, variant = official._parse(task, body, dict(status=200, body=body, complete=True))
    require(parsed.get("eligible_for_acceptance") and parsed.get("status") == "PARSED" and
            not any(x["severity"] == "HOLD" for x in parsed["diagnostics"]), "NATIVE_PARSE")
    view = body
    if variant == "OPT_HEADER_ONLY_TRAILING_COMMA":
        require(official._read_opt(body, parsed, parsed["observed_latest"]) == parsed["row_count"],
                "OPT_KEY_COUNT")
        head, _, rest = body.partition(b"\n")
        view = head.rstrip(b"\r")[:-1] + b"\n" + rest
    scope = parsed["coverage_scope"]
    records = coverage.parse_records(scope, view, parsed["coverage_contract"])
    bundle = task["provider"] == "NDC"
    require(len(records) == parsed["row_count"] or (bundle and len(records) > parsed["row_count"]),
            "NATIVE_COUNT")
    if task["provider"] == "MOPS":
        require(parsed["issued"] <= task["publication_cutoff"], "FUTURE_ISSUE")
    pop = dict(period=parsed["observed_latest"], scope=scope,
               request_hash=_hash(task["request"]), primary_rows=parsed["row_count"],
               native_key_sha256=parsed["native_key_sha256"], keys_hash=_hash(sorted(records)),
               content_hash=_hash(records), file_hash=digest(body), variant=variant,
               unit="BUNDLE_CELLS_AND_MEMBERS" if bundle else "NATIVE_ROWS", expected=len(records))
    return pop, records


def _price_reference(task, data, info):
    facts = reference._extract(task, dict(info, body=data))
    ids = [[day, code, sorted(vals)] for (day, code), vals in sorted(facts.items())]
    return dict(sha256=_hash(ids), rows=len(facts), facts=sum(map(len, facts.values())),
                no_price_rows=sum("CLOSE" not in row for row in facts.values()))


def _mops_view(blob, observed=None):
    # Restrict the exception to one report header, with a valid timestamp.
    text, enc = sources._decode(blob)
    found = list(re.finditer(r"出表日期：(\d{3}/\d{1,2}/\d{1,2})<!--(\d\d:\d\d:\d\d)-->", text))
    require(len(found) == 1 and text.count("出表日期：") == 1, "MOPS_TIMESTAMP_AMBIGUOUS")
    match, = found
    require(match.start() < text.lower().index("<td"), "MOPS_TIMESTAMP_LOCATION")
    issued = dt.datetime.fromisoformat(sources._day(match[1]) + "T" + match[2])
    if observed is not None:
        require(issued <= observed.astimezone(ZoneInfo("Asia/Taipei")).replace(tzinfo=None),
                "MOPS_TIMESTAMP_FUTURE")
    # Replace only the exact encoded header and preserve every other byte.
    marker = match[0].encode("utf-8" if enc == "utf-8-sig" else enc)
    require(blob.count(marker) == 1, "MOPS_TIMESTAMP_ENCODING")
    return issued.isoformat(), digest(blob.replace(marker, b"<!--IV22-EDITION-->"))


def _mops_pair(left, right, observed, ref_time):
    a, b = _mops_view(left, observed), _mops_view(right, ref_time)
    return dict(source_issue=a[0], reference_issue=b[0], equal_without_stamp=a[1] == b[1],
                source_business_hash=a[1], reference_business_hash=b[1])


def _market_change(pair, left, right, ev):
    # parse_* as strings would conflate numbers with quoted numeric strings.
    # Keep the exact spelling of JSON numbers and distinguish every JSON type.
    def typed(raw):
        return json.loads(sources._decode(raw)[0], object_pairs_hook=reference._unique,
                          parse_constant=reference._bad_number,
                          parse_float=lambda n: ("FLOAT", n), parse_int=lambda n: ("INT", n))

    x, y = typed(left), typed(right)
    if pair == ("TPEx", "margin"):
        a, b = x["tables"][0], y["tables"][0]
        labels = [a.pop("title", ""), b.pop("title", "")]
        if set(labels) == _TITLES and x == y and not any(ev[n] for n in ("missing", "extra", "changed")):
            ev["titles"] = labels
            return "L1", "TPEX_MARGIN_TITLE_ALIAS"
    if pair == ("TWSE", "institutional"):
        def scope(report):
            notes = report.get("notes", [])
            require(isinstance(notes, list), "T86_NOTES")
            if (_INCLUDE in notes) == (_EXCLUDE in notes):
                return "UNPROVEN"
            return "INCLUDING_BLOCK" if _INCLUDE in notes else "EXCLUDING_BLOCK"
        old, new = scope(x), scope(y)
        ev.update(source_scope=old, reference_scope=new)
        if old != new:
            return "REVIEW", "T86_BLOCK_SCOPE_CHANGE" if "UNPROVEN" not in (old, new) else "T86_SCOPE_UNKNOWN"
        if old == "UNPROVEN":
            return "REVIEW", "T86_SCOPE_UNKNOWN"
        rows, refs = x.pop("data"), y.pop("data")
        if x == y and x["fields"][:2] == ["證券代號", "證券名稱"]:
            def index(lines):
                result = {row[0].strip(): row for row in lines}
                require(len(lines) == len(result) and all(result), "T86_KEY_COLLISION")
                return result
            a, b = index(rows), index(refs)
            if a == b and rows != refs:
                return "L1", "T86_ROW_ORDER_ONLY"
            # Same code alone cannot establish the date or identity of a rename.
            if a.keys() == b.keys() and all(a[k][:1]+a[k][2:] == b[k][:1]+b[k][2:] for k in a):
                changed = sorted(k for k in a if a[k][1] != b[k][1])
                if changed:
                    ev.update(name_keys=changed[:12], name_count=len(changed))
                    return "REVIEW", "T86_NAME_HISTORY_REQUIRED"
    return "REVIEW", "FULL_FILE_OR_TABLE_DIFFERENCE"


def _compare(ctx, s, k, ev):
    job = s["jobs"][k]
    require(k in s["frozen"], "OUTSIDE_FROZEN_SCOPE")
    require(not any(k in s.get(q, {}) for q in ("pending", "native_pending", "publish_pending", "uncertain")),
            "PENDING_WRITE")
    task = job["task"]
    pair = task["provider"], task["dataset"]
    require(pair == (job["provider"], job["dataset"]) and task["period"] == job["requested"]
            and task_identity(task) == k, "SOURCE_TASK_DRIFT")
    ev.update(revision=job.get("revision"), open_revisions=_open(s, k),
              upstream=job.get("status"), prior_reason=(job.get("error") or {}).get("reason"))
    bronze = job.get("bronze") or {}
    if bronze.get("status") != "ACCEPTED" or not job.get("raw_ref"):
        return "HOLD", "MISSING_ACCEPTED_INPUT"
    proof = s.get("publish_references", {}).get(k)
    if not proof:
        return "HOLD", "MISSING_INDEPENDENT_REFERENCE"
    _route(task, k)
    src, ref, info = job["raw_ref"], proof["ref"], proof["info"]
    require(src["id"] != ref["id"] and info.get("independent_fetch") is True and
            info.get("complete") is True and not info.get("truncated") and info.get("status") == 200 and
            info["request_url"] == task["request_url"], "REFERENCE_NOT_INDEPENDENT")
    left_time, right_time = map(dt.datetime.fromisoformat, (job["observed_at"], info["observed_at"]))
    require(left_time.tzinfo and right_time.tzinfo and left_time != right_time, "ACQUISITION_TIME_UNPROVEN")
    ev.update(source_sha256=src["sha256"], reference_sha256=ref["sha256"],
              observed=job["observed_at"], reference_observed=info["observed_at"],
              input_digest=_hash([RULE, k, task, job["revision"], src, bronze, proof]))
    left, right = _read(ctx, src), _read(ctx, ref)
    current, actual = _native(task, left)
    prior, expected = _native(task, right)
    meta = bronze["meta"]
    require(meta["readback_verified"] is True and meta["sha256"] == current["file_hash"]
            and current["primary_rows"] == bronze["row_count"]
            and meta["native_readback_count"] == len(actual) and meta["variant"] == current["variant"]
            and meta["request_period"] == job["requested"]
            and current["native_key_sha256"] == meta["native_key_sha256"]
            and current["period"] == bronze["period"] == job["period"], "SOURCE_RECEIPT_DRIFT")
    population = _price_reference(task, right, info) if pair in _PRICE else prior
    require(population == proof["population"], "REFERENCE_RECEIPT_DRIFT")
    if pair in _PRICE:
        ev.update(no_price_rows=population["no_price_rows"], price_volume_facts=population["facts"])
    common = actual.keys() & expected.keys()
    ev.update(rows=len(actual), reference_rows=len(expected), missing=len(expected)-len(common),
              extra=len(actual)-len(common), changed=sum(actual[x] != expected[x] for x in common),
              reference_scope_digest=_hash(population), same_file=left == right)
    if current["period"] != prior["period"]:
        return "REVIEW", "PERIOD_MISMATCH"
    if pair[0] == "MOPS":
        ev["provisional"] = len(actual) == 1
        if left != right:
            note = _mops_pair(left, right, left_time, right_time)
            ev["edition"] = note
            if (not ev["provisional"] and note["equal_without_stamp"] and
                    not ev["missing"] and not ev["extra"]):
                return "L1", "MOPS_REPORT_TIMESTAMP_ONLY"
        # A corroborated replacement may itself just be a newly generated report.
        for rev in s.get("revisions", {}).get(k, {}).values():
            if rev.get("replacement") == src and rev.get("status") == "VERIFIED":
                before = rev["previous"]
                prev = _read(ctx, before)
                seen, records = _native(task, prev)
                require(seen["period"] == current["period"], "PRIOR_EDITION_PERIOD")
                accepted = rev["prior_acceptance"]
                require(accepted["status"] == "ACCEPTED" and accepted["meta"]["readback_verified"] is True
                        and accepted["meta"]["sha256"] == before["sha256"]
                        and accepted["meta"]["native_key_sha256"] == seen["native_key_sha256"]
                        and accepted["row_count"] == len(records), "PRIOR_EDITION_DRIFT")
                evidence = _mops_pair(prev, left, None, left_time)
                ev["historical_edition"] = dict(evidence, before_sha256=before["sha256"],
                                                previous_rows=len(records), same_keys=records.keys() == actual.keys())
        if ev["provisional"]:
            return "REVIEW", "MOPS_PROVISIONAL"
    if left == right and current == prior:
        return "VERIFIED", "SAME_NATIVE_EDITION"
    if pair[0] in ("TWSE", "TPEx"):
        return _market_change(pair, left, right, ev)
    return "REVIEW", "FULL_FILE_OR_TABLE_DIFFERENCE"


def compare_existing(ctx, s, k):
    """No ledger mutation, writes, provider calls or reliance on a transformed object."""
    row = s["jobs"].get(k) or {}
    ev = {"rule": RULE, "scope": "PAIR_ONLY", "financial_coverage": None}
    try:
        status, reason = _compare(ctx, s, k, ev)
    except StaleWriter:
        raise
    except Exception as exc:
        status, reason = "HOLD", sources._error_code(exc)
    level = {"VERIFIED": "L0", "L1": "L1", "REVIEW": "L2", "HOLD": "L2"}[status]
    if status == "HOLD" and ((row.get("error") or {}).get("level") == "L3" or
                             (s.get("publish_errors", {}).get(k) or {}).get("level") == "L3"):
        level = "L3"
    return dict(key=k, provider=row.get("provider"), dataset=row.get("dataset"),
                requested=row.get("requested"), period=row.get("period"), status=status,
                reason=reason, level=level, evidence=ev)
