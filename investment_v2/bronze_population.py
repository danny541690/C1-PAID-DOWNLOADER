"""Read-only evidence for Bronze population accounting before the byte audit.

File labels locate candidate periods. Only bound, pre-existing receipts attest to
an observed period. A prior inventory, weekday arithmetic and endpoint floors
do not establish an institution's denominator or authorize a new request.
"""
from collections import Counter, defaultdict
from datetime import date, timedelta
import re

from bronze_auto.controller import task_identity
from bronze_auto.coverage import scope_key
from bronze_auto.journal import canonical, digest
from bronze_auto.sources import ENDPOINT_HINTS, PROVIDERS, default_specs

_XQ = "XQ_Manual"
_ROLES = re.compile(r"R12_X17_(RUN|DATA)_(\d{4})\.(\d{1,2})_(\d{4})\.(\d{1,2})\.csv", re.I)
_DIST = re.compile(r"distribution_(\d{8})_", re.I)
_FOLDER = re.compile(r"(?:^|/)(\d{4}-(?:0[1-9]|1[0-2]))/")
_NEED = {
    "TWSE": "TRADING_SESSIONS_LISTING_INTERVALS_UNITS_AND_AMENDMENTS",
    "TPEx": "TRADING_SESSIONS_OTC_INTERVALS_UNITS_AND_AMENDMENTS",
    "MOPS": "ISSUER_COHORT_FILING_DUE_DATES_AND_EDITION",
    "TAIFEX": "CONTRACT_INTERVALS_EXPIRIES_AND_SESSIONS",
    "NDC": "SERIES_RELEASE_CALENDAR_AND_VINTAGE",
    "TDCC": "WEEKLY_RELEASE_CALENDAR_AND_DATED_TIER_POPULATION",
    "FinMind_Backer": "CURRENT_DATASET_MODE_ENTITLEMENT_AND_ENTITY_COHORT",
    "FinMind_Free": "PROVEN_GAP_AND_EQUIVALENT_OFFICIAL_UNITS_REQUIRED",
    _XQ: "MANUAL_EXPORT_INTERVALS_SECURITY_AND_FIELD_COVERAGE",
}


def _sha(value):
    return digest(canonical(value))


def _day(s):
    try:
        return date.fromisoformat(s)
    except (TypeError, ValueError):
        return None


def _object_ok(r):
    return (r.get("private") is True and r.get("readable") is True and not r.get("duplicate_path")
            and r.get("id") and r.get("parent") and r.get("name") and int(r.get("size") or 0) > 0
            and re.fullmatch("[a-f0-9]{64}", r.get("sha256") or ""))


def _match(stock, ref, provider):
    r = stock.get(ref.get("id"))
    return bool(r and r["provider"] == provider and _object_ok(r)
                and all(str(r.get(x)) == str(ref.get(x)) for x in ("size", "sha256"))
                and all(r.get(x) == ref[x] for x in ("parent", "name") if x in ref))


def _scope(q, key, entry, stock):
    """Validate the QA007 links from a published scope to its preserved artifact."""
    scope = entry["scope"]
    sid = scope_key(scope)
    resolved = q["catalog_resolutions"][key]
    item = q["published"][sid]
    obs = item["pair"]["observation"]
    proof = q["evidence"][obs["proof_sha256"]]
    job = item["key"]
    acceptance = q["acceptance"][job]
    summary = acceptance["financial_summary"]
    manifest = q["manifests"][job]
    ref = manifest["artifact"]
    contract = manifest["contract"]
    count = summary["expected"]
    if not (resolved["state"] == "RESOLVED" and resolved["scope_keys"] == [sid]
            and resolved["catalog_key"] == resolved["catalog_entry_sha256"] == key
            and resolved["availability_states"] == ["PUBLISHED"]
            and scope["provider"] == entry["provider"] and scope["dataset"] == entry["dataset"]
            and item["pair"]["scope"] == scope and obs["scope_key"] == sid
            and obs["state"] == "PUBLISHED" and proof["sha256"] == obs["proof_sha256"]
            and acceptance["raw_verified"] is True and manifest["layer"] == "BRONZE"
            and contract["source"] == entry["provider"] and contract["dataset"] == entry["dataset"]
            and contract["period_start"] == contract["period_end"] == scope["period"]
            and manifest["rows"]["count"] == count
            and ref["sha256"] == item["sha256"] and summary["known"] is True
            and type(count) is int and count > 0 and count == item["native"] == item["actual"]
            and item["receipt"]["sha256"] == acceptance["receipt"]["sha256"]):
        raise ValueError("SCOPE_EVIDENCE_DRIFT")
    return dict(provider=entry["provider"], dataset=entry["dataset"], period=scope["period"],
                catalog_key=key, scope_key=sid, source_sha256=ref["sha256"],
                receipt_sha256=item["receipt"]["sha256"], proof_sha256=proof["sha256"],
                expected_native_rows=count, matches_inventory=_match(stock, ref, entry["provider"]))


def _job(key, j, stock):
    b, ref = j.get("bronze") or {}, j.get("raw_ref") or {}
    meta, task = b.get("meta") or {}, j.get("task") or {}
    if not (b.get("status") == "ACCEPTED" and b.get("period") == j.get("period")
            and task.get("period") == j.get("requested")
            and b.get("row_count", 0) > 0 and task.get("provider") == j["provider"]
            and task.get("dataset") == j["dataset"] and task_identity(task) == key):
        return None
    if j["provider"].startswith("FinMind_"):
        bound = (meta.get("stored_sha256") == ref.get("sha256") and meta.get("raw_preserved") is True
                 and meta.get("provider") == j["provider"] and meta.get("dataset") == j["dataset"])
    else:
        bound = meta.get("readback_verified") is True and meta.get("sha256") == ref.get("sha256")
    if not bound or not all(ref.get(field) for field in ("id", "parent", "name", "sha256", "size")):
        return None
    return dict(period=b["period"], route=task.get("route_scope") or "0", mode=task.get("api_mode"),
                source_sha256=ref["sha256"], native_rows=b["row_count"],
                matches_inventory=_match(stock, ref, j["provider"]))


def _manual(rows, issue):
    pairs, books = defaultdict(Counter), []
    unknown = 0
    for row in rows:
        name = row["name"]
        match = _ROLES.fullmatch(name)
        if match:
            start, end = (f"{match[i]}-{int(match[i+1]):02d}" for i in (2, 4))
            if start <= end and _day(start + "-01") and _day(end + "-01") and _object_ok(row):
                pairs[start, end][match[1].upper()] += 1
                continue
        elif re.fullmatch(r"JARVIS_R12_33項_\d{4}_\d{8}\.xlsx", name, re.I) and _object_ok(row):
            books.append(row["sha256"])
            continue
        unknown += 1
    windows = []
    prev = None
    for (start, end), roles in sorted(pairs.items()):
        window = start + ".." + end
        ok = roles == {"RUN": 1, "DATA": 1}
        windows.append(dict(interval=window, files=dict(roles), paired=ok))
        if not ok:
            issue(_XQ, "X17", window, "CHECK_MISSING_OR_DUPLICATE_RUN_DATA", "MANUAL")
        if prev:
            next_month = (_day(prev + "-01") + timedelta(days=32)).isoformat()[:7]
            if start != next_month:
                issue(_XQ, "X17", prev + ".." + start, "WINDOW_GAP_OR_OVERLAP", "MANUAL")
        prev = end
    if not windows:
        issue(_XQ, "X17", None, "EXPORT_REQUIRED", "MANUAL")
    if len(books) != 1:
        issue(_XQ, "X33", None, "CHECK_MISSING_OR_DUPLICATE_BOOK", "MANUAL")
    if unknown:
        issue(_XQ, "unknown", None, "UNBOUND_EXPORT", "MANUAL", count=unknown)
    return dict(windows=windows, paired=sum(x["paired"] for x in windows), workbooks=books,
                unbound=unknown, status="MANUAL_CONTENT_AND_COHORT_CHECK_REQUIRED")


def _week(d):
    return d - timedelta(days=d.weekday())


def _weekly(labels, observed, cutoff, issue):
    # A Thursday snapshot can substitute for a holiday Friday only with proof.
    # Group actual labels by ISO week. Do not synthesize a Friday data point.
    slots = defaultdict(Counter)
    for day, n in labels.items():
        slots[_week(day)][day.isoformat()] += n
    proof = {_week(day) for d in observed if (day := _day(d))}
    for d in proof:
        slots.setdefault(d, Counter())
    if slots:
        week = min(slots)
        while week <= _week(cutoff):
            if week not in slots:
                issue("TDCC", "distribution", week.isoformat(), "NO_WEEK_LABEL_PUBLICATION_UNPROVEN", "UNKNOWN")
            week += timedelta(days=7)
    return dict(unit="ISO_WEEK_START", scope_start="FIRST_OBSERVED_LABEL_ONLY",
                weeks={d.isoformat(): dict(labels=dict(fs), bound_period=d in proof) for d, fs in sorted(slots.items())})


def _month_range(first, last):
    y, m = map(int, first.split("-"))
    while (month := f"{y:04}-{m:02}") <= last:
        yield month
        y, m = y + (m == 12), m % 12 + 1


def build(ctx, s, inventory, cutoff):
    """Return the immutable, non-dispatchable population evidence for one census."""
    end = date.fromisoformat(cutoff)
    q = ctx.cp
    stock = {r["id"]: r for r in inventory}
    if len(stock) != len(inventory):
        raise ValueError("DUPLICATE_CENSUS_ID")
    catalog = q.get("catalog", {})
    obligations, scopes, jobs, manual, invalid = [], [], [], [], []
    counts, periods, hints = defaultdict(Counter), defaultdict(set), defaultdict(set)
    tdcc, catalog_codes, publications = Counter(), Counter(), defaultdict(set)
    routes = {(spec["provider"], spec["dataset"]) for spec in default_specs()}
    sources = set(PROVIDERS) | {_XQ}

    def issue(p, ds, period, reason, status="UNKNOWN", **meta):
        obligations.append(dict(provider=p, dataset=ds, period=period, reason=reason, status=status, **meta))

    for r in inventory:
        p, ds = r.get("provider") or "UNKNOWN", r.get("dataset_hint") or "unknown"
        sources.add(p)
        pair = (p, ds)
        routes.add(pair)
        counts[pair]["files"] += 1
        if not _object_ok(r):
            counts[pair]["unbound"] += 1
        if p == _XQ:
            manual.append(r)
            continue
        if p == "TDCC" and (d := _DIST.match(r["name"])):
            day = _day(d[1][:4] + "-" + d[1][4:6] + "-" + d[1][6:])
            if day and day <= end:
                tdcc[day] += 1
        # Folder month is a routing clue only, never a content observation.
        if (month := _FOLDER.search(r.get("path", ""))) and "0001-01" <= month[1] <= cutoff[:7]:
            hints[pair].add(month[1])
    for key, entry in sorted(catalog.items()):
        spec = entry.get("spec") or entry
        p, ds = spec.get("provider", "UNKNOWN"), spec.get("dataset", "unknown")
        sources.add(p)
        pair = (p, ds)
        routes.add(pair)
        code = entry.get("code", "UNCLASSIFIED")
        counts[pair]["catalog_entries"] += 1
        catalog_codes[code] += 1
        try:
            if _sha(entry) != key:
                raise ValueError("CATALOG_DRIFT")
            if code != "EXACT_PUBLISHED_SCOPE":
                issue(p, ds, entry.get("period"), code, key=key, start=entry.get("start"), cutoff=entry.get("cutoff"))
                continue
            scope = _scope(q, key, entry, stock)
            if not _day(scope["period"]) or scope["period"] > cutoff:
                raise ValueError("UNBOUND_PERIOD")
        except (ValueError, KeyError, TypeError):
            invalid.append(key)
            issue(p, ds, None, "CATALOG_SCOPE_OR_RECEIPT_DRIFT", "HOLD", key=key)
            continue
        scopes.append(scope)
        publications[pair].add(scope["period"])
        counts[pair]["published_scopes"] += 1
        if scope["matches_inventory"]:
            periods[pair].add(scope["period"])
        else:
            issue(p, ds, scope["period"], "PUBLISHED_ARTIFACT_BINDING_MISSING", "RECONCILE", key=key)

    for key in sorted(s.get("frozen", [])):
        j = s.get("jobs", {}).get(key) or {}
        p, ds = j.get("provider", "UNKNOWN"), j.get("dataset", "unknown")
        pair = (p, ds)
        sources.add(p)
        routes.add(pair)
        try:
            record = _job(key, j, stock)
            if record:
                period = record["period"]
                when = _day(period + "-01" if len(period) == 7 else period)
                if not when or when > end:
                    record = None
        except (TypeError, KeyError, ValueError):
            record = None
        if not record:
            reason = (j.get("error") or {}).get("reason") or "ACQUISITION_OR_RECEIPT_UNPROVEN"
            issue(p, ds, j.get("requested"), reason, "HOLD", key=key, route=(j.get("task") or {}).get("route_scope"))
            continue
        jobs.append(dict(job=key, provider=p, dataset=ds, **record))
        if record["matches_inventory"]:
            periods[pair].add(record["period"])
            counts[pair]["bound_jobs"] += 1
        else:
            issue(p, ds, record["period"], "RETAINED_ORIGINAL_BINDING_MISSING", "RECONCILE", key=key)
        if key not in s.get("publish_references", {}) and p in PROVIDERS[:6]:
            issue(p, ds, record["period"], "NO_INDEPENDENT_REFERENCE", "HOLD", key=key)

    xq = _manual(manual, issue)
    weekly = _weekly(tdcc, periods["TDCC", "distribution"], end, issue)
    # Missing folders, publication lags and series revisions require separate investigation.
    ndc = {x for (p, _), months in hints.items() if p == "NDC" for x in months}
    for month in _month_range(min(ndc | {"2026-09"}), cutoff[:7]):
        if month not in ndc or "2026-09" <= month <= "2026-11":
            issue("NDC", "business", month, "RELEASE_AND_SERIES_VINTAGE_REQUIRED",
                  folder_label=month in ndc)
    for label, circuit in sorted(q.get("dataset_circuit", {}).items()):
        p, _, ds = label.partition("|")
        issue(p, ds, None, "CHECK_HISTORICAL_DENIAL_BEFORE_REQUEST", "RECONCILE",
              prior_reason=circuit.get("reason"), observed=circuit.get("at"),
              receipt_sha256=(circuit.get("receipt") or {}).get("sha256"))

    details = []
    providers = {}
    for p in sorted(sources):
        pkeys = sorted(pair for pair in routes if pair[0] == p)
        for pair in pkeys:
            ds = pair[1]
            observed, published, labels = periods[pair], publications[pair], hints[pair]
            details.append(dict(provider=p, dataset=ds, first_observed=min(observed, default=None),
                                last_observed=max(observed, default=None),
                                first_folder=min(labels, default=None), last_folder=max(labels, default=None),
                                official_history_start=None, latest_due=None, last_continuous=None,
                                first_published_evidence=min(published, default=None),
                                last_published_evidence=max(published, default=None),
                                endpoint_hints=ENDPOINT_HINTS.get(pair, {}), expected=None, accuracy=None,
                                status="UNKNOWN", files=counts[pair]["files"],
                                inventory_unbound=counts[pair]["unbound"], bound_jobs=counts[pair]["bound_jobs"],
                                catalog_entries=counts[pair]["catalog_entries"],
                                published_scopes=counts[pair]["published_scopes"]))
        total = sum((counts[k] for k in pkeys), Counter())
        dates = set().union(*(periods[k] for k in pkeys))
        labels = set().union(*(hints[k] for k in pkeys))
        coverage = set().union(*(publications[k] for k in pkeys))
        providers[p] = dict(files=total["files"], inventory_unbound=total["unbound"], routes=len(pkeys),
                            first_observed=min(dates, default=None), last_observed=max(dates, default=None),
                            first_folder=min(labels, default=None), last_folder=max(labels, default=None),
                            first_published_evidence=min(coverage, default=None),
                            last_published_evidence=max(coverage, default=None),
                            published_scopes=total["published_scopes"], bound_jobs=total["bound_jobs"],
                            expected=None, missing=None, last_continuous=None, accuracy=None,
                            status="HOLD", reason=_NEED.get(p, "CLASSIFICATION_REQUIRED"))
    planning = q.get("historical_planning", {})
    if sum(x["files"] for x in providers.values()) != len(inventory):
        raise ValueError("INVENTORY_LANE_COUNTS")
    return dict(status="HOLD", cutoff=cutoff, providers=providers, routes=details, obligations=obligations,
                official_scopes=scopes, observed_jobs=jobs, manual=xq, tdcc=weekly,
                scoped_expected_rows=sum(x["expected_native_rows"] for x in scopes),
                unbound_scope_files=sum(not x["matches_inventory"] for x in scopes),
                catalog=dict(entries=len(catalog), sha256=_sha(catalog), codes=dict(catalog_codes), invalid=invalid),
                historical=dict(old_slots=planning.get("slots"), by_reason=planning.get("open_by_reason"),
                                planning_sha256=(planning.get("receipt") or {}).get("sha256"),
                                current_status="RECONCILE_AGAINST_LIVE_STOCK"),
                finmind=dict(tested_backer_datasets=sorted({r["dataset"] for r in jobs if r["provider"] == "FinMind_Backer"}),
                             current_entitlements=None, free="CONFIRMED_GAPS_ONLY"),
                scope="OBSERVED_RECEIPTS_AND_ROUTING_HINTS_ONLY", dispatch=False, research="HOLD")
