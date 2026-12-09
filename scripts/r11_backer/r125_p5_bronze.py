"""Independent Bronze-only entrypoint for the existing R12.5 P5 campaign."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from functools import cached_property
from io import BytesIO
from pathlib import Path
from time import time
from zipfile import ZipFile
import gzip
import json
import os
import re

from . import r125_controller as io, r125_current, r125_index, r125_p5 as p5
from . import r125_p3_contracts as bronze, r125_p4_evidence as day_source
from . import r125_p4_reconcile as p4, r125_p4_rules as older, r125_p5_evidence as evidence, r125_p5_rules as rules
from . import r125_p5_campaign as campaign, r125_p5_bronze_evidence as adapter
from . import r125_sources
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import map_context, recovery_policy
from .integration_pilot import digest, encode
from .r122_intake import Drive, require, taipei_time, roots
from .test_archive import GitHub

TASK = adapter.TASK
POLICY = adapter.POLICY
FINAL = "BRONZE_IMMUTABLE_MANIFEST.json"
AUDIT = "BRONZE_INDEPENDENT_AUDIT.json"
RULE_FILES = ("r125_p5_bronze.py","r125_p5_bronze_evidence.py","r125_p5_rules.py","r125_p5_evidence.py",
              "r125_p5_campaign.py","r125_current.py","r125_p5.py","r125_p5_raw.py","r125_p4_public.py")


def require_bronze():
    require(os.environ.get("R125_EXECUTION_POLICY")==POLICY,"P5_BRONZE_REQUIRED_EXECUTION_POLICY")


def rule_sha():
    base = Path(__file__).parent
    return digest(encode({n:digest((base/n).read_bytes()) for n in RULE_FILES}))


class Control(p5.Control):
    def __init__(self, drive):
        require_bronze()
        super().__init__(drive, lazy_batch=True)
        release = self.update["bronze_repair"]
        require(release["task_id"]==TASK and self.continuation,"P5_BRONZE_CONTINUATION_KIND")
        self.repair = release
        self.policy = io.read(drive, release["policy"])
        self.plan = io.read(drive, release["input_manifest"])
        require(self.policy=={"task_id":TASK,"policy":POLICY,"first_batch_backer_http":0,"same_campaign":True,
                              "campaign_release":self.release_ref,"raw_entry_permitted":False,
                              "rules_sha256":rule_sha()}, "P5_BRONZE_POLICY_BOUND")
        require(self.plan["task_id"]==TASK and self.plan["code_sha"]==self.info["code_sha"] and
                self.plan["policy"]==release["policy"] and self.plan["campaign_release"]==self.release_ref,
                "P5_BRONZE_INPUT_BOUND")
        self.lock = self.plan["inputs"]
        self.base = io.read(drive,self.lock["m29_master"])
        self.base_manifest = io.read(drive,self.base["state"][r125_current.CURRENT]["manifest"])
        old = io.read(drive,self.base["state"][r125_current.CURRENT]["independent_audit"])
        require(self.base["sequence"]==29 and old["identity"]==self.base_manifest["identity"] and
                old["payload"]["pass"] is True and self.base_manifest["identity"]["revision"]==self.plan["base_revision"],
                "P5_BRONZE_AUDITED_M29_ANCHOR")
        if self.previous != self.base:
            mark = self.previous["state"].get("r125_bronze_repair",{})
            require(mark.get("task_id")==TASK and mark.get("campaign_release")==self.release_ref and
                    mark.get("spec_sha256")==self.lock["spec"]["sha256"],
                    "P5_BRONZE_REANCHOR_UNRECOGNIZED_MASTER")
        # The phase's Campaign already exists. Never initialize a replacement budget.
        self.ledger = DriveJournal(self.state_dir,drive.access)
        current = self.ledger.head()
        require(current and current["sequence"]>=self.lock["campaign_checkpoint"]["sequence"] and
                current["state"]["release"]==self.release_ref,"P5_BRONZE_EXISTING_CAMPAIGN_REQUIRED")

    @cached_property
    def inputs_reconciliation(self):
        spec = io.exact_bytes(self.drive,self.lock["spec"])
        case_csv = io.exact_bytes(self.drive,self.lock["case_csv"])
        bundle = io.exact_bytes(self.drive,self.lock["v2_bundle"])
        handoff = io.read(self.drive,self.lock["handoff"])
        io.exact_bytes(self.drive,self.lock["v1_bundle"])
        packet = adapter.spec_bundle(bundle,case_csv,spec,handoff)
        decisions = self.baseline_read("CASE_DECISIONS")
        require(self.lock["cases"]==self.base_manifest["payload"]["outputs"]["CASE_DECISIONS"]["ref"],
                "P5_BRONZE_CSV_BASE_CASE_ARTIFACT")
        mapping = adapter.roster(case_csv,decisions,revision=self.plan["base_revision"])
        return packet|{"canonical_case_count":len(decisions),"verified_open_case_count":len(mapping),
                       "case_id_set_sha256":rules.canonical(sorted(mapping)),
                       "original_scope_and_proposition_match":True,"scope_fields_preserved":True,
                       "source_contracts":"M29_LOCKED_AND_SOURCE_SPECIFIC_PARSERS",
                       "input_refs":self.lock}, mapping

    def baseline_read(self, name):
        artifact = self.base_manifest["payload"]["outputs"][name]["ref"]
        doc = evidence.document(self.drive,artifact)
        require(doc["identity"]==self.base_manifest["identity"],"P5_BRONZE_M29_ARTIFACT_SCOPE")
        return doc["payload"]

    def original(self, name):
        ref = self.base_manifest["payload"]["outputs"][name]["ref"]
        return ref,self.baseline_read(name)

    @cached_property
    def archived_policy_contract(self):
        idx = io.read(self.drive,self.lock["r124_source_index"])
        ref = self.lock["r124_source_archive"]
        item = idx["sources"]["finmind_quality_rate"]
        raw = ZipFile(BytesIO(io.exact_bytes(self.drive,ref))).read(item["member"])
        require(digest(raw)==item["sha256"] and item["url"]==adapter.INTEREST_URL,
                "P5_BRONZE_INTEREST_ORIGINAL_SOURCE_SHA")
        link = {"archive":ref,"member":item["member"],"member_sha256":item["sha256"],
                "source_url":item["url"],"source_key":"finmind_quality_rate","source":"FinMind Backer",
                "original_retrieved_at":item["retrieved_utc"]}
        return link,raw

    def no_work(self, book):
        head = book.state.get("published") or {}
        marker = self.head["state"].get("r125_bronze_repair",{})
        return (marker.get("task_id")==TASK and head.get("revision")==self.current["identity"]["revision"] and
                marker.get("rules_sha256")==rule_sha() and
                marker.get("input_manifest")==self.repair["input_manifest"] and
                head.get("activity_sha256")==p5.activity(book.state) and not campaign.eligible(book.state,int(time())))

    def first(self):
        return self.previous==self.base


def remaining(state):
    counts = campaign.used(state)
    return {name:rules.LIMITS[name]-value for name,value in counts.items()}


def archive_wide(control):
    source = control.baseline["evidence"]["wide_complete_intervals"]
    book = io.read(control.drive,source)
    require(len(book["cases"])==44 and book["daily_original_chunks"],"P5_BRONZE_ARCHIVED_WIDE_CUSTODY")
    with ThreadPoolExecutor(max_workers=4) as pool:
        chunks = map_context(pool,lambda ref:io.read(control.drive,ref),book["daily_original_chunks"])
        reports = [row for chunk in chunks for row in chunk]
    require(len(reports)==len({r["day"] for r in reports})==control.baseline["wide_days_checked"],
            "P5_BRONZE_ARCHIVED_WIDE_DAILY_LEDGER")
    statuses = Counter(r["state"] for r in reports)
    result = {}
    for case_id,row in book["cases"].items():
        dates = row.get("days_by_state",{})
        result[case_id] = {"original_manifest":source,"calendar_days":row.get("calendar_days"),
                           "long_archive_dates":len(dates.get("LONG_EXACT_DAY_DUAL_SHA",())),
                           "basis":"APPROVED_LONG_TABLE_DUAL_SHA_WITNESSES_NOT_FINMIND_WIDE",
                           "parent_denominator":"UNKNOWN"}
    return {"archive":source,"chunks":book["daily_original_chunks"],"case_results":result,
            "approved_daily_slots":control.baseline["wide_days_checked"],
            "archived_readback_states":dict(statuses),"verified_long_table_originals":statuses["LONG_EXACT_DAY_DUAL_SHA"],
            "publisher_matching_keys":book["official_matched_date_keys"]}


def response_payload(control, response):
    body = io.exact_bytes(control.drive,response["body"])
    if response["body_encoding"]=="gzip":
        body = gzip.decompress(body)
    require(digest(body)==response["raw_sha256"] and len(body)==response["raw_size"],
            "P5_BRONZE_PUBLIC_RAW_SHA")
    return body


def public_plan(control, scopes):
    cases = [r["case_id"] for r in scopes if r["scope"]["dataset"]==rules.HOLDINGS and not r["closed"]]
    if not cases or not shutil_available("pdftotext"):
        return []
    return [campaign.official_task("BRONZE_TDCC_NATIVE_PUBLICATION_HISTORY",adapter.TDCC_URL,cases,
                                   "Locate historical official monthly and weekly issuance regime from the dated TDCC presentation.")]


def provider_plan(control, state):
    bindings = control.plan.get("provider_bindings",[])
    tasks, checks = [], []
    for binding in bindings:
        group = {k:binding[k] for k in ("case_id","kind","parameters","official_ref")}
        if control.first():
            checks.append(group|{"state":"WAIT_FIRST_ZERO_BACKER_AUDIT"})
            continue
        try:
            admitted = p5.task_candidates(control,state,bindings=[binding])
        except (ValueError, RuntimeError, OSError, KeyError) as error:
            checks.append(group|{"state":"WAIT_NATIVE_EXECUTOR_OR_INPUT_EVIDENCE","error_class":type(error).__name__})
            continue
        checks.append(group|{"state":"READY" if admitted else "NO_INDEPENDENT_INCREMENTAL_WORK",
                             "tasks":[t["id"] for t in admitted]})
        tasks.extend(admitted)
    return tasks,checks


def shutil_available(name):
    from shutil import which
    return which(name) is not None


def earliest_proofs(control, state, case_rows, originals):
    """Derive one result per stored publisher resource or acquisition, then link cases separately."""
    by_name = defaultdict(list)
    footprints = []
    candidates = {
        "lending":{f"TWSE-lending-{m}.json" for r in case_rows if r["scope"]["dataset"]==adapter.LENDING
                   for m in older.overlapping_months(r["scope"]["target_start"],r["scope"]["target_end"])},
        "fee":{f"TWSE_BFIF8U_{m}.json" for r in case_rows if r["scope"]["dataset"]==adapter.FEE
               for m in older.overlapping_months(r["scope"]["target_start"],r["scope"]["target_end"])},
        "stock":{f'tpex_{r["scope"]["entity"]}_{m.replace("-","")}' for r in case_rows if
                 r["scope"]["dataset"]==bronze.STOCK and r["scope"]["venue_platform"]=="TPEx" and
                 r["scope"]["entity"] in {"5301","5302"}
                 for m in older.overlapping_months(r["scope"]["target_start"],r["scope"]["target_end"])},
        "taifex":{"taifex_large_fut","taifex_large_opt","taifex_large_fut_download","taifex_large_opt_download"},
        "canada_policy":{"central_BOC"},
    }
    for family, names in candidates.items():
        for name in sorted(names):
            found = adapter.snapshot_sources(originals,family,name)
            by_name[name].extend(found)
            if not found:
                footprints.append({"name":name,"family":family,"state":"NEEDS_EXACT_SOURCE_OR_PARSER"})
    source, body = control.archived_policy_contract
    if fact := adapter.interest_contract(body):
        by_name["interest_event"].append(adapter.proof("interest","finmind_quality_rate",source,fact))
    else:
        footprints.append({"name":"interest_event","family":"interest","state":"PARSER_OR_TERMS_UNCONFIRMED"})
    if fee := evidence.fee_publications(originals):
        by_name["fee_version"].append(adapter.proof("fee_notes","finmind_dated_fee_notices",fee["archive"],fee))
    for response in control.publicly_known(state):
        if response["task"]!="BRONZE_TDCC_NATIVE_PUBLICATION_HISTORY":
            continue
        if response["body"] and response["http"]==200:
            body = response_payload(control,response)
            parsed = adapter.tdcc_pdf(body)
            if parsed:
                by_name["tdcc_history"].append(adapter.proof("tdcc","tdcc_native_frequency_history",response,parsed))
                continue
        footprints.append({"name":"tdcc_history","family":"tdcc","response":response,
                           "state":"TDCC_AUTHENTIC_PDF_OR_FREQUENCY_MARKERS_UNRESOLVED"})
    return by_name,footprints


def paid_summary(control, state, catalog):
    verified_ids = {row["receipt_id"] for group in catalog.values() for row in group}
    union = set(verified_ids)
    newer = set()
    paid = p5.paid_evidence(control,state)
    checks = []
    for item in paid:
        rec = item["source"]
        receipt_id = rec["receipt_id"]
        if receipt_id not in verified_ids:
            newer.add(receipt_id)
            union.add(receipt_id)
        fields = item["task"]["proof"]["fields"]
        params = rec["query"]
        existing = set()
        for original in evidence.compatible_captures(catalog,params,fields):
            _,rows = evidence.claim_capture(control.drive,original)
            existing.update(evidence.capture_keys(rows,params,fields))
        revisions = [r["key"] for r in item["comparisons"] if r["kind"]=="SAME_KEY_REVISED_MULTISET"]
        stats = evidence.incremental_key_counts(item["native_rows"],fields,existing,
                                                 null_fields=tuple(item["task"]["proof"].get("null_fields",())),
                                                 revised=revisions)
        # Query-mode filtering is deliberately disclosed. Physical capture totals are separate.
        checks.append({"receipt_id":receipt_id,"capture":item["capture"],"source":rec,"B10":item["B10"],
                       "case_ids":item["task"]["case_ids"],"native_key_fields":fields,
                       "scope":params,"physical_response_rows":rec["row_count"],
                       "scope_row_count":len(item["native_rows"]),"stats_against_compatible_M27":stats,
                       "slice_values":item["native_rows"],"comparisons":item["comparisons"],
                       "target_market_values":sorted({r["type"] for r in item["native_rows"] if "type" in r}),
                       "state":"B10_CAPTURE_VERIFIED","whole_parent_complete":False})
    require(len(union)==len(verified_ids|newer) and not verified_ids&newer,"P5_BRONZE_UNIQUE_RECEIPT_UNION")
    return {"existing_receipt_ids":sorted(verified_ids),"new_receipt_ids":sorted(newer),
            "verified_unique_receipt_union":sorted(union),"count_existing":len(verified_ids),
            "count_new":len(newer),"count_union":len(union),"verified_captures":checks,
            "p5_bronze_capture_kind":"REUSED_M29_B10_WHEN_SAME_RECEIPT_AND_SHA"}


def archived_zar(control, receipt_ids):
    b10 = control.sealed["identity_inputs"]["executed"]["b10"]
    revision = control.sealed["outputs"]["REVISION_EVENTS"]["ref"]
    originals = io.read(control.drive,b10)["receipts"]
    events = evidence.document(control.drive,revision)["payload"]
    results = []
    for item in events:
        if item["status"]!="ACCEPTED_B10_NATIVE_BYTES":
            continue
        receipt = originals[item["request_id"]]
        query = receipt["files"][0]["params"]
        if query["dataset"]!=bronze.FX:
            continue
        require(item["receipt_id"]==receipt["receipt_id"] and receipt["receipt_id"] in receipt_ids,
                "P5_BRONZE_P4_RECEIPT_IDENTITY")
        source = r125_index.original_row(bronze.FX,query,receipt,"0.98 R12.5 P4")
        archive, rows = evidence.claim_capture(control.drive,source)
        expected = {tuple(k["logical_key"]):k for k in item["keys"] if k["logical_key"][1]=="ZAR"}
        selected = p4.normalized_fx(rows,{k[0] for k in expected})
        for key in sorted(expected):
            old = expected[key]
            require(key in selected and old["current_native"]==selected[key],"P5_BRONZE_P4_REVISION_ORIGINAL_MISMATCH")
            operation = older.compare_row(old["prior_native"]["observed"] if old["prior_native"] else None,selected[key])
            require(operation==old["result"],"P5_BRONZE_P4_REVISION_RESULT_MISMATCH")
            results.append({"native_key":list(key),"case_ids":item["case_ids"],"original":archive,"result":operation,
                            "revision_source":revision,"b10":b10,"scope":"DATED_ZAR_KEY_ONLY",
                            "row":selected[key],"supersedes":old["supersedes"],"full_parent_scope":False})
    require(len(results)==4 and len({tuple(x["native_key"]) for x in results})==4,"P5_BRONZE_FOUR_SEALED_ZAR_KEYS")
    return results


def compact(proof):
    return {"work_id":proof["work_id"],"revision_id":proof["revision_id"],"source":proof["source"],
            "parser":proof["parser"],"kind":proof["kind"]}


def version_claims(case, sources):
    s = case["scope"]
    ds, symbol, lo, hi = (s[k] for k in ("dataset","entity","target_start","target_end"))
    families = []
    if ds==adapter.LENDING:
        families += [f"TWSE-lending-{m}.json" for m in older.overlapping_months(lo,hi)]
    if ds==adapter.FEE:
        families += ["fee_version",*[f"TWSE_BFIF8U_{m}.json" for m in older.overlapping_months(lo,hi)]]
    if ds==bronze.STOCK and s["venue_platform"]=="TPEx" and symbol in {"5301","5302"}:
        families += [f"tpex_{symbol}_{m.replace('-','')}" for m in older.overlapping_months(lo,hi)]
    if ds==rules.HOLDINGS:
        families += ["tdcc_history"]
    if ds=="InterestRate":
        families += ["interest_event"]
        if symbol=="BOC":
            families += ["central_BOC"]
    if ds in {older.FUT_LARGE,older.OPT_LARGE}:
        native = "fut" if ds==older.FUT_LARGE else "opt"
        families += [f"taifex_large_{native}",f"taifex_large_{native}_download"]
    return [fact for family in families for fact in sources.get(family,())]


def proof_for_case(scope, proof):
    out = compact(proof)
    lo,hi = scope["target_start"],scope["target_end"]
    raw = proof["value"]
    if proof["kind"] in {"lending","fee"}:
        target_days = {k:v for k,v in raw["days"].items() if lo and hi and lo<=k<=hi}
        out.update(month=raw["month"],target_observation=target_days,
                   native_platform=raw.get("platform") or "TWSE_BFIF8U",
                   publisher_statement="EXACT_MONTH_NATIVE_TABLE_FOR_PLATFORM",
                   provider_applicability="UNKNOWN_WITHOUT_DATE_AND_MARKET_CONTRACT")
        if raw.get("explicit_publisher_zero"):
            out["publisher_statement"] = "PUBLISHER_DECLARED_ZERO_FOR_THIS_PLATFORM_AND_MONTH"
        if proof["kind"]=="fee":
            out["explicit_native_null"] = any(any(value in rules.NULLS for value in row[3:4])
                                               for rows in target_days.values() for row in rows)
            out["native_rows_preserve_multiplicity"] = True
    elif proof["kind"]=="stock":
        out.update(month=raw["month"],positive_target_dates=[d for d in raw["positive_dates"] if lo<=d<=hi],
                   retained_saturday_dates=[d for d in raw["saturday_dates"] if lo<=d<=hi],
                   scope=raw["scope"])
    elif proof["kind"]=="taifex":
        out.update(raw)
        out["official_target_before_release"] = bool(hi and hi<raw["official_publication_starts"])
        out["market_activity_and_provider_scope_inference"]="NONE"
    elif proof["kind"]=="canada_policy":
        out["statement"] = {k:v for k,v in raw.items() if k!="changes_in_observations"}
        out["target_observation_changes"] = [r for r in raw["changes_in_observations"] if lo and hi and lo<=r["observation_day"]<=hi]
    else:
        out["statement"] = raw
    return out


def effective_dimensions(scope, relevant):
    ds = scope["dataset"]
    physical = scope["original_claim"].get("evidence") or {}
    inferred = {}
    if ds=="InterestRate":
        ident = scope["entity"]
        if ident in r125_sources.POLICY_TOOLS:
            bank, tool, _ = r125_sources.POLICY_TOOLS[ident]
            raw = [r["value"]["target_date_role_support"] for r in relevant if r["kind"]=="interest"]
            inferred = {"central_bank":bank,"policy_tool":tool,
                        "series":physical.get("series"),"date_role":raw[0] if raw else None}
    if ds==bronze.FX:
        q = scope["original_claim"].get("query") or {}
        identifiable = scope["entity"] or q.get("data_id")
        inferred = {"currency":identifiable,"quote_kind":physical.get("quote_kind"),
                    "publisher":physical.get("publisher"),"date_role":physical.get("date_role")}
    return rules.typed_scope(scope|{"resolved_dimensions":inferred})


def stock_evidence(control, case, proofs, catalog, cache):
    scope=case["scope"]
    if scope["dataset"]!=bronze.STOCK or not proofs or scope["venue_platform"]!="TPEx" or not scope["entity"]:
        return None
    lo,hi = scope["target_start"],scope["target_end"]
    if not lo or not hi:
        return None
    native = []
    captures = []
    selector=scope["entity"]
    accepted = (scope["original_claim"].get("evidence") or {}).get("receipt_witness") or {}
    strict = accepted.get("receipt_id")
    requested = {"dataset":bronze.STOCK,"data_id":selector,"start_date":lo,"end_date":hi}
    candidates = [r for r in evidence.compatible_captures(catalog,requested,["date","stock_id"])
                  if r["entity"]==selector and (not strict or r["receipt_id"]==strict)]
    for r in candidates:
        rid=r["receipt_id"]
        if rid not in cache:
            try:
                cache[rid] = evidence.claim_capture(control.drive,r)
            except (ValueError, OSError, RuntimeError, EOFError) as error:
                cache[rid] = ({"receipt_id":rid,"readback_status":"READBACK_FAILED",
                               "error_class":type(error).__name__},[])
        receipt, rows = cache[rid]
        captures.append(receipt)
        native.extend(rows)
    check = adapter.native_stock_reconciliation(scope,proofs,native,captures)
    return check|{"parent_grain":"POSITIVE_DAILY_TPEX_TRADE_PRICE_KEY_COVERAGE","exact_legacy_receipt":strict,
                  "value_comparison":"UNKNOWN","pit":"UNKNOWN",
                  "readback_failure_count":sum(r.get("readback_status")=="READBACK_FAILED" for r in captures)}


ROUTE_WAITS = {
 "R01":"Exact authorized start/end, native series roster or historically dated exchange session record.",
 "R02":"Target platform native original and precise FinMind market/edition applicability; publisher empty alone does not prove supplier empty.",
 "R03":"Comparable complete central-bank policy-tool event register for the target window and signed supplier lineage.",
 "R04":"Licensed CBDAS002 native dated delivery with schema, count and raw digest for each exact target date.",
 "R05":"Dated full same-market native wide contract and period institutional classification; long table is corroboration.",
 "R06":"Issuer venue/valid interval plus target publisher period and compatible archived Backer key population.",
 "R07":"Dated adjustment/announcement and issuer-specific native event vintage; preserve conflicting original date.",
 "R08":"Dated comparable venue/publication population or native historical TDCC issuer classes; verify exact market segment.",
 "R09":"Dated native Convertible Bond product lifecycle and matching publisher report, edition and keys.",
 "R10":"Versioned derivatives product/session/broker target roster and provider scope separate from public release floor.",
 "R11":"Exact currency, quote kind, vintage and dates; child repair observations do not certify a range.",
 "R12":"Target daily venue-native margin/short-sale/day-trading table and quantity/balance definitions.",
}


def decisions(control, baseline, current, routes, stored, publishers, captures, wide, licensing, catalog):
    current = {r["case_id"]:r for r in current}
    updates, ledger = [], {}
    trace, stock_cache = [], {}
    incremental = defaultdict(list)
    for item in captures["verified_captures"]:
        for case in item["case_ids"]:
            incremental[case].append(item)
    archived_fx = defaultdict(list)
    for item in captures.get("reused_p4_zar",[]):
        for case in item["case_ids"]:
            archived_fx[case].append(item)
    require(set(current)=={r["case_id"] for r in baseline} and len(current)==602,"P5_BRONZE_PARENT_SET_PRESERVED")
    for origin in baseline:
        ident = origin["case_id"]
        old = current[ident]
        scope = origin["scope"]
        ds = scope["dataset"]
        route = routes.get(ident,{}).get("route_id")
        related = version_claims(origin,publishers)
        findings = [proof_for_case(scope,r) for r in related]
        refs = {r["revision_id"] for r in related}
        preserved = stored[ident]
        if capture := preserved.get("original_capture"):
            if capture["state"]=="DUAL_SHA_REPLAY_PASS":
                findings.append({"kind":"REUSED_CURRENT_EMPTY_ORIGINAL_AUDIT","receipt":capture["receipt_id"],
                                 "native_count":capture["count"],"receipt_pointer":capture["refs"],
                                 "same_query_empty_is_not_absence":True})
        if previous := wide["case_results"].get(ident):
            findings.append({"kind":"WIDE_LONG_SOURCE_REUSE","data":previous})
        for observation in incremental[ident]:
            findings.append({"kind":"ACCEPTANCE_CAPTURE_SUBCLAIM","receipt_id":observation["receipt_id"],
                       "source":observation["source"],"stats":observation["stats_against_compatible_M27"],
                       "market":observation["target_market_values"],"full_parent_scope_complete":False})
        for fx in archived_fx[ident]:
            findings.append({"kind":"INDEPENDENT_P4_ZAR_ORIGINAL_READBACK","result":fx})
            refs.add(rules.canonical(fx))
        if relevant := preserved.get("historical_contract"):
            if related or relevant.get("unchanged_native_event_date"):
                findings.append({"kind":"ARCHIVED_SCOPE_SPECIFIC_EVIDENCE","claims":relevant})
        changed = dict(old)
        changed["preceding_decision"] = {k:old[k] for k in ("state","closed","reason")}
        next_step = ROUTE_WAITS.get(route)
        state = "PARTIAL_EVIDENCE_EXECUTED" if findings else "WAIT_EXACT_SCOPE_OR_SOURCE"
        if scope["unknown_boundary_fields"] and not old["closed"]:
            state = "WAIT_EXACT_SCOPE_OR_SOURCE"
        if route=="R04":
            state = "EXTERNAL_LICENSED_ORIGINAL_REQUIRED"
            findings.append({"kind":"LICENSED_CBDAS_DATE_LOOKUP",
                             "requested_day":scope["target_start"],"licensed_daily_matches":[],
                             "authorization_inventory":licensing})
        verdict = {"predicate":"INSUFFICIENT","reason":"PARENT_SCOPE_AND_SUPPLIER_PROOF_REQUIRED"}
        sub = stock_evidence(control,origin,[p for p in related if p["kind"]=="stock"],catalog,stock_cache)
        if sub:
            findings.append({"kind":"DATED_STOCK_KEY_SCOPE_RECONCILIATION","result":sub})
        if old["closed"]:
            state = "INHERITED_FINAL_REVIEW"
        if origin["state"]=="VERIFIED_CLOSED":
            fresh_claim = bool(sub and sub["complete_scope"])
            if fresh_claim:
                changed["acceptance"] = older.acceptance("PASS","PASS","UNKNOWN","UNKNOWN",
                                                        denominator=len(sub["expected_keys"]))
                changed["legacy_verified_closed_evidence_backfill"] = True
                changed["evidence_ids"] = sorted(set(old.get("evidence_ids",[])) | refs)
                changed["next_requirement"] = None
            else:
                changed["legacy_verified_closed_evidence_backfill"] = False
            trace.append({"case_id":ident,"old_gates":old["acceptance"],"new_gates":changed["acceptance"],
                          "status":"EXACT_STOCK_KEYS_RECOMPUTED" if fresh_claim else "HISTORIC_DECISION_RETAINED_PENDING_FULL_LINEAGE",
                          "proof":sub,"case_type":origin["kind"]})
        elif (not old["closed"] and origin["kind"]=="stock" and sub and sub["complete_scope"] and
              scope["intake_role"]=="HISTORICAL_STOCK_TRADE"):
            changed.update(state="VERIFIED_CLOSED",closed=True,reason="EXACT_TPEX_ISSUER_WINDOW_AND_COMPATIBLE_B10_KEYS",
                           evidence_ids=sorted(refs),next_requirement=None,
                           acceptance=older.acceptance("PASS","PASS","UNKNOWN","UNKNOWN",denominator=len(sub["expected_keys"])))
            verdict = {"predicate":"SATISFIED","reason":changed["reason"]}
            state = "VERIFIED_SCOPED_PARENT"
        if not changed["closed"]:
            changed["next_requirement"] = next_step or old["next_requirement"]
        ledger[ident] = {"state":state,"typed_scope":effective_dimensions(scope,related),"findings":findings,
                         "references":sorted(refs),"predicate":verdict,"next_requirement":changed.get("next_requirement")}
        updates.append(changed)
    require(len(trace)==3,"P5_BRONZE_ORIGINAL_THREE_TRACE")
    return updates,ledger,trace


def add_coverage(prior_rows, cases, checks):
    """Preserve exact core and extended denominators, then append bounded proof to affected partitions."""
    index=defaultdict(list)
    for row in cases:
        index[row["scope"]["dataset"]].append(row)
    output=[]
    for row in prior_rows:
        ds=row["dataset"]
        by_parent = index[ds]
        local=Counter(v["state"] for v in by_parent)
        all_parts={}
        for k,p in row["core_and_extended"].items():
            a,b,c,d=(bronze.keyset(p[x]) for x in "ABCD")
            for observed in checks["verified_captures"]:
                if observed["scope"]["dataset"]==ds:
                    c.update(kv for kv in bronze.keyset(observed["stats_against_compatible_M27"]["net_keys"]) if bronze.era_of(kv)==k)
            recomputed=bronze.coverage_layers(a,b,c,d,a_complete=p["A_denominator"]!="UNKNOWN",
                 b_complete=p["B_denominator"]!="UNKNOWN",integrity=p["acceptance"]["original_integrity"],
                 value=p["acceptance"]["values"],pit=p["acceptance"]["PIT"])
            for label, check in (("A","publisher_key_coverage"),("B","provider_key_coverage")):
                if recomputed[label+"_denominator"]==0:
                    recomputed["acceptance"][check]={"state":"N/A","reason":"PROVEN_EMPTY_SCOPE"}
            all_parts[k]=recomputed
        rebuilt = row|{"core_and_extended":all_parts,"p5_bronze_open_case_states":dict(local),
                       "bronze_certificate_scope":"RECORDED_A_B_C_D_KEYS_AND_EXISTING_PARTITIONS",
                       "full_historical_completion":"UNKNOWN"}
        if ds==r125_sources.BI:
            by_era = {k:bronze.keyset(v["A"]) for k,v in all_parts.items()}
            actual = bronze.keyset([key for v in all_parts.values() for key in v["C"]])
            targets = set().union(*by_era.values())
            first,last = (1982,1),(2026,10)
            monthly = {(f"{year:04d}-{month:02d}-01",) for year in range(first[0],last[0]+1) for month in range(1,13)
                       if first<=(year,month)<=last}
            if monthly==targets and monthly<=actual and any(p["scope"]=="CURRENT_NDC_REVISED_MONTHLY_FILE" for p in row["partitions"]):
                rebuilt["p5_bronze_scoped_month_certificate"] = {"scope":"CURRENT_NDC_REVISED_MONTHLY_FILE",
                    "first_month":"1982-01","last_month":"2026-10","publisher_months":len(monthly),
                    "by_era":{k:len(v) for k,v in by_era.items()},"actual_matching_keys":len(monthly & actual),
                    "publisher_key_coverage":"PASS","provider_full_denominator":"UNKNOWN","values":"UNKNOWN","PIT":"UNKNOWN"}
        output.append(rebuilt)
    require(len(output)==len({row["dataset"] for row in output})==70,"P5_BRONZE_ALL_70_DATASETS")
    return output


def period_totals(cases, routes):
    periods = Counter()
    kinds = Counter()
    for r in cases:
        if r["case_id"] not in routes:
            continue
        k = r["scope"]["target_end"]
        periods["end_unknown" if not k else "pre_2000" if k<"2000-01-01" else "since_2000_or_spanning"] += 1
        kinds[r["kind"]] += 1
    require(sum(periods.values())==sum(kinds.values())==591,"P5_BRONZE_PERIOD_ROSTER")
    return {"target_periods":dict(periods),"case_types":dict(kinds)}


def replay(control, state):
    require_bronze()
    input_report, routes=control.inputs_reconciliation
    anchor=control.baseline_read("CASE_DECISIONS")
    current=control.previous_read("CASE_DECISIONS")
    stored=control.baseline_read("EVIDENCE_BUNDLES")
    manifest=control.baseline_read("OFFICIAL_EVIDENCE")
    originals=evidence.Originals(control.drive,manifest["objects"])
    proofs, blocked=earliest_proofs(control,state,anchor,originals)
    catalog=control.catalog
    empties=adapter.record_empty_review(io.exact_bytes(control.drive,control.lock["empty_ledger"]),
                                      io.read(control.drive,control.lock["empty_publishers"]),anchor,catalog)
    legacy_source=control.baseline_read("LEGACY_RECONCILIATION")
    require(len(legacy_source["additional"])==539,"P5_BRONZE_539_LEGACY_BASE")
    legacy=adapter.map_history(legacy_source["additional"],anchor,catalog)
    licensed=io.read(control.drive,control.lock["cbdas_inventory"])
    require(licensed["candidate_licensed_daily_originals"]==[],"P5_BRONZE_CBDAS_LICENSED_NEW_ORIGINAL_REVIEW")
    wide=archive_wide(control)
    receipts=paid_summary(control,state,catalog)
    receipts["reused_p4_zar"]=archived_zar(control,set(receipts["existing_receipt_ids"]))
    after, case_facts, historic=decisions(control,anchor,current,routes,stored,proofs,receipts,wide,
                                        control.lock["cbdas_inventory"],catalog)
    coverage=add_coverage(control.previous_read("COVERAGE"),after,receipts)
    shared=[p for sub in proofs.values() for p in sub]
    plan=adapter.compile_case_actions(after,routes,shared,case_facts)
    _,binding_checks=provider_plan(control,state)
    before={r["case_id"]:r for r in current}
    delta=[{"case_id":r["case_id"],"start_state":before[r["case_id"]]["state"],"finish_state":r["state"],
            "closed_before":before[r["case_id"]]["closed"],"closed_after":r["closed"],"after":case_facts[r["case_id"]]}
           for r in after if r["case_id"] in routes]
    active=campaign.eligible(state,0,due_only=False)
    status=Counter(r["state"] for r in after)
    pending=sum(not r["closed"] for r in after)
    prior_used=control.plan["usage_at_authorization"]
    period=period_totals(anchor,routes)
    totals={"first_batch":control.first(),"case_count":len(after),"fixed_open_cohort":len(routes),"case_states":dict(status),
            "pending":pending,"current_local_states":dict(Counter(case_facts[k]["state"] for k in routes)),
            "new_verified_parents":sum(before[r["case_id"]]["closed"] is False and r["state"]=="VERIFIED_CLOSED" for r in after),
            "new_no_data_parents":sum(before[r["case_id"]]["closed"] is False and r["state"]=="REASONABLE_NO_DATA" for r in after),
            "new_source_limit_parents":sum(before[r["case_id"]]["closed"] is False and r["state"]=="LIMITATION_DOCUMENTED" for r in after),
            "reopened":sum(before[r["case_id"]]["closed"] and not r["closed"] for r in after),
            "publisher_month_windows_replayed":sum(p["kind"] in {"lending","fee","stock"} for p in shared),
            "verified_narrow_source_claims":len(shared),"source_claim_kinds":dict(Counter(p["kind"] for p in shared)),
            "shared_source_work":len({x["work_id"] for x in shared}),"cohort_facts":len(delta),
            "reused_original_receipt_audits":len(empties["existing_case_receipts"]),"prior_publisher_originals":len(manifest["objects"]),
            "legacy_stocks_with_scoped_acceptance":sum(x["status"]=="EXACT_STOCK_KEYS_RECOMPUTED" for x in historic),
            "archived_empty_classifications_reviewed":empties["reviewed_classifications"],
            "legacy_539":legacy["counts"],"wide_audit_daily_slots":wide["approved_daily_slots"],
            "wide_verified_readbacks_reused":wide["verified_long_table_originals"],
            "B10_reused_verified":len(receipts["verified_captures"]),"p4_zar_keys_reused":len(receipts["reused_p4_zar"]),
            "catalogue_total":receipts["count_union"],"dataset_total":len(coverage),
            "campaign_used":campaign.used(state),"remaining_budget":remaining(state),
            "repair_delta_use":{k:n-prior_used[k] for k,n in campaign.used(state).items()},
            "network_ready_or_waiting":len(active),"raw_entries":0,**period}
    if control.first():
        require(totals["repair_delta_use"]["backer_http"]==0 and
                totals["repair_delta_use"]["distinct_backer"]==0,"P5_BRONZE_FIRST_ZERO_BACKER_AUDIT")
    raw_historical = io.read(control.drive,control.lock["weight_old_readback"])
    valid_receipts = {r["receipt_id"] for r in receipts["verified_captures"]}
    require(raw_historical["receipt_id"] in valid_receipts and raw_historical["production_raw_authorized"] is False,
            "P5_BRONZE_OLD_WEIGHT_HISTORICAL_REFERENCE")
    terminal = {"state":"CERTIFIED_PARENT_COHORT" if not pending else
                ("ACTIVE_WAIT_AS_SCHEDULED" if active else "BRONZE_AUDITED_WITH_EVIDENCE_WAITS"),
                "remaining":pending,"counts":totals,"historical_denominator":"UNKNOWN",
                "stop_condition":"ELIGIBLE_TASKS_EXHAUSTED" if not active else "CONTINUE_FROM_EXISTING_CHECKPOINT",
                "bronze_only":True}
    report={"totals":totals,"terminal":terminal["state"],"task_id":TASK,"policy":POLICY,
            "blocked_public_sources":blocked,"scope_reference":"M29_AND_APPROVED_V2",
            "raw_entries":0,"old_weight_historical_evidence":control.lock["weight_old_readback"]}
    return {"CASE_DECISIONS":after,"CASE_SCOPE":[r["scope"] for r in after],"CASE_DELTA_591":delta,
            "EVIDENCE_BUNDLES":case_facts,"LEGACY_VERDICT_TRACE":historic,
            "SOURCE_CONTRACTS":{"recomputed":shared,"existing_70_and_shared":control.baseline_read("SOURCE_CONTRACTS"),
                               "blocking_requirements":blocked,"authorities":list(rules.AUTHORITIES)},
            "OFFICIAL_EVIDENCE":{"source_work":shared,"prior_index":control.base_manifest["payload"]["outputs"]["OFFICIAL_EVIDENCE"]["ref"],
                                "acquisition_records":control.publicly_known(state),"blocked":blocked},
            "TASK_MANIFEST":plan|{"eligible_network_tasks":[t["id"] for t in active],
                                  "provider_binding_status":"NO_NEW_ADMISSIBLE_PAID_PROOF_IN_THIS_BATCH" if not
                                      any(t["channel"]=="backer" for t in active) else "EXISTING_PERSISTENT_INTENT",
                                  "native_binding_checks":binding_checks,
                                  "network_tasks":state["tasks"]},
            "SPEC_INPUT_EXECUTION_RECONCILIATION":input_report,"RECEIPT_UNION":receipts,
            "R122_EMPTY_CLASSIFICATION_REVIEW":empties,"LEGACY_539_MAPPING":legacy,"HISTORICAL_WIDE_AUDIT_REUSE":wide,
            "ATTEMPT_LEDGER":{"book":state["attempts"],"used":campaign.used(state),"remaining":remaining(state),
                              "before_repair":prior_used,"nonofficial_is_public_subset":True},
            "COVERAGE":coverage,"REPORT":report,"TERMINAL":terminal}


def report_text(identity, report):
    t=report["totals"]
    return ("# P5 Bronze-only 驗收\n\n"
            f"{identity['revision']}。共有 {t['case_count']} 個基準案件，尚有 {t['pending']} 案待證。\n\n"
            f"- 504 個空回應舊稽核已與案件和收據對帳。複核 {t['archived_empty_classifications_reviewed']} 個歷史分類。\n"
            f"- 回讀 {t['B10_reused_verified']} 張增量 B10 收據，唯一收據聯集為 {t['catalogue_total']}。\n"
            f"- 解析 {t['publisher_month_windows_replayed']} 個原始月窗，產出 {t['verified_narrow_source_claims']} 個具來源範圍的結果。\n"
            f"- 前三案中 {t['legacy_stocks_with_scoped_acceptance']} 案具重新核對的原件與觀測鍵。\n"
            f"- 本任務新增 Backer HTTP {t['repair_delta_use']['backer_http']} 次，RAW 入口執行 0 次。\n"
            f"- {t['dataset_total']} 項資料集按核心與延伸歷史回算。其完整歷史分母仍待證。\n")


def prepare(control):
    require_bronze()
    book=control.campaign()
    if not control.saved(FINAL) and control.no_work(book):
        p5.output(run_batch="false")
        print("BRONZE_IDLE_NO_ELIGIBLE_WORK",flush=True)
        return
    report,_=control.inputs_reconciliation
    observed=campaign.used(book.state)
    if control.first():
        require(observed["backer_http"]==control.plan["usage_at_authorization"]["backer_http"],
                "P5_BRONZE_BACKER_USAGE_CHANGED_BEFORE_FIRST_BATCH")
    if not control.saved("BRONZE_PRECHECK.json"):
        control.save("BRONZE_PRECHECK.json",{"policy":POLICY,"execution":control.info,"spec_inputs":report,
            "observed_budget":observed,"remaining_budget":remaining(book.state),"first_batch":control.first()})
    p5.output(run_batch="true")
    print(json.dumps({"bronze":True,"cases":report["canonical_case_count"],
                      "verified_routing":report["verified_open_case_count"],"first":control.first()}),flush=True)


def execute(control):
    require_bronze()
    if control.saved(FINAL):
        p5.output(audit="true")
        return
    book=control.campaign()
    book.take(control.body_dir)
    before=campaign.used(book.state)
    base=control.baseline_read("CASE_DECISIONS")
    future, _ = provider_plan(control,book.state)
    book.write(campaign.register,[*public_plan(control,base),*future])
    def provider(task, attempt):
        require(not control.first(), "P5_BRONZE_FIRST_BATCH_PROVIDER_DENIED")
        return p5.backer(control,task,attempt,broker_workflow=adapter.WORKFLOW,entry_module="r125_p5_bronze")
    book.process(control.body_dir,provider,allow_backer=not control.first())
    after=campaign.used(book.state)
    if control.first():
        require(after["backer_http"]==before["backer_http"],"P5_BRONZE_ZERO_BACKER_FENCE")
    checkpoint=book.ref()
    payload=replay(control,book.state)
    inputs={"continuation":control.continuation,"policy":control.repair["policy"],
            "spec":control.lock["spec"],"input_manifest":control.repair["input_manifest"],
            "predecessor":control.predecessor,"campaign_checkpoint":checkpoint,"execution":control.info,
            "rules_sha256":rule_sha()}
    identity=bronze.stamp(inputs,f'M{control.previous["sequence"]+1}-{digest(encode(inputs))[:16]}')|{"rules_version":adapter.RULE}
    refs={n:{"ref":control.save(n+".json.gz",bronze.identity_item(identity,v),packed=True),"gzip":True}
          for n,v in payload.items()}
    readable=io.immutable(control.drive,control.folder,"BRONZE_REPORT.md",report_text(identity,payload["REPORT"]).encode(),"text/markdown")
    control.save(FINAL,bronze.identity_item(identity,{"inputs":inputs,"outputs":refs,"report":readable,
         "task_id":TASK,"previous":control.predecessor,"execution":control.info,
         "raw_entries":0,"policy":POLICY,"remaining":payload["TERMINAL"]["remaining"]}))
    p5.output(audit="true")
    print(json.dumps({"pending":payload["TERMINAL"]["remaining"],"catalogue":payload["REPORT"]["totals"]["catalogue_total"],
                      "raw_entries":0,"verified_claims":payload["REPORT"]["totals"]["verified_narrow_source_claims"]}),flush=True)


def sealed(control):
    ref=control.saved(FINAL)
    doc=io.read(control.drive,ref)
    payload=doc["payload"]
    require(doc["identity"]["input_manifest_hash"]==digest(encode(payload["inputs"])) and
            payload["inputs"]["rules_sha256"]==rule_sha() and payload["policy"]==POLICY and payload["raw_entries"]==0 and
            payload["previous"]==control.predecessor,"P5_BRONZE_SEALED_SCOPE")
    return ref,doc["identity"],payload


def verify(control):
    require_bronze()
    if control.saved(AUDIT):
        return
    final,identity,source=sealed(control)
    require(control.info["job"]=="bronze_verify" and source["execution"]["job"]=="bronze_execute",
            "P5_BRONZE_INDEPENDENT_VERIFIER_JOB")
    checkpoint=io.read(control.drive,source["inputs"]["campaign_checkpoint"])
    reproduced=replay(control,checkpoint["state"])
    require(set(reproduced)==set(source["outputs"]),"P5_BRONZE_REPLAY_ARTIFACT_SET")
    for name,entry in source["outputs"].items():
        archived=evidence.document(control.drive,entry["ref"])
        require(archived["identity"]==identity and encode(archived["payload"])==encode(reproduced[name]),
                "P5_BRONZE_INDEPENDENT_MISMATCH_"+name)
    require(io.exact_bytes(control.drive,source["report"]).decode()==report_text(identity,reproduced["REPORT"]),
            "P5_BRONZE_REPORT_REPRODUCTION")
    control.save(AUDIT,bronze.identity_item(identity,{"pass":True,"manifest":final,"execution":control.info,
        "counts":reproduced["REPORT"]["totals"],"policy":POLICY,"raw_entries":0,
        "checks":["SEALED_PREDECESSOR","ALL_ARTIFACTS_FROM_ORIGINAL_SOURCE_REPLAY","602_PARENT_IDENTITIES","591_ROUTING",
                  "UID_RECEIPT_UNION","B10_CHILD_NATIVE_KEYS","INDEPENDENT_CASE_AND_SCOPE_REPLAY","RAW_ENTRIES_ZERO"]}))
    print(json.dumps({"audit":True,"raw_entries":0}),flush=True)


def publish(control):
    require_bronze()
    ref,identity,payload=sealed(control)
    approval=control.saved(AUDIT)
    audit=io.read(control.drive,approval)
    require(audit["identity"]==identity and audit["payload"]["manifest"]==ref and audit["payload"]["pass"] is True and
            audit["payload"]["raw_entries"]==0 and audit["payload"]["execution"]["job"]=="bronze_verify",
            "P5_BRONZE_NO_UNAUDITED_MASTER")
    terminal=evidence.document(control.drive,payload["outputs"]["TERMINAL"]["ref"])["payload"]
    predecessor=control.previous
    expected=r125_current.pointer(predecessor,predecessor=control.predecessor,identity=identity,manifest=ref,
                                  audit=approval,terminal=terminal)
    marker={"task_id":TASK,"campaign_release":control.release_ref,"audit":approval,"identity":identity,
            "spec_sha256":control.lock["spec"]["sha256"],"rules_sha256":rule_sha(),"input_manifest":control.repair["input_manifest"],
            "policy":POLICY,"raw_entries":0}
    old_engine_marker=predecessor["state"]["r125_p5"]|{
        "manifest":ref,"batch_folder_name":control.batch_folder_name,"previous_index":control.previous_index,
        "execution":payload["execution"],"identity":identity}
    state=predecessor["state"]|{r125_current.CURRENT:expected,"r125_p5":old_engine_marker,"r125_bronze_repair":marker,
          "terminal_fact":terminal|{"identity":identity,"run":control.info["run"],"historical_terminal":control.predecessor}}
    final=r125_current.publish(control.drive,control.master,predecessor,state,expected)
    actual,pointer=r125_current.resolve(control.drive,control.master)
    require(actual==final and pointer==expected,"P5_BRONZE_ATOMIC_CURRENT_READBACK")
    latest=io.ref(control.drive,pointer["master_file_id"])|{"sequence":final["sequence"]}
    index=p5.result_index(control,pointer,latest,payload,control.previous_index)
    book=control.campaign()
    def finalize(state):
        state["published"]={"master":latest,"revision":identity["revision"],"results":index,"activity_sha256":p5.activity(state)}
        state["batches"][str(control.info["run"])]={"manifest":ref,"audit":approval,"master":latest,"policy":POLICY,
                                                  "repair_task":TASK}
    book.write(finalize)
    p5.output(next_batch="true" if campaign.eligible(book.state,int(time())) else "false")
    print(json.dumps({"published":identity["revision"],"master_sequence":latest["sequence"],
                      "remaining":terminal["remaining"],"raw_entries":0}),flush=True)


def handover():
    # Independently records failures and cancellations even if Control could not validate an input.
    require_bronze()
    run=GitHub().json(f'/actions/runs/{os.environ["GITHUB_RUN_ID"]}/attempts/{os.environ["GITHUB_RUN_ATTEMPT"]}/jobs')
    states={x["name"]:x["conclusion"] for x in run["jobs"] if x["name"]!="bronze_handover"}
    drive=Drive(token())
    _,shared=roots(drive)
    run_id=os.environ["GITHUB_RUN_ID"]
    manifest=None
    spec_sha=None
    try:
        control=Control(drive)
        manifest=control.repair["input_manifest"]
        spec_sha=control.lock["spec"]["sha256"]
        index=control.saved("P5_RESULTS_INDEX.json")
    except (ValueError, RuntimeError, KeyError):
        index=None
    info=p5.execution()
    doc={"task_id":TASK,"policy":POLICY,"record_type":"EVIDENCE","execution":info,"raw_entries":0,
         "job_states":states,"input_manifest":manifest,"spec_sha256":spec_sha,
         "results":index,"handover_status":"PUBLISHED" if index else "NO_PUBLISH",
         "recorded_at":taipei_time()}
    name=f'BRONZE_HANDOVER_{run_id}_A{info["attempt"]}.json'
    # The payload's capture time is immutable after the first acknowledgement.
    if not io.child_if_present(drive,shared,name):
        io.object_file(drive,shared,name,doc)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("stage",choices=("prepare","execute","verify","publish","handover"))
    stage=parser.parse_args().stage
    require_bronze()
    with recovery_policy():
        if stage=="handover":
            handover()
        else:
            globals()[stage](Control(Drive(token())))


if __name__=="__main__":
    main()
