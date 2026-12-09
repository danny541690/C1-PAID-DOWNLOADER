"""R12.5 P5 Bronze jobs: immutable preparation, bounded campaign, replay and publication."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from functools import cached_property
import gzip
import json
import os
from time import time

from . import r123_runtime, r125_controller as io, r125_current, r125_index, r125_p2_replay
from . import r125_p3_contracts as bronze, r125_p4_rules as p4, r125_p4_evidence as p4_evidence
from . import r125_p5_campaign as campaign, r125_p5_evidence as evidence, r125_p5_raw as raw, r125_p5_rules as rules
from .drive_pilot import token
from .drive_retry import map_context, recovery_policy
from .integration_pilot import digest, encode
from .r122_drive_archive import private_dir
from .r122_intake import Drive, require, roots, taipei_time

FINAL = "P5_IMMUTABLE_MANIFEST.json"
AUDIT = "P5_INDEPENDENT_AUDIT.json"


def execution():
    return {"run": int(os.environ["GITHUB_RUN_ID"]), "attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
            "job": os.environ["GITHUB_JOB"], "code_sha": os.environ["R125P5_CODE"], "workflow_sha": os.environ["GITHUB_SHA"]}


def output(**flags):
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as stream:
            for name, value in flags.items():
                stream.write(f"{name}={value}\n")


class Control:
    def __init__(self, drive, *, lazy_batch=False):
        self.drive = drive
        self.info = execution()
        board, self.shared = roots(drive)
        self.workspace = drive.child(board, "R12_5", folder=True)["id"]
        self.phase = drive.child(self.workspace, rules.PHASE, folder=True)["id"]
        code = self.info["code_sha"]
        self.release_ref = io.child_if_present(drive, self.phase, f"P5_RELEASE_{code}.json")
        self.continuation = None
        self.update = {}
        if self.release_ref is None:
            self.continuation = io.ref(drive, drive.child(self.phase, f"P5_CONTINUATION_{code}.json")["id"])
            update = self.update = io.read(drive,self.continuation)
            require(update["code_sha"] == code and update["task_id"] == rules.TASK and update["phase_folder"] == self.phase and
                    update["rules_version"] == rules.RULES and update["limits"] == rules.LIMITS and
                    update["authorization"] == "CONTINUE_P5_WITH_ORIGINAL_RELEASE_AND_EXISTING_BUDGET", "P5_CONTINUATION_BINDING")
            self.release_ref = update["original_release"]
        self.release = io.read(drive, self.release_ref)
        self.inputs = self.release["inputs"]
        require((self.release["code_sha"] == code or self.continuation) and self.release["phase_folder"] == self.phase and
                self.release["task_id"] == rules.TASK and self.release["rules_version"] == rules.RULES and
                self.release["authorization"] == "D-006_USER_R125_P5_BRONZE_AND_APPROVED_RAW" and
                self.release["limits"] == rules.LIMITS, "P5_RELEASE_BINDING")
        self.master = r125_current.journal(drive)
        self.anchor = io.read(drive, self.inputs["m27_master"])
        self.head, self.current = r125_current.resolve(drive, self.master)
        self.m27 = io.read(drive, self.inputs["m27_index"])
        prior = self.m27["payload"]
        prior_manifest, prior_audit = (io.read(drive, prior[k]) for k in ("manifest", "audit"))
        require(self.anchor["sequence"] == 27 and self.anchor["state"][r125_current.CURRENT] == prior["CURRENT"] and
                prior["manifest"] == self.inputs["m27_manifest"] and prior["master"] == self.inputs["m27_master"] and
                self.m27["identity"]["revision"] == "M27-957247174925a4b7" and self.m27["identity"] == prior_manifest["identity"] ==
                prior_audit["identity"] and prior_audit["payload"]["pass"] is True and prior_audit["payload"]["manifest"] == prior["manifest"],
                "P5_M27_COMPARISON_ANCHOR")
        self.sealed = prior_manifest["payload"]
        self.predecessor = self.inputs["m27_master"]
        self.previous_index = self.inputs["m27_index"]
        marker = self.head["state"].get("r125_p5")
        if self.head != self.anchor:
            require(marker and marker["release"] == self.release_ref and marker["m27"] == self.predecessor and self.current,
                    "P5_NEW_LEGAL_MASTER_REQUIRES_VERIFIED_RELEASE")
            if marker["execution"]["run"] == self.info["run"]:
                self.previous_index = marker["previous_index"]
                self.predecessor = self.current["previous"]
            else:
                self.predecessor = io.ref(drive, self.current["master_file_id"]) | {"sequence": self.head["sequence"]}
                prior_folder = drive.child(self.phase, marker["batch_folder_name"], folder=True)["id"]
                self.previous_index = io.child_if_present(drive, prior_folder, "P5_RESULTS_INDEX.json")
                if self.previous_index is None:
                    sealed = io.read(drive, self.current["manifest"])
                    self.previous_index = result_index(self,self.current,self.predecessor,sealed["payload"],
                                                       marker["previous_index"],folder=prior_folder)
        self.previous = self.anchor if self.predecessor == self.inputs["m27_master"] else io.read(drive, self.predecessor)
        self.previous_manifest = self.m27["payload"]["manifest"] if self.previous is self.anchor else self.previous["state"][r125_current.CURRENT]["manifest"]
        self.batch_folder_name = f"RUN_{self.info['run']}"
        if lazy_batch:
            matches = list(drive.children(self.phase,f"name = '{self.batch_folder_name}'"))
            require(len(matches)<=1 and all(row["shared"] is False and row["parents"]==[self.phase] and
                    row["mimeType"]=="application/vnd.google-apps.folder" for row in matches),"P5_PRIVATE_RUN_FOLDER")
            self.folder = matches[0]["id"] if matches else None
        else:
            self.folder = private_dir(drive, self.phase, self.batch_folder_name)
        self.state_dir = private_dir(drive, self.phase, "CAMPAIGN")
        self.body_dir = private_dir(drive, self.phase, "PUBLIC_ORIGINALS")
        self.runtime = None

    def saved(self, name):
        return io.child_if_present(self.drive, self.folder, name) if self.folder else None

    def save(self, name, value, *, folder=None, packed=False):
        if folder is None and self.folder is None:
            self.folder = private_dir(self.drive, self.phase, self.batch_folder_name)
        data = encode(value)
        if packed:
            data = gzip.compress(data, mtime=0)
        return io.immutable(self.drive, folder or self.folder, name, data, "application/gzip" if packed else "application/json")

    def previous_read(self, name):
        if self.previous is self.anchor:
            entry = self.m27["payload"]["artifacts"][name]
            stamp = self.m27["identity"]
        else:
            manifest = evidence.document(self.drive, self.previous_manifest)
            entry = manifest["payload"]["outputs"][name]
            stamp = manifest["identity"]
        doc = evidence.document(self.drive, entry["ref"])
        require(doc["identity"] == stamp, "P5_PREDECESSOR_ARTIFACT_REVISION")
        return doc["payload"]

    @cached_property
    def history(self):
        p4_release = io.read(self.drive, self.sealed["identity_inputs"]["base"]["release"])
        p3_index = io.read(self.drive, p4_release["inputs"]["result_index"])
        p3_manifest = io.read(self.drive, p3_index["payload"]["manifest"])
        p3_release = io.read(self.drive, p3_manifest["payload"]["inputs"]["release"])
        p2_final = io.read(self.drive, io.read(self.drive, p3_release["inputs"]["p2_index"])["manifest"])
        history = io.read(self.drive, p2_final["approval"])["inputs"]
        return history

    @cached_property
    def baseline(self):
        return io.read(self.drive,self.history["r125_certificate"])

    @cached_property
    def intake(self):
        return {r["case_id"]: r for r in io.read(self.drive,self.baseline["evidence"]["cases"])}

    @cached_property
    def material(self):
        books, matrix, axes, recipes, governance = r125_p2_replay.official_originals(self.drive,self.history,self.baseline)
        r124 = io.read(self.drive,governance["inputs"]["r124_original_approval"])
        return {"books":books, "matrix":matrix,"axes":axes,"recipes":recipes,"governance":r124}


    @cached_property
    def catalog(self):
        baseline = self.baseline
        catalog = r125_p2_replay.read_catalog(self.drive, baseline, io.read(self.drive, baseline["evidence"]["b10"]))
        prev_refs = [self.sealed["identity_inputs"]["executed"]["b10"]]
        # P2/P3 canary and other receipts are added in the order they were committed.
        if ref := self.inputs.get("p2_b10"):
            prev_refs.insert(0, ref)
        if ref := self.inputs.get("p3_b10"):
            prev_refs.insert(1, ref)
        for ref in prev_refs:
            if ref:
                for receipt in io.read(self.drive, ref)["receipts"].values():
                    q = receipt["files"][0]["params"]
                    catalog[q["dataset"]].append(r125_index.original_row(q["dataset"], q, receipt, "0.98 R12.5 P2-P4"))
        requests, receipts = ({v[k] for rows in catalog.values() for v in rows} for k in ("request_id", "receipt_id"))
        require(len(requests) == len(receipts) == sum(map(len, catalog.values())) ==
                self.anchor["state"]["terminal_fact"]["counts"]["receipt_count"], "P5_M27_RECEIPT_RECONCILIATION")
        return catalog

    @cached_property
    def m27_rows(self):
        return evidence.document(self.drive, self.m27["payload"]["artifacts"]["CASE_DECISIONS"]["ref"])["payload"]

    @cached_property
    def scopes(self):
        attachment = io.exact_bytes(self.drive, self.inputs["case_csv"]) if self.inputs.get("case_csv") else None
        return rules.draft_rows(self.m27_rows, self.intake, attachment)

    @cached_property
    def closure_bindings(self):
        index = defaultdict(list)
        for binding in self.release.get("closure_bindings", []):
            index[binding["case_id"]].append(binding)
        return index

    @cached_property
    def roster(self):
        prior = evidence.document(self.drive, self.m27["payload"]["artifacts"]["EVIDENCE_BUNDLES"]["ref"])
        return prior["payload"]

    def campaign(self):
        return campaign.Campaign(self.drive, self.state_dir, self.release_ref, [self.info["run"], self.info["attempt"]])

    def publicly_known(self, state):
        out = []
        for entry in state["attempts"].values():
            if entry["channel"] == "backer" or not entry.get("outcome"):
                continue
            task = state["tasks"][entry["task_id"]]["task"]
            meta = entry["outcome"]
            out.append({"id": entry["id"], "task": task["name"], "case_ids": task["case_ids"], "source": task["authority"],
                        "source_url": task["url"], "state": entry["state"], "http": meta.get("http"),
                        "outcome": meta["state"], "original_retrieved_at": meta.get("retrieved_at"),
                        "body": meta.get("body"), "body_encoding":meta.get("body_encoding"),
                        "raw_sha256":meta.get("sha256"),"raw_size":meta.get("size"),
                        "started_at": entry["started_at"]})
        return sorted(out, key=lambda v: v["id"])


def older_budget(control):
    report = control.anchor["state"]["terminal_fact"]["counts"]
    rem = report["budgets_remaining"]
    require(rem["distinct_backer_queries"] == rules.LIMITS["distinct_backer"] and
            rem["backer_http"] == rules.LIMITS["backer_http"] and
            rem["official_http"] == rules.LIMITS["public_http"], "P5_M27_REMAINING_BUDGET")
    return report


def seed_public(control):
    result = []
    known = {r["source_url"] for r in control.roster["verified_originals"]}
    for item in control.release["public_tasks"]:
        if item["url"] in known:
            continue
        ids = [r["case_id"] for r in control.scopes if r["cohort"] == "M27_OPEN_591" and r["dataset"] in item["datasets"]]
        result.append(campaign.official_task(item["name"], item["url"], ids, item["question"]))
    return result


def task_candidates(control, state, *, bindings=None):
    """Source bindings admit native tasks only from independently parsed target evidence."""
    if bindings is None:
        bindings = control.release.get("provider_bindings", [])
    if not bindings:
        return []
    candidates = []
    scopes = {s["case_id"]: s for s in control.scopes}
    recipes = control.material["recipes"]
    seen_queries = {rules.canonical(["FinMind/v4/data", row["query"]]) for group in control.catalog.values() for row in group}
    prior_probes = {t["task"].get("query_hash") for t in state["tasks"].values() if t["attempt_ids"]}
    for binding in bindings:
        # A binding names an approved public native JSON schema and its actual sealed source;
        # no candidate is derived from a search result, webpage summary or another case.
        scope = scopes[binding["case_id"]]
        params = binding["parameters"]
        source_ref = binding["official_ref"]
        data = evidence.public_native(io.exact_bytes(control.drive, source_ref), binding["schema"], binding["observed_date"])
        if data is None:
            continue
        selectors = binding["selectors"]
        require(selectors and set(selectors) == set(binding["schema"]["scope_columns"]) and
                all(key in binding["schema"]["columns"] for key in selectors), "P5_NATIVE_SOURCE_SCOPE_SCHEMA")
        target_rows = rules.selected_rows(data["native"], selectors)
        fields = binding["schema"]["native_key"]
        keys = sorted({tuple(r[k] for k in fields) for r in target_rows if all(k in r for k in fields)})
        if not keys and binding["kind"]!="VERIFY_PROVIDER_WINDOW":
            continue
        query = rules.canonical(["FinMind/v4/data", params])
        known_keys = set()
        previous = None
        native_selectors = binding.get("native_selectors")
        for row in evidence.compatible_captures(control.catalog,params,fields,selectors=native_selectors,
                 contract_versions=binding.get("compatible_native_contract_versions")):
            capture, native = evidence.claim_capture(control.drive, row)
            observed = evidence.capture_keys(native,params,fields,selectors=native_selectors,
                                              date_field=binding.get("date_field","date"))
            known_keys.update(observed)
            if observed and (previous is None or row["query"]==params):
                previous = capture
        kind = binding["kind"]
        if kind == "REPAIR_CONFIRMED_KEY" and not set(keys)-known_keys:
            continue
        if kind == "VERIFY_PROVIDER_WINDOW" and (query in seen_queries or query in prior_probes):
            continue
        task = rules.admit(kind, scope, params,
            {"case_id": scope["case_id"], "scope": rules.scope_identity(scope), "original": source_ref,
             "question": binding["question"], "keys": keys, "fields": fields, "modes": binding["modes"],
             "new_information": True, "provider_explicit_keys": binding["provider_contract_has_exact_keys"],
             "published_at": binding.get("published_at"), "revision_applies_to_keys": binding.get("revision_applies_to_keys")},
            recipes, known={"keys": known_keys, "same_query_without_new_evidence": query in prior_probes,
                            "previous_capture": previous, "capture_day": binding.get("prior_capture_day")})
        candidates.append(task)
    return candidates


def weight_diagnostic(control, state):
    """One exact trading session resolves whether the broad empty window also returns an empty day."""
    response = next((i for i in control.publicly_known(state) if i["task"]=="weight_publisher_quality_contract" and i["body"]),None)
    if response is None:
        return None
    data = io.exact_bytes(control.drive,response["body"])
    if response["body_encoding"] == "gzip":
        data = gzip.decompress(data)
    require(digest(data)==response["raw_sha256"],"P5_WEIGHT_PUBLIC_ORIGINAL_SHA")
    quality = evidence.weight_query_contract(data)
    if not quality:
        return None
    [scope] = [s for s in control.scopes if s["case_id"] in response["case_ids"] and s["dataset"]==bronze.WEIGHTS]
    known = control.catalog[bronze.WEIGHTS]
    start, end = scope["target_start"],scope["target_end"]
    broad_empty = [r for r in known if not r["row_count"] and not r["entity"] and r["query_start"]==start and r["query_end"]==end]
    if not broad_empty or not (bronze.day(start) and bronze.day(end)):
        return None
    date_receipts = [r for r in control.catalog["TaiwanStockTradingDate"] if r["row_count"] and
                     (r["actual_end"] is None or r["actual_end"] >= start)]
    same_day = {r["query_start"] for r in known if r["query_start"]==r["query_end"] and not r["entity"]}
    left, right = quality["sample_observed_bounds"]
    observed = {}
    for item in date_receipts:
        record, native = evidence.claim_capture(control.drive,item)
        for row in native:
            day = row.get("date")
            if bronze.day(day) and max(start,left)<=day<=min(end,right) and day not in same_day:
                observed[day] = record
    if not observed:
        return None
    day = max(observed)
    params = {"dataset":bronze.WEIGHTS,"start_date":day,"end_date":day}
    narrow = [k for k in state["tasks"].values() if k["task"].get("query_hash")==rules.canonical(["FinMind/v4/data",params])]
    if narrow:
        return None
    proof = {"case_id":scope["case_id"],"scope":rules.scope_identity(scope),"original":response["body"],
             "new_information":True,"question":"Test the latest verified exact session inside a previously empty ranged query.",
             "provider_explicit_keys":False,"fields":["date","type","stock_id"],"modes":["SERIES_RANGE","MARKET_DAY"],
             "reference_trading_date":observed[day],"published_query_contract":quality,
             "broad_empty_receipts":[r["receipt_id"] for r in broad_empty]}
    return rules.admit("VERIFY_PROVIDER_WINDOW",scope,params,proof,control.material["recipes"],
                       known={"keys":set(),"same_query_without_new_evidence":False})


class Provider(r123_runtime.Runtime):
    campaign = "R12_5_P5_NATIVE_REPAIR"
    task_id = rules.TASK

    def native_keys(self, rows, dataset, symbol):
        keys = set()
        for row in rows:
            columns = r125_p2_replay.native_key_fields(dataset, row, self.recipes[dataset])
            if columns and all(row[k] is not None for k in columns):
                keys.add(tuple(row[k] for k in columns))
        return keys


def backer(control, task, attempt, *, broker_workflow=rules.WORKFLOW, entry_module="r125_p5"):
    if control.runtime is None:
        try:
            r123_runtime.check_provider_isolation(control.info["run"], broker_workflow=broker_workflow, entry_module=entry_module)
        except ValueError as exc:
            return {"state":"BLOCKED_ACCOUNT_ISOLATION","cause":str(exc),"actual_http":0,"uncertain_attempts":0,
                    "dispatch_intent":attempt["id"]}
        r124 = control.material["governance"]
        base = r124["inputs"]
        baseline = {k: io.read(control.drive, base[k]) for k in ("base", "delta", "r122_checkpoint", "r123_master", "checkpoint")}
        control.runtime = Provider(control.drive, control.phase, r124, control.release_ref["sha256"], control.release_ref["id"],
                                   baseline, checkpoint_folder="P5_B09_CHECKPOINTS")
        control.runtime.recipes = control.material["recipes"]
    item = task["window"]
    require(item["max_pages"] == 1, "P5_MULTI_PAGE_NEEDS_EXPLICIT_HTTP_BUDGET")
    prefix = item["request_id"][:24]
    # The exact same request resumes the exact same batch and B09/B10 journal across Runs.
    fixed = int(prefix, 16)
    row = {"dataset": item["dataset"], "symbol": item["parameters"].get("data_id"), "start": item["start"],
           "end": item["end"], "mode": item["mode"], "phase": "probe" if task["kind"] == "VERIFY_PROVIDER_WINDOW" else "repair",
           "expected_keys": task["keys"], "case_ids": task["case_ids"], "p5_task_id": task["id"]}
    stage = control.runtime.on_batch(f"P5_NATIVE_{fixed}", [item | {"r123_candidate": row, "legacy_repair": True}],
                bounded_policy={"seconds": 150, "attempts": rules.LIMITS["attempts"], "source_workers": 1})
    if stage.get("b10"):
        stage["b10_ref"] = io.ref(control.drive, stage["b10"])
    stage["dispatch_intent"] = attempt["id"]
    return stage


def activity(state):
    return rules.canonical([state["tasks"], state["attempts"]])


def needs_replay(control, book):
    published = book.state["published"]
    needs_weight = control.update.get("activate_weight_diagnostic") and not book.state.get("weight_diagnostic")
    needs_identity_reconciliation = control.update.get("activate_legacy_cohort") and not book.state.get("legacy_cohort_reconciled")
    return (not published or needs_weight or needs_identity_reconciliation or published.get("activity_sha256") != activity(book.state) or
            bool(campaign.eligible(book.state, int(time()))))


def prepare(control):
    book = control.campaign()
    if not control.saved(FINAL) and not needs_replay(control,book):
        output(run_batch="false")
        print("CAMPAIGN_IDLE_NO_DUE_EXECUTABLE_TASK", flush=True)
        return
    # Validate sealed M27 and reconstruct the exact roster without paid calls.
    older_budget(control)
    plan = {"scopes": len(control.scopes), "scope_pending": sum(x["cohort"] == "M27_OPEN_591" for x in control.scopes),
            "public": seed_public(control), "rule": rules.RULES, "code_sha": control.info["code_sha"]}
    if not control.saved("P5_PREPARATION.json"):
        control.save("P5_PREPARATION.json", plan)
    print(json.dumps({"roster": plan["scopes"], "m27_open_cohort": plan["scope_pending"],
                      "work_classes": len({s["work_class"] for s in control.scopes if s["cohort"] == "M27_OPEN_591"}),
                      "new_public_work": len(plan["public"])}), flush=True)
    output(run_batch="true")


def execute(control):
    raw.require_raw_scope()
    if control.saved(FINAL):
        output(audit="true")
        return
    book = control.campaign()
    if not needs_replay(control, book):
        output(audit="false")
        print("CAMPAIGN_IDLE_NO_DUE_EXECUTABLE_TASK", flush=True)
        return
    book.take(control.body_dir)
    book.write(campaign.register, seed_public(control))
    book.write(campaign.register, task_candidates(control, book.state))
    if control.update.get("activate_weight_diagnostic") and not book.state.get("weight_diagnostic"):
        require(control.predecessor == control.update.get("activation_master") and control.previous is not control.anchor,
                "P5_DIAGNOSTIC_REQUIRES_THE_AUDITED_BASE_BATCH")
        narrow = weight_diagnostic(control,book.state)
        def record_weight(state):
            if narrow:
                campaign.register(state,[narrow])
            state["weight_diagnostic"] = narrow["id"] if narrow else "NO_NEW_EXACT_ELIGIBLE_QUERY"
        book.write(record_weight)
    if control.update.get("activate_legacy_cohort") and not book.state.get("legacy_cohort_reconciled"):
        require(control.predecessor == control.update.get("activation_master") and control.previous is not control.anchor,
                "P5_COHORT_RECONCILIATION_REQUIRES_AUDITED_PREDECESSOR")
        book.write(lambda state: state.update(legacy_cohort_reconciled="DATASET_AND_EXACT_NATIVE_OR_PREFIXED_CASE_ID"))
    book.process(control.body_dir, lambda task, intent: backer(control, task, intent))
    book.write(campaign.register, task_candidates(control, book.state))
    campaign_ref = book.ref()
    package = replay(control, book.state)
    batch_inputs = {"release": control.release_ref, "predecessor": control.predecessor,
                    "previous_index": control.previous_index, "m27_manifest": control.inputs["m27_manifest"],
                    "campaign_checkpoint": campaign_ref, "raw_r2": control.inputs["raw_r2"],
                    "approved_legacy_refs": control.inputs["legacy"], "case_csv": control.inputs.get("case_csv"), "code_continuation":control.continuation}
    identity = bronze.stamp(batch_inputs, f"M{control.previous['sequence']+1}-{digest(encode(batch_inputs))[:16]}") | {"rules_version": rules.RULES}
    refs = {key: {"ref": control.save(f"{key}.json.gz", bronze.identity_item(identity, value), packed=True), "gzip": True}
            for key, value in package.items()}
    report = report_text(identity, package["REPORT"])
    human = io.immutable(control.drive, control.folder, "P5_REPORT.md", report.encode(), "text/markdown")
    control.save(FINAL, bronze.identity_item(identity, {"inputs": batch_inputs, "outputs": refs, "report": human,
        "execution": control.info, "task_id": rules.TASK, "previous": control.predecessor}))
    print(json.dumps(package["REPORT"]["counts"], ensure_ascii=False), flush=True)
    output(audit="true")


def reverify_receipts(control, packages):
    ids = {r["observation"]["receipt_ref"]["receipt_id"] for r in packages.values() if r["observation"]["receipt_ref"]}
    indexes = evidence.read_receipts(control.catalog, ids)
    cached = {}
    if control.previous is not control.anchor:
        for archived in control.previous_read("EVIDENCE_BUNDLES").values():
            prior = archived["original_capture"]
            if prior and prior["state"] == "DUAL_SHA_REPLAY_PASS":
                cached[prior["receipt_id"]] = prior
    def verify(ref_id):
        if ref_id not in indexes:
            return ref_id, {"state": "INDEX_RECEIPT_MISSING"}
        if ref_id in cached:
            old = cached[ref_id]
            require(old["refs"] == indexes[ref_id]["files"] and old["params"] == indexes[ref_id]["query"],
                    "P5_REUSE_PRIOR_READBACK_SHAPE")
            return ref_id, old | {"readback_basis":"PRECEDING_INDEPENDENTLY_AUDITED_BATCH"}
        try:
            details, _ = evidence.claim_capture(control.drive, indexes[ref_id])
        except (OSError, ValueError, RuntimeError, EOFError) as err:
            return ref_id, {"state": "READBACK_FAILED", "category": type(err).__name__,
                            "receipt_id": ref_id, "refs": indexes[ref_id]["files"]}
        return ref_id, details | {"state": "DUAL_SHA_REPLAY_PASS"}
    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(map_context(pool, verify, sorted(ids)))


def public_evidence(control, state, originals):
    responses = control.publicly_known(state)
    history = []
    for result in responses:
        if result["body"] is None:
            continue
        content = io.exact_bytes(control.drive, result["body"])
        if result["body_encoding"] == "gzip":
            content = gzip.decompress(content)
        require(digest(content) == result["raw_sha256"] and len(content) == result["raw_size"],
                "P5_PUBLIC_VOLUME_AND_SHA_READBACK")
        if result["source"] == "TDCC" and result["http"] == 200:
            history.append((result, content))
    history.extend(originals.named("tdcc_equity"))
    history.extend(originals.named("tdcc_archive"))
    return responses, {"TDCC": evidence.tdcc_publication(history), "FEE": evidence.fee_publications(originals)}


def paid_evidence(control, state):
    items = []
    seen = set()
    for attempt in state["attempts"].values():
        if attempt["channel"] != "backer" or not attempt.get("outcome", {}).get("b10_ref"):
            continue
        task = state["tasks"][attempt["task_id"]]["task"]
        require(task["id"] == attempt["task_id"], "P5_B10_CASE_INTENT")
        result = attempt["outcome"]
        book = io.read(control.drive, result["b10_ref"])
        request = task["window"]["request_id"]
        receipt = book["receipts"].get(request)
        if not receipt or receipt["receipt_id"] in seen:
            continue
        seen.add(receipt["receipt_id"])
        params = receipt["files"][0]["params"]
        require(params == task["window"]["parameters"], "P5_B10_NATIVE_QUERY_SCOPE")
        source = r125_index.original_row(params["dataset"], params, receipt, "0.98 R12.5 P5")
        details, native = evidence.claim_capture(control.drive, source)
        fields = task["proof"]["fields"]
        expected = {tuple(key) for key in task["keys"]}
        selected = [r for r in native if all(k in r and r[k] is not None for k in fields) and
                    (tuple(r[k] for k in fields) in expected or
                     not expected and fields[0]=="date" and task["window"]["start"]==r["date"]==task["window"]["end"])]
        actual = {tuple(r[k] for k in fields) for r in selected}
        receipt_in_legacy = evidence.read_receipts(control.catalog, {receipt["receipt_id"]})
        version = task["edition"]
        comparisons = []
        superseded = None
        if version:
            for old in control.catalog[params["dataset"]]:
                if old["query"] != params or old["receipt_id"] == receipt["receipt_id"] or not old["row_count"]:
                    continue
                superseded = old["receipt_id"]
                _, prior_rows = evidence.claim_capture(control.drive, old)
                for key in sorted(actual):
                    before = [r for r in prior_rows if all(k in r for k in fields) and tuple(r[k] for k in fields) == key]
                    after = [r for r in selected if tuple(r[k] for k in fields) == key]
                    comparisons.append({"key": list(key), "old_receipt": superseded,
                        "kind": "SAME_NATIVE_ROWS" if rules.multiset(before)==rules.multiset(after) else
                            ("SAME_KEY_REVISED_MULTISET" if before else "NEW_KEY_IN_THIS_EDITION"),
                        "before": digest(encode(before)), "after": digest(encode(after))})
        items.append({"task": task, "source": source, "capture": details, "B10": result["b10_ref"], "new": not receipt_in_legacy,
                      "native_rows": selected, "keys": sorted(actual), "requested_keys": sorted(expected),
                      "additional_payload_rows": len(native)-len(selected), "supersedes_receipt": superseded,
                      "comparisons": comparisons, "edition": version, "empty_capture": not native})
    return sorted(items, key=lambda v: v["task"]["id"])


def historical_approved_coverage(prev, decisions, bundles, paid, contract_update):
    by_dataset = defaultdict(list)
    for row in decisions:
        by_dataset[row["scope"]["dataset"]].append(row)
    tpex = {(day, b["target_scope"]["entity"]) for b in bundles.values() for proof in b["target_official"]
            if proof.get("native_period") == "TPEx_DATED_STOCK_MONTH" for day in proof["official_keys"]}
    out = []
    for old in prev:
        ds = old["dataset"]
        activities = [r for r in paid if r["task"]["window"]["dataset"] == ds]
        slices = []
        for label, archive in old["core_and_extended"].items():
            a,b,c,d = (bronze.keyset(archive[key]) for key in "ABCD")
            if ds == bronze.STOCK:
                additions = {k for k in tpex if bronze.era_of(k) == label}
                a.update(additions)
                d.update(additions)
            for event in activities:
                direct = {tuple(k) for k in event["keys"] if bronze.era_of(k) == label}
                c.update(direct)
                if event["task"]["proof"].get("provider_explicit_keys"):
                    b.update(tuple(k) for k in event["requested_keys"] if bronze.era_of(k) == label)
            new = bronze.coverage_layers(a,b,c,d,a_complete=archive["A_denominator"] != "UNKNOWN",
                b_complete=archive["B_denominator"] != "UNKNOWN", integrity=archive["acceptance"]["original_integrity"],
                value=archive["acceptance"]["values"], pit=archive["acceptance"]["PIT"])
            for layer, name in (("A", "publisher_key_coverage"), ("B", "provider_key_coverage")):
                if new[layer+"_denominator"] == 0:
                    new["acceptance"][name] = {"state": "N/A", "reason": "PROVEN_EMPTY_SCOPE"}
            slices.append((label,new))
        parts = list(old["partitions"])
        scopes = {p["scope"] for p in parts}
        for item in activities:
            label = "P5_" + item["task"]["id"][:18]
            if label in scopes:
                continue
            relevant = item["requested_keys"] if item["task"]["proof"].get("provider_explicit_keys") else []
            parts.append({"scope": label, "case_ids": item["task"]["case_ids"], "receipt_id": item["capture"]["receipt_id"],
                          "sets": bronze.coverage_layers([], relevant, item["keys"], [],
                          b_complete=bool(relevant), integrity={"state":"PASS"})})
        out.append(old | {"core_and_extended": dict(slices), "partitions": parts,
                          "p5_case_census": dict(Counter(r["state"] for r in by_dataset[ds])),
                          "contract_reassessment": contract_update.get(ds, {}),
                          "p5_historical_denominator": "UNKNOWN" if any(s["B_denominator"]=="UNKNOWN" for _,s in slices)
                                                                      else "SCOPED_ONLY"})
    require(len(out) == len({r["dataset"] for r in out}) == 70, "P5_70_DATASETS")
    return out


def evidence_certificate(control, scope, paid):
    """Read native propositions and matching Backer originals independently of the verdict."""
    proofs, observations = [], []
    bindings = control.closure_bindings.get(scope["case_id"], [])
    for binding in bindings:
        ref = binding["ref"]
        audited = evidence.scoped_proof(io.exact_bytes(control.drive, ref), ref, scope, binding)
        if audited is not None:
            proofs.append(audited)
        if not audited or audited["role"] != "provider_expected":
            continue
        target = set(map(tuple, audited["keys"]))
        for item in paid:
            if scope["case_id"] not in item["task"]["case_ids"]:
                continue
            selected = [r for r in item["native_rows"] if rules.tagged_key(r,audited["fields"]) in target]
            observations.append({"role":"backer_repair","scope":audited["scope"], "original": item["capture"],
                                 "complete_for_scope":True,"rows":selected})
        for entry in binding.get("candidate_receipt_ids", []):
            candidate = evidence.read_receipts(control.catalog,{entry}).get(entry)
            if candidate is None or candidate["dataset"] != scope["dataset"]:
                continue
            if candidate["entity"] and candidate["entity"] != scope["entity"]:
                continue
            stored, rows = evidence.claim_capture(control.drive,candidate)
            selected = [r for r in rows if rules.tagged_key(r,audited["fields"]) in target]
            observations.append({"role":"backer_existing","scope":audited["scope"],"original":stored,
                                 "complete_for_scope":True,"rows":selected})
    return proofs, observations


def evaluate_cases(control, packages, originals, captures, facts, paid, response_list):
    previous = {r["case_id"]:r for r in control.previous_read("CASE_DECISIONS")}
    m27 = {r["case_id"]:r for r in control.m27_rows}
    active = {r["case_id"] for r in control.scopes}
    require(set(previous) == set(m27) == set(packages) == active, "P5_BASELINE_CASE_SET")
    books = control.material["books"]
    calendars = r125_p2_replay.scope_calendar(books, control.material["axes"], {})
    decisions, bundles, pending = [], {}, []
    for original_scope in control.scopes:
        scope = original_scope.copy()
        ident = scope["case_id"]
        ds = scope["dataset"]
        old = previous[ident]
        plan = packages[ident]
        storage = plan["observation"]["receipt_ref"]
        stored = captures.get(storage["receipt_id"]) if storage else None
        if stored and stored["state"] == "DUAL_SHA_REPLAY_PASS":
            require(stored["request_id"] == storage["request_id"] and
                    {p["file_id"] for p in stored["refs"]} == {p["file_id"] for p in storage["files"]}, "P5_CAPTURE_CASE_REQUEST_MAPPING")
        resolved_refs = []
        for link in plan["evidence"]:
            if link["evidence_id"] in originals.roster:
                ref, _ = originals.get(link["evidence_id"])
                resolved_refs.append({"id": ref["evidence_id"], "role": link.get("role"),
                                      "scope_class": "SUPPORTING_NOT_TARGET_PROOF", "source": ref["source"]})
        scope_fact = {}
        work = []
        target = evidence.actual_target_notes(scope, plan, stored, originals)
        for item in response_list:
            if ident in item["case_ids"]:
                work.append(item["id"])
        if ds == rules.HOLDINGS:
            scope_fact["target_frequency"] = rules.tdcc_frequency(scope["target_start"], scope["target_end"])
            scope_fact["calendar_contract"] = facts["TDCC"]
            scope_fact["target_frequency_is_provisional"] = facts["TDCC"]["status"] != "OFFICIAL_MONTH_SPECIFIC_VERIFIED"
            scope_fact["frequency_transition_needs_original"] = scope_fact["target_frequency"] == "SPLIT_OR_UNCERTAIN_TRANSITION"
        if ds == evidence.FEE:
            scope_fact["native_fee_edition"] = facts["FEE"]
            scope_fact["provider_market_for_target"] = scope["venue_platform"] or "UNKNOWN"
            scope_fact["automatically_affected"] = False
            scope_fact["authoritative_target_fee_rows"] = sum(len(x.get("native_rows", ())) for x in target)
        if ds == bronze.CBDAS:
            scope_fact["license_requirement"] = "TPEx CBDAS002 exact target date, declared row count, native schema and authorized archive"
        if atom := plan["observation"].get("preserved_native_anomaly"):
            scope_fact["unchanged_native_event_date"] = atom["provider_original_date"]
            scope_fact["replacement_event_date"] = None
        bounds = scope["unknown_boundary_fields"]
        actionable = old.get("next_requirement") or "Reconcile exact dates, native scope and provenance"
        incremental = [r for r in paid if ident in r["task"]["case_ids"]]
        if incremental:
            scope_fact["incremental_provider_evidence"] = [{"request_id":r["capture"]["request_id"],
                "receipt_id":r["capture"]["receipt_id"],"native_keys":r["keys"],"edition":r["edition"],
                "query":r["capture"]["params"],"empty_original":r["empty_capture"],"full_parent_scope_proven":False}
                for r in incremental]
            if any(r["keys"] for r in incremental):
                actionable = "Exact provider observations are in the coverage ledger. Reconcile the independent domain for the remaining parent dates."
        roles = ["VERIFY_EXACT_SCOPE"] if bounds else ["REUSE_AND_PARSE", "OFFICIAL_TARGET_SCOPE", "RECONCILE_NATIVE_CONTRACT"]
        if ds == bronze.CBDAS:
            roles = ["WAIT_EXISTING_LICENSED_DAILY_ORIGINAL"]
        if scope_fact.get("target_frequency"):
            actionable = "Locate actual TDCC monthly and weekly releases within this issuer's window and prove the transition."
        if ds == evidence.FEE:
            actionable = "Match the TWSE/TPEx source market, native row multiplicities and capture edition, retaining native rate tokens."
        verdict = {"state": old["state"], "closed": old["closed"], "reason": old["reason"], "next_requirement": actionable}
        proofs, observations = evidence_certificate(control, scope, paid)
        if opened := rules.decide(scope, proofs, observations):
            verdict |= opened | {"reason": opened["closure"], "next_requirement": None}
        outcome = {"case_id": ident, "scope": scope, "m27": {k:m27[ident][k] for k in ("state","closed","reason")},
                   "before": {k:old[k] for k in ("state","closed","reason")}, "kind": old["kind"], "lane": old["lane"],
                   "acceptance": old["acceptance"], **verdict}
        if opened:
            outcome["acceptance"] = p4.acceptance("PASS" if observations else "UNKNOWN",
                "PASS" if opened["state"]=="VERIFIED_CLOSED" else
                ("REASONABLE_NO_DATA" if opened["state"]=="REASONABLE_NO_DATA" else "UNKNOWN"),
                "UNKNOWN", "UNKNOWN", denominator=0 if opened["state"]=="REASONABLE_NO_DATA" else opened["denominator"])
        choices = calendars["market_days"].get(scope["venue_platform"], [])
        if "week" in "/".join(scope["frequency"]).lower() or ds == rules.HOLDINGS:
            choices = sorted({d for item in control.catalog.get(ds, []) if item["row_count"] and
                              (scope["entity"] is None or item["entity"] == scope["entity"]) and
                              (d := item["actual_start"]) == item["actual_end"] and bronze.day(d)})
        bundles[ident] = {"target_scope": scope, "original_capture": stored, "supporting_originals": resolved_refs,
                   "target_official": target, "historical_contract": scope_fact,
                   "candidate_search": evidence.sibling_candidates(scope, choices), "new_public_attempts": work,
                   "closure_inputs": {"certificates": proofs, "observations": observations},
                   "status": "TARGET_ORIGINAL_REPLAYED" if target or stored and stored["state"] == "DUAL_SHA_REPLAY_PASS" else
                       ("SUPPORTING_ORIGINAL_READBACK" if resolved_refs else "SCOPE_AND_DEPENDENCIES_ONLY"),
                   "assertion": {"original": scope["original_claim"], "required_conditions": roles,
                                 "unknown_fields": bounds, "required_grain": scope["frequency"]}}
        if not outcome["closed"]:
            entry = {"case_id":ident, "dataset":ds, "work_class":scope["work_class"], "cohort": scope["cohort"],
                     "scope": [scope["target_start"],scope["target_end"]], "requires": roles, "reason": verdict["reason"],
                     "next": actionable, "dependency": "OFFICIAL_TRADING_CALENDAR" if "CALENDAR" in scope["work_class"] else None}
            pending.append(entry)
        decisions.append(outcome)
    return decisions, bundles, pending


def raw_candidates(control, contracts, paid):
    raw.require_raw_scope()
    events = evidence.document(control.drive, control.m27["payload"]["artifacts"]["REVISION_EVENTS"]["ref"])["payload"]
    event_ids = {x["receipt_id"]: x for x in events if x.get("receipt_id")}
    index = evidence.read_receipts(control.catalog, set(event_ids))
    for event in paid:
        src = event["source"]
        index[src["receipt_id"]] = src
        event_ids[src["receipt_id"]] = {"edition": event["edition"], "pit_basis": {"state":"UNKNOWN"},
            "supersedes":event["supersedes_receipt"]}
    require(set(index) == set(event_ids), "P5_RAW_PRIOR_ORIGINAL_LINK")
    schema_ref = control.m27["payload"]["artifacts"]["SOURCE_CONTRACTS"]["ref"]
    approval_ref = control.inputs.get("raw_existing_release")
    approval = io.read(control.drive, approval_ref) if approval_ref else None
    result = []
    for receipt_id, source in sorted(index.items()):
        event = event_ids[receipt_id]
        _, rows = evidence.claim_capture(control.drive, source)
        proof = {"dual_sha":True,"native_transport_accepted":True,"schema_evidence":schema_ref,
                 "pit": "UNKNOWN","published_at": event.get("source",{}).get("published_at"),
                 "supersedes": event.get("supersedes")}
        part = raw.partition(source["dataset"], rows, source | {"edition": event["edition"]}, contracts[source["dataset"]],
                             proof=proof, release=approval, rules_ref=control.inputs["raw_r2"])
        result.append(part)
    return {"spec": control.inputs["raw_r2"], "existing_release": approval_ref, "partitions": result,
            "g02_policy": "PER_PARTITION_RELEASE_AND_RAW_R2_FULL_READBACK_REQUIRED",
            "raw_destination_snapshot": control.release["raw_workspace_census"],
            "g01_dataset_view": {d:len(v) for d,v in control.catalog.items()}}


def replay(control, state):
    raw.require_raw_scope()
    originals = evidence.Originals(control.drive, control.roster["verified_originals"])
    packages = control.roster["cases"]
    captures = reverify_receipts(control, packages)
    response_list, facts = public_evidence(control, state, originals)
    paid = paid_evidence(control, state)
    decisions, bundles, pending = evaluate_cases(control, packages, originals, captures, facts, paid, response_list)
    catalog = control.previous_read("COVERAGE")
    approved = {v["dataset"] for v in catalog}
    reference = evidence.document(control.drive, control.m27["payload"]["artifacts"]["SOURCE_CONTRACTS"]["ref"])["payload"]
    changes = {rules.HOLDINGS: facts["TDCC"], evidence.FEE: facts["FEE"]}
    sources = {name: entry | {"rule_version": rules.RULES, "historical_edition_addendum": changes.get(name),
                              "source_contract_sha256": rules.canonical([entry,changes.get(name)])}
               for name,entry in reference.items()}
    coverage = historical_approved_coverage(catalog, decisions, bundles, paid, changes)
    history = evidence.reconcile_history(control.drive, control.inputs["legacy"], originals, control.scopes, approved, control.catalog)
    raw_plan = raw_candidates(control, sources, paid)
    statuses = Counter(r["state"] for r in decisions)
    cohort = [r for r in decisions if r["scope"]["cohort"]=="M27_OPEN_591"]
    found = [r for r in cohort if r["closed"]]
    followups = campaign.eligible(state, int(time()), due_only=False)
    amounts = campaign.used(state)
    ledger_writers = {"initial_remaining": rules.LIMITS, "used": amounts,
              "remaining": {k:rules.LIMITS[k]-v for k,v in amounts.items()},
              "intents": state["attempts"], "backer_http_confirmed": sum(x.get("outcome",{}).get("actual_http",0)
                    for x in state["attempts"].values() if x["channel"]=="backer"),
              "backer_http_uncertain": sum(x.get("outcome",{}).get("uncertain_attempts",0)
                    for x in state["attempts"].values() if x["channel"]=="backer")}
    ledger_writers["backer_http_retry"] = sum(max(0,x.get("outcome",{}).get("actual_http",0)+x.get("outcome",{}).get("uncertain_attempts",0)-1)
                                              for x in state["attempts"].values() if x["channel"]=="backer")
    counts = {"total":len(decisions),"m27_open_cohort":len(cohort),"remaining":len(pending),
              "work_classes":dict(Counter(r["scope"]["work_class"] for r in cohort)),
              "checked_m27_open":dict(Counter(bundles[r["case_id"]]["status"] for r in cohort)),
              "state":dict(statuses),"by_lane":dict(Counter(r["lane"] for r in cohort if r["closed"])),
              "formal_new_closures":len(found),"open_m27_cohort":len(cohort)-len(found),
              "verdict_breakdown":dict(Counter(r.get("closure",r["state"]) for r in found)),
              "dated_official_cases":sum(bool(b["target_official"]) for b in bundles.values()),
              "new_official_extension_keys":sum(len(bronze.keyset(now["core_and_extended"][era]["D"]) -
                bronze.keyset(before["core_and_extended"][era]["D"])) for now,before in zip(coverage,catalog,strict=True)
                for era in now["core_and_extended"]),
              "newly_reopened":sum(r["before"]["closed"] and not r["closed"] for r in decisions),
              "original_readbacks":dict(Counter(v["state"] for v in captures.values())),
              "previous_batch_original_readbacks_reused":sum(v.get("readback_basis") is not None for v in captures.values()),
              "prior_official_objects_reused":len(originals.read_ids),"provider_receipt_catalog":history["immutable_download_receipts"],
              "additional_cohort":len(history["additional"]), "datasets":len(coverage),
              "new_backer_receipts":sum(r["new"] for r in paid),"empty_backer_receipts":sum(r["empty_capture"] for r in paid if r["new"]),
              "positive_backer_receipts":sum(not r["empty_capture"] for r in paid if r["new"]),
              "new_keys":len({(r["task"]["window"]["dataset"], tuple(k)) for r in paid if not r["edition"] for k in r["keys"]}),
              "same_key_revisions":sum(x["kind"]=="SAME_KEY_REVISED_MULTISET" for r in paid for x in r["comparisons"]),
              "raw_g01":sum(r["g01_original"]=="PASS" for r in raw_plan["partitions"]),
              "raw_g02_candidates":sum(r["g02_candidate"] for r in raw_plan["partitions"]),
              "raw_authorized":sum(r["raw_write_authorized"] for r in raw_plan["partitions"]),
              "raw_produced":0, "public_attempts":amounts["public_http"],"backer_attempts_charged":amounts["backer_http"],
              "due_or_waiting_network_tasks":len(followups),
              "network_state":dict(Counter(r["state"] for r in state["tasks"].values())),
              "reason_breakdown":dict(Counter(r["reason"] for r in pending))}
    closure = "COMPLETE_CURRENT_CASE_COHORT" if not pending else (
        "CAMPAIGN_CONTINUING" if followups else "SEALED_BATCH_EVIDENCE_GAPS_REMAIN")
    terminal = {"state":closure,"remaining":len(pending),"campaign_complete":not pending,
                "published_batch_only":True,"counts":counts,
                "outside_search_branch":{"state":"SEARCH_BACKEND_UNAVAILABLE","nonofficial_http":amounts["nonofficial_http"]}}
    lanes = defaultdict(list)
    for row in decisions:
        lanes[row["lane"]].append(row["case_id"])
    require(set(lanes) == {f"E{n:02}" for n in range(1,9)}, "P5_EIGHT_EXISTING_LANES")
    return {"CASE_SCOPE":control.scopes,"CASE_DECISIONS":decisions,"EVIDENCE_BUNDLES":bundles,
            "SOURCE_CONTRACTS":{"seven_sources":list(rules.AUTHORITIES),"datasets_and_shared_contracts":sources},
            "OFFICIAL_EVIDENCE":{"objects":originals.records(),"new_responses":response_list,"contract_updates":facts},
            "TASK_MANIFEST":{"pending_cases":pending,"network":state["tasks"],"limits":rules.LIMITS,
                             "same_account_backer":True,"concurrency":4,"per_source_host":1,"lanes":dict(lanes),
                             "batch_limit":campaign.BATCH,"seconds":campaign.BATCH_SECONDS,
                             "raw_release_requires_live_approval":True},
            "ATTEMPT_LEDGER":ledger_writers,"REVISION_EVENTS":paid,"COVERAGE":coverage,
            "LEGACY_RECONCILIATION":history,"RAW_ADMISSION_MANIFEST":raw_plan,
            "REPORT":{"counts":counts,"decision_evidence":facts,"state":closure,"task_id":rules.TASK},
            "TERMINAL":terminal}


def report_text(identity, report):
    x = report["counts"]
    read = x["checked_m27_open"]
    return ("# R12.5 P5 Bronze 逐案證據查核\n\n"
            f"修訂 {identity['revision']}，輸入 SHA {identity['input_manifest_hash']}。\n\n"
            f"- M27 待核銷母體 {x['m27_open_cohort']} 件，新正式核銷 {x['formal_new_closures']} 件，剩餘 {x['open_m27_cohort']} 件。"
            f"歷史資料事項另列 {x['additional_cohort']} 筆。\n"
            f"- 回讀目標原件 {read.get('TARGET_ORIGINAL_REPLAYED',0)} 案，佐證原件 {read.get('SUPPORTING_ORIGINAL_READBACK',0)} 案，"
            f"僅能查核範圍與依賴 {read.get('SCOPE_AND_DEPENDENCIES_ONLY',0)} 案。\n"
            f"- 公開 HTTP {x['public_attempts']} 次，Backer 扣額 {x['backer_attempts_charged']} 次，新增有效鍵 {x['new_keys']} 個，"
            f"同鍵修訂 {x['same_key_revisions']} 個。\n"
            f"- RAW G01 回讀 {x['raw_g01']} 分區，G02 候選 {x['raw_g02_candidates']}，已授權 {x['raw_authorized']}，正式產製 {x['raw_produced']}。\n\n"
            "全部覆蓋依有效鍵集合與原生版本對帳。未知歷史範圍及 PIT 分開保留。\n")


def sealed_results(control):
    manifest = control.saved(FINAL)
    doc = io.read(control.drive, manifest)
    identity, payload = doc["identity"], doc["payload"]
    require(identity["input_manifest_hash"] == digest(encode(payload["inputs"])) and
            identity["rules_version"] == rules.RULES and payload["previous"] == control.predecessor,
            "P5_FINAL_SEALED_REVISION")
    return manifest, identity, payload


def raw_roundtrip(control, plan):
    raw.require_raw_scope()
    if not plan["partitions"]:
        return []
    # Real source round-trip in the private P5 test area. A prior verified G02 release
    # separately controls any write to the production RAW hierarchy.
    isolated = private_dir(control.drive, control.folder, "ISOLATED_RAW_READBACK")
    candidates = [r for r in plan["partitions"] if r["g02_candidate"]]
    ids = {r["receipt_id"] for r in candidates}
    refs = evidence.read_receipts(control.catalog, ids)
    results = []
    for part in candidates:
        entry = refs.get(part["receipt_id"])
        if not entry or len(entry["files"]) != 1:
            continue
        _, native = evidence.claim_capture(control.drive, entry)
        parquet, proof = raw.parquet(part, [native], isolated=True)
        packed = gzip.compress(parquet,mtime=0)
        ref = io.immutable(control.drive,isolated,f'{part["partition_id"]}.parquet.gz',packed,"application/gzip")
        require(gzip.decompress(io.exact_bytes(control.drive,ref)) == parquet, "P5_RAW_ISOLATED_DRIVE_READBACK")
        results.append({"partition_id":part["partition_id"],"isolated_raw_result":ref,"proof":proof})
    return results


def audit(control):
    raw.require_raw_scope()
    if control.saved(AUDIT):
        return
    manifest, identity, payload = sealed_results(control)
    require(payload["execution"]["job"] == "execute" and control.info["job"] == "verify", "P5_INDEPENDENT_JOB_REQUIRED")
    checkpoint = io.read(control.drive, payload["inputs"]["campaign_checkpoint"])
    recomputed = replay(control, checkpoint["state"])
    for name, entry in payload["outputs"].items():
        doc = evidence.document(control.drive, entry["ref"])
        require(doc["identity"] == identity and encode(doc["payload"]) == encode(recomputed[name]),
                "P5_INDEPENDENT_REPLAY_MISMATCH_" + name)
    require(io.exact_bytes(control.drive,payload["report"]).decode() == report_text(identity,recomputed["REPORT"]),
            "P5_HUMAN_REPORT_MATCH")
    case_counts = Counter(row["state"] for row in recomputed["CASE_DECISIONS"])
    require(sum(case_counts.values()) == 602 and len(recomputed["TASK_MANIFEST"]["pending_cases"]) ==
            recomputed["TERMINAL"]["remaining"] and set(recomputed["EVIDENCE_BUNDLES"]) ==
            {x["case_id"] for x in recomputed["CASE_DECISIONS"]}, "P5_AUDIT_CASE_TOTAL")
    raw_proofs = raw_roundtrip(control,recomputed["RAW_ADMISSION_MANIFEST"])
    audit_body = {"pass":True,"manifest":manifest,"execution":control.info,"status":"RECOMPUTED_FROM_SOURCE_BYTES_AND_LEDGER",
                  "counts":recomputed["REPORT"]["counts"],"checks":["INDEPENDENT_SHA_AND_NATIVE_CASE_REPLAY",
                    "IMMUTABLE_IDENTITY_CHAIN","602_UNIQUE_IDS_AND_FIXED_591_COHORT","70_APPROVED_DATASETS",
                    "SEVEN_PUBLISHERS","BUDGET_INTENTS","RAW_R2_HANDOFF","COVERAGE_KEYS"],
                  "raw_isolated_readback":raw_proofs}
    control.save(AUDIT,bronze.identity_item(identity,audit_body))
    print(json.dumps({"audit":"passed","readbacks":audit_body["counts"]["original_readbacks"],
                      "raw_isolated_partitions":len(raw_proofs)}),flush=True)


def result_index(control, pointer, latest, payload, predecessor_index, *, folder=None):
    identity = pointer["identity"]
    result = {"task_id":payload.get("task_id",rules.TASK),"CURRENT":pointer,"master":latest,"manifest":pointer["manifest"],
              "audit":pointer["independent_audit"],"previous_index":predecessor_index,"outputs":payload["outputs"],
              "report":payload["report"],"execution":payload["execution"],"rules_version":identity["rules_version"]}
    ref = control.save("P5_RESULTS_INDEX.json",bronze.identity_item(identity,result),folder=folder)
    control.save("CURRENT.json",bronze.identity_item(identity,{"CURRENT":pointer,"master":latest,"index":ref,
        "authoritative_reader":"python3 -m scripts.r11_backer.r125_current --require-current"}),folder=folder)
    return ref


def publish(control):
    raw.require_raw_scope()
    manifest, identity, payload = sealed_results(control)
    approval = control.saved(AUDIT)
    audited = io.read(control.drive,approval)
    require(audited["identity"] == identity and audited["payload"]["pass"] is True and
            audited["payload"]["manifest"] == manifest and audited["payload"]["execution"]["job"] == "verify",
            "P5_NO_PUBLICATION_WITHOUT_INDEPENDENT_READBACK")
    terminal = evidence.document(control.drive,payload["outputs"]["TERMINAL"]["ref"])["payload"]
    pointer = r125_current.pointer(control.previous,predecessor=control.predecessor,identity=identity,manifest=manifest,
                                   audit=approval,terminal=terminal)
    stamp = {"release":control.release_ref,"m27":control.inputs["m27_master"],"task_id":rules.TASK,
             "batch_folder_name":control.batch_folder_name,"manifest":manifest,"previous_index":control.previous_index,
             "execution":payload["execution"],"identity":identity}
    state = control.previous["state"] | {r125_current.CURRENT:pointer,"r125_p5":stamp,
             "terminal_fact":terminal | {"identity":identity,"run":control.info["run"],"historical_terminal":control.predecessor}}
    final = r125_current.publish(control.drive,control.master,control.previous,state,pointer)
    reread, resolved = r125_current.resolve(control.drive,control.master)
    require(final == reread and resolved == pointer,"P5_COMMITTED_MASTER_AND_CURRENT")
    latest = io.ref(control.drive,pointer["master_file_id"]) | {"sequence": final["sequence"]}
    index = result_index(control,pointer,latest,payload,control.previous_index)
    book = control.campaign()
    def record(state):
        state["published"] = {"master":latest,"revision":identity["revision"],"results":index,"activity_sha256":activity(state)}
        state["batches"][str(control.info["run"])] = {"manifest":manifest,"audit":approval,"master":latest}
    book.write(record)
    output(next_batch="true" if campaign.eligible(book.state,int(time())) else "false")
    print(json.dumps({"sealed_master":latest["sequence"],"revision":identity["revision"],
                      "remaining":terminal["remaining"],"scope":"ONE_SEALED_BATCH"}),flush=True)


def handover(control):
    index = control.saved("P5_RESULTS_INDEX.json")
    data = io.read(control.drive,index)
    identity = data["identity"]
    control.save(f"HANDOVER_R12_5_P5_{identity['revision']}.json",bronze.identity_item(identity,
        {"task_id":rules.TASK,"record_type":"EVIDENCE","results":index,"master":data["payload"]["master"],
         "governance":"D-006","execution":control.info,"h_line_paid_calls":0,"reader":"GITHUB_BRIDGE"}),
        folder=control.shared)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("prepare", "execute", "audit", "publish", "handover"))
    stage = parser.parse_args().stage
    raw.require_raw_scope()
    with recovery_policy():
        control = Control(Drive(token()))
        globals()[stage](control)


if __name__ == "__main__":
    main()
