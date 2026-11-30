"""The single production controller for the sealed V2.6 full-history campaign."""

from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime
from math import ceil
import json
import os
from time import monotonic, sleep, time

from . import autonomous_quota as quota, bronze_dispatch, bronze_ledgers, bulk_batch, executable_manifest_v26 as manifest, rc_governance, rc_pipeline, rc_schedule, release_batch
from .archive import compress_original
from .bronze_capture import POLICY, VERIFIED
from .bulk_manifest import SNAPSHOT_ZONE, packed_limit
from .cross_run_ledger import DriveJournal
from .drive_pilot import ROOT, ensure, find, read_drive_bytes, token
from .drive_retry import RC_DELAY_SECONDS, error_class, map_context, recovery_policy
from .final_readiness_v2 import Context, original, private_path, snapshot
from .full_release_evidence import (
    BRANCH, CAMPAIGN, INDEX_SHA, WORKFLOW, Sealed, EvidenceStore, actual_receipt_readback, approval,
    checkout_sha, coverage_snapshot, legacy_item,
)
from .integration_pilot import digest, encode, verify_private_folder
from .live_bronze_admission import advance
from .live_recovery_canary import read_json_file, write_json
from .production_download import management, pending_group, prepare_native_segment, segment
from .release_rehearsal import RehearsalError, require
from .test_archive import GitHub
from .v24_coverage import active_snapshot
from .v25_account import FinMindTransport
from .v26_acceptance import coverage_inventory
from .v26_capacity import CapacityGuard, FLOOR, LEDGER_BUFFER, flight_bytes, observed_drive
from . import rd_balance_probe, rd_contracts, rd_governance, rd_large, rd_probe, rd_quota, rd_repairs
from . import re_accept, re_governance

NAMESPACE = "full_history_v26"
QUEUE_ORDER = ("certified", "inherited", "normal", "exploration")
BATCH_NAME = "NATIVE_BATCH.json"
SUMMARY = "B10_MASTER_RECEIPTS.json"
TERMINAL = {"VERIFIED", "REPAIR", "BLOCKED", "EXPLORATION_CAPTURED", "REUSED"}
WORK_PER_RUN = 12
BRONZE_BATCH = 96


def count_status(state):
    return dict(Counter(row["status"] for row in state["tasks"].values()))


def initial_control(sealed, authorization, order):
    require(authorization["manifest_sha256"] == INDEX_SHA, "V26R_WRONG_CAMPAIGN_MANIFEST")
    return {"campaign": CAMPAIGN, "release": {"id": authorization["file_id"], "sha256": authorization["sha256"]},
            "manifest_sha256": INDEX_SHA, "slot": 0, "batch_number": 0, "first_receipt_verified": False,
            "queues": list(order), "cursors": {name: manifest.origin(sealed.index, name) for name in order
                                              if name not in {"inherited", "legacy_repair"}},
            "inherited_offset": 0, "active": None, "totals": {}, "source_requests": 0, "b09_requests": 0,
            "stored_new_bytes": 0, "distinct_verified_rows": 0, "batches_committed": 0, "last_batch": None,
            "wait": None, "baseline_master_sha256": authorization["master_sha256"]}


def workflow_output(name, value):
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a", encoding="utf-8") as target:
            print(f"{name}={value}", file=target)


def publish_next(result):
    workflow_output("continue_now", str(result["continue_now"]).lower())
    workflow_output("control_state", result["state"])
    if "recovery_batch" in result:
        workflow_output("recovery_batch", result["recovery_batch"])
        workflow_output("recovery_eligible", str(result["recovery_eligible"]).lower())


def here(name, parent, access, *, create):
    from .v24_regression import private_child

    return private_child(parent, name, access, create=create)


class LiveContext(Context):
    def __init__(self, access):
        self.access, self._production = access, None


class Runtime:
    def __init__(self, access, sealed, authorization, parent, master, bronze, *, isolation=False, origin=None, legacy_master=None):
        self.access, self.sealed, self.auth = access, sealed, authorization
        self.parent, self.master, self.bronze = parent, master, bronze
        self.isolation, self.origin = isolation, origin
        self.capture = authorization.get("policy") == POLICY
        self.rc = authorization.get("rc")
        self.rd = authorization.get("rd")
        self.re = authorization.get("re")
        self._rd_profile = None
        self.legacy_master = legacy_master or master
        self.run = int(os.environ["GITHUB_RUN_ID"])
        self.attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
        self.order = ("certified", "normal", "exploration") if isolation else QUEUE_ORDER + (("legacy_repair",) if self.capture else ())
        self.step_limit = 1 if isolation else BRONZE_BATCH if self.capture else WORK_PER_RUN
        self._baseline = None

    def baseline(self):
        if self._baseline is not None:
            return self._baseline
        if self.isolation:
            self._baseline = read_json_file(self.parent, "ISOLATED_BASE.json", self.access)
            return self._baseline
        path = "CARRY_FORWARD.json"
        if find(self.parent, path, self.access):
            self._baseline = read_json_file(self.parent, path, self.access)
            return self._baseline
        context = LiveContext(self.access)
        current = self.legacy_master.head()
        require(digest(encode(current)) == self.auth["master_sha256"], "V26R_LATEST_MASTER_REQUIRES_RECONCILIATION")
        active = active_snapshot(context)
        require(not active["dispositions"].get("HOLD") and not active["dispositions"].get("REUSABLE_STAGED"),
                "V26R_LEGACY_BATCH_NEEDS_HANDOFF")
        group = pending_group(context.plan, context.supplement, current["state"])
        waiting = []
        if group:
            plan = context.plan if group == "BASE" else context.supplement
            _, ledger, _, _ = segment(plan, current, context.campaign, self.access, group, create=False)
            rows = {row["task_id"]: row for row in ledger["items"]}
            waiting = [legacy_item(rows[record["task_id"]], {"manifest_sha256": active["manifest_sha"],
                       "journal_sequence": active["journal_sequence"]})
                       for record in active["tasks"] if record["disposition"] == "DOWNLOAD_REQUIRED"]
        carry = coverage_snapshot(self.sealed, active)
        b09 = self.sealed.read("B09_QUEUE.json")
        pending = {key: b09[key] for key in ("legacy", "historical_source", "historical_calendar", "boundary_and_source")}
        legacy_repair, legacy_unmapped = self.load_legacy_repairs(pending["legacy"]) if self.capture else ([], [])
        data = {"master_sha256": self.auth["master_sha256"], "positions": active["dispositions"],
                "waiting": waiting, "coverage": carry, "b09": pending,
                "legacy_repair": legacy_repair, "legacy_unmapped": legacy_unmapped,
                "receipt_source_count": carry["unique_verified_source_requests"],
                "legacy_verified_active": [{"task_id": row["task_id"], "receipt": row["receipt"]}
                    for row in active["tasks"] if row["disposition"] == "VERIFIED_RECEIPT"]}
        write_json(self.parent, path, json.loads(encode(data)), self.access)
        self._baseline = read_json_file(self.parent, path, self.access)
        return self._baseline

    def load_legacy_repairs(self, rows):
        from concurrent.futures import ThreadPoolExecutor

        def one(batch_name):
            try:
                folder = here(batch_name, self.legacy_master.parent, self.access, create=False)
                body = read_json_file(folder, release_batch.MANIFEST_NAME, self.access)
                head = DriveJournal(folder, self.access).head()
                require(head and head["state"]["manifest_sha"] == digest(encode(body)), "BRONZE_LEGACY_REPAIR_BINDING")
                return {row["task_id"]: (row, head["state"]["tasks"][row["task_id"]]) for row in body["items"]}
            except (OSError, ValueError, RuntimeError, KeyError):
                return {}

        names = sorted({row["batch"] for row in rows})
        with ThreadPoolExecutor(max_workers=8) as pool:
            batches = dict(zip(names, map_context(pool, one, names), strict=True))
        mapped, unmapped = [], []
        for row in rows:
            match = batches[row["batch"]].get(row["task_id"])
            if not match or match[1]["status"] != "BLOCKED" or match[1].get("reason") != row["reason"]:
                unmapped.append(row | {"bronze_disposition": "LEGACY_RECORD_REQUIRES_FOLLOW_UP"})
                continue
            original, prior = match
            mapped.append(legacy_item(original, {"archived_blocker": row, "prior_status": prior["status"]}) | {"legacy_repair": True})
        return mapped, unmapped

    def state(self, allow_launch=False):
        rec = self.master.head()
        require(rec is not None, "V26R_MASTER_MISSING")
        value = rec["state"].get(NAMESPACE)
        if value is None:
            require(not self.rc and allow_launch and digest(encode(self.legacy_master.head())) == self.auth["master_sha256"],
                    "V26R_LAUNCH_APPROVAL_OR_ANCHOR")
            carry = self.baseline()
            require(carry["master_sha256"] == self.auth["master_sha256"], "V26R_CARRY_FORWARD_ANCHOR")
            value = initial_control(self.sealed, self.auth, self.order)
            if self.capture:
                value.update({"policy": POLICY, "active_batch_target": BRONZE_BATCH, "quality_pending": 0,
                              "quality_findings": 0, "empty_unclassified": 0, "reused": 0, "unknown_requests": 0,
                              "legacy_repair_offset": 0, "unmapped_legacy_repairs": len(carry.get("legacy_unmapped", ())),
                              "distinct_verified_rows": None})
            if self.isolation:
                value["cursors"]["normal"]["dataset_offset"] = carry["normal_split_dataset_offset"]
            rec = advance(self.master, rec, **{NAMESPACE: value})
        require(value["campaign"] == CAMPAIGN and value["manifest_sha256"] == INDEX_SHA and
                value["release"] == {"id": self.auth["file_id"], "sha256": self.auth["sha256"]}, "V26R_ACTIVE_RELEASE_MISMATCH")
        if self.rc:
            rc_governance.verify_master(self.master, rec, value, self.rc)
        if self.rd:
            rd_governance.verify_control(rec, value, self.rd)
        if self.re:
            re_governance.verify_control(rec, value, self.re)
        return rec, value

    def reserve_directory(self, batch_number, *, create=False):
        return here(f"BATCH_{batch_number:08d}", self.parent, self.access, create=create)

    def resolve_destination(self, item, access, *, create):
        from .live_recovery_canary import month_folder
        from .release_probes import Task

        return month_folder(self.bronze, Task(item["dataset"], item["start"], item["end"]), access, create=create)

    def stage(self, parent, create):
        return here("STAGING", parent, self.access, create=create)

    def account(self):
        folder = here("TEST_ACCOUNT", self.parent, self.access, create=False) if self.isolation else self.sealed.account_folder()
        return DriveJournal(folder, self.access)

    def request_index(self):
        return here("VERIFIED_REQUEST_INDEX", self.parent, self.access, create=True)

    def available(self):
        if self.isolation:
            mode = os.environ.get("R12R_TEST_CAPACITY")
            if mode == "LOW":
                return {"available_bytes": FLOOR - 1}
        return observed_drive(self.access)

    @contextmanager
    def transport(self, batch, *, account_view=None, case_probe=False):
        broker_type = rd_quota.AccountBroker if self.rd and not case_probe else quota.AccountBroker
        owner = f"{self.run}:{self.attempt}:{CAMPAIGN}"
        tuning = {"coalesce": bool(self.re)} if broker_type is rd_quota.AccountBroker else {}
        broker = broker_type(self.account(), owner, current_view=account_view, **tuning)
        broker.acquire()
        try:
            if self.isolation:
                from .full_history_rehearsal import fixture_provider

                yield FinMindTransport(broker, "isolated-fixture", preflight=False, payload=fixture_provider(batch["items"]))
            else:
                if self.rd and not case_probe:
                    from functools import partial
                    from .live_bronze_admission import fetch_native_payload

                    yield FinMindTransport(broker, os.environ.get("FINMIND_BACKER_TOKEN"), preflight=False,
                                           payload=partial(fetch_native_payload, stream_capture=True))
                else:
                    yield FinMindTransport(broker, os.environ.get("FINMIND_BACKER_TOKEN"), preflight=False)
        finally:
            broker.close()

    def new_batch(self, rec, control, capacity):
        if control["slot"] >= len(control["queues"]):
            return rec, control, None, None, None
        if not capacity.check(0, 2 * 1024 * 1024, new_batch=True)["can_admit"]:
            return rec, control, None, None, "WAIT_CAPACITY"
        index, baseline = self.sealed.index, self.baseline()
        queue = control["queues"][control["slot"]]
        parent = self.reserve_directory(control["batch_number"], create=True)
        batch_store = DriveJournal(here("EXECUTION", parent, self.access, create=True), self.access)
        staging = self.stage(parent, True)
        persisted = find(parent, BATCH_NAME, self.access)
        if persisted:
            fid, raw = original(self.access, parent, BATCH_NAME)
            batch = json.loads(raw)
        else:
            if self.rc and queue == "normal":
                target = control.get("active_batch_target", rc_schedule.INITIAL_BATCH)
                limit = target
                stamp = datetime.now(SNAPSHOT_ZONE).isoformat()
                series = self.rd.get("series", {}).get("source") if self.rd else None
                while True:
                    selected, start, finish, exhausted, holds = rc_schedule.render(
                        index, self.sealed.read, control["cursors"][queue], control.get("rc_cursor"),
                        limit=limit, known_requests=baseline["coverage"]["exact"], captured_at=stamp, series_revision=series)
                    if not self.rd:
                        break
                    report, witnesses = self._rd_profile
                    updated = []
                    for item in selected:
                        fragments = rd_contracts.adjust(item, witnesses)
                        if len(fragments) > 1 and bronze_ledgers.known_capture(self.request_index(), item, self.access):
                            fragments = [item]
                        updated.extend(fragments)
                    if len(updated) <= 1008:
                        selected = updated
                        break
                    limit //= 2
                if self.rd:
                    repairs, drained = rd_repairs.reconcile(self, control, selected, witnesses, target=target)
                else:
                    completed = set(control.get("rc_repair_done", []))
                    available = [v for v in rc_governance.archived_repairs(self.sealed, self.rc) if v["item"]["request_id"] not in completed]
                    repair = available[:max(1, int(len(selected) * .05))]
                    require(not {v["item"]["request_id"] for v in repair} & {item["request_id"] for item in selected}, "RC_REPAIR_ALREADY_SELECTED")
                    repairs = [v["item"] | {"rc_prior_repair": v["incident"], "legacy_repair": True} for v in repair]
                    drained = len(repair) == len(available)
                batch = bulk_batch.prepare_windows(index, repairs + selected, batch_store, self.access, staging,
                    self.resolve_destination, capture=True, durable_uploads=bool(self.re)) | {
                    "v26_cursor": control["cursors"][queue], "v26_next_cursor": control["cursors"][queue],
                    "rc_cursor": start, "rc_next_cursor": finish, "v26_exhausted": exhausted and drained,
                    "v26_overlap_holds": holds}
            elif queue in {"inherited", "legacy_repair"}:
                from .bulk_batch import prepare_windows

                offset = queue + "_offset"
                start = control[offset]
                records = baseline["waiting" if queue == "inherited" else "legacy_repair"]
                selected = records[start:start + control.get("active_batch_target", self.step_limit)]
                batch = prepare_windows(index, selected, batch_store, self.access, staging, self.resolve_destination,
                                        capture=self.capture, durable_uploads=bool(self.re)) | {
                    "v26_cursor": {offset: start}, "v26_next_cursor": {offset: start + len(selected)},
                    "v26_exhausted": start + len(selected) >= len(records), "v26_overlap_holds": []}
            else:
                limit = 1 if not control["first_receipt_verified"] or self.isolation else min(
                    control.get("active_batch_target", self.step_limit), manifest.BATCH_LIMIT)
                capture = datetime.now(SNAPSHOT_ZONE).isoformat()
                batch = prepare_native_segment(index, self.sealed.read, batch_store, self.access, staging,
                       resolve_destination=self.resolve_destination, cursor=control["cursors"][queue], limit=limit,
                       known_requests=baseline["coverage"]["exact"], capture_at=capture, capture=self.capture,
                       durable_uploads=bool(self.re))
                if self.isolation:
                    batch["v26_exhausted"] = True
            batch |= {"campaign": CAMPAIGN, "release_sha256": self.auth["sha256"], "queue": queue,
                      "batch_number": control["batch_number"]}
            if self.capture:
                batch |= {"capture_policy": POLICY, "created_at": int(time())}
            if self.rd:
                report, witnesses = self._rd_profile
                batch["rd_policy"] = {"release_sha256": self.rd["sha256"], "spec_sha256": rd_governance.SPEC_SHA,
                    "witnesses": witnesses, "initial_circuit": rd_repairs.seed_circuit(
                        self, control.get("rd_circuit", {}), witnesses, report)}
            fid = write_json(parent, BATCH_NAME, json.loads(encode(batch)), self.access)
        expected_cursor = ({queue + "_offset": control[queue + "_offset"]} if queue in {"inherited", "legacy_repair"}
                           else control["cursors"][queue])
        require(batch["queue"] == queue and batch["campaign"] == CAMPAIGN and batch["batch_number"] == control["batch_number"]
                and batch["stage"] == staging and batch["v26_cursor"] == expected_cursor and
                batch["index_sha256"] == INDEX_SHA and batch["release_sha256"] == self.auth["sha256"],
                "V26R_BATCH_PLAN_MISMATCH")
        if self.rc and queue == "normal":
            require("rc_cursor" in batch and (not control.get("rc_cursor") or batch["rc_cursor"] == control["rc_cursor"]),
                    "RC_BATCH_CURSOR_MISMATCH")
        if not batch_store.head():
            value = bulk_batch.initial(batch)
            if self.rd:
                value["rd_circuit"] = batch["rd_policy"]["initial_circuit"]
            if self.capture:
                self.apply_reuse(batch, value, baseline)
            batch_store.initialize(value)
        control = control | {"active": {"folder_id": parent, "file_id": fid, "sha256": digest(encode(batch)),
                                        "queue": queue, "ordinal": control["batch_number"]}, "wait": None}
        if self.rd:
            control["rd_release_sha256"] = self.rd["sha256"]
            if stream := self.rd.get("stream"):
                control["rd_stream_sha256"] = stream["sha256"]
            if series := self.rd.get("series"):
                control["rd_series_sha256"] = series["sha256"]
        if self.re:
            control["re_release_sha256"] = self.re["sha256"]
        rec = advance(self.master, rec, **{NAMESPACE: control})
        return rec, control, batch, batch_store, None

    def apply_reuse(self, batch, value, baseline):
        from concurrent.futures import ThreadPoolExecutor

        request_index = self.request_index()
        keys = [bronze_ledgers.query_key(item) for item in batch["items"]]
        require(len(keys) == len(set(keys)), "BRONZE_DUPLICATE_REQUEST_IN_BATCH")

        def lookup(item):
            key = bronze_ledgers.query_key(item)
            verified = bronze_ledgers.known_capture(request_index, item, self.access)
            return verified or baseline["coverage"].get("sources", {}).get(key), bool(verified)

        with ThreadPoolExecutor(max_workers=8) as pool:
            for item, (receipt, exact) in zip(batch["items"], map_context(pool, lookup, batch["items"]), strict=True):
                value["tasks"][item["task_id"]]["ready_at"] = batch["created_at"]
                if receipt:
                    value["tasks"][item["task_id"]] |= {"status": "REUSED", "receipt": receipt}
                    if getattr(self, "rd", None) and exact:
                        value["tasks"][item["task_id"]]["rd_capture_reuse"] = {
                            "state": "COVERED_BY_EXISTING_CAPTURE", "scope": "EXACT_QUERY_CAPTURE",
                            "request_id": item["request_id"], "existing_request_id": receipt["request_id"],
                            "receipt_id": receipt["receipt_id"], "file_id": receipt["file_id"],
                            "raw_sha256": receipt["proof"]["raw_sha"], "gzip_sha256": receipt["proof"]["packed_sha"]}
                elif getattr(self, "rd", None) and rd_large.enabled(item):
                    witness = self._rd_profile[1].get(item["dataset"], {}).get("reusable_capture")
                    if witness and witness["query"] == item["parameters"]:
                        value["tasks"][item["task_id"]] |= {"status": "STAGED", "pages": [witness["page"]],
                            "rd_external_stage": {k: witness[k] for k in ("parent", "name", "file_id", "reservation_id")}}

    def active_batch(self, control):
        active = control["active"]
        if not active:
            return None, None
        parent = self.reserve_directory(active["ordinal"])
        fid, raw = original(self.access, parent, BATCH_NAME)
        require(parent == active["folder_id"] and fid == active["file_id"] and digest(raw) == active["sha256"],
                "V26R_BATCH_READBACK")
        batch = json.loads(raw)
        store = DriveJournal(here("EXECUTION", parent, self.access, create=False), self.access)
        if self.rc and not control.get("rc_amendment_sha256"):
            rc_governance.anchored(store, self.rc["checkpoint"])
        bulk_batch.check_batch(batch, store.head())
        return batch, store

    def evidence(self, control, *, create):
        corpus = here("B09_ORIGINALS", self.parent, self.access, create=create)
        approved = self.auth.get("approved_source_proofs") or {}
        parent = control["active"]["folder_id"]
        journal = DriveJournal(here("B09_EXECUTION", parent, self.access, create=create), self.access)
        return EvidenceStore(corpus, self.access, approved, journal=journal,
                             known_sources=self.baseline()["coverage"].get("sources"))

    def dispatch(self, phase, interrupt=False):
        rec, current = self.state(allow_launch=phase == "launch")
        if not current["first_receipt_verified"] and current["slot"] > 0:
            raise RehearsalError("V26R_FIRST_VERIFIED_RECEIPT_REQUIRED")
        capacity = CapacityGuard(self.available)
        batch, store = self.active_batch(current)
        if batch is None:
            if self.rd:
                self._rd_profile = rd_probe.profile(self)
                if self._rd_profile[0] is None:
                    return {"state": "WAIT_RD_CANARY", "stage": phase}
                if self.rd.get("stream"):
                    observation, witness = rd_balance_probe.profile(self)
                    if observation is None:
                        return {"state": "WAIT_RD_STREAM_CANARY", "stage": phase}
                    if witness:
                        self._rd_profile[1][rd_contracts.BALANCE] = witness
                if series := self.rd.get("series"):
                    self._rd_profile[1][rd_contracts.OPTIONS] = series["option_witness"]
            rec, current, batch, store, deferred = self.new_batch(rec, current, capacity)
            if batch is None:
                return {"state": deferred or "COMPLETE", "stage": phase}
        row = store.head()
        if self.rc:
            if all(task["status"] in bronze_ledgers.TERMINAL for task in row["state"]["tasks"].values()):
                return {"state": "BATCH_READY_FOR_MASTER", "states": count_status(row["state"])}
            prior = quota.open_book(self.account(), parallel=bool(self.rd))
            with self.transport(batch, account_view=prior) as transport:
                advanced = rc_pipeline.dispatch(batch, row, store, self.access, self.run, transport, capacity,
                    self.resolve_destination, prior_book=prior[1])
            return {"state": "BATCH_CHECKPOINTED", "queue": batch["queue"], "batch_number": current["batch_number"],
                    "states": count_status(advanced["state"]), "rc_metrics": advanced["state"]["rc_run_metrics"][str(self.run)],
                    "checkpoint_sequence": advanced["sequence"], "capacity": advanced["state"].get("capacity_guard")}
        if self.capture:
            with self.transport(batch) as transport:
                if transport.broker.book["auth_hold"]:
                    return {"state": "STOP_AUTH"}
                advanced = bronze_dispatch.dispatch(batch, row, store, self.access, self.run, transport, capacity,
                    workers=1 if self.isolation else bronze_dispatch.WORKERS, ceiling=1 if self.isolation else max(self.step_limit, len(batch["items"])),
                    interrupt=interrupt, recovery_now=int(time()) + 181 if self.isolation and phase == "resume" else None)
            return {"state": "BATCH_CHECKPOINTED", "slot": current["slot"], "queue": batch["queue"],
                    "batch_number": current["batch_number"], "states": count_status(advanced["state"]),
                    "physical_primary_attempt_events": len(advanced["state"]["events"]) - len(row["state"]["events"]),
                    "capacity": advanced["state"].get("capacity_guard")}
        evidence = self.evidence(current, create=True)
        ready = row["state"]["tasks"]
        blocked = {}
        for item in batch["items"]:
            key = item["task_id"]
            if ready[key]["status"] == "READY" and (reason := evidence.reason_to_defer_primary(item)):
                blocked[key] = ready[key] | {"status": "REPAIR", "reason": reason}
        if blocked:
            row = advance(store, row, tasks=ready | blocked)
        with self.transport(batch) as transport:
            if transport.broker.book["auth_hold"]:
                return {"state": "STOP_AUTH"}
            before = len(row["state"]["events"])
            expired_now = int(time()) + 91 if self.isolation and phase == "resume" else None
            if expired_now:
                row = bulk_batch.recover(batch, row, store, self.access, now=expired_now)
            if interrupt:
                from unittest.mock import patch

                upload = bulk_batch.stage_blob
                def simulate(*args):
                    upload(*args)
                    raise OSError("isolated interruption after durable upload")
                with patch.object(bulk_batch, "stage_blob", side_effect=simulate):
                    row = release_batch.dispatch(batch, row, store, self.access, self.run, transport=transport,
                                                 capacity=capacity, request_ceiling=self.step_limit)
            else:
                row = release_batch.dispatch(batch, row, store, self.access, self.run, transport=transport,
                                             capacity=capacity, request_ceiling=self.step_limit)
            for item in batch["items"]:
                key = item["task_id"]
                task = row["state"]["tasks"][key]
                if (task["status"] != "STAGED" or item["completeness"]["method"] != "deferred_source_reconciliation" or
                        item["completeness"].get("planned_class") == "EXPLORATION"):
                    continue
                if task.get("comparison", {}).get("retry_at", 0) > int(time()):
                    continue
                outcome = evidence.collect(item, transport, capacity, int(time()))
                if task.get("comparison") != outcome:
                    row = bulk_batch.update(store, row, key, task | {"comparison": outcome})
            return {"state": "BATCH_CHECKPOINTED", "slot": current["slot"], "queue": batch["queue"],
                    "batch_number": current["batch_number"], "states": count_status(row["state"]),
                    "physical_primary_attempt_events": len(row["state"]["events"]) - before,
                    "capacity": row["state"].get("capacity_guard")}

    def accept(self, expected_batch=None):
        rec, current = self.state()
        if expected_batch is not None:
            active = current["active"]
            if not active or active["ordinal"] != expected_batch:
                return {"state": "RECOVERY_BATCH_NO_LONGER_ACTIVE"}
        batch, store = self.active_batch(current)
        if batch is None:
            return {"state": "NO_ACTIVE_BATCH"}
        if self.capture:
            if self.rc:
                row = store.head()
                if any(t["status"] not in bronze_ledgers.TERMINAL for t in row["state"]["tasks"].values()):
                    return {"state": "BATCH_REMAINS_OPEN", "states": count_status(row["state"])}
                if self.re:
                    return re_accept.finalize(self, rec, current, batch, store, row)
                archived = self.commit_capture_receipts(rec, current, batch, row)
                return self.commit_master(rec, current, batch, archived)
            guard = CapacityGuard(self.available)
            evidence = EvidenceStore(None, self.access, self.auth.get("approved_source_proofs"))
            row = bulk_batch.accept(batch, store.head(), store, self.access, destination=self.resolve_destination,
                                    comparison_reader=evidence.official, capacity=guard)
            if any(row["status"] not in bronze_ledgers.TERMINAL for row in row["state"]["tasks"].values()):
                return {"state": "BATCH_REMAINS_OPEN", "states": count_status(row["state"])}
            archived = self.commit_capture_receipts(rec, current, batch, row)
            return self.commit_master(rec, current, batch, archived)
        evidence = self.evidence(current, create=True)
        guard = CapacityGuard(self.available)

        def read_comparison(item):
            return evidence.comparison(item)

        row = bulk_batch.accept(batch, store.head(), store, self.access, destination=self.resolve_destination,
                                comparison_reader=read_comparison, reread_verified=False, capacity=guard)
        if any(task["status"] not in TERMINAL for task in row["state"]["tasks"].values()):
            return {"state": "BATCH_REMAINS_OPEN", "states": count_status(row["state"])}
        archived = self.commit_receipts(current, batch, row, evidence)
        return self.commit_master(rec, current, batch, archived)

    def commit_capture_receipts(self, master, control, batch, record, *, frozen_quota=None):
        active = control["active"]
        folder = active["folder_id"]
        if find(folder, SUMMARY, self.access):
            result = read_json_file(folder, SUMMARY, self.access)
            require(result["manifest_sha256"] == active["sha256"] and
                    result["batch_journal_sha256"] == digest(encode(record)) and
                    result["commit_master_sequence"] == master["sequence"] + 1, "BRONZE_BATCH_RECOVERY_BINDING")
            return result
        result = bronze_ledgers.summarize(batch, record, folder, self.request_index(), self.access, master_sequence=master["sequence"] + 1)
        if self.rc:
            from . import rc_ledgers

            result["artifacts"].update(rc_ledgers.commit(batch, record, result, folder, self.account(), self.access, master,
                                                      frozen_quota=frozen_quota))
            metrics = record["state"].get("rc_run_metrics", {})
            result["rc_final_run"] = max(metrics.values(), key=lambda row: (row["started_at"], row["run_id"]),
                                         default=None) if frozen_quota is not None else metrics.get(str(self.run))
            if self.rd:
                acted, fixed = rd_contracts.completed_repairs(batch, record["state"]["tasks"])
                parent_states = {parent["request_id"]: parent.get("original_status", "REPAIR") for item in batch["items"]
                                 if (parent := item.get("rd_repair_parent"))}
                fixed_states = Counter(parent_states[parent] for parent in fixed)
                open_child_failures = Counter(record["state"]["tasks"][item["task_id"]]["status"] for item in batch["items"]
                    if item.get("rd_repair_parent") and record["state"]["tasks"][item["task_id"]]["status"] in {"REPAIR", "BLOCKED"})
                option_acted = {item["rd_repair_parent"]["request_id"] for item in batch["items"] if item.get("rd_repair_parent") and
                                item.get("rd_contract", {}).get("revision") == rd_contracts.OPTION_REPAIR}
                result["rd_repair"] = {"acted": acted, "fixed": fixed, "fixed_previous_states": dict(fixed_states),
                                       "bounded_option_acted": sorted(option_acted & set(acted)),
                                       "open_child_failures": dict(open_child_failures),
                                       "circuit": record["state"].get("rd_circuit", {})}
                value = result["rd_repair"] | {"batch": batch["batch_number"], "execution_sha256": digest(encode(record))}
                fid = write_json(folder, "B09_REPAIR_RECONCILIATION.json", value, self.access)
                result["artifacts"]["B09_REPAIR_RECONCILIATION.json"] = {"file_id": fid, "sha256": digest(encode(value))}
        result |= {"manifest_sha256": active["sha256"], "batch_journal_sha256": digest(encode(record)),
                   "batch_number": active["ordinal"], "queue": batch["queue"], "commit_master_sequence": master["sequence"] + 1,
                   "capacity": record["state"].get("capacity_guard")}
        write_json(folder, SUMMARY, result, self.access)
        return result

    def commit_receipts(self, control, batch, record, evidence):
        active = control["active"]
        folder = active["folder_id"]
        if find(folder, SUMMARY, self.access):
            result = read_json_file(folder, SUMMARY, self.access)
            require(result["manifest_sha256"] == active["sha256"] and
                    result["batch_journal_sha256"] == digest(encode(record)), "V26R_COMMIT_RECOVERY_WITNESS")
            return result
        receipts, repair, lanes, seen = {}, {}, defaultdict(dict), set()
        carry = self.baseline()["coverage"]["intervals"]
        for item in batch["items"]:
            key = item["task_id"]
            task = record["state"]["tasks"][key]
            lanes[item["lane"]][key] = {"status": task["status"], "attempts": task["attempts"]}
            if task["status"] in {"REPAIR", "BLOCKED", "EXPLORATION_CAPTURED"}:
                repair[key] = {"dataset": item["dataset"], "parameters": item["parameters"], "status": task["status"],
                               "reason": task.get("reason"), "comparison": task.get("comparison"), "pages": task.get("pages", []),
                               "unknown_reservation": task.get("pending", {}).get("grant_id")}
            if task["status"] != "VERIFIED":
                continue
            rows = actual_receipt_readback(item, task["receipt"], self.access)
            evidence.remember(item, task["receipt"])
            scoped = carry.get(item["dataset"], {})
            # Existing validated originals overlap some unavoidable full-venue
            # replies. Keep the provider bytes and credit only new keys.
            novel = [row for row in rows if not any(lo <= row.get("date", "") <= hi for lo, hi in
                                                    [*scoped.get(str(row.get("stock_id", item["parameters"].get("data_id", ""))), []),
                                                     *scoped.get("", [])])]
            keys = coverage_inventory(item, novel)
            unique = [key for key in keys if key not in seen]
            seen.update(unique)
            receipts[key] = task["receipt"] | {"logical_credit": {"rows_new_after_verified_reuse": len(unique),
                 "native_key_sha256": digest(encode(unique)), "rows_reused_or_duplicate": len(rows) - len(unique)}}
        for lane, tasks in sorted(lanes.items()):
            write_json(folder, f"{lane}_EXECUTION.json", {"tasks": tasks}, self.access)
        write_json(folder, "B09_RESULTS.json", {"records": repair, "source_evidence_missing_stays_out_of_bronze": True}, self.access)
        aux = evidence.journal.head()
        result = {"manifest_sha256": active["sha256"], "batch_journal_sha256": digest(encode(record)),
                  "batch_number": active["ordinal"], "queue": batch["queue"], "states": count_status(record["state"]),
                  "receipts": receipts, "b09_records": len(repair), "new_native_rows": len(seen),
                  "source_requests": len(record["state"]["events"]),
                  "b09_requests": sum(item.get("attempts", 0) for item in aux["state"]["comparisons"].values()) if aux else 0}
        write_json(folder, SUMMARY, result, self.access)
        return result

    def commit_master(self, rec, control, batch, summary):
        # One atomic transition commits both the credited receipts and the next
        # cursor. An interrupted retry cannot advance it or count it twice.
        capture = batch.get("capture_policy") == POLICY
        verified = summary["states"].get(VERIFIED if capture else "VERIFIED", 0)
        ready = control["first_receipt_verified"] or verified > 0
        next_control = control | {
            "active": None, "first_receipt_verified": ready, "batch_number": control["batch_number"] + 1,
            "batches_committed": control["batches_committed"] + 1,
            "totals": dict(Counter(control["totals"]) + Counter(summary["states"])),
            "distinct_verified_rows": None if capture else control["distinct_verified_rows"] + summary["new_native_rows"],
            "stored_new_bytes": control["stored_new_bytes"] + sum(row["proof"]["bytes"] for row in summary["receipts"].values()),
            "source_requests": control["source_requests"] + summary["source_requests"],
            "b09_requests": control["b09_requests"] + summary["b09_requests"],
            "last_batch": control["active"] | {"summary_sha256": digest(encode(summary)), "accept_run": self.run}}
        if capture:
            target = control["active_batch_target"]
            if summary["capacity"] and summary["capacity"]["state"] == "WARN":
                target = max(24, target // 2)
            elif ready:
                target = min(BRONZE_BATCH, target + 12)
            next_control.update({"active_batch_target": target, "quality_pending": control["quality_pending"] + summary["quality_pending"],
                                 "quality_findings": control["quality_findings"] + summary["quality_findings"],
                                 "empty_unclassified": control["empty_unclassified"] + summary["empty_unclassified"],
                                 "reused": control["reused"] + summary["reused_count"],
                                 "unknown_requests": control["unknown_requests"] + summary["request_outcomes_unconfirmed"]})
            next_control["last_batch"]["artifacts"] = summary["artifacts"]
        if getattr(self, "rc", None):
            repairs = {item["request_id"] for item in batch["items"] if "rc_prior_repair" in item}
            if repairs:
                next_control["rc_repair_done"] = sorted(set(control.get("rc_repair_done", ())) | repairs)
                require(control["totals"].get("REPAIR", 0) >= len(repairs), "RC_REPAIR_CONTROL_COUNT")
                remaining_repairs = next_control["totals"]["REPAIR"] - len(repairs)
                next_control["totals"]["REPAIR"] = remaining_repairs
            next_control["rc_amendment_sha256"] = self.rc["sha256"]
            if batch.get("rc_next_cursor"):
                next_control["rc_cursor"] = batch["rc_next_cursor"]
            warning = (summary["capacity"] or {}).get("state") == "WARN"
            next_control["active_batch_target"] = rc_schedule.batch_target(control["active_batch_target"],
                warnings=warning, saturated=len(batch["items"]) >= control["active_batch_target"] and not summary["b09_records"] and
                (summary.get("rc_final_run") or {}).get("elapsed_seconds", 3600) < 25 * 60)
        if getattr(self, "rd", None) and (rd_result := summary.get("rd_repair")):
            next_control["rd_repairs_acted"] = sorted(set(control.get("rd_repairs_acted", [])) | set(rd_result["acted"]))
            next_control["rd_repairs_fixed"] = sorted(set(control.get("rd_repairs_fixed", [])) | set(rd_result["fixed"]))
            if acted_options := rd_result.get("bounded_option_acted"):
                next_control["rd_option_repairs_acted"] = sorted(set(control.get("rd_option_repairs_acted", [])) | set(acted_options))
            next_control["rd_circuit"] = rd_result["circuit"]
            for status, count in rd_result["open_child_failures"].items():
                next_control["totals"][status] -= count
            for status, count in rd_result.get("fixed_previous_states", {"REPAIR": len(rd_result["fixed"])}).items():
                require(next_control["totals"].get(status, 0) >= count, "RD_REPAIR_PARENT_COUNT")
                if count:
                    next_control["totals"][status] -= count
        if batch["queue"] in {"inherited", "legacy_repair"}:
            offset = batch["queue"] + "_offset"
            next_control[offset] = batch["v26_next_cursor"][offset]
        else:
            next_control["cursors"] = control["cursors"] | {batch["queue"]: batch["v26_next_cursor"]}
        if batch["v26_exhausted"]:
            next_control["slot"] = control["slot"] + 1
        began = monotonic()
        updated = advance(self.master, rec, **{NAMESPACE: next_control})
        return {"state": "MASTER_COMMITTED", "master_sequence": updated["sequence"], "verified": verified,
                "b09_records": summary["b09_records"], "first_batch_verified": ready, "queue": batch["queue"],
                "master_commit_seconds": round(monotonic() - began, 5)}

    def next_action(self, *, check_capacity=True):
        _, current = self.state()
        capture = getattr(self, "capture", False)
        rc = getattr(self, "rc", None)
        if current["slot"] >= len(current["queues"]) and not current["active"]:
            return {"state": bronze_ledgers.close_state(current) if capture else "COMPLETE", "continue_now": False}
        if not current["first_receipt_verified"] and current["slot"] > 0:
            return {"state": "HOLD_ENGINE" if capture else "FIRST_BATCH_UNVERIFIED", "continue_now": False}
        now = int(time())
        batch, store = self.active_batch(current)
        execution = store.head() if batch else None
        can_commit = bool(rc and execution and all(task["status"] in bronze_ledgers.TERMINAL for task in execution["state"]["tasks"].values()))
        if can_commit and getattr(self, "re", None):
            return re_accept.disposition(execution, current["active"], now)
        _, book, _ = quota.open_book(self.account(), parallel=bool(getattr(self, "rd", None)))
        drive_only = bool(rc and execution and any(task["status"] in {"REQUESTING", "STAGED"} and rc_pipeline.due(task) <= now
                                                        for task in execution["state"]["tasks"].values()))
        if can_commit:
            return {"state": "BATCH_READY_FOR_MASTER", "continue_now": True}
        if book["auth_hold"] and not drive_only:
            return {"state": "STOP_AUTH", "continue_now": False}
        if book["lease"] and ceil(book["lease"]["expires"] / 1000) > now:
            return {"state": "WAIT_ACCOUNT_LEASE", "retry_at": ceil(book["lease"]["expires"] / 1000), "continue_now": False}
        if ceil(book["paused"] / 1000) > now and not drive_only:
            return {"state": "WAIT_PROVIDER", "retry_at": ceil(book["paused"] / 1000), "continue_now": False}
        if check_capacity:
            candidates = [2 * packed_limit(item) * item["max_pages"] for item in batch["items"]
                          if execution["state"]["tasks"][item["task_id"]]["status"] == "READY"] if batch else []
            potential = CapacityGuard(self.available).check(
                flight_bytes(batch, execution, native=True) if execution else 0, min(candidates, default=0), new_batch=True)
            if not potential["can_admit"]:
                return {"state": "WAIT_CAPACITY", "continue_now": False, "capacity": potential}
        if batch:
            tasks = execution["state"]["tasks"]
            terminal = bronze_ledgers.TERMINAL if capture else TERMINAL
            deadlines = [rc_pipeline.due(task) if rc else max(task.get("retry_after", 0), task.get("pending", {}).get("lease_until", 0),
                             task.get("comparison", {}).get("retry_at", 0), task.get("accept_retry_at", 0)) for task in tasks.values()
                         if task["status"] not in terminal]
            if deadlines and min(deadlines) > now:
                return {"state": "WAIT_CHECKPOINT", "retry_at": min(deadlines), "continue_now": False}
        repair = current["queues"][current["slot"]] == "legacy_repair" or batch and any(task.get("attempts", 0) > 0 and
             task["status"] in {"READY", "REQUESTING"} for task in execution["state"]["tasks"].values())
        return {"state": "RUNNING_REPAIR" if capture and repair else "RUNNABLE", "continue_now": True, "next_phase": "continue"}


def live_runtime(access, sealed, release_file, phase):
    from . import rb_governance

    require(os.environ.get("GITHUB_EVENT_NAME") in {"workflow_dispatch", "schedule"} and
            os.environ.get("GITHUB_REPOSITORY") == "danny541690/C1-PAID-DOWNLOADER" and
            os.environ.get("R12R_WORKFLOW_INVOKE") == WORKFLOW, "V26R_OFFICIAL_WORKFLOW_REQUIRED")
    active_id = os.environ.get("R12R_ACTIVE_RELEASE_FILE_ID")
    rc_refs = {rc_governance.INITIAL_TAG, rc_governance.TAG, re_governance.TAG} | rd_governance.TAGS
    rc = os.environ.get("R12R_DEPLOY_REF") in rc_refs
    authorized = rc_governance.verify_deployment(sealed, release_file, active_id, phase) if rc else approval(sealed, release_file, active_id)
    rb_governance.verify_release(sealed, authorized, WORKFLOW)
    if not rc and phase in {"admission", "launch"}:
        rb_governance.runtime_isolation(sealed, WORKFLOW)
    prior_parent, master_root = management(access, create=False)
    old_master = DriveJournal(master_root, access)
    current = old_master.head()
    require(current and digest(encode(current)) == authorized["master_sha256"],
            "V26R_APPROVED_MASTER_DRIFT")
    parent, master = prior_parent, old_master
    if phase != "admission" or rc:
        campaign = here(CAMPAIGN, prior_parent, access, create=phase == "launch")
        master = DriveJournal(here("B00_MASTER", campaign, access, create=phase == "launch"), access)
        if phase == "launch" and master.head() is None:
            master.initialize({"legacy_master": {"folder_id": master_root, "sequence": current["sequence"],
                                                   "sha256": authorized["master_sha256"]}, "totals": current["state"]["totals"]})
        parent = here(f"RELEASE_{release_file}", campaign, access, create=phase == "launch")
        if rc and phase == "admission" and (patch := authorized["rc"]["maintenance"]):
            rc_governance.anchored(master, patch["master"])
        if phase in {"admission", "publish-release"} and (rd := authorized.get("rd")):
            rc_governance.anchored(master, rd["master"])
            if stream := rd.get("stream"):
                rc_governance.anchored(master, stream["master"])
            if re := authorized.get("re"):
                rc_governance.anchored(master, re["master"])
    bronze = private_path(access, ROOT, "20_BRONZE")
    return Runtime(access, sealed, authorized, parent, master, bronze, legacy_master=old_master)


def run_cli(args):
    if os.environ.get("R12R_DEPLOY_REF") in {rc_governance.INITIAL_TAG, rc_governance.TAG, re_governance.TAG} | rd_governance.TAGS:
        with recovery_policy():
            return run_controller(args)
    return run_controller(args)


def run_controller(args):
    access = token()
    sealed = Sealed(access)
    if args.profile == "integration":
        from .full_history_rehearsal import runtime

        target = runtime(access, sealed, args.integration_origin)
    else:
        require(not args.interrupt_after_stage, "V26R_SIMULATION_FLAG_FORBIDDEN")
        target = live_runtime(access, sealed, args.release_file, args.phase)
    if args.phase == "publish-release":
        require(target.re and not target.isolation and "FINMIND_BACKER_TOKEN" not in os.environ,
                "RE_TAG_PUBLICATION_WITHOUT_SOURCE_TOKEN")
        master, control = target.state()
        account, book, _ = quota.open_book(target.account(), parallel=True)
        require(not control.get("re_release_sha256") and not control["active"] and book["lease"] is None,
                "RE_TAG_REQUIRES_IDLE_MASTER_AND_ACCOUNT")
        result = {"state": "RE_TAG_AUTHORIZED", "master_sequence": master["sequence"], "account_sequence": account["sequence"]}
    elif args.phase == "admission":
        if target.rc:
            target.state()
        result = {"state": "ADMITTED", "campaign": CAMPAIGN}
        if target.re:
            publish_next(target.next_action())
        workflow_output("admitted", "true")
    elif args.phase == "accept":
        result = target.accept()
        workflow_output("batch_committed", str(result["state"].startswith("MASTER_COMMITTED")).lower())
    elif args.phase == "recover-accept":
        require(target.re and args.expected_batch is not None and "FINMIND_BACKER_TOKEN" not in os.environ,
                "RE_RECOVERY_REQUIRES_TERMINAL_BATCH_AND_NO_SOURCE_TOKEN")
        state = target.next_action(check_capacity=False)
        if state.get("recovery_batch") == args.expected_batch and state["state"] == re_accept.WAIT:
            delay = state["retry_at"] - time()
            if 0 < delay <= RC_DELAY_SECONDS:
                sleep(delay)
        result = target.accept(expected_batch=args.expected_batch)
        workflow_output("recovery_committed", str(result["state"].startswith("MASTER_COMMITTED")).lower())
    elif args.phase == "progress":
        from .rb_progress import publish

        result = publish(target)
    elif args.phase == "next":
        result = target.next_action()
        publish_next(result)
    else:
        result = target.dispatch(args.phase, interrupt=args.interrupt_after_stage)
    print(json.dumps(result | {"campaign": CAMPAIGN, "execution_profile": args.profile}, sort_keys=True))
    return result
