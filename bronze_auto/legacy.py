"""Pure, bounded import of QA007 occurrence and Daily request history.

No network, credentials, disk writes, acceptance decisions or retries occur here.
Keep the input blobs once in the journal's evidence store: record references use
their SHA-256 plus a JSON pointer. The returned indexes do not duplicate old rows.

``daily_bytes`` may be a Daily MASTER or a JSON bundle with ``master``, ``after``,
``requests``, ``parent``, ``repairs``, ``register`` and ``checkpoint``. Actual
artifact filenames (MASTER.json.gz, AFTER.json.gz, etc.) are also accepted as keys;
bundle values must already be decoded JSON. ``source_manifest`` optionally has
``task_bindings`` and ``file_bindings`` keyed by old task/file identity. Bindings
must carry ``evidence_sha256``; they cannot override a contradictory old identity.

Imported routing is not authorization. Every task needs reconciliation, old
assets need content readback, and neither CHECKED nor FILE_VERIFIED means accepted.
"""
from __future__ import annotations

import codecs
import copy
import datetime as dt
import gzip
import hashlib
import io
import json
import re
from collections import Counter, defaultdict
from collections.abc import Mapping
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

MAX_INPUT_BYTES = 256 * 1024 * 1024
MAX_DECODED_BYTES = 768 * 1024 * 1024
MAX_RECORD_BYTES = 4 * 1024 * 1024
MAX_DOCUMENT_BYTES = 192 * 1024 * 1024
MAX_RECORDS = 1_000_000
NEW_ATTEMPT_LIMIT = 3
DAILY_DOWNLOAD_LIMIT = 5
DAILY_REPAIR_LIMIT = 5
QA004_TICKET_LIMIT = 3
HEX = re.compile(r"[0-9a-f]{64}\Z")
ROW_FIELDS = {"task_key", "ticket", "file_id", "source", "dataset", "action",
              "id", "kind", "key", "destination", "period", "request_key"}


class LegacyImportError(ValueError):
    """A bounded or ambiguous legacy input cannot be safely imported."""


def _need(ok, code):
    if not ok:
        raise LegacyImportError(code)


def _encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        _need(key not in out, "DUPLICATE_JSON_KEY")
        out[key] = value
    return out


def _constant(_):
    raise LegacyImportError("NONFINITE_JSON")


DECODER = json.JSONDecoder(object_pairs_hook=_pairs, parse_constant=_constant)


class _Cursor:
    """Stream a top-level JSON array/map or JSONL, including gzipped arrays."""

    def __init__(self, raw, name, limit=MAX_DECODED_BYTES):
        _need(isinstance(raw, bytes) and len(raw) <= MAX_INPUT_BYTES, "INPUT_SIZE")
        self.stream = gzip.GzipFile(fileobj=io.BytesIO(raw)) if raw[:2] == b"\x1f\x8b" else io.BytesIO(raw)
        self.utf = codecs.getincrementaldecoder("utf-8-sig")("strict")
        self.buf = ""; self.eof = False; self.limit = limit
        self.hash = hashlib.sha256()
        self.meta = {"name": name, "sha256": _sha(raw), "bytes": len(raw),
                     "compression": "gzip" if raw[:2] == b"\x1f\x8b" else "none", "decoded_bytes": 0}

    def more(self):
        try:
            raw = self.stream.read(65536)
        except (OSError, EOFError) as exc:
            raise LegacyImportError("INVALID_GZIP") from exc
        self.meta["decoded_bytes"] += len(raw)
        _need(self.meta["decoded_bytes"] <= self.limit, "DECODED_SIZE")
        self.hash.update(raw)
        try:
            self.buf += self.utf.decode(raw, final=not raw)
        except UnicodeDecodeError as exc:
            raise LegacyImportError("INVALID_UTF8") from exc
        if not raw:
            self.eof = True
            self.meta["decoded_sha256"] = self.hash.hexdigest()
            self.stream.close()

    def char(self):
        while True:
            self.buf = self.buf.lstrip()
            if self.buf or self.eof:
                return self.buf[:1]
            self.more()

    def eat(self, char):
        _need(self.char() == char, "JSON_CONTAINER")
        self.buf = self.buf[1:]

    def value(self, limit=MAX_RECORD_BYTES):
        self.char()
        while True:
            try:
                value, end = DECODER.raw_decode(self.buf)
                _need(len(self.buf[:end].encode("utf-8")) <= limit, "RECORD_SIZE")
                self.buf = self.buf[end:]
                return value
            except json.JSONDecodeError as exc:
                _need(not self.eof, "INVALID_JSON")
                _need(len(self.buf.encode("utf-8")) <= limit, "RECORD_SIZE")
                self.more()

    def finish(self):
        _need(self.char() == "", "TRAILING_JSON")


def _pointer(key):
    return str(key).replace("~", "~0").replace("/", "~1")


def _records(raw, name, blobs):
    cur = _Cursor(raw, name)
    blobs.append(cur.meta)
    first = cur.char()
    count = 0
    if first == "[":
        cur.meta["format"] = "json-array"
        cur.eat("[")
        while cur.char() != "]":
            _need(count < MAX_RECORDS, "RECORD_LIMIT")
            row = cur.value(); _need(isinstance(row, dict), "ROW_OBJECT_REQUIRED")
            yield str(count), row
            count += 1
            if cur.char() == "]": break
            cur.eat(",")
            _need(cur.char() != "]", "TRAILING_COMMA")
        cur.eat("]"); cur.finish()
    elif first == "{":
        # Actual QA register maps use a file ID as their first key. JSONL rows
        # start with a schema field. Both preserve source ordering in pointers.
        cur.eat("{")
        if cur.char() == "}":
            cur.eat("}"); cur.finish(); return
        key = cur.value(); _need(isinstance(key, str), "JSON_KEY_STRING")
        cur.eat(":"); value = cur.value()
        if key in ROW_FIELDS or not isinstance(value, dict):
            cur.meta["format"] = "jsonl-or-single-record"
            row = {key: value}
            while cur.char() != "}":
                cur.eat(","); key = cur.value(); cur.eat(":")
                _need(isinstance(key, str) and key not in row, "DUPLICATE_JSON_KEY")
                row[key] = cur.value()
                _need(len(_encode(row)) <= MAX_RECORD_BYTES, "RECORD_SIZE")
            cur.eat("}"); yield "0", row; count = 1
            while cur.char():
                _need(count < MAX_RECORDS and cur.char() == "{", "JSONL_ROW_REQUIRED")
                row = cur.value(); _need(isinstance(row, dict), "ROW_OBJECT_REQUIRED")
                yield str(count), row; count += 1
            cur.finish()
        else:
            cur.meta["format"] = "json-object-map"
            seen = set()
            while True:
                _need(count < MAX_RECORDS and key not in seen, "DUPLICATE_MAP_KEY_OR_LIMIT")
                _need(isinstance(value, dict), "REGISTER_MAP_ROW_REQUIRED")
                seen.add(key); yield _pointer(key), dict(value, _legacy_map_key=key); count += 1
                if cur.char() == "}": break
                cur.eat(","); key = cur.value()
                _need(isinstance(key, str), "JSON_KEY_STRING")
                cur.eat(":"); value = cur.value()
            cur.eat("}"); cur.finish()
    elif not first:
        cur.finish()
    else:
        raise LegacyImportError("REGISTER_FORMAT")
    cur.meta["records"] = count


def _document(raw, name, blobs):
    cur = _Cursor(raw, name, MAX_DOCUMENT_BYTES)
    out = cur.value(MAX_DOCUMENT_BYTES); cur.finish(); blobs.append(cur.meta)
    _need(isinstance(out, (dict, list)), "DOCUMENT_CONTAINER")
    return out


def _ref(blob, selector, row):
    if isinstance(row, dict):
        row = {k: v for k, v in row.items() if k != "_legacy_map_key"}
    return {"blob_sha256": blob["sha256"], "pointer": "/" + selector,
            "record_sha256": _sha(_encode(row))}


def _period(value):
    if not isinstance(value, str): return None
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value): return dt.date.fromisoformat(value).isoformat()
        if re.fullmatch(r"\d{4}-\d{2}", value): dt.date.fromisoformat(value + "-01"); return value
        if re.fullmatch(r"\d{4}-Q[1-4]", value): dt.date(int(value[:4]), 1, 1); return value
        if re.fullmatch(r"\d{4}", value): dt.date(int(value), 1, 1); return value
    except ValueError:
        pass
    return None


def _count(value):
    _need(type(value) is int and 0 <= value <= 1_000_000_000, "ATTEMPT_COUNT_INVALID")
    return value


def _public_url(value):
    if not value: return None
    u = urlsplit(str(value))
    _need(u.scheme == "https" and u.hostname and not u.username and not u.password, "LEGACY_URL_INVALID")
    secret = {"token", "access_token", "api_key", "key", "authorization"}
    query = [(k, "[REDACTED]" if k.lower() in secret else v) for k, v in parse_qsl(u.query, keep_blank_values=True)]
    return urlunsplit((u.scheme, u.netloc, u.path, urlencode(sorted(query)), ""))


def _content_periods(row):
    """Only fields populated by old content parsers; never names/folder dates."""
    values = []
    for val in (row.get("quote_days"), row.get("fm", {}).get("observed"),
                row.get("official", {}).get("contract_days"), row.get("contract_days")):
        if isinstance(val, (list, dict)): values.extend(val)
    if row.get("official", {}).get("day"): values.append(row["official"]["day"])
    if row.get("independent_readback") is True:
        values.append(row.get("proof", {}).get("period"))
    return sorted({v for v in values if _period(v)})


def _bundle(document):
    if isinstance(document, list): return {"requests": document}, {"requests": ""}
    if "entries" in document: return {"master": document}, {"master": ""}
    if isinstance(document.get("units"), list):
        # qa007_scope.daily() freezes a summary named DAILY.json.gz. It has
        # no full HTTP ledger; preserve its counts without declaring completeness.
        return dict(document, master={"entries": document["units"]}), {"master": "", "entry_field": "units"}
    names = {"MASTER.json.gz": "master", "AFTER.json.gz": "after", "REQUESTS.json.gz": "requests",
             "PARENT.json.gz": "parent", "B09.json.gz": "repairs", "B10.json.gz": "validation",
             "REGISTER.json.gz": "register", "CHECKPOINT.json": "checkpoint", "CURRENT_STOCK.json.gz": "stock"}
    return ({names.get(k, k): v for k, v in document.items()},
            {names.get(k, k): _pointer(k) for k in document})


def import_records(register_bytes, daily_bytes=None, linked_queue_bytes=None, source_manifest=None):
    """Return compact indexes without marking any legacy asset accepted.

    Outputs: assets, tasks, issues, unmapped, attempt_history, blobs, summary.
    ``tasks[].request_spec`` is a SourceRegistry task or None. Original task_key,
    request_key, ticket, counters and evidence addresses are never replaced by a
    new-run identity. ``unmapped[].block_scope`` is deliberately broad where the
    historical source/period is uncertain; the controller must honor it before
    enrolling fresh requests for matching data.
    """
    manifest = source_manifest or {}
    _need(isinstance(manifest, Mapping), "SOURCE_MANIFEST_OBJECT")
    file_bindings = manifest.get("file_bindings", {})
    task_bindings = manifest.get("task_bindings", {})
    _need(isinstance(file_bindings, Mapping) and isinstance(task_bindings, Mapping), "BINDING_MAP_REQUIRED")
    out = {k: [] for k in ("assets", "tasks", "issues", "unmapped", "attempt_history", "blobs")}
    assets = {}; tasks = {}; owners = {}; trials = {}; repair_rows = {}
    rows_seen = Counter(); conflicts = set()

    def issue(key, code, ref, **extra):
        out["issues"].append({"task_key": key, "code": str(code), "evidence": ref, **extra})

    def add_asset(row, ref, map_id=None):
        fid = row.get("destination") or row.get("file") or row.get("id") or map_id
        if not fid:
            fid = row.get("file_id")
        if not fid:
            issue(row.get("task_key"), "ASSET_ID_UNKNOWN", ref); return
        live = row.get("live") or {}
        h = row.get("stored_sha256") or row.get("sha256") or row.get("sha256Checksum") or live.get("sha")
        if h: _need(isinstance(h, str) and HEX.fullmatch(h), "ASSET_HASH_INVALID")
        key = str(fid)
        size = row.get("stored_bytes", row.get("bytes", row.get("size", live.get("size"))))
        if size is not None: _need(str(size).isdigit(), "ASSET_SIZE_INVALID")
        old_key = row.get("task_key")
        binding = file_bindings.get(key) or file_bindings.get(str(row.get("file_id")), {})
        if binding: _need(HEX.fullmatch(str(binding.get("evidence_sha256", ""))), "FILE_BINDING_EVIDENCE_REQUIRED")
        source = row.get("source") or binding.get("source", binding.get("provider"))
        dataset = row.get("dataset") or binding.get("dataset")
        candidate = {"asset_id": key, "file_id": str(fid), "legacy_file_id": row.get("file_id"),
                     "source": source, "dataset": dataset, "sha256": h, "bytes": int(size) if size is not None else None,
                     "parent": row.get("parent") or row.get("folder") or live.get("parent") or (row.get("parents") or [None])[0],
                     "version": row.get("verified_version") or row.get("version") or live.get("version"),
                     "legacy_task_keys": [old_key] if old_key else [],
                     "request_key": row.get("request_key") or row.get("key"),
                     "legacy_content_periods": _content_periods(row), "content_periods": [],
                     "container_period": row.get("folder_period", row.get("month")),
                     "declared_period": row.get("expected_date"), "readback_required": True,
                     "accepted": False, "status": "READBACK_REQUIRED", "evidence": [ref]}
        if key in assets:
            prior = assets[key]
            if prior["sha256"] and h and prior["sha256"] != h:
                issue(old_key, "ASSET_VERSION_CONFLICT", ref, asset_id=key)
                prior["status"] = "CONFLICT"; prior.setdefault("conflicting_hashes", []).append(h)
            else:
                for field in ("source", "dataset", "sha256", "bytes", "parent", "version"):
                    if prior.get(field) is None: prior[field] = candidate[field]
                    elif field in ("source", "dataset") and candidate[field] and prior[field] != candidate[field]:
                        prior["status"] = "CONFLICT"; issue(old_key, "ASSET_IDENTITY_CONFLICT", ref, asset_id=key)
                prior["legacy_content_periods"] = sorted(set(prior["legacy_content_periods"] + candidate["legacy_content_periods"]))
                prior["legacy_task_keys"] = sorted(set(prior["legacy_task_keys"] + candidate["legacy_task_keys"]))
            if ref not in prior["evidence"]: prior["evidence"].append(ref)
        else:
            assets[key] = candidate
        for code in row.get("pre", []): issue(old_key, code, ref, asset_id=key)

    def add_task(row, ref, kind):
        key = row.get("ticket") if kind == "QA004_TICKET" else row.get("task_key") or row.get("key") or row.get("request_key")
        _need(isinstance(key, str) and key, "LEGACY_TASK_KEY_REQUIRED")
        binding = task_bindings.get(key, {})
        if binding: _need(HEX.fullmatch(str(binding.get("evidence_sha256", ""))), "TASK_BINDING_EVIDENCE_REQUIRED")
        unit = row.get("unit", row)
        source = unit.get("source", unit.get("provider")) or binding.get("provider", binding.get("source"))
        dataset = unit.get("dataset") or binding.get("dataset")
        period = unit.get("request_period", unit.get("period")) or binding.get("period")
        route_scope = unit.get("scope", unit.get("route_scope", binding.get("route_scope", "")))
        rk = row.get("request_key") or (row.get("key") if kind != "QA004_TICKET" else None) or key
        for field, observed in (("dataset", dataset), ("period", period)):
            if binding.get(field) and observed != binding[field]: conflicts.add(key)
        task = {"task_key": key, "request_key": rk, "ticket": row.get("ticket"), "kind": kind,
                "source": source, "dataset": dataset, "period": period, "route_scope": route_scope,
                "legacy_key": row.get("key"), "legacy_action": row.get("action"),
                "legacy_status": row.get("after", row.get("outcome", row.get("status"))),
                "download_attempts": None, "repair_attempts": None, "legacy_attempts": None,
                "download_limit": DAILY_DOWNLOAD_LIMIT if kind == "DAILY" else None,
                "repair_limit": DAILY_REPAIR_LIMIT if kind == "DAILY" else QA004_TICKET_LIMIT,
                "accepted": False, "reconciliation_required": True, "request_spec": None,
                "binding_status": "UNMAPPED", "block_new_requests": True, "evidence": [ref]}
        if kind == "QA004_TICKET":
            task["legacy_attempts"] = _count(row.get("attempts", 0))
            task["legacy_attempt_kind"] = "QA004_TICKET_DECISION_NOT_HTTP"
        else:
            task["download_attempts"] = _count(row["attempts"]) if "attempts" in row else None
            task["repair_attempts"] = _count(row["repairs"]) if "repairs" in row else None
        if key in tasks:
            old = tasks[key]
            changed = [f for f in ("source", "dataset", "period", "route_scope", "request_key") if old.get(f) != task.get(f)]
            if changed:
                conflicts.add(key)
                old["ambiguous_fields"] = sorted(set(old.get("ambiguous_fields", []) + changed))
            for f in ("download_attempts", "repair_attempts", "legacy_attempts"):
                if task[f] is not None: old[f] = max(old.get(f) or 0, task[f])
            if ref not in old["evidence"]: old["evidence"].append(ref)
            return old
        tasks[key] = task
        if kind == "DAILY":
            if rk in owners and owners[rk] != key: conflicts.update((key, owners[rk]))
            else: owners[rk] = key
        for code in row.get("issues", []): issue(key, code, ref)
        if row.get("reason", row.get("prior_reason")):
            issue(key, row.get("reason", row.get("prior_reason")), ref)
        return task

    for selector, row in _records(register_bytes, "register", out["blobs"]):
        ref = _ref(out["blobs"][0], selector, row)
        add_asset(row, ref, row.get("_legacy_map_key")); rows_seen["register"] += 1

    bundle = {}
    if daily_bytes is not None:
        document = _document(daily_bytes, "daily", out["blobs"])
        daily_blob = out["blobs"][-1]; bundle, prefixes = _bundle(document)
        def path(label, suffix=""):
            head, _, tail = label.partition("/")
            return "/".join(x for x in (prefixes.get(head, head), tail, suffix) if x)
        master = bundle.get("master", {})
        for pos, row in enumerate(master.get("entries", [])):
            add_task(row, _ref(daily_blob, path("master", prefixes.get("entry_field", "entries") + "/" + str(pos)), row), "DAILY")
        for label in ("stock", "register"):
            for fid, row in bundle.get(label, {}).items():
                add_asset(row, _ref(daily_blob, path(label, _pointer(fid)), row), fid)
        for label, collection in (("requests", bundle.get("requests", [])),
                                  ("parent/history", bundle.get("parent", {}).get("history", []))):
            _need(isinstance(collection, list), "REQUEST_HISTORY_LIST_REQUIRED")
            for pos, row in enumerate(collection):
                ref = _ref(daily_blob, path(label, str(pos)), row)
                rk = row.get("key") or row.get("request_key")
                _need(isinstance(rk, str) and rk, "REQUEST_KEY_REQUIRED")
                if rk not in owners:
                    add_task(row, ref, "DAILY")
                task = tasks[owners[rk]]
                unit = row.get("unit", {})
                for f in ("source", "dataset", "period"):
                    actual = unit.get("request_period", unit.get("period")) if f == "period" else unit.get(f)
                    if actual and actual != task.get(f):
                        conflicts.add(task["task_key"])
                        task["ambiguous_fields"] = sorted(set(task.get("ambiguous_fields", []) + [f]))
                if unit:
                    request_scope = unit.get("scope", "")
                    if "request_route_scope" in task and task["request_route_scope"] != request_scope:
                        conflicts.add(task["task_key"])
                    task["request_route_scope"] = request_scope
                n = _count(row.get("lifetime_attempt")); _need(n > 0, "ZERO_LIFETIME_ATTEMPT")
                g = _count(row.get("generation", 1)); a = _count(row.get("incident_attempt", n))
                _need(g > 0 and 0 < a <= n, "INCIDENT_ATTEMPT_INVALID")
                trial = {"task_key": task["task_key"], "request_key": rk, "kind": "DOWNLOAD",
                         "lifetime_attempt": n, "generation": g, "incident_attempt": a,
                         "reason": row.get("reason"), "http": row.get("http"), "sent": row.get("sent"),
                         "at": row.get("at"), "run": row.get("run"), "sha256": row.get("sha256"),
                         "fetched_at": row.get("fetched_at"), "published_at": row.get("published_at"),
                         "stored_at": row.get("stored_at"),
                         "file_id": row.get("file"), "request_url": _public_url(row.get("url")),
                         "body_sha256": row.get("body_sha"), "recovery_evidence": row.get("recovery_evidence"),
                         "evidence": ref}
                token = (rk, n)
                if token in trials:
                    left = {k: v for k, v in trials[token].items() if k != "evidence"}
                    right = {k: v for k, v in trial.items() if k != "evidence"}
                    if left != right:
                        conflicts.add(task["task_key"]); issue(task["task_key"], "ATTEMPT_RECEIPT_CONFLICT", ref)
                else: trials[token] = trial
                task["download_attempts"] = max(task["download_attempts"] or 0, n)
                if row.get("file"): add_asset(dict(row, source=row.get("unit", {}).get("source"), dataset=row.get("unit", {}).get("dataset")), ref)
                if row.get("reason") != "CAPTURED": issue(task["task_key"], row.get("reason", "RESULT_UNKNOWN"), ref)
        for rk, row in bundle.get("after", {}).items():
            ref = _ref(daily_blob, path("after", _pointer(rk)), row)
            if rk not in owners and row.get("unit"): add_task(dict(row, key=rk), ref, "DAILY")
            add_asset(dict(row, source=row.get("unit", {}).get("source"), dataset=row.get("unit", {}).get("dataset")), ref)
        repair_rows = bundle.get("repairs", {})
        for key, row in repair_rows.items():
            if key not in tasks: continue
            if "repair_count" in row: tasks[key]["repair_attempts"] = max(tasks[key]["repair_attempts"] or 0, _count(row["repair_count"]))
            for field in ("prior_errors", "read_errors"):
                for pos, error in enumerate(row.get(field, [])):
                    ref = _ref(daily_blob, path("repairs", _pointer(key) + "/" + field + "/" + str(pos)), error)
                    issue(key, error.get("code", error.get("reason", "LEGACY_REPAIR_ERROR")) if isinstance(error, dict) else str(error), ref)

    if linked_queue_bytes is not None:
        blob_index = len(out["blobs"])
        for selector, row in _records(linked_queue_bytes, "linked_queue", out["blobs"]):
            ref = _ref(out["blobs"][blob_index], selector, row)
            task = add_task(row, ref, "QA004_TICKET"); rows_seen["linked_queue"] += 1
            out["attempt_history"].append({"task_key": task["task_key"], "ticket": task["ticket"],
                "kind": "QA004_TICKET_DECISION", "used": task["legacy_attempts"], "limit": QA004_TICKET_LIMIT, "evidence": ref})

    by_request = defaultdict(list)
    for trial in trials.values(): by_request[trial["request_key"]].append(trial)
    from .sources import SourceRegistry
    registry = SourceRegistry()
    plan_cache = {}
    for key, task in tasks.items():
        binding = task_bindings.get(key, {})
        why = []
        if key in conflicts: why.append("LEGACY_IDENTITY_OR_RECEIPT_CONFLICT")
        period = _period(task["period"])
        if not task["source"] or not task["dataset"] or not period:
            why.append("SOURCE_DATASET_OR_CONTENT_SCOPE_UNKNOWN")
        if not why:
            spec = dict(binding, provider=task["source"], dataset=task["dataset"],
                        route_scope=task.get("request_route_scope", task["route_scope"]))
            spec.pop("evidence_sha256", None)
            # An old monthly container may not be silently converted to a day.
            cache_key = _sha(_encode([spec, period]))
            if cache_key not in plan_cache:
                plan_cache[cache_key] = registry.plan(spec, start=period, cutoff=period, availability={"periods": [period]})
            result = plan_cache[cache_key]
            candidates = result.get("tasks", [])
            if len(candidates) == 1 and candidates[0].get("period") == period:
                task["request_spec"] = copy.deepcopy(candidates[0]); task["binding_status"] = "BOUND"
            else: why.append("REQUEST_MAPPING_UNAVAILABLE")
            task["binding_warnings"] = sorted({x.get("code", "SOURCE_SCOPE_UNKNOWN") for x in result.get("unknown", [])})
        if task["kind"] == "DAILY":
            trail = sorted(by_request[task["request_key"]], key=lambda a: a["lifetime_attempt"])
            used = task["download_attempts"]
            task["history_complete"] = bool(trail) and used == len(trail) and [a["lifetime_attempt"] for a in trail] == list(range(1, used + 1))
            if trail:
                last = trail[-1]
                task["recovery_generation"] = last["generation"]
                task["incident_download_attempts"] = last["incident_attempt"]
                if last["incident_attempt"] >= task["download_limit"]:
                    why.append("DOWNLOAD_ATTEMPT_LIMIT_REACHED")
                if last["sent"] is not True or not last["reason"] or str(last["reason"]).startswith(("RECONCILE", "UNKNOWN")):
                    why.append("PRIOR_REQUEST_RESULT_UNCERTAIN")
                if task["request_spec"] and last["request_url"] != _public_url(task["request_spec"]["request"]["url"]):
                    why.append("REQUEST_ROUTE_CHANGED_RECONCILE_FIRST")
            if not task["history_complete"]: why.append("REQUEST_HISTORY_NOT_COMPLETE")
            task["repair_history_complete"] = False
            if task["repair_attempts"] is None: why.append("REPAIR_HISTORY_NOT_COMPLETE")
        else:
            task["history_complete"] = False
            why.append("TICKET_ATTEMPTS_NOT_SOURCE_REQUEST_HISTORY")
        if key in conflicts: task["binding_status"] = "CONFLICT"
        # Even a fully mapped import waits for readback/reconciliation before use.
        task["hold_reasons"] = sorted(set(why + ["LEGACY_RECONCILIATION_REQUIRED"]))
        if task["binding_status"] != "BOUND" or why:
            out["unmapped"].append({"task_key": key, "reason": task["hold_reasons"],
                "block_scope": {f: None if f in task.get("ambiguous_fields", []) else task[f]
                                for f in ("source", "dataset", "period", "route_scope")}})
    out["assets"] = sorted(assets.values(), key=lambda x: x["asset_id"])
    out["tasks"] = sorted(tasks.values(), key=lambda x: x["task_key"])
    out["attempt_history"].extend(sorted(trials.values(), key=lambda x: (x["request_key"], x["lifetime_attempt"])))
    out["unmapped"].sort(key=lambda x: x["task_key"])
    out["summary"] = {"schema": "qa007-legacy-import-v1", "assets": len(assets), "tasks": len(tasks),
        "issues": len(out["issues"]), "unmapped": len(out["unmapped"]), "attempt_history": len(out["attempt_history"]),
        "accepted_assets": 0, "content_readback_required": len(assets), "input_rows": dict(rows_seen),
        "new_task_attempt_limit": NEW_ATTEMPT_LIMIT, "legacy_daily_limits": {"download": 5, "repair": 5},
        "legacy_qa004_ticket_limit": 3, "external_writes": 0}
    return out


def index_readback(asset, *, observed_sha256, periods, source, dataset, receipt_sha256):
    """Return a content-date-indexable copy after controller-provided readback.

    The controller must have independently computed the hash/periods and saved
    the receipt. This function checks that binding; it never confers acceptance.
    """
    _need(asset.get("status") != "CONFLICT", "ASSET_CONFLICT")
    _need(HEX.fullmatch(str(observed_sha256)) and observed_sha256 == asset.get("sha256"), "READBACK_HASH_MISMATCH")
    _need(HEX.fullmatch(str(receipt_sha256)), "READBACK_RECEIPT_REQUIRED")
    _need(isinstance(periods, (list, tuple)) and periods and all(_period(p) for p in periods), "CONTENT_PERIODS_REQUIRED")
    _need(source and dataset and asset.get("source") in (None, source) and asset.get("dataset") in (None, dataset), "CONTENT_IDENTITY_CONFLICT")
    return dict(asset, source=source, dataset=dataset, content_periods=sorted(set(periods)),
                readback_required=False, accepted=False, status="CONTENT_INDEXED_PENDING_ACCEPTANCE",
                readback_receipt_sha256=receipt_sha256)


def build_asset_index(assets):
    """Index only actual readback dates; unresolved assets remain in pending."""
    index = defaultdict(list); pending = []
    for asset in assets:
        if asset.get("readback_required") or not asset.get("content_periods"):
            pending.append(asset["asset_id"]); continue
        for period in asset["content_periods"]:
            key = json.dumps([asset["source"], asset["dataset"], period], ensure_ascii=False, separators=(",", ":"))
            index[key].append(asset["asset_id"])
    return {"by_content_period": {k: sorted(set(v)) for k, v in sorted(index.items())}, "pending": sorted(pending)}
