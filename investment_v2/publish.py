"""Commit only the frozen TWSE/TPEx security-row OHLCV scope.

Evidence is immutable. A manifest file has no authority until a readback and
the corresponding RELEASE_COMMITTED checkpoint. The ordinary Hub pending
queue is never used here.
"""
import time
from bronze_auto import sources
from bronze_auto.controller import task_identity
from bronze_auto.journal import StaleWriter, canonical, digest
from . import pipeline, reference
from .ledger import checked, pack, put, require, reserve, stamp, unpack

_RULE = "J099_IV2_OHLCV_PUBLISH_1"
_PAIRS = {("TWSE", "prices_indices"), ("TPEx", "prices")}


class _PriceDifference(ValueError):
    """Safe evidence for a price HOLD. Do not persist raw rows or exception strings."""
    def __init__(self, result):
        super().__init__(result["reason"])
        fields = ("reference_rows", "partition_rows", "missing_keys", "extra_keys", "changed_rows")
        self.comparison = {f: result["meta"][f] for f in fields if f in result["meta"]}


def _hash(value):
    return digest(canonical(value))


def _error(exc):
    return sources._error_code(exc)


def _fail(b, key, stage, reason, level="L2", **details):
    failure = dict(stage=stage, reason=reason, level=level, observed_at=stamp(), run=b.run)
    if stage in ("INPUT", "NATIVE_INPUT"):
        job = b.state["jobs"].get(key, {})
        failure.update(upstream_status=job.get("status"), upstream_reason=(job.get("error") or {}).get("reason"))
    failure.update(details)
    b.state.setdefault("publish_errors", {})[key] = failure
    b.log("PUBLISH_HOLD", key=key, **failure)
    return False


def _accepted_input(b, key):
    job = b.state["jobs"].get(key)
    require(isinstance(job, dict) and isinstance(job.get("task"), dict), "TASK_NOT_REGISTERED")
    require((job.get("bronze") or {}).get("status") == "ACCEPTED", "BRONZE_NOT_ACCEPTED")
    raw = job.get("raw_ref") or {}
    require(raw.get("id") and raw.get("sha256") and raw.get("size"), "BRONZE_REFERENCE_MISSING")
    require(not any(key in b.state.get(queue, {}) for queue in ("native_pending", "uncertain")),
            "UNRESOLVED_INPUT_WRITE")
    return job


def _binding(b, key):
    """A receipt covers exactly this task and revision, not every job with the same key."""
    job = b.state["jobs"][key]
    return _hash([job["task"], job.get("revision"), job.get("raw_ref"), job.get("bronze"),
                  job.get("partition"), b.state.get("publish_references", {}).get(key)])


def currently_verified(b, key):
    if key in b.state.get("publish_errors", {}) or key not in b.state.get("frozen", []):
        return False
    token = _binding(b, key)
    return any(check.get("verified_run") == b.run and check.get("verified_revision") == b.rev
               and key in check["verified"] and check.get("bindings", {}).get(key) == token
               for check in b.state.get("publish_checks", {}).values())


def _inputs(b, key):
    job = _accepted_input(b, key)
    task = job["task"]
    require((task["provider"], task["dataset"]) in _PAIRS and task_identity(task) == key,
            "OUTSIDE_PRICE_SCOPE")
    day = task["period"]
    base = dict(provider=task["provider"], dataset=task["dataset"])
    planned, = sources.SourceRegistry().plan(base, day, day)["tasks"]
    require(task_identity(planned) == key and task["request"] == planned["request"]
            and task["request_url"] == planned["request_url"] and task["request"]["method"] == "GET",
            "UNAPPROVED_PRICE_ROUTE")
    require(job.get("period", day) == day and job["bronze"].get("period", day) == day,
            "BRONZE_PERIOD_MISMATCH")
    raw = job["raw_ref"]
    part = job.get("partition") or {}
    require(part.get("id") and part.get("parent") and part.get("sha256"), "PARTITION_MISSING")
    require(raw["id"] and part["id"] and raw["id"] != part["id"] and
            part["parent"] == b.store.folder_id, "CANDIDATE_REFERENCES")
    return dict(task=task, raw=raw, partition=part)


def _population(task, response):
    # Refuse to use the candidate to determine the expected denominator.
    records = reference._extract(task, response)
    identities = [[day, symbol, sorted(facts)] for (day, symbol), facts in sorted(records.items())]
    return dict(sha256=_hash(identities), rows=len(records), facts=sum(map(len, records.values())),
                no_price_rows=sum("CLOSE" not in x for x in records.values()))


def _record(b, key, entry):
    b.state["publish_references"][key] = entry
    b.state["publish_pending"].pop(key)
    b.log("REFERENCE_FROZEN", key=key, evidence=entry)


def _recover(b, key):
    pending = b.state["publish_pending"].get(key)
    if pending is None:
        return True
    try:
        checked(b.store, pending["ref"])
    except StaleWriter:
        raise
    except Exception as exc:
        return _fail(b, key, "REFERENCE_RECOVER", _error(exc), "L4")
    _record(b, key, pending)
    b.commit("REFERENCE_RECOVERED", key=key)
    return True


def _cooldown(b, provider, seconds=900):
    until = b.state.setdefault("source_cooldown", {})
    until[provider] = max(until.get(provider, 0), time.time() + seconds)


def _paused(b, provider):
    return b.state.get("source_cooldown", {}).get(provider, 0) > time.time()


def _fetch(b, key, task, deadline, *, population_fn=_population, extension='.json'):
    method = task["request"]["method"]
    if not _recover(b, key):
        return False
    if key in b.state["publish_references"]:
        return True
    # Continue cached checks but do not keep hitting a denied host for every date.
    if _paused(b, task["provider"]):
        return _fail(b, key, method, "REFERENCE_PROVIDER_PAUSED", "L3")
    attempt = b.state["publish_attempts"].setdefault(key, {"count": 0})
    if attempt.get("terminal") or attempt["count"] >= 3 or attempt.get("after", 0) > time.time():
        reason = attempt.get("terminal") or ("REFERENCE_EXHAUSTED" if attempt["count"] >= 3
                                              else "REFERENCE_BACKOFF")
        return _fail(b, key, method, reason, "L3" if reason in ("HTTP_401", "HTTP_403") else "L2")
    from .engine import quota
    if not quota(b.state, task["provider"]):
        return _fail(b, key, method, "REFERENCE_SHARED_QUOTA", "L1")
    if attempt.get("inflight"):
        b.log("REFERENCE_INTERRUPTED", key=key, attempt=attempt["count"], level="L1")
    attempt.update(count=attempt["count"] + 1, inflight=True, at=stamp())
    b.commit("REFERENCE_" + method + "_INTENT", key=key, attempt=attempt["count"],
             url=task["request_url"], request_hash=_hash(task["request"]))
    try:
        left = deadline - time.monotonic()
        require(left > 0, "DEADLINE")
        reply = sources.HttpClient(timeout=min(35, left), environment={}).request(task)
        http = reply.get("status")
        require(http == 200, "HTTP_" + str(http))
        require(reply.get("complete") is True and not reply.get("truncated"), "INCOMPLETE_RESPONSE")
    except Exception as exc:
        reason = _error(exc)
        transient = reason in {"INCOMPLETE_RESPONSE", "DEADLINE", "HTTP_408", "HTTP_425", "HTTP_429"} or (
            reason.startswith("HTTP_5") or not reason.startswith("HTTP_"))
        if not transient:
            attempt["terminal"] = reason
        if reason in ("HTTP_401", "HTTP_403"):
            _cooldown(b, task["provider"])
        wait = 60 * (2 ** (attempt["count"] - 1))
        if reason == "HTTP_429":
            retry = str(reply.get("headers", {}).get("retry-after", ""))
            wait = max(wait, int(retry) if retry.isdigit() and len(retry) < 10 else 900)
            _cooldown(b, task["provider"], wait)
        attempt.update(inflight=False, after=time.time() + wait)
        return _fail(b, key, method, reason, "L1" if transient else "L3")
    attempt["inflight"] = False
    try:
        # This flag is set only on the just-completed, separate reference request.
        info = {k: reply[k] for k in ("observed_at", "request_url", "status", "complete")}
        info["independent_fetch"] = True
        body = reply["body"]
        require(isinstance(body, bytes), "REFERENCE_BODY")
        population = population_fn(task, dict(info, body=body))
    except Exception as exc:
        attempt["terminal"] = _error(exc)
        return _fail(b, key, "POPULATION", attempt["terminal"])
    ref = reserve(b.store, "IV2-REF-" + key + "-" + str(attempt["count"]) + extension, body)
    entry = dict(ref=ref, info=info, population=population, attempt=attempt["count"],
                 request_run=b.run, request_revision=b.rev)
    b.state["publish_pending"][key] = entry
    b.commit("REFERENCE_SAVE_INTENT", key=key, evidence=entry)
    try:
        put(b.store, ref, body)
    except StaleWriter:
        raise
    except Exception as exc:
        return _fail(b, key, "REFERENCE_WRITE", _error(exc), "L4")
    _record(b, key, entry)
    b.commit("REFERENCE_REGISTERED", key=key)
    return True


def _compare(ctx, b, key, item):
    evidence = b.state["publish_references"][key]
    task, raw, partition = item["task"], item["raw"], item["partition"]
    require(evidence["ref"]["id"] not in (raw["id"], partition["id"]), "REFERENCE_NOT_SEPARATE")
    reply = dict(evidence["info"], body=checked(b.store, evidence["ref"]))
    require(_population(task, reply) == evidence["population"], "POPULATION_CHANGED")
    original = ctx.read(raw)
    require(digest(original) == raw.get("sha256", raw.get("revision")) and
            len(original) == int(raw["size"]), "ORIGINAL_REVISION")
    data = unpack(checked(b.store, partition))
    group, saved = data["group"], data["saved"]
    require(len(group) == 1 and group[0]["id"] == raw["id"] and group[0].get("task", key) == key and
            group[0]["revision"] == digest(original), "PARTITION_ORIGIN")
    audit = pipeline.audit(group, saved, [original])
    require(audit["bronze_replayed"] and audit["status"] in ("CANDIDATE", "PARTIAL_CANDIDATE"),
            "PARTITION_QUARANTINED")
    result = reference.verify(task, reply, saved)
    if result["status"] != "ACCEPTED":
        raise _PriceDifference(result)
    require(result["row_count"] == evidence["population"]["rows"] and
            result["meta"]["reference_facts"] == evidence["population"]["facts"], "DENOMINATOR_DRIFT")
    return dict(provider=task["provider"], dataset=task["dataset"], period=task["period"],
                raw=raw, partition=partition, evidence=evidence, receipt=result,
                partition_sha256=audit["payload_sha256"])


def _release(ctx, b, version, manifest, *, prefix="IV2-OHLCV-"):
    pending = b.state["publish_pending"]
    slot = "manifest:" + version
    body = pack(manifest)
    committed = b.state["releases"].get(version)
    ref = committed or pending.get(slot)
    if not ref:
        ref = reserve(ctx.release, prefix + version + ".json.gz", body)
        pending[slot] = ref
        b.commit("RELEASE_INTENT", version=version, manifest=ref)
        try:
            put(ctx.release, ref, body)
        except StaleWriter:
            raise
        except Exception as exc:
            _fail(b, slot, "RELEASE_WRITE", _error(exc), "L4")
            b.commit("RELEASE_UNCERTAIN", version=version)
            return None
    try:
        require(ref["parent"] == ctx.release.folder_id and unpack(checked(ctx.release, ref)) == manifest,
                "MANIFEST_DRIFT")
    except StaleWriter:
        raise
    except Exception as exc:
        _fail(b, slot, "MANIFEST_RECOVER", _error(exc), "L4")
        b.commit("RELEASE_UNCERTAIN", version=version)
        return None
    if not committed:
        pending.pop(slot)
        b.state.get("publish_errors", {}).pop(slot, None)
        b.state["releases"][version] = ref
        b.commit("RELEASE_COMMITTED", version=version, manifest=ref)
    return ref


def run(ctx, b, keys, deadline, release=False):
    """Use a monotonic deadline and an exact, preselected set of Hub task keys."""
    keys = list(keys)
    result = dict(status="HOLD", reason="SCOPE_INVALID", required=len(keys), verified=0,
                  manifest=None, scope=None, research="HOLD")
    if not keys or not all(isinstance(k, str) and k for k in keys) or len(set(keys)) != len(keys):
        return result
    if not set(keys).issubset(b.state.get("frozen", keys)):
        return dict(result, reason="OUTSIDE_FROZEN_SCOPE")
    keys.sort()
    scope = _hash([_RULE, keys])
    result["scope"] = scope
    for name in ("publish_pending", "publish_attempts", "publish_checks", "publish_references"):
        b.state.setdefault(name, {})
    inputs, checked_rows = {}, {}
    for key in keys:
        try:
            inputs[key] = _inputs(b, key)
        except Exception as exc:
            _fail(b, key, "INPUT", _error(exc))
    frozen = _hash({k: [v["raw"], v["partition"]] for k, v in inputs.items()})
    b.commit("PUBLICATION_SCOPE", scope=scope, keys=keys, input_sha256=frozen, release=release is True)
    expired = False
    for key in sorted(inputs, key=lambda k: k in b.state["publish_references"]):
        item=inputs[key]
        if time.monotonic() >= deadline:
            expired = True
            break
        if not _fetch(b, key, item["task"], deadline):
            continue
        try:
            checked_rows[key] = _compare(ctx, b, key, item)
            b.state.get("publish_errors", {}).pop(key, None)
        except StaleWriter:
            raise
        except _PriceDifference as exc:
            _fail(b, key, "COMPARE", _error(exc), comparison=exc.comparison)
        except Exception as exc:
            _fail(b, key, "COMPARE", _error(exc))
    result["verified"] = len(checked_rows)
    complete = len(checked_rows) == len(keys)
    check = dict(scope=scope, input_sha256=frozen, verified=sorted(checked_rows), required=keys,
                 verified_run=b.run, verified_revision=b.rev,
                 bindings={k: _binding(b, k) for k in checked_rows},
                 rows=sum(x["receipt"]["row_count"] for x in checked_rows.values()), complete=complete)
    b.state["publish_checks"][scope] = check
    b.commit("PUBLICATION_CHECK", **check)
    if not complete or time.monotonic() >= deadline:
        return dict(result, reason="DEADLINE" if expired or time.monotonic() >= deadline else "INCOMPLETE_EVIDENCE")
    manifest = dict(rule=_RULE, scope=scope, keys=keys, input_sha256=frozen,
                    partitions=checked_rows, rows=check["rows"], fields=["OPEN", "HIGH", "LOW", "CLOSE", "VOLUME"],
                    null_policy="OFFICIAL_NO_PRICE_RETAINS_VOLUME", scope_type="SECURITY_ROWS_ONLY",
                    release_condition="RELEASE_COMMITTED_CHECKPOINT", pit_ready=False, research="HOLD")
    version = _hash(manifest)
    result.update(version=version, rows=check["rows"])
    if release is not True:
        return dict(result, status="VERIFIED", reason="RELEASE_DISABLED")
    ref = _release(ctx, b, version, manifest)
    if ref is None:
        return dict(result, reason="UNRESOLVED_RELEASE")
    return dict(result, status="COMMITTED", manifest=ref, reason="OHLCV_SCOPE_ONLY")
