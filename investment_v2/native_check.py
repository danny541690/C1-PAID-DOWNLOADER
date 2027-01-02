"""Independent official re-fetch for bound non-OHLCV Bronze files only.

Task counts and native-key counts have separate denominators. A matching parsed
primary table never certifies a changed secondary table as an identical file.
"""
from collections import Counter
import re
import time

from bronze_auto import coverage, sources
from bronze_auto.controller import task_identity
from bronze_auto.journal import StaleWriter, digest
from . import official, publish
from .ledger import checked, require

_RULE = "J099_IV2_BRONZE_NATIVE_1"
_OFFICIAL = {"TWSE", "TPEx", "TAIFEX", "MOPS", "TDCC", "NDC"}


def _input(b, key):
    job = publish._accepted_input(b, key)
    task, bronze, raw = job["task"], job["bronze"], job["raw_ref"]
    pair = (task["provider"], task["dataset"])
    require(pair[0] in _OFFICIAL and pair not in publish._PAIRS and pair[1] != "publication_catalog"
            and task_identity(task) == key, "NON_NATIVE_SCOPE")
    meta = bronze.get("meta") or {}
    require(meta.get("readback_verified") is True and meta.get("sha256") == raw["sha256"]
            and meta.get("native_key_sha256") and bronze.get("row_count")
            and bronze.get("period") and bronze["period"] == job.get("period"), "BRONZE_DRIFT")
    partition = task.get("route_scope") or "0"
    spec, = [s for s in sources.default_specs() if (s["provider"], s["dataset"]) == pair
             and (s.get("route_scope") or "0") == partition]
    if pair[0] == "NDC":
        proof = task["catalog_evidence"]
        require(proof["source_url"] == official.NDC_INDEX and
                re.fullmatch("[a-f0-9]{64}", proof["source_sha256"]) and
                task["catalog_entry_id"] == digest(task["request_url"].encode()), "NDC_UNBOUND_LINK")
        spec.update(api_mode="PUBLISHED_BUNDLE", request_url=task["request_url"])
    planned, = sources.SourceRegistry().plan(spec, task["period"], task["period"])["tasks"]
    require(task_identity(planned) == key and task["request"] == planned["request"]
            and task["request_url"] == planned["request_url"], "UNBOUND_NATIVE_REQUEST")
    return task, raw, bronze


def _check_reference(task, reply):
    require(reply.get("status") == 200 and reply.get("complete") is True and not reply.get("truncated")
            and reply.get("independent_fetch") is True and reply.get("observed_at") and
            reply.get("request_url") == task["request_url"], "REFERENCE_RECEIPT_REQUIRED")


def _population(task, reply):
    _check_reference(task, reply)
    return _records(task, reply)[0]


def _records(task, reply):
    raw = reply["body"]
    # Native parser proves period, key uniqueness, original row widths and official status.
    parsed, variant = official._parse(task, raw, reply)
    require(parsed.get("eligible_for_acceptance") and parsed.get("status") == "PARSED" and
            not any(d["severity"] == "HOLD" for d in parsed["diagnostics"]), "NATIVE_PARSE")
    if task["provider"] == "MOPS":
        require(parsed["issued"] <= task["publication_cutoff"], "MOPS_FUTURE_ISSUE")
    view = raw
    if variant == "OPT_HEADER_ONLY_TRAILING_COMMA":
        # Verify all original cells before presenting the header-only fix to QA007.
        require(official._read_opt(raw, parsed, parsed["observed_latest"]) == parsed["row_count"],
                "OPT_KEY_COUNT")
        head, _, tail = raw.partition(b"\n")
        view = head.rstrip(b"\r")[:-1] + b"\n" + tail
    contract = parsed["coverage_contract"]
    records = coverage.parse_records(parsed["coverage_scope"], view, contract)
    bundle = task["provider"] == "NDC"
    require(len(records) == parsed["row_count"] or (bundle and len(records) > parsed["row_count"]),
            "NATIVE_COUNT_MISMATCH")
    stats = dict(period=parsed["observed_latest"], scope=parsed["coverage_scope"],
                 request_hash=publish._hash(task["request"]), primary_rows=parsed["row_count"],
                 native_key_sha256=parsed["native_key_sha256"], keys_hash=publish._hash(sorted(records)),
                 content_hash=publish._hash(records), file_hash=digest(raw), variant=variant,
                 unit="BUNDLE_CELLS_AND_MEMBERS" if bundle else "NATIVE_ROWS", expected=len(records))
    return stats, records


def _compare(ctx, b, key, item):
    task, source, bronze = item
    proof = b.state["publish_references"][key]
    require(proof["ref"]["id"] != source["id"], "REFERENCE_IDENTITY")
    _check_reference(task, proof["info"])
    refstats, expected = _records(task, dict(proof["info"], body=checked(b.store, proof["ref"])))
    require(refstats == proof["population"], "NATIVE_REFERENCE_DRIFT")
    body = ctx.read(source)
    require(digest(body) == source["sha256"] and len(body) == int(source["size"]), "NATIVE_INPUT_DRIFT")
    actual, observed = _records(task, dict(status=200, complete=True, body=body))
    require(actual["period"] == bronze["period"] and actual["primary_rows"] == bronze["row_count"] and
            actual["native_key_sha256"] == bronze["meta"]["native_key_sha256"], "BRONZE_RECEIPT_MISMATCH")
    common = expected.keys() & observed.keys()
    matches = sum(observed[k] == expected[k] for k in common)
    receipt = dict(expected=len(expected), verified=matches, extra=len(observed.keys() - expected.keys()),
                   changed=len(common) - matches,
                   missing=len(expected.keys() - observed.keys()), unit=refstats["unit"],
                   reference_period=refstats["period"], actual_period=actual["period"],
                   same_file=actual["file_hash"] == refstats["file_hash"], accepted=actual == refstats)
    return dict(raw=source, evidence=proof, native=actual, receipt=receipt)


def difference(receipt):
    """A matching primary table does not prove all other tables, notes and fields match."""
    if receipt["reference_period"] != receipt["actual_period"]:
        return "NATIVE_PERIOD_CHANGED"
    if receipt["missing"] or receipt["extra"]:
        return "NATIVE_KEY_DIFFERENCE"
    if receipt["verified"] != receipt["expected"]:
        return "NATIVE_VALUE_DIFFERENCE"
    return "NATIVE_FILE_DRIFT"


def run(ctx, b, keys, deadline, release=False):
    """Verify one exact frozen list. No layers, global coverage, or trading release."""
    keys = list(keys)
    result = dict(status="HOLD", reason="SCOPE_INVALID", required=len(keys), expected=len(keys),
                  verified=0, scope=None, manifest=None, research="HOLD", financial_coverage=None)
    if (not keys or not all(isinstance(k, str) and k for k in keys) or len(keys) != len(set(keys))
            or not set(keys).issubset(b.state.get("frozen", []))):
        return result
    keys.sort()
    scope = publish._hash([_RULE, keys])
    result["scope"] = scope
    for name in ("publish_pending", "publish_attempts", "publish_checks", "publish_references"):
        b.state.setdefault(name, {})
    inputs, pieces, counts = {}, {}, {}
    for k in keys:
        try:
            inputs[k] = _input(b, k)
        except Exception as exc:
            publish._fail(b, k, "NATIVE_INPUT", publish._error(exc))
    frozen = publish._hash({k: item[1] for k, item in inputs.items()})
    b.commit("NATIVE_SCOPE", scope=scope, keys=keys, input_sha256=frozen, release=release is True)
    # On short resumes, give pending writes and missing references priority over rechecking old ones.
    for k in sorted(inputs, key=lambda key: key in b.state["publish_references"]):
        if time.monotonic() >= deadline:
            break
        task = inputs[k][0]
        if not publish._fetch(b, k, task, deadline, population_fn=_population, extension=".bin"):
            continue
        try:
            piece = _compare(ctx, b, k, inputs[k])
            receipt = piece["receipt"]
            counts[k] = receipt
            if not receipt["accepted"]:
                publish._fail(b, k, "NATIVE_COMPARE", difference(receipt), comparison=receipt)
                continue
            pieces[k] = piece
            b.state.get("publish_errors", {}).pop(k, None)
        except StaleWriter:
            raise
        except Exception as exc:
            publish._fail(b, k, "NATIVE_COMPARE", publish._error(exc))
    by_unit = {}
    for receipt in counts.values():
        unit = by_unit.setdefault(receipt["unit"], Counter())
        for name in ("expected", "verified", "missing", "extra", "changed"):
            unit[name] += receipt[name]
    result.update(verified=len(pieces), by_unit=by_unit, known_files=len(counts),
                  unknown_files=len(keys) - len(counts))
    check = dict(input_sha256=frozen, required=keys, verified=sorted(pieces), counts=counts,
                 verified_run=b.run, verified_revision=b.rev,
                 bindings={k: publish._binding(b, k) for k in pieces},
                 complete=len(keys) == len(pieces))
    b.state["publish_checks"][scope] = check
    b.commit("NATIVE_CHECK", scope=scope, **check)
    if time.monotonic() >= deadline:
        return dict(result, reason="DEADLINE")
    if not check["complete"]:
        return dict(result, reason="INCOMPLETE_NATIVE_EVIDENCE")
    manifest = dict(rule=_RULE, scope=scope, keys=keys, input_sha256=frozen,
                    originals=pieces, scope_type="EXACT_BRONZE_FILES_ONLY",
                    release_condition="RELEASE_COMMITTED_CHECKPOINT", by_unit=by_unit,
                    research="HOLD", pit_ready=False, financial_coverage=None)
    version = publish._hash(manifest)
    result["version"] = version
    if release is not True:
        return dict(result, status="VERIFIED", reason="RELEASE_DISABLED")
    ref = publish._release(ctx, b, version, manifest, prefix="IV2-NATIVE-")
    if not ref:
        return dict(result, reason="UNRESOLVED_RELEASE")
    return dict(result, status="COMMITTED", manifest=ref, reason="EXACT_BRONZE_FILES_ONLY")
