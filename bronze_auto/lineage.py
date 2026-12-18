"""Immutable Bronze/Raw/Silver/Gold references and read-back lineage checks.

No transformation, publication, network request or state update is performed here.
Byte identity is independent of business correctness. An independent semantic
verifier must actually recheck content before ``semantics`` can be VERIFIED.
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
from copy import deepcopy
from datetime import date, datetime, timezone
import hashlib
import json
import re
from typing import Any, Callable, Iterable, Mapping


SCHEMA = "JARVIS-LINEAGE-1"
RECEIPT_SCHEMA = "JARVIS-INDEPENDENT-CHECK-1"
LAYERS = ("BRONZE", "RAW", "SILVER", "GOLD")
EVIDENCE_KINDS = frozenset(("SOURCE_SCOPE", "CONTENT", "TRANSFORM", "PIT_AVAILABILITY"))
CONTENT_CHECKS = frozenset(("source_scope", "dates", "keys", "types_units", "content"))
TRANSFORM_CHECKS = frozenset(("schema", "keys", "types_units", "row_accounting",
                             "value_recalculation", "pit"))
PIT_CHECKS = frozenset(("exact_version", "publication_time", "availability_time"))
HEX = re.compile(r"[0-9a-f]{64}\Z")
Reader = Callable[[dict], bytes]
Verifier = Callable[[dict, dict, Reader], bool]


def canonical(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def _hash(value: Any) -> bool:
    return isinstance(value, str) and bool(HEX.fullmatch(value))


def _text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _artifact_ok(a: Any) -> bool:
    return (isinstance(a, dict) and _text(a.get("id")) and _text(a.get("version"))
            and _hash(a.get("sha256")) and type(a.get("size")) is int
            and a["size"] >= 0)


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.utcoffset() is not None else None
    except ValueError:
        return None


def _date(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = date.fromisoformat(value)
        return parsed if parsed.isoformat() == value else None
    except ValueError:
        return None


def reference(manifest: Mapping[str, Any]) -> dict:
    """A parent or revision reference binds the exact artifact and manifest."""
    a = manifest["artifact"]
    return dict(manifest_id=manifest["manifest_id"], artifact_id=a["id"],
                version=a["version"], sha256=a["sha256"], layer=manifest["layer"])


def build_manifest(*, layer: str, artifact_id: str, version: str, content: bytes,
                   contract: Mapping[str, Any], times: Mapping[str, Any],
                   parents: Iterable[dict] = (), supersedes: Iterable[dict] = (),
                   rows: Mapping[str, Any] | None = None,
                   transform: Mapping[str, Any] | None = None,
                   evidence: Iterable[dict] = ()) -> dict:
    """Make a manifest from bytes already saved by the caller.

    Unknown source/schema/row/publication metadata remains unknown. This builder
    does not claim that saving or hashing content makes it suitable for research.
    ``artifact_id`` and ``version`` must come from the actual storage receipt.
    """
    if layer not in LAYERS or not _text(artifact_id) or not _text(version):
        raise ValueError("INVALID_ARTIFACT_IDENTITY")
    if not isinstance(content, bytes):
        raise TypeError("CONTENT_MUST_BE_ORIGINAL_BYTES")
    m = dict(schema=SCHEMA, layer=layer,
             artifact=dict(id=artifact_id, version=version,
                           sha256=hashlib.sha256(content).hexdigest(), size=len(content)),
             contract=deepcopy(dict(contract)), times=deepcopy(dict(times)),
             parents=deepcopy(list(parents)), supersedes=deepcopy(list(supersedes)),
             rows=deepcopy(dict(rows)) if rows is not None else None,
             transform=deepcopy(dict(transform)) if transform is not None else None,
             evidence=deepcopy(list(evidence)))
    m["manifest_id"] = digest(m)
    return m


def _scope(m: dict) -> tuple:
    c = m.get("contract", {})
    c = c if isinstance(c, dict) else {}
    return tuple(c.get(k) for k in ("source", "dataset", "market", "session",
                                   "period_start", "period_end"))


def _unique_index(manifests: Iterable[dict]) -> tuple[dict, list[str]]:
    index, errors = {}, []
    identities: dict[tuple, str] = {}
    for original in manifests:
        if not isinstance(original, dict) or not _hash(original.get("manifest_id")):
            errors.append("INVALID_MANIFEST_ID")
            continue
        m = deepcopy(original)
        mid = m["manifest_id"]
        if mid in index:
            errors.append("DUPLICATE_MANIFEST_ID")
            continue
        index[mid] = m
        a = m.get("artifact")
        if _artifact_ok(a):
            key = (a["id"], a["version"])
            if key in identities and identities[key] != mid:
                errors.append("ARTIFACT_VERSION_CONFLICT")
            identities[key] = mid
    return index, sorted(set(errors))


def _relations(index: dict) -> tuple[dict, dict, set, dict]:
    errors = defaultdict(set)
    edges = defaultdict(set)
    revisions = defaultdict(set)
    for mid, m in index.items():
        for relation in ("parents", "supersedes"):
            refs = m.get(relation)
            if not isinstance(refs, list):
                errors[mid].add("INVALID_REFERENCE_LIST")
                continue
            seen = set()
            for ref in refs:
                if not isinstance(ref, dict) or not _hash(ref.get("manifest_id")):
                    errors[mid].add("INVALID_REFERENCE")
                    continue
                pid = ref["manifest_id"]
                if pid in seen:
                    errors[mid].add("DUPLICATE_REFERENCE")
                seen.add(pid)
                edges[mid].add(pid)
                parent = index.get(pid)
                if parent is None:
                    errors[mid].add("MISSING_" + relation.upper())
                    continue
                if not _artifact_ok(parent.get("artifact")) or parent.get("layer") not in LAYERS:
                    errors[mid].add("INVALID_PARENT_ARTIFACT")
                    continue
                if ref != reference(parent):
                    errors[mid].add("REFERENCE_VERSION_OR_DIGEST_MISMATCH")
                if relation == "parents":
                    layer = m.get("layer")
                    if (layer not in LAYERS or layer == "BRONZE"
                            or parent.get("layer") != LAYERS[LAYERS.index(layer) - 1]):
                        errors[mid].add("WRONG_LAYER_PARENT")
                elif parent.get("layer") != m.get("layer") or _scope(parent) != _scope(m):
                    errors[mid].add("WRONG_REVISION_SCOPE")
                else:
                    revisions[pid].add(mid)
        if m.get("layer") == "BRONZE" and m.get("parents"):
            errors[mid].add("BRONZE_HAS_TRANSFORM_PARENT")
        if m.get("layer") in LAYERS[1:] and not m.get("parents"):
            errors[mid].add("MISSING_TRANSFORM_INPUT")
    # The graph includes revision links so malformed revision cycles cannot hide.
    colors: dict[str, int] = {}
    stack: list[str] = []
    cycle = set()

    def visit(mid: str) -> None:
        if colors.get(mid) == 1:
            cycle.update(stack[stack.index(mid):])
            return
        if colors.get(mid) == 2 or mid not in index:
            return
        colors[mid] = 1
        stack.append(mid)
        for pid in edges[mid]:
            visit(pid)
        stack.pop()
        colors[mid] = 2

    for mid in index:
        visit(mid)
    for mid in cycle:
        errors[mid].add("LINEAGE_CYCLE")
    return errors, edges, cycle, revisions


def affected_by_revision(manifests: Iterable[dict], old_id: str) -> list[str]:
    """Return descendants that consume a replaced version, preserving history."""
    index, _ = _unique_index(manifests)
    children = defaultdict(set)
    for mid, m in index.items():
        refs = m.get("parents", [])
        for p in refs if isinstance(refs, list) else []:
            if isinstance(p, dict):
                children[p.get("manifest_id")].add(mid)
    found, queue = set(), deque((old_id,))
    while queue:
        for child in children[queue.popleft()]:
            if child != old_id and child not in found:
                found.add(child)
                queue.append(child)
    return sorted(found)


def trace(manifests: Iterable[dict], manifest_id: str) -> dict:
    """Return recursive ancestry, with data dependencies and revisions distinct."""
    index, conflicts = _unique_index(manifests)
    seen, links, missing = set(), [], set()
    queue = deque((manifest_id,))
    while queue:
        mid = queue.popleft()
        if mid in seen:
            continue
        seen.add(mid)
        if mid not in index:
            missing.add(mid)
            continue
        for relation in ("parents", "supersedes"):
            refs = index[mid].get(relation, [])
            for p in refs if isinstance(refs, list) else []:
                if not isinstance(p, dict) or not _hash(p.get("manifest_id")):
                    conflicts.append("INVALID_REFERENCE")
                    continue
                pid = p["manifest_id"]
                links.append(dict(child=mid, parent=pid, relation=relation))
                queue.append(pid)
    _, _, cycle, _ = _relations({k: index[k] for k in seen if k in index})
    return dict(root=manifest_id, nodes=sorted(seen - missing), edges=links,
                missing=sorted(missing), cycle=sorted(cycle),
                conflicts=sorted(set(conflicts)), release_authorized=False)


def audit_lineage(manifests: Iterable[dict], read_bytes: Reader | None, *,
                  latest: Mapping[str, str] | None = None, as_of: str | None = None,
                  semantic_verifier: Verifier | None = None,
                  pit_verifier: Verifier | None = None) -> dict:
    """Check artifact read-back, parent references, revision staleness and PIT.

    ``read_bytes`` accepts artifact dictionaries and returns actual saved bytes.
    ``latest`` optionally maps an old manifest ID to its replacement ID, which
    must explicitly supersede it. The newest record is never inferred by date.
    Verifiers receive (manifest, parsed_receipt, verified_reader). A successful
    receipt needs both bound fields and an independent verifier returning True.
    No receipt or callback is manufactured by this module.
    """
    index, global_errors = _unique_index(manifests)
    graph_errors, edges, cycles, revisions = _relations(index)
    results, receipt_docs = {}, defaultdict(dict)
    at = _time(as_of) if as_of is not None else None
    if as_of is not None and at is None:
        global_errors.append("INVALID_AS_OF")

    def verified_reader(ref: dict) -> bytes:
        if not _artifact_ok(ref) or read_bytes is None:
            raise ValueError("READBACK_REQUIRED")
        payload = read_bytes(deepcopy(ref))
        if not isinstance(payload, bytes):
            raise TypeError("READBACK_NOT_BYTES")
        if len(payload) != ref["size"] or hashlib.sha256(payload).hexdigest() != ref["sha256"]:
            raise ValueError("READBACK_DIGEST_MISMATCH")
        return payload

    for mid, m in index.items():
        reasons = set(graph_errors[mid])
        artifact = m.get("artifact")
        r = dict(manifest_id=mid, artifact=deepcopy(artifact), layer=m.get("layer"),
                 integrity="UNKNOWN", lineage="UNKNOWN", contract="UNKNOWN",
                 semantics="UNKNOWN", pit="UNKNOWN", currentness="CURRENT",
                 status="HOLD", reasons=[], evidence=[], release_authorized=False)
        results[mid] = r
        body = {k: v for k, v in m.items() if k != "manifest_id"}
        try:
            if digest(body) != mid or m.get("schema") != SCHEMA or m.get("layer") not in LAYERS:
                reasons.add("MANIFEST_DIGEST_OR_SCHEMA")
        except (TypeError, ValueError):
            reasons.add("MANIFEST_DIGEST_OR_SCHEMA")
        if not _artifact_ok(artifact):
            reasons.add("INVALID_ARTIFACT")
        elif read_bytes is None:
            reasons.add("READBACK_REQUIRED")
        else:
            try:
                verified_reader(artifact)
                r["integrity"] = "VERIFIED"
            except Exception:
                r["integrity"] = "INVALID"
                reasons.add("ARTIFACT_READBACK_FAILED")
        contract = m.get("contract")
        contract = contract if isinstance(contract, dict) else {}
        row = m.get("rows")
        row_ok = (isinstance(row, dict) and type(row.get("count")) is int and row["count"] >= 0
                  and _hash(row.get("keys_sha256")))
        cs, ce = _date(contract.get("period_start")), _date(contract.get("period_end"))
        units = contract.get("units")
        if (all(_text(contract.get(k)) for k in ("dataset", "source", "schema_id", "schema_version",
                                                 "market", "session"))
                and isinstance(units, dict) and units
                and all(_text(k) and _text(v) for k, v in units.items()) and cs and ce and cs <= ce and row_ok):
            r["contract"] = "DOCUMENTED"
        else:
            reasons.add("CONTRACT_OR_ROW_KEYS_UNPROVEN")
        if m.get("layer") == "BRONZE":
            if m.get("transform") is not None:
                reasons.add("BRONZE_TRANSFORM_DECLARED")
        else:
            t = m.get("transform")
            if not (isinstance(t, dict) and _text(t.get("id")) and _text(t.get("version"))
                    and _hash(t.get("code_sha256")) and _hash(t.get("parameters_sha256"))):
                reasons.add("TRANSFORM_VERSION_UNPROVEN")
        evidence = m.get("evidence")
        if not isinstance(evidence, list):
            reasons.add("INVALID_EVIDENCE_LIST")
            evidence = []
        scope_verified = False
        for proof in evidence:
            if (not isinstance(proof, dict) or proof.get("kind") not in EVIDENCE_KINDS
                    or not _artifact_ok(proof.get("artifact"))):
                reasons.add("INVALID_EVIDENCE_REF")
                continue
            kind = proof["kind"]
            proof_result = dict(kind=kind, artifact=deepcopy(proof["artifact"]), integrity="UNKNOWN")
            r["evidence"].append(proof_result)
            try:
                payload = verified_reader(proof["artifact"])
                proof_result["integrity"] = "VERIFIED"
                if kind == "SOURCE_SCOPE":
                    scope_verified = True
                if kind != "SOURCE_SCOPE":
                    doc = json.loads(payload)
                    if kind in receipt_docs[mid]:
                        reasons.add("AMBIGUOUS_" + kind + "_RECEIPT")
                    else:
                        receipt_docs[mid][kind] = doc
            except Exception:
                proof_result["integrity"] = "INVALID"
                reasons.add("EVIDENCE_READBACK_FAILED")
        if m.get("layer") == "BRONZE" and not scope_verified:
            reasons.add("SOURCE_SCOPE_EVIDENCE_REQUIRED")
        r["reasons"] = sorted(reasons)

    def bound_receipt(m: dict, doc: Any, kind: str, checks: frozenset) -> bool:
        if not isinstance(doc, dict):
            return False
        validator = doc.get("validator", {})
        if not isinstance(validator, dict):
            return False
        try:
            expected_inputs = sorted(m.get("parents", []), key=lambda p: p.get("manifest_id", ""))
            checked_at = _time(doc.get("checked_at"))
            times = m.get("times")
            acquired_at = _time(times.get("acquired_at")) if isinstance(times, dict) else None
            return (doc.get("schema") == RECEIPT_SCHEMA and doc.get("kind") == kind
                    and doc.get("subject") == m["artifact"]
                    and doc.get("contract_sha256") == digest(m["contract"])
                    and doc.get("rows") == m.get("rows")
                    and doc.get("inputs") == expected_inputs
                    and doc.get("transform_sha256") == (digest(m["transform"]) if m.get("transform") else None)
                    and _text(validator.get("id")) and _text(validator.get("version"))
                    and _hash(validator.get("code_sha256"))
                    and checked_at is not None and acquired_at is not None
                    and checked_at >= acquired_at
                    and isinstance(doc.get("checks"), dict)
                    and all(doc["checks"].get(k) is True for k in checks))
        except (ValueError, TypeError, KeyError, AttributeError):
            return False

    visited = set()

    def finish(mid: str) -> None:
        if mid in visited:
            return
        visited.add(mid)
        m, r = index[mid], results[mid]
        reasons = set(r["reasons"])
        refs = m.get("parents", [])
        parents = [index[p["manifest_id"]] for p in refs if isinstance(p, dict) and p.get("manifest_id") in index] if isinstance(refs, list) else []
        for parent in parents:
            if parent["manifest_id"] not in cycles:
                finish(parent["manifest_id"])
        parent_results = [results[p["manifest_id"]] for p in parents]
        if (not graph_errors[mid] and "MANIFEST_DIGEST_OR_SCHEMA" not in reasons
                and r["integrity"] == "VERIFIED" and not any(
                p["integrity"] != "VERIFIED" or p["lineage"] != "VERIFIED" for p in parent_results)):
            r["lineage"] = "VERIFIED"
        else:
            reasons.add("ANCESTRY_UNVERIFIED")
        times = m.get("times", {})
        times = times if isinstance(times, dict) else {}
        pub, acquired, available = (_time(times.get(k)) for k in ("published_at", "acquired_at", "available_at"))
        if not acquired or not available or not pub:
            reasons.add("PIT_TIMES_UNPROVEN")
        elif available < pub:
            r["pit"] = "INVALID"
            reasons.add("AVAILABILITY_BEFORE_PUBLICATION")
        elif at is not None and available > at:
            r["pit"] = "FUTURE"
            reasons.add("NOT_AVAILABLE_AT_AS_OF")
        else:
            backdated = available < acquired
            if backdated:
                doc = receipt_docs[mid].get("PIT_AVAILABILITY")
                if not bound_receipt(m, doc, "PIT_AVAILABILITY", PIT_CHECKS) or pit_verifier is None:
                    reasons.add("HISTORICAL_AVAILABILITY_UNPROVEN")
                else:
                    try:
                        if pit_verifier(deepcopy(m), deepcopy(doc), verified_reader) is True:
                            r["pit"] = "VERIFIED"
                        else:
                            reasons.add("HISTORICAL_AVAILABILITY_REJECTED")
                    except Exception:
                        reasons.add("PIT_VERIFIER_ERROR")
            else:
                r["pit"] = "VERIFIED"
            for parent, pr in zip(parents, parent_results):
                parent_times = parent.get("times")
                pav = _time(parent_times.get("available_at")) if isinstance(parent_times, dict) else None
                if pav is None or pr["pit"] != "VERIFIED":
                    r["pit"] = "UNKNOWN"
                    reasons.add("PARENT_PIT_UNPROVEN")
                elif pav > available:
                    r["pit"] = "INVALID"
                    reasons.add("OUTPUT_AVAILABLE_BEFORE_INPUT")
        kind = "CONTENT" if m.get("layer") == "BRONZE" else "TRANSFORM"
        checks = CONTENT_CHECKS if kind == "CONTENT" else TRANSFORM_CHECKS
        doc = receipt_docs[mid].get(kind)
        if not bound_receipt(m, doc, kind, checks):
            reasons.add("INDEPENDENT_" + kind + "_RECEIPT_REQUIRED")
        elif semantic_verifier is None:
            reasons.add("INDEPENDENT_VERIFIER_REQUIRED")
        elif (r["integrity"] == "VERIFIED" and r["lineage"] == "VERIFIED"
              and r["contract"] == "DOCUMENTED" and not graph_errors[mid]
              and all(pr["semantics"] == "VERIFIED" and not pr["reasons"] for pr in parent_results)):
            try:
                if semantic_verifier(deepcopy(m), deepcopy(doc), verified_reader) is True:
                    r["semantics"] = "VERIFIED"
                else:
                    r["semantics"] = "INVALID"
                    reasons.add("INDEPENDENT_CONTENT_REJECTED")
            except Exception:
                reasons.add("CONTENT_VERIFIER_ERROR")
        else:
            reasons.add("SEMANTIC_DEPENDENCIES_UNPROVEN")
        r["reasons"] = sorted(reasons)

    for mid in index:
        finish(mid)
    for old, new in (latest or {}).items():
        if old not in index or new not in index or new not in revisions.get(old, set()):
            global_errors.append("LATEST_REFERENCE_UNPROVEN")
    superseded = set(revisions)
    children = defaultdict(set)
    for mid, m in index.items():
        refs = m.get("parents", [])
        for ref in refs if isinstance(refs, list) else []:
            if isinstance(ref, dict) and ref.get("manifest_id") in index:
                children[ref["manifest_id"]].add(mid)
    # One traversal for a full historical inventory, not one deep copy of the
    # inventory for every changed object.
    stale, queue = set(), deque(superseded)
    while queue:
        for child in children[queue.popleft()]:
            if child not in stale:
                stale.add(child)
                queue.append(child)
    unselected = set()
    for old, successors in revisions.items():
        if len(successors) > 1 and (latest or {}).get(old) not in successors:
            global_errors.append("REVISION_BRANCH_UNRESOLVED")
        elif len(successors) > 1:
            unselected.update(successors - {(latest or {})[old]})
    queue = deque(unselected)
    while queue:
        for child in children[queue.popleft()]:
            if child not in stale:
                stale.add(child)
                queue.append(child)
    for mid, r in results.items():
        if mid in superseded:
            r["currentness"] = "SUPERSEDED"
        if mid in stale:
            r["currentness"] = "STALE"
        if mid in unselected:
            r["currentness"] = "UNSELECTED"
            r["reasons"] = sorted(set(r["reasons"]) | {"REVISION_BRANCH_NOT_SELECTED"})
        invalid = (r["integrity"] == "INVALID" or r["semantics"] == "INVALID" or r["pit"] == "INVALID"
                   or bool(graph_errors[mid]) or "MANIFEST_DIGEST_OR_SCHEMA" in r["reasons"])
        if invalid:
            r["status"] = "INVALID"
        elif r["currentness"] in ("STALE", "SUPERSEDED"):
            r["status"] = r["currentness"]
        elif (not r["reasons"] and not global_errors and r["integrity"] == r["lineage"] == r["semantics"] == r["pit"] == "VERIFIED"):
            r["status"] = "VERIFIED"
    summary = {}
    for layer in LAYERS:
        group = [r for r in results.values() if r["layer"] == layer]
        summary[layer] = dict(state="NOT_BUILT" if not group else "RECORDED",
                              count=len(group), statuses=dict(Counter(r["status"] for r in group)))
    return dict(schema=SCHEMA, artifacts=results, layers=summary,
                graph_errors=sorted(set(global_errors)), cycles=sorted(cycles),
                conversion_executed=False, release_authorized=False)
