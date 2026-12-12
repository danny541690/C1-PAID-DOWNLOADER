"""Single-object Bronze transfer. Only the controller may persist or advance intents."""

import hashlib
import json
import os
from time import sleep

from drive import DriveError

HASHES = ("sha256Checksum", "md5Checksum")
IDENTITY = ("id", "name", "parents", "size", "version", "modifiedTime")
MAX_ATTEMPTS = 3


def same_source(row, live):
    """Check observed source identity, including metadata for objects with no hash."""
    return (not live.get("trashed") and bool(row.get("parents"))
            and all(row.get(k) is not None and row[k] == live.get(k) for k in IDENTITY)
            and all(not row.get(k) or row[k] == live.get(k) for k in HASHES))


def _common(row, target):
    return [k for k in HASHES if row.get(k) and target.get(k)]


def _same_shape(row, target):
    return (not target.get("trashed") and target.get("id") != row["id"]
            and target.get("name") == row["name"] and row.get("size") is not None
            and str(row["size"]) == str(target.get("size")))


def matches(row, target):
    """Metadata comparison only. The caller also validates path and target ID."""
    common = _common(row, target)
    return (_same_shape(row, target) and bool(common)
            and all(row[k] == target[k] for k in common))


def _op(row, parent):
    keys = ["FD-BRONZE-MIG-001", row["path"], parent]
    keys += [row.get(k) for k in IDENTITY + HASHES]
    return hashlib.sha256(json.dumps(keys, separators=(",", ":")).encode()).hexdigest()


def _run():
    return {k: os.getenv("GITHUB_" + k.upper()) for k in ("run_id", "job", "run_attempt", "sha")}


def make_intent(row, parent, prior=None):
    """Reserve an attempt before dispatch. A previous intent may already have succeeded."""
    op = _op(row, parent)
    attempts = 0
    if prior is not None:
        attempts = prior["attempts"]
        if prior.get("op") != op or prior.get("parent") != parent:
            raise ValueError("intent_identity_changed")
        if prior["state"] != "RETRY" or not 0 < attempts < MAX_ATTEMPTS:
            raise ValueError("intent_not_retryable")
    return dict(op=op, attempts=attempts + 1, state="COPY_INTENT", parent=parent,
                id=row["id"], path=row["path"], lane=row.get("lane"),
                quality=row.get("quality", "UNKNOWN"), bytes=int(row["size"]),
                source={k: row.get(k) for k in IDENTITY + HASHES},
                evidence=row.get('evidence', []), dispatch=_run())


def _finish(intent, state, reason, **details):
    return {**intent, "state": state, "reason": reason, "grade": None,
            "target_id": intent.get("target_id"), "reused": False, "verification": _run(),
            **details}


def _error(intent, error, uncertain=False, rejected_write=False):
    if error.hard or not error.transient:
        state = "HOLD"
    elif uncertain:
        state = "COPY_RESULT_UNKNOWN"
    elif not rejected_write:
        # A fully retried read must not start another outer read loop.
        state = "HOLD"
    else:
        state = "RETRY" if intent["attempts"] < MAX_ATTEMPTS else "FAILED"
    return _finish(intent, state, error.reason, http=error.code, global_stop=error.hard)


def _lookup(d, row, intent, uncertain):
    # A successful but delayed list is distinct from an HTTP error. The Drive client
    # owns all HTTP retries; an exhausted read is never retried by this loop.
    for delay in ((0, 1, 3) if uncertain else (0,)):
        if delay:
            sleep(delay)
        found = d.children(intent["parent"], row["name"])
        if found:
            return found
    return []


def _verify(d, row, intent, target, reused, require_marker=False):
    tid = target["id"]
    if not same_source(row, d.get(row["id"])):
        return _finish(intent, "HOLD", "source_changed", candidate_id=tid)
    marker = (target.get("appProperties") or {}).get("r3op")
    if not _same_shape(row, target) or target.get("parents") != [intent["parent"]]:
        return _finish(intent, "HOLD", "target_identity_mismatch")
    if ((intent.get("target_id") and intent["target_id"] != tid)
            or ((marker or require_marker or not intent.get("target_id"))
                and marker != intent["op"])):
        return _finish(intent, "HOLD", "target_provenance_conflict", candidate_id=tid)

    evidence = {k: target.get(k) for k in IDENTITY + HASHES}
    if matches(row, target):
        grade = "SHA256_SIZE" if "sha256Checksum" in _common(row, target) else "MD5_SIZE"
    elif any(row[k] != target[k] for k in _common(row, target)):
        return _finish(intent, "HOLD", "hash_conflict", target=evidence)
    else:
        # Recover a missing SHA from bytes only where the provider lacks a common hash.
        src = row.get("sha256Checksum") or d.sha256(row["id"])
        dst = target.get("sha256Checksum") or d.sha256(tid)
        if not src or src != dst:
            return _finish(intent, "HOLD", "stream_hash_conflict", target=evidence)
        if not same_source(target, d.get(tid)):
            return _finish(intent, "HOLD", "target_changed")
        evidence["streamSha256"] = src
        grade = "STREAM_SHA256_SIZE"

        if not same_source(row, d.get(row["id"])):
            return _finish(intent, "HOLD", "source_changed", target=evidence)
    return _finish(intent, "VERIFIED", "reused" if reused else "copied",
                   target_id=tid, grade=grade, reused=reused, target=evidence)


def inherit_evidence(d, row, intent):
    # Preserve a reference even when no trustworthy interpretation is possible.
    # Never parse the original, or infer quality from a successful transfer.
    refs = intent.get('evidence', [])
    if len(refs) != 1 or int(refs[0].get('size') or 0) > 65536:
        return
    ref = refs[0]
    raw = d.read(ref['id'])
    if hashlib.sha256(raw).hexdigest() != ref['sha256Checksum']:
        intent['evidence_status'] = 'source_changed'
        return
    try:
        proof = json.loads(raw)
    except (ValueError, UnicodeError):
        return
    if (isinstance(proof, dict) and proof.get('raw_sha256') and proof.get('raw_sha256') == row.get('sha256Checksum')
            and proof.get('schema') == 'JARVIS_NATIVE_RAW_RECEIPT_V1'):
        intent['evidence_status'] = 'verified_reference'
        intent['inherited_checks'] = {key: proof.get(key) for key in
            ('schema', 'source', 'basic_verified', 'numeric_verified', 'full_acceptance',
             'pit_verified', 'mode', 'raw_reference', 'raw_sha256', 'previous_reference')}
    elif (isinstance(proof, dict) and proof.get('sha256') == row.get('sha256Checksum')
          and proof.get('sha256') and str(proof.get('bytes')) == str(row['size'])
          and str(proof.get('source', '')).lower() == row['lane'].lower()):
        intent['evidence_status'] = 'verified_reference'
        intent['inherited_checks'] = {k: proof.get(k) for k in
            ('source', 'basic_verified', 'numeric_verified', 'full_acceptance', 'pit_verified',
             'sha256', 'bytes')}


def execute(d, row, intent, recover=False):
    """Send at most one copy. Replays never send a copy, even on an empty listing."""
    intent = dict(intent)
    if (not 1 <= intent.get("attempts", 0) <= MAX_ATTEMPTS
            or intent.get("id") != row["id"] or intent.get("path") != row["path"]
            or intent.get("op") != _op(row, intent["parent"])):
        return _finish(intent, "HOLD", "invalid_intent")
    if not recover and intent["state"] != "COPY_INTENT":
        return _finish(intent, "HOLD", "not_an_intent")
    uncertain = recover
    sent = False
    try:
        if not recover and intent.get("evidence"):
            inherit_evidence(d, row, intent)
            if row.get('requires_proof') and intent.get('evidence_status') != 'verified_reference':
                return _finish(intent, 'HOLD', 'receipt_not_confirmed')
        live = d.get(row["id"])
        if not same_source(row, live):
            return _finish(intent, "HOLD", "source_changed")
        if live.get("capabilities", {}).get("canCopy") is False and not recover:
            return _finish(intent, "HOLD", "copy_forbidden")
        found = _lookup(d, row, intent, uncertain)
        if not found and not recover:
            uncertain = sent = True
            try:
                copied = d.copy(row["id"], intent["parent"], row["name"], intent["op"])
            except DriveError as err:
                if 400 <= err.code < 500 and err.code != 408:
                    # Drive rejected the write. Only definite, transient rejections
                    # can receive a fresh durable reservation in the next batch.
                    return _error(intent, err, rejected_write=True)
                intent["copy_error"] = err.reason
            else:
                if copied.get("id"):
                    intent["target_id"] = copied["id"]
                    return _verify(d, row, intent, d.get(copied["id"]), False, True)
            found = _lookup(d, row, intent, True)
        if not found:
            return _finish(intent, "COPY_RESULT_UNKNOWN", "write_unconfirmed")
        if len(found) != 1:
            return _finish(intent, "HOLD", "duplicate_target",
                           candidates=[f["id"] for f in found])
        uncertain = True
        return _verify(d, row, intent, found[0], not sent)
    except DriveError as err:
        return _error(intent, err, uncertain)


def pilot(d, row, parent, receipt_from_R1):
    """Adopt an existing read-only receipt, without requiring a newer app marker."""
    old = receipt_from_R1
    intent = make_intent(row, parent)
    intent.update(attempts=old["attempts"], target_id=old["destination_id"],
                  dispatch={"run_id": old.get("github_run_id")}, pilot=True)
    if (old["source_id"] != row["id"] or old["path"] != row["path"]
            or old["destination_parent"] != parent or row["parents"] != [old["source_parent"]]
            or old["bytes"] != int(row["size"]) or not old["sha256"] or not old["md5"]):
        return _finish(intent, "HOLD", "pilot_identity_mismatch")
    try:
        found = d.children(parent, row["name"])
        if len(found) != 1 or found[0]["id"] != old["destination_id"]:
            return _finish(intent, "HOLD", "pilot_missing_or_ambiguous")
        src, dst = d.get(row["id"]), d.get(old["destination_id"])
        if (not same_source(row, src)
                or any(obj.get("sha256Checksum") != old["sha256"]
                       or obj.get("md5Checksum") != old["md5"] for obj in (src, dst))):
            return _finish(intent, "HOLD", "pilot_evidence_mismatch")
        return _verify(d, row, intent, dst, True)
    except DriveError as err:
        return _finish(intent, "HOLD", err.reason, http=err.code, global_stop=err.hard)
