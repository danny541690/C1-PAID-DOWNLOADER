"""Private synthetic contract test. Persist the returned proof before market use."""
from hashlib import md5
from uuid import uuid4

from drive import DriveError, FOLDER
from journal import Hold, encode, now, require, sha


def run_fixture(j):
    """Exercise one reserved ID twice. Never accept a caller-supplied source."""
    j.guard()
    d, parent = j.d, j.folder
    suffix = uuid4().hex
    source_name = f"fixed-source-{suffix}.json"
    name = f"fixed-copy-{suffix}.json"
    raw = encode({"fixture": "fixed-copy", "nonce": suffix})
    op = sha(raw)
    proof = dict(passed=False, run=j.info, started=now(), parent=parent, name=name,
                 source_name=source_name, op=op, bytes=len(raw), sha256=sha(raw),
                 md5=md5(raw, usedforsecurity=False).hexdigest(), observations=[])

    def call(phase, func, *args):
        proof["phase"] = phase
        event = dict(phase=phase, http=None, reason=None)
        proof["observations"].append(event)
        try:
            return func(*args)
        except DriveError as exc:
            event.update(reason=exc.reason, retry_after=exc.retry_after)
            raise
        finally:
            event["http"] = d.last_status

    def verify(phase, file_id, expected_name, marker=None):
        item = call(phase, d.get, file_id)
        proof[phase] = item
        require(item.get("id") == file_id and item.get("parents") == [parent]
                and item.get("name") == expected_name and item.get("mimeType") == "application/json"
                and item.get("ownedByMe") and item.get("shared") is False
                and item.get("trashed") is False, "fixture_identity")
        if marker:
            require((item.get("appProperties") or {}).get("r3op") == marker, "fixture_marker")
        require(item.get("size") == str(len(raw))
                and item.get("sha256Checksum", proof["sha256"]) == proof["sha256"]
                and item.get("md5Checksum", proof["md5"]) == proof["md5"],
                "fixture_fingerprint")
        require(call(phase + "_bytes", d.read, file_id) == raw, "fixture_bytes")

    try:
        folder = call("evidence", d.get, parent)
        require(folder.get("id") == parent and folder.get("name") == "R3_Evidence"
                and folder.get("mimeType") == FOLDER and folder.get("parents") == [j.task]
                and folder.get("ownedByMe") and folder.get("shared") is False
                and folder.get("trashed") is False
                and folder.get("capabilities", {}).get("canAddChildren"), "fixture_folder")
        source = call("create_fixture", d.create, parent, source_name, raw)
        sid = proof["source_id"] = source.get("id")
        require(sid and sid != parent, "fixture_source")
        verify("source", sid, source_name)
        reserved, = call("generate_ids", d.generate_ids, 1)
        proof["reserved_target_id"] = reserved
        require(reserved and reserved not in (sid, parent), "fixture_reserved_id")
        args = (sid, parent, name, op, reserved)
        copied = call("copy", d.copy_fixed, *args)
        proof["returned_id"] = copied.get("id")
        require(copied.get("id") == reserved, "fixture_copy_id")
        try:
            call("repeat_copy", d.copy_fixed, *args)
        except DriveError as exc:
            if exc.code != 409 or d.last_status != 409:
                raise
        else:
            raise Hold("fixture_expected_409")
        verify("target", reserved, name, op)
        verify("source_after", sid, source_name)
        proof.update(passed=True, phase="verified", target_id=reserved)
    except DriveError as exc:
        proof.update(reason=exc.reason, http=d.last_status)
    except Hold as exc:
        proof.update(reason=str(exc))
    except (ValueError, KeyError, TypeError, AttributeError):
        proof.update(reason="fixture_schema")
    proof["ended"] = now()
    return proof
