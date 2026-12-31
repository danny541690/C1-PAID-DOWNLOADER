"""QA007 R5 append-only journal, using the existing Drive client and credentials.

The caller supplies an existing, verified private task child folder and a pinned
root ID. Provision that ID once under the Hub's existing GitHub concurrency
group, and keep the returned bootstrap receipt in private configuration. This
module never creates a folder, changes a permission, or overwrites an object.

Every checkpoint names the *one* preallocated ID for its successor. Competing
writers create at that same ID, so the storage service arbitrates the winner.
A list/get followed by a normal overwrite is never used as a lock. ``begin``
also fences workflow generations: an older run cannot adopt a newer run's head.

The controller must commit operation INTENT events and cumulative attempts
before a download or external write, then save/read back results before the
result commit. Workers return candidates and receipts; only the controller
calls ``commit``. An unlinked candidate or event is evidence for reconciliation,
not proof that its task succeeded. Existing R3 journals remain read-only inputs.
"""

from __future__ import annotations

import base64
import copy
import hashlib
import gzip
import io
import json
import math
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Protocol
from urllib.parse import quote
from uuid import uuid4

from .content_identity import ContentIdentityError, OBSERVATION_KEYS, read_content


SCHEMA = 1
PROJECT = "FD-BRONZE-QA-007"
FOLDER = "application/vnd.google-apps.folder"
FIELDS = ("id,name,mimeType,parents,size,sha256Checksum,modifiedTime,version,"
          "headRevisionId,trashed,ownedByMe,shared,capabilities(canAddChildren)")
IDENTITY = ("id", "parent", "name", "size", "sha256")
STATE_MAPS = ("tasks", "attempts", "backlog", "receipts")
STATE_LAYOUT_KIND = 'qa007-state-shards'
STATE_SHARD_KIND = 'qa007-state-shard'
STATE_LAYOUT_VERSION = 1
STATE_BUCKET_HEX_CHARS = 2  # 256 stable buckets per large top-level map.
STATE_SHARD_THRESHOLD_ITEMS = 1024
STATE_SHARD_THRESHOLD_BYTES = 512 * 1024
STATE_DECODE_LIMIT = 128 * 1024 * 1024
ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,240}\Z")
KIND_PATTERN = re.compile(r"[a-z][a-z0-9_-]{0,39}\Z")


class JournalError(RuntimeError):
    """Storage error with structured, credential-free observations."""

    def __init__(self, code: str, diagnostic: Mapping[str, Any] | None = None):
        self.code = code
        self.diagnostic = copy.deepcopy(dict(diagnostic or {}))
        super().__init__(code)


class MissingObject(JournalError):
    pass


class IntegrityError(JournalError):
    pass


class WriteConflict(JournalError):
    pass


class StaleWriter(JournalError):
    pass


class StateRegression(JournalError):
    pass


class UncertainWrite(JournalError):
    def __init__(self, expected: dict[str, Any], diagnostics: Mapping[str, Any] | None = None):
        self.expected = copy.deepcopy(expected)
        self.diagnostics = copy.deepcopy(dict(diagnostics or {}))
        super().__init__("WRITE_RESULT_UNRESOLVED: reconcile the reserved ID before continuing",
                         self.diagnostics)


def _error_diagnostic(exc: BaseException, phase: str, object_id: str) -> dict[str, Any]:
    """Keep the first failure without echoing server text, tokens or URLs."""
    if isinstance(exc, JournalError) and exc.diagnostic:
        result = copy.deepcopy(exc.diagnostic)
        result.setdefault('phase', phase)
        result.setdefault('object_id', object_id)
        return result
    raw_code = getattr(exc, 'code', None)
    code = raw_code if type(raw_code) is int else None
    allowed_reasons = {'transport', 'notFound', 'rateLimitExceeded', 'userRateLimitExceeded',
        'storageQuotaExceeded', 'dailyLimitExceeded', 'quotaExceeded', 'backendError',
        'internalError', 'authError', 'invalid_grant', 'invalid_client',
        'insufficientPermissions', 'insufficientFilePermissions', 'forbidden',
        'missingOAuth', 'invalidOAuth', 'conflict', 'alreadyExists', 'fileAlreadyExists',
        'badRequest', 'httpError', 'cooldown'}
    reason = getattr(exc, 'reason', None)
    reason = reason if isinstance(reason, str) and reason in allowed_reasons else type(exc).__name__
    delay = getattr(exc, 'retry_after', None)
    retry_after = (delay if isinstance(delay, (int, float)) and not isinstance(delay, bool)
                   and math.isfinite(delay) and delay >= 0 else None)
    transient = getattr(exc, 'transient', None)
    if transient is None:
        transient = code in (0, 408, 429) or (type(code) is int and 500 <= code < 600)
    return {'phase': phase, 'object_id': object_id, 'code': code,
            'reason': reason, 'retry_after_seconds': retry_after,
            'transient': bool(transient)}


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def empty_state() -> dict[str, dict]:
    return {key: {} for key in STATE_MAPS}


def _id(value: str) -> str:
    if not isinstance(value, str) or not ID_PATTERN.fullmatch(value):
        raise IntegrityError("INVALID_OBJECT_ID")
    return value


def _name(value: str) -> str:
    if (not isinstance(value, str) or not value or len(value) > 240
            or any(c in value for c in ("/", "\\", "\x00", "\r", "\n"))):
        raise IntegrityError("INVALID_OBJECT_NAME")
    return value


def _ref(object_id: str, parent: str, name: str, data: bytes) -> dict[str, Any]:
    return {"id": _id(object_id), "parent": parent, "name": _name(name),
            "size": len(data), "sha256": digest(data)}


def _match(current: Mapping[str, Any], expected: Mapping[str, Any]) -> None:
    """Compare content and object binding, never administrative counters.

    Actual bytes are checked by Store.read. Metadata observations can request a
    fresh read but may not override a matching content hash or break the chain.
    """
    if any(current.get(k) != expected.get(k) for k in IDENTITY):
        raise IntegrityError("OBJECT_IDENTITY_OR_CONTENT_CHANGED",
                             {'object_id': current.get('id'),
                              'changed_fields': [k for k in IDENTITY
                                                 if current.get(k) != expected.get(k)]})


def _json(data: bytes) -> Any:
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise IntegrityError("DUPLICATE_JSON_KEY")
            result[key] = value
        return result
    try:
        value = json.loads(data, object_pairs_hook=unique_pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
        if canonical(value) != data:
            raise IntegrityError("NONCANONICAL_JOURNAL_JSON")
        return value
    except (ValueError, TypeError, UnicodeError) as exc:
        raise IntegrityError("INVALID_JOURNAL_JSON") from exc


class Store(Protocol):
    folder_id: str

    def validate_scope(self) -> None: ...
    def generate_id(self) -> str: ...
    def get(self, object_id: str) -> dict[str, Any]: ...
    def read(self, object_id: str, expected_ref: Mapping[str, Any] | None = None) -> bytes: ...
    def write_once(self, object_id: str, name: str, data: bytes) -> dict[str, Any]: ...
    def children(self) -> list[dict[str, Any]]: ...


class LocalStore:
    """Filesystem backend for offline validation, with atomic exclusive links.

    One envelope contains metadata and bytes. A fully fsynced temporary envelope
    is linked into the ID path with no replacement. A killed partial write can
    never appear as a committed object. This backend performs no cloud writes.
    """

    def __init__(self, path: str | Path, folder_id: str = "local-qa007-r4"):
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.folder_id = _id(folder_id)
        self.validate_scope()

    def validate_scope(self) -> None:
        if not self.path.is_dir() or self.path.is_symlink():
            raise IntegrityError("LOCAL_STORE_DIRECTORY_INVALID")

    def generate_id(self) -> str:
        return uuid4().hex

    def _path(self, object_id: str) -> Path:
        return self.path / (_id(object_id) + ".json")

    def _envelope(self, object_id: str) -> tuple[dict[str, Any], bytes]:
        try:
            envelope = _json(self._path(object_id).read_bytes())
        except FileNotFoundError as exc:
            raise MissingObject("OBJECT_NOT_FOUND") from exc
        try:
            data = base64.b64decode(envelope["data"], validate=True)
            actual = _ref(object_id, self.folder_id, envelope["ref"]["name"], data)
            _match(actual, envelope["ref"])
            return actual, data
        except (KeyError, TypeError, ValueError) as exc:
            raise IntegrityError("LOCAL_ENVELOPE_INVALID") from exc

    def get(self, object_id: str) -> dict[str, Any]:
        return self._envelope(object_id)[0]

    def read(self, object_id: str, expected_ref: Mapping[str, Any] | None = None) -> bytes:
        current, data = self._envelope(object_id)
        if expected_ref is not None:
            _match(current, expected_ref)
        return data

    def write_once(self, object_id: str, name: str, data: bytes) -> dict[str, Any]:
        if not isinstance(data, bytes):
            raise TypeError("data must be bytes")
        self.validate_scope()
        expected = _ref(object_id, self.folder_id, name, data)
        envelope = canonical({"ref": expected, "data": base64.b64encode(data).decode("ascii")})
        fd, temporary = tempfile.mkstemp(prefix=".pending-", dir=self.path)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(envelope)
                output.flush()
                os.fsync(output.fileno())
            try:
                os.link(temporary, self._path(object_id))
                directory = os.open(self.path, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            except FileExistsError:
                pass
        finally:
            os.unlink(temporary)
        try:
            self.read(object_id, expected)
        except IntegrityError as exc:
            raise WriteConflict("RESERVED_ID_ALREADY_CONTAINS_OTHER_DATA") from exc
        return self.get(object_id)

    def children(self) -> list[dict[str, Any]]:
        return [self.get(path.stem) for path in sorted(self.path.glob("*.json"))]


class ExistingDriveStore:
    """Adapter around the repository's existing authenticated Drive instance.

    ``folder_id`` must already be a private direct child of the pinned QA007
    task folder. The adapter uses the existing client's get/read/children/
    generate_ids/_send methods. It does not construct OAuth credentials, request
    scopes, create folders, change sharing, PATCH, or DELETE. The inherited
    client's one-attempt POST semantics must be retained.
    """

    def __init__(self, existing_drive: Any, folder_id: str, task_parent_id: str,
                 *, expected_task_name: str = PROJECT):
        self.drive = existing_drive
        self.folder_id = _id(folder_id)
        self.task_parent_id = _id(task_parent_id)
        self.expected_task_name = expected_task_name
        self.read_proofs: list[dict[str, Any]] = []
        self.write_observations: list[dict[str, Any]] = []
        self.pending_writes: dict[str, dict[str, Any]] = {}
        self.validate_scope()

    @staticmethod
    def _private(metadata: Mapping[str, Any]) -> bool:
        return (metadata.get("ownedByMe") is True and metadata.get("shared") is False
                and metadata.get("trashed") is False)

    def _metadata(self, object_id: str) -> dict[str, Any]:
        try:
            return self.drive._send("GET", "/drive/v3/files/" + quote(_id(object_id), safe=""),
                                    {"fields": FIELDS})
        except Exception as exc:
            if getattr(exc, "code", None) == 404:
                raise MissingObject("OBJECT_NOT_FOUND",
                                    _error_diagnostic(exc, 'METADATA_GET', object_id)) from None
            raise JournalError("DRIVE_METADATA_READ_FAILED",
                               _error_diagnostic(exc, 'METADATA_GET', object_id)) from None

    def validate_scope(self) -> None:
        task = self._metadata(self.task_parent_id)
        folder = self._metadata(self.folder_id)
        if not (self._private(task) and task.get("mimeType") == FOLDER
                and task.get("name") == self.expected_task_name
                and self._private(folder) and folder.get("mimeType") == FOLDER
                and folder.get("parents") == [self.task_parent_id]
                and folder.get("capabilities", {}).get("canAddChildren") is True):
            raise IntegrityError("PRIVATE_QA007_CHILD_SCOPE_NOT_VERIFIED")

    def generate_id(self) -> str:
        try:
            return _id(self.drive.generate_ids(1)[0])
        except Exception as exc:
            if isinstance(exc, JournalError):
                raise
            raise JournalError("DRIVE_ID_ALLOCATION_FAILED") from None

    def _reference(self, m: Mapping[str, Any]) -> dict[str, Any]:
        if not (self._private(m) and m.get("parents") == [self.folder_id]
                and m.get("mimeType") != FOLDER
                and re.fullmatch(r"[0-9a-f]{64}", str(m.get("sha256Checksum", "")))):
            raise IntegrityError("PRIVATE_IMMUTABLE_FILE_NOT_VERIFIED")
        try:
            result = {"id": _id(m["id"]), "parent": self.folder_id, "name": _name(m["name"]),
                      "size": int(m["size"]), "sha256": m["sha256Checksum"]}
        except (KeyError, ValueError, TypeError) as exc:
            raise IntegrityError("INVALID_DRIVE_FILE_METADATA") from exc
        if m.get("version") is not None:
            result["version"] = str(m["version"])
        if m.get("headRevisionId"):
            result["revision"] = m["headRevisionId"]
        if m.get("modifiedTime"):
            result["modified_time"] = m["modifiedTime"]
        return result

    def get(self, object_id: str) -> dict[str, Any]:
        metadata = self._metadata(object_id)
        if not metadata.get('sha256Checksum') or metadata.get('size') is None:
            # Optional API metadata is not a fabricated credential prerequisite.
            # A real byte read supplies a verified content reference instead.
            _, reference, _ = self._read_content(object_id)
            return reference
        return self._reference(metadata)

    def _read_content(self, object_id: str, expected_ref=None):
        def raw_read(identifier):
            try:
                return self.drive.read(identifier)
            except Exception as exc:
                raise JournalError('DRIVE_CONTENT_READ_FAILED',
                                   _error_diagnostic(exc, 'CONTENT_GET', identifier)) from None
        try:
            return read_content(self._metadata, raw_read, object_id,
                                expected=expected_ref, expected_parent=self.folder_id,
                                require_private=True, record=self._record_read_proof)
        except ContentIdentityError as exc:
            raise IntegrityError(exc.code, exc.context) from exc

    def _record_read_proof(self, proof):
        if proof['metadata_changes'] or proof['cycles'] > 1 or proof['computed_hash']:
            self.read_proofs.append(proof)

    def drain_observations(self) -> list[dict[str, Any]]:
        """The controller appends these observations to its next durable event set."""
        events = [{'type': 'STORAGE_CONTENT_REVALIDATED', 'level': p.get('level') or 'L0', 'proof': p}
                  for p in self.read_proofs]
        events += [{'type': 'STORAGE_WRITE_RECONCILED',
                    'level': 'L1' if p['outcome'] == 'VERIFIED' else 'L4',
                    'observation': p} for p in self.write_observations]
        self.read_proofs = []
        self.write_observations = []
        return events

    def restore_uncertainty(self, observation: Mapping[str, Any]) -> None:
        """Restore an already verified private Run receipt; performs no I/O.

        The caller binds the receipt to its prior run/task/input before calling.
        This never permits a fresh POST, even if a later metadata GET is 404.
        """
        expected = dict(observation.get('expected', {}))
        if (not all(key in expected for key in IDENTITY)
                or expected['parent'] != self.folder_id
                or observation.get('outcome') != 'UNRESOLVED'):
            raise IntegrityError('UNCERTAINTY_RECEIPT_BINDING_INVALID')
        _id(expected['id']); _name(expected['name'])
        self.pending_writes[expected['id']] = copy.deepcopy(dict(observation))

    def read(self, object_id: str, expected_ref: Mapping[str, Any] | None = None) -> bytes:
        return self._read_content(object_id, expected_ref)[0]

    def reconcile_write(self, expected: Mapping[str, Any], *, max_probes=3,
                        first_post: Mapping[str, Any] | None = None,
                        post_attempts_this_call: int = 0) -> dict[str, Any]:
        """Read only the exact reserved ID; never allocate or re-upload here.

        A read probe can contain the existing client's bounded transport retry.
        The receipt reports logical probes separately; it does not pretend the
        transport made only one network request. Across-process callers must
        persist the returned uncertainty receipt in their existing Run evidence.
        """
        if type(max_probes) is not int or not 1 <= max_probes <= 3:
            raise ValueError('WRITE_READBACK_PROBES_MUST_BE_1_TO_3')
        expected = dict(expected)
        prior = self.pending_writes.get(expected['id'], {})
        observation = {'operation': 'DRIVE_CREATE_READBACK', 'expected': expected,
                       'first_post': copy.deepcopy(prior.get('first_post') or first_post),
                       'readbacks': copy.deepcopy(prior.get('readbacks', [])),
                       'reconciliation_round': prior.get('reconciliation_round', 0) + 1,
                       'post_attempts_this_call': post_attempts_this_call,
                       'post_attempts_total': prior.get('post_attempts_total', 0) + post_attempts_this_call,
                       'transport_retries_owned_by_existing_client': True}
        for probe in range(1, max_probes + 1):
            try:
                _, reference, proof = self._read_content(expected['id'], expected)
                observation['readbacks'].append({'round': observation['reconciliation_round'], 'probe': probe, 'outcome': 'MATCH',
                                                'sha256': proof['sha256']})
                observation['outcome'] = 'VERIFIED'
                self.pending_writes.pop(expected['id'], None)
                if ((first_post and first_post.get('outcome') == 'ERROR') or probe > 1):
                    self.write_observations.append(observation)
                return reference
            except IntegrityError as exc:
                if exc.code == 'CONTENT_UNSTABLE_AFTER_BOUNDED_READBACK':
                    observation['readbacks'].append({'round': observation['reconciliation_round'], 'probe': probe, 'outcome': 'UNRESOLVED',
                        'error': {'code': exc.code, 'context': exc.diagnostic}})
                    break
                observation['readbacks'].append({'round': observation['reconciliation_round'], 'probe': probe, 'outcome': 'CONFLICT',
                    'error': {'code': exc.code, 'context': exc.diagnostic}})
                observation['outcome'] = 'CONFLICT'
                self.write_observations.append(observation)
                raise WriteConflict('RESERVED_ID_ALREADY_CONTAINS_OTHER_DATA', observation) from exc
            except JournalError as exc:
                error = _error_diagnostic(exc, 'READBACK', expected['id'])
                observation['readbacks'].append({'round': observation['reconciliation_round'], 'probe': probe, 'outcome': 'UNRESOLVED',
                                                'error': error})
                # The inherited client already retries transport/429/5xx.
                # Additional immediate probes only cover eventual 404 visibility.
                if not isinstance(exc, MissingObject):
                    break
        observation['outcome'] = 'UNRESOLVED'
        self.pending_writes[expected['id']] = copy.deepcopy(observation)
        self.write_observations.append(observation)
        raise UncertainWrite(expected, observation) from None

    def write_once(self, object_id: str, name: str, data: bytes) -> dict[str, Any]:
        if not isinstance(data, bytes):
            raise TypeError('data must be bytes')
        self.validate_scope()
        expected = _ref(object_id, self.folder_id, name, data)
        # A known uncertain operation is a read-only reconciliation. The caller
        # cannot clear its attempt budget by calling write_once again.
        if object_id in self.pending_writes:
            pending = self.pending_writes[object_id]
            _match(expected, pending['expected'])
            return self.reconcile_write(expected, first_post=pending.get('first_post'))
        try:
            present = self.get(object_id)
        except MissingObject:
            present = None
        if present is not None:
            return self.reconcile_write(expected)
        boundary = uuid4().hex
        metadata = canonical({'id': object_id, 'parents': [self.folder_id], 'name': name,
                              'mimeType': 'application/octet-stream'})
        body = (f'--{boundary}\r\nContent-Type: application/json\r\n\r\n'.encode() + metadata
                + f'\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n'.encode()
                + data + f'\r\n--{boundary}--\r\n'.encode())
        first_post = {'phase': 'POST', 'object_id': object_id, 'outcome': 'ACKNOWLEDGED'}
        try:
            # Exactly one upload invocation. Never wrap POST in a retry loop.
            self.drive._send('POST', '/upload/drive/v3/files',
                             {'uploadType': 'multipart', 'fields': FIELDS}, body,
                             'multipart/related; boundary=' + boundary)
        except Exception as exc:
            first_post = {'outcome': 'ERROR', **_error_diagnostic(exc, 'POST', object_id)}
        return self.reconcile_write(expected, first_post=first_post, post_attempts_this_call=1)

    def children(self) -> list[dict[str, Any]]:
        self.validate_scope()
        try:
            rows = self.drive.children(self.folder_id)
        except Exception:
            raise JournalError("DRIVE_CHILDREN_READ_FAILED") from None
        return [self._reference(row) if row.get('sha256Checksum') and row.get('size') is not None
                else self.get(row['id'])
                for row in rows]


def _validate_state(state: Mapping[str, Any]) -> None:
    if not isinstance(state, dict) or any(not isinstance(state.get(k), dict) for k in STATE_MAPS):
        raise StateRegression("STATE_REQUIRES_TASKS_ATTEMPTS_BACKLOG_RECEIPTS_MAPS")
    # Each inline value/shard is JSON-validated by _store_state before its
    # immutable candidate is linked. Do not allocate a second full JSON copy of
    # a 200,000-task state simply to check its outer shape here.
    if any(not isinstance(key, str) for key in state):
        raise StateRegression('STATE_KEYS_MUST_BE_STRINGS')


def _state_bucket(key: str) -> str:
    if not isinstance(key, str):
        raise StateRegression('STATE_MAP_KEYS_MUST_BE_STRINGS')
    return digest(key.encode('utf-8'))[:STATE_BUCKET_HEX_CHARS]


def _packed_json(value: Any) -> bytes:
    return gzip.compress(canonical(value), compresslevel=6, mtime=0)


def _state_json(data: bytes) -> Any:
    if data.startswith(b'\x1f\x8b'):
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(data), mode='rb') as packed:
                decoded = packed.read(STATE_DECODE_LIMIT + 1)
            if len(decoded) > STATE_DECODE_LIMIT:
                raise IntegrityError('STATE_COMPONENT_DECODE_LIMIT')
        except (OSError, EOFError, ValueError) as exc:
            raise IntegrityError('STATE_COMPONENT_COMPRESSION_INVALID') from exc
        return _json(decoded)
    return _json(data)


def _attempts_preserved(old: Any, new: Any) -> None:
    if isinstance(old, dict):
        if not isinstance(new, dict) or not old.keys() <= new.keys():
            raise StateRegression("ATTEMPT_HISTORY_REMOVED")
        for key in old:
            _attempts_preserved(old[key], new[key])
    elif isinstance(old, int) and not isinstance(old, bool):
        if not isinstance(new, int) or isinstance(new, bool) or new < old:
            raise StateRegression("ATTEMPT_COUNTER_DECREASED")
    elif isinstance(old, list):
        if not isinstance(new, list) or new[:len(old)] != old:
            raise StateRegression("ATTEMPT_HISTORY_REWRITTEN")


def _transition(old: dict[str, Any], new: dict[str, Any]) -> None:
    _validate_state(new)
    for key in ("tasks", "backlog", "receipts"):
        if not old[key].keys() <= new[key].keys():
            raise StateRegression("HISTORY_KEY_REMOVED")
    _attempts_preserved(old["attempts"], new["attempts"])
    for key, receipt in old["receipts"].items():
        if receipt != new["receipts"][key]:
            raise StateRegression("ACCEPTED_RECEIPT_REWRITTEN")


class Journal:
    """One controller's view of the immutable checkpoint chain.

    Production callers pass a monotonic Hub ``writer_epoch`` (for example its
    workflow run_number and run_attempt encoded together), with a unique
    ``writer_id`` for that run. Starting another run never resets task keys,
    cumulative attempts, saved errors, or accepted receipts.
    """

    def __init__(self, store: Store, root_id: str, writer_id: str, *, writer_epoch: int = 0):
        if not isinstance(writer_id, str) or not writer_id.strip():
            raise ValueError("writer_id is required")
        if type(writer_epoch) is not int or writer_epoch < 0:
            raise ValueError("writer_epoch must be a nonnegative integer")
        if isinstance(store, ExistingDriveStore) and writer_epoch == 0:
            raise ValueError("Drive requires an explicit positive Hub writer_epoch")
        self.store, self.root_id = store, _id(root_id)
        self.writer_id, self.writer_epoch = writer_id, writer_epoch
        self._begun = False
        self._pending: dict[str, Any] | None = None
        self._state: dict[str, Any] = {}
        self._events: dict[str, dict[str, Any]] = {}
        self._linked: set[str] = set()
        self._sequence = 0
        self._head: dict[str, Any] = {}
        self._next_slot = ""
        self._blob_index: dict[str, list[dict[str, Any]]] | None = None
        self.artifact_issues: list[dict[str, Any]] = []
        self._quarantined_blob_ids: set[str] = set()
        self._state_shard_cache: dict[str, dict[str, dict[str, Any]]] = {}
        self._state_shard_refs: list[dict[str, Any]] = []
        self.state_storage_profile: dict[str, Any] = {}
        self.replay_profile: dict[str, Any] = {}
        self._replay = None

    @classmethod
    def open_or_bootstrap(cls, store: Store, writer_id: str, *, writer_epoch: int = 0,
                          initial_state: dict[str, Any] | None = None,
                          bootstrap_evidence: Mapping[str, Any]) -> "Journal":
        """Discover the unique ROOT.json in the existing private child folder.

        First-time creation must run under the Hub's already configured GitHub
        concurrency group. No new repository secret or variable is needed.
        If callers violate that prerequisite, duplicate roots are detected and
        rejected rather than selecting one and silently losing the other.
        """
        store.validate_scope()
        # PersistentStore has already completed an inventory for this run.
        # Never use a prior invocation's view to select an active head.
        inventory = (store.initial.values() if hasattr(store, 'replaying')
                     and hasattr(store, 'initial') else store.children())
        roots = [row for row in inventory if row["name"] == "ROOT.json"]
        if len(roots) > 1:
            raise IntegrityError("MULTIPLE_ROOTS_REQUIRE_RECONCILIATION")
        root_id = roots[0]["id"] if roots else store.generate_id()
        if not roots:
            cls.bootstrap(store, writer_id, root_id=root_id, initial_state=initial_state,
                          bootstrap_evidence=bootstrap_evidence, writer_epoch=writer_epoch)
        journal = cls(store, root_id, writer_id, writer_epoch=writer_epoch)
        if roots and hasattr(store, 'replaying'):
            store.replaying = True
        try:
            journal.begin()
        finally:
            if hasattr(store, 'replaying'):
                store.replaying = False
        return journal

    @classmethod
    def bootstrap(cls, store: Store, writer_id: str, *, root_id: str,
                  initial_state: dict[str, Any] | None = None,
                  bootstrap_evidence: Mapping[str, Any], writer_epoch: int = 0) -> dict[str, Any]:
        """Create an immutable root at an ID pinned *before* bootstrap.

        The private setup receipt must name the existing concurrency group.
        This records the bootstrap prerequisite; it is not a pretend cloud lock.
        The caller retains and reuses ``root_id`` even if a result is uncertain.
        An existing root is read and returned, never replaced with empty state.
        """
        if not bootstrap_evidence.get("concurrency_group"):
            raise IntegrityError("BOOTSTRAP_REQUIRES_EXISTING_HUB_CONCURRENCY_GROUP")
        state = copy.deepcopy(empty_state() if initial_state is None else initial_state)
        _validate_state(state)
        store.validate_scope()
        journal = cls(store, root_id, writer_id, writer_epoch=writer_epoch)
        try:
            existing = store.get(root_id)
        except MissingObject:
            existing = None
        if existing:
            journal.begin()
            return {"root": existing, "folder_id": store.folder_id, "created": False,
                    "head": copy.deepcopy(journal._head)}
        # A dedicated folder may contain candidates from interrupted bootstrap,
        # but may not silently switch to a second independent root.
        children = store.children()
        if any(row["name"].startswith("CHECKPOINT-") for row in children):
            raise IntegrityError("MISSING_ROOT_WITH_EXISTING_HISTORY")
        if any(row["name"] == "ROOT.json" for row in children):
            raise IntegrityError("ANOTHER_PINNED_ROOT_ALREADY_EXISTS")
        state_ref, _, _, _ = journal._store_state(state)
        root = {"kind": "qa007-r4-root", "schema_version": SCHEMA, "project": PROJECT,
                "folder_id": store.folder_id, "root_id": root_id, "state": state_ref,
                "next_slot": store.generate_id(), "created_at": utc_now(),
                "writer_id": writer_id, "writer_epoch": writer_epoch,
                "bootstrap_evidence": dict(bootstrap_evidence)}
        reference = store.write_once(root_id, "ROOT.json", canonical(root))
        return {"root": reference, "folder_id": store.folder_id, "created": True,
                "head": reference}

    def _read_json(self, reference: Mapping[str, Any]) -> Any:
        return _json(self.store.read(reference["id"], reference))

    def _store_state(self, state: Mapping[str, Any]):
        """Content-addressed state shards, with only changed buckets written.

        One manifest is referenced by the checkpoint, so there is still one
        authoritative state. The checkpoint/root schema and old inline state
        files remain readable. A verified shard reference may be reused within
        this writer session; a new session actually reads every current shard.
        """
        inline, maps, next_cache, shard_refs = {}, {}, {}, []
        reused, materialized, changed_bytes = 0, 0, 0
        for name, value in state.items():
            is_map = isinstance(value, dict)
            factor = 4 if hasattr(self.store,'prepared') else 1
            large = is_map and len(value) >= STATE_SHARD_THRESHOLD_ITEMS*factor
            if is_map and not large:
                large = len(canonical(value)) >= STATE_SHARD_THRESHOLD_BYTES*factor
            if not large:
                inline[name] = value
                continue
            previous = self._state.get(name)
            cached = self._state_shard_cache.get(name, {})
            dirty = set()
            can_reuse = isinstance(previous, dict) and bool(cached)
            if can_reuse:
                for key, item in value.items():
                    if key not in previous or item != previous[key]:
                        dirty.add(_state_bucket(key))
                for key in previous:
                    if key not in value:
                        dirty.add(_state_bucket(key))
            counts, to_build = {}, {}
            for key, item in value.items():
                bucket = _state_bucket(key)
                counts[bucket] = counts.get(bucket, 0) + 1
                if not can_reuse or bucket in dirty or bucket not in cached:
                    to_build.setdefault(bucket, {})[key] = item
            bucket_index = {}
            for bucket, count in sorted(counts.items()):
                if bucket not in to_build:
                    prior = cached[bucket]
                    if prior['count'] != count:
                        raise IntegrityError('STATE_SHARD_CACHE_COUNT_CONFLICT')
                    entry = copy.deepcopy(prior)
                    reused += 1
                else:
                    payload = _packed_json({'kind': STATE_SHARD_KIND,
                        'layout_version': STATE_LAYOUT_VERSION, 'map': name,
                        'bucket': bucket, 'entries': to_build[bucket]})
                    reference = self._blob(payload, 'state-shard')
                    entry = {'count': count, 'ref': reference}
                    materialized += 1
                    changed_bytes += len(payload)
                bucket_index[bucket] = entry
                shard_refs.append(entry['ref'])
            maps[name] = {'count': len(value), 'buckets': bucket_index}
            next_cache[name] = bucket_index
        if not maps:
            payload = (_packed_json(dict(state)) if getattr(self.store,'writer',None)
                       else canonical(dict(state)))
            reference = self._blob(payload, 'state')
            return reference, {}, [], {'format': 'inline', 'shards': 0,
                'reused_shards': 0, 'materialized_shards': 0,
                'changed_payload_bytes': len(payload)}
        manifest = {'kind': STATE_LAYOUT_KIND, 'layout_version': STATE_LAYOUT_VERSION,
                    'encoding': 'gzip-canonical-json', 'bucket_algorithm': 'sha256-key-prefix',
                    'bucket_hex_chars': STATE_BUCKET_HEX_CHARS, 'inline': inline, 'maps': maps}
        payload = _packed_json(manifest)
        reference = self._blob(payload, 'state-manifest')
        return reference, next_cache, shard_refs, {
            'format': 'sharded', 'maps': len(maps), 'shards': len(shard_refs),
            'reused_shards': reused, 'materialized_shards': materialized,
            'changed_payload_bytes': changed_bytes + len(payload),
            'manifest_bytes': len(payload)}

    def _load_state(self, reference: Mapping[str, Any]) -> dict[str, Any]:
        """Read a current critical state snapshot; missing shards are L4 errors.

        These references are never treated as optional business artifacts.
        Historical snapshots are validated when loaded, while current state
        components are always read and hash-checked during begin().
        """
        document = _state_json(self.store.read(reference['id'], reference))
        if not isinstance(document, dict):
            raise IntegrityError('STATE_DOCUMENT_INVALID')
        if document.get('kind') != STATE_LAYOUT_KIND:
            _validate_state(document)
            self._state_shard_cache, self._state_shard_refs = {}, []
            self.state_storage_profile = {'format': 'inline', 'shards': 0}
            return document
        if (document.get('layout_version') != STATE_LAYOUT_VERSION
                or document.get('encoding') != 'gzip-canonical-json'
                or document.get('bucket_algorithm') != 'sha256-key-prefix'
                or document.get('bucket_hex_chars') != STATE_BUCKET_HEX_CHARS
                or not isinstance(document.get('inline'), dict)
                or not isinstance(document.get('maps'), dict)):
            raise IntegrityError('STATE_MANIFEST_INVALID')
        result = dict(document['inline'])
        cache, references, seen_ids = {}, [], set()
        for name, layout in document['maps'].items():
            if name in result or not isinstance(layout, dict) or not isinstance(layout.get('buckets'), dict):
                raise IntegrityError('STATE_MAP_LAYOUT_INVALID')
            count = layout.get('count')
            if type(count) is not int or count < 0:
                raise IntegrityError('STATE_MAP_COUNT_INVALID')
            values, buckets = {}, {}
            for bucket, entry in layout['buckets'].items():
                if (not re.fullmatch(r'[0-9a-f]{2}', bucket)
                        or not isinstance(entry, dict) or type(entry.get('count')) is not int
                        or entry['count'] <= 0 or not isinstance(entry.get('ref'), dict)):
                    raise IntegrityError('STATE_BUCKET_LAYOUT_INVALID')
                ref = entry['ref']
                if (not all(key in ref for key in IDENTITY)
                        or ref['parent'] != self.store.folder_id
                        or not ref['name'].startswith('BLOB--state-shard--')
                        or ref['id'] in seen_ids):
                    raise IntegrityError('STATE_SHARD_BINDING_INVALID')
                try:
                    shard = _state_json(self.store.read(ref['id'], ref))
                except JournalError as exc:
                    raise IntegrityError('CRITICAL_STATE_SHARD_UNAVAILABLE_OR_CHANGED',
                        {'map': name, 'bucket': bucket, 'expected': copy.deepcopy(ref),
                         'cause': _error_diagnostic(exc, 'STATE_SHARD_READ', ref['id'])}) from exc
                if (not isinstance(shard, dict) or shard.get('kind') != STATE_SHARD_KIND
                        or shard.get('layout_version') != STATE_LAYOUT_VERSION
                        or shard.get('map') != name or shard.get('bucket') != bucket
                        or not isinstance(shard.get('entries'), dict)
                        or len(shard['entries']) != entry['count']):
                    raise IntegrityError('STATE_SHARD_DOCUMENT_INVALID')
                if any(_state_bucket(key) != bucket or key in values for key in shard['entries']):
                    raise IntegrityError('STATE_SHARD_KEY_BINDING_INVALID')
                values.update(shard['entries'])
                buckets[bucket] = copy.deepcopy(entry)
                references.append(copy.deepcopy(ref)); seen_ids.add(ref['id'])
            if len(values) != count:
                raise IntegrityError('STATE_MAP_COUNT_MISMATCH')
            result[name] = values
            cache[name] = buckets
        _validate_state(result)
        self._state_shard_cache, self._state_shard_refs = cache, references
        self.state_storage_profile = {'format': 'sharded', 'maps': len(cache),
                                      'shards': len(references), 'readback_verified': True}
        return result

    def _blob(self, data: bytes, kind: str) -> dict[str, Any]:
        if not KIND_PATTERN.fullmatch(kind):
            raise ValueError("invalid blob kind")
        name = "BLOB--" + kind + "--" + digest(data) + ".bin"
        if self._blob_index is None:
            self._blob_index = {}
            for row in self.store.children():
                self._blob_index.setdefault(row["name"], []).append(row)
        matches = [row for row in self._blob_index.get(name, [])
                   if row['id'] not in self._quarantined_blob_ids]
        for candidate in sorted(matches, key=lambda row: row["id"]):
            if candidate["sha256"] != digest(data) or self.store.read(candidate["id"], candidate) != data:
                raise IntegrityError("CONTENT_ADDRESS_COLLISION")
        if matches:
            return self.store.get(min(matches, key=lambda row: row["id"])["id"])
        try:
            reference = self.store.write_once(self.store.generate_id(), name, data)
        except UncertainWrite as exc:
            # Fence this controller until the exact reserved object is resolved.
            self._pending = dict(exc.expected, uncertainty=exc.diagnostics)
            raise
        self._blob_index.setdefault(name, []).append(reference)
        return reference

    def put_blob(self, data: bytes, *, kind: str = "candidate") -> dict[str, Any]:
        """Save and independently read back a candidate, without admitting it."""
        if not self._begun:
            raise JournalError("BEGIN_REQUIRED")
        if self._pending:
            raise UncertainWrite(self._pending, self._pending.get('uncertainty'))
        return self._blob(data, kind)

    content_addressed = put_blob

    def begin(self, *, use_anchors: bool = True) -> dict[str, Any]:
        """Verify ROOT, checkpoint links and state without writing any objects.

        Setting use_anchors=False forces a direct read of every checkpoint and
        event. By default, immutable acceleration packs can supply canonical
        bytes for a verified prefix. The current private inventory and actual
        checkpoint slots remain the authority.
        """
        from .journal_replay import Replay
        self._begun = False
        self._replay = None
        if self._pending:
            self.reconcile_pending()
        self.store.validate_scope()
        rows = self.store.children()
        roots = [row for row in rows if row["name"] == "ROOT.json"]
        if len(roots) != 1 or roots[0]["id"] != self.root_id:
            raise IntegrityError("ROOT_SINGLETON_BINDING_INVALID")
        self._blob_index = {}
        for row in rows:
            self._blob_index.setdefault(row["name"], []).append(row)
        root_ref = self.store.get(self.root_id)
        root = self._read_json(root_ref)
        if not (root.get("kind") == "qa007-r4-root" and root.get("schema_version") == SCHEMA
                and root.get("root_id") == self.root_id and root.get("project") == PROJECT
                and root.get("folder_id") == self.store.folder_id and root_ref["name"] == "ROOT.json"):
            raise IntegrityError("ROOT_BINDING_INVALID")
        replay = Replay(self.store, root_ref, rows, use_anchors)
        self.replay_profile = replay.stats
        linked, events = {self.root_id, root["state"]["id"]}, {}
        artifact_faults, checked_artifacts = {}, {}
        head, current = root_ref, root
        sequence, seen_slots = 0, set()
        while True:
            slot = _id(current["next_slot"])
            if slot in seen_slots or slot in linked:
                raise IntegrityError("CHECKPOINT_SLOT_CYCLE")
            seen_slots.add(slot)
            try:
                next_ref = self.store.get(slot)
            except MissingObject:
                break
            checkpoint, event_list = replay.at(sequence+1, next_ref)
            if not (checkpoint.get("kind") == "qa007-r4-checkpoint"
                    and checkpoint.get("schema_version") == SCHEMA
                    and checkpoint.get("root_id") == self.root_id
                    and checkpoint.get("sequence") == sequence + 1
                    and next_ref["name"] == f"CHECKPOINT-{sequence + 1:09d}.json"):
                raise IntegrityError("CHECKPOINT_CHAIN_INVALID")
            _match(head, checkpoint["previous"])
            old_epoch = current["writer_epoch"]
            new_epoch = checkpoint["writer_epoch"]
            if (type(new_epoch) is not int or new_epoch < old_epoch
                    or (new_epoch == old_epoch and checkpoint["writer_id"] != current["writer_id"])):
                raise IntegrityError("CHECKPOINT_WRITER_FENCE_INVALID")
            if not isinstance(event_list, list):
                raise IntegrityError("EVENTS_MUST_BE_LIST")
            for event in event_list:
                event_id = event.get("event_id")
                if not event_id or (event_id in events and events[event_id] != event):
                    raise IntegrityError("EVENT_ID_REUSED_WITH_OTHER_CONTENT")
                events[event_id] = event
            for receipt in checkpoint["receipts"]:
                previous_receipt = checked_artifacts.get(receipt["id"])
                if previous_receipt is not None:
                    _match(previous_receipt, receipt)
                else:
                    checked_artifacts[receipt["id"]] = receipt
                    try:
                        present = self.store.get(receipt["id"])
                        _match(present, receipt)
                        # A list response may omit headRevisionId. Missing
                        # optional counters alone must not force thousands of
                        # redundant downloads of SHA-identical objects.
                        if any(k in present and k in receipt and present[k] != receipt[k]
                               for k in OBSERVATION_KEYS):
                            self.store.read(receipt["id"], receipt)
                    except Exception as exc:
                        artifact_faults[receipt["id"]] = {
                            'code': 'COMMITTED_BUSINESS_ARTIFACT_UNAVAILABLE_OR_CHANGED',
                            'level': 'L2', 'expected': copy.deepcopy(receipt),
                            'diagnostic': _error_diagnostic(exc, 'ARTIFACT_RECHECK', receipt['id']),
                            'observed_at': utc_now(), 'accepted_now': False}
                linked.add(receipt["id"])
            _match(self.store.get(checkpoint["state"]["id"]), checkpoint["state"])
            linked.update((next_ref["id"], checkpoint["state"]["id"], checkpoint["events"]["id"]))
            head, current, sequence = next_ref, checkpoint, sequence + 1
        replay.finish(sequence, slot)
        if (self.writer_epoch < current["writer_epoch"]
                or (self.writer_epoch == current["writer_epoch"]
                    and self.writer_id != current["writer_id"])):
            raise StaleWriter("NEWER_OR_DIFFERENT_HUB_WRITER_OWNS_HEAD")
        state = self._load_state(current["state"])
        linked.update(ref['id'] for ref in self._state_shard_refs)
        self._head, self._next_slot, self._sequence = head, slot, sequence
        self._state, self._events, self._linked = state, events, linked
        self.artifact_issues = list(artifact_faults.values())
        self._quarantined_blob_ids = set(artifact_faults)
        self._replay = replay
        self._begun = True
        return copy.deepcopy(state)

    def load_state(self) -> dict[str, Any]:
        """Return the captured state. Does not silently rebase a live writer."""
        if not self._begun:
            return self.begin()
        return copy.deepcopy(self._state)

    @property
    def head(self) -> dict[str, Any]:
        if not self._begun:
            raise JournalError("BEGIN_REQUIRED")
        return copy.deepcopy(self._head)

    @property
    def sequence(self) -> int:
        return self._sequence

    def events(self) -> list[dict[str, Any]]:
        """The sole admitted event stream for total/lane/acceptance/error views."""
        if not self._begun:
            raise JournalError("BEGIN_REQUIRED")
        return copy.deepcopy(list(self._events.values()))

    def commit(self, state: dict[str, Any], events: list[dict[str, Any]], *,
               receipts: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        if not self._begun:
            raise JournalError("BEGIN_REQUIRED")
        if self._pending:
            raise UncertainWrite(self._pending, self._pending.get('uncertainty'))
        _transition(self._state, state)
        if not isinstance(events, list):
            raise TypeError("events must be a list")
        normalized, prospective = [], dict(self._events)
        for incoming in events:
            if not isinstance(incoming, dict):
                raise TypeError("events must contain dictionaries")
            event = copy.deepcopy(incoming)
            event.setdefault("event_id", digest(canonical(event)))
            event_id = event["event_id"]
            if not isinstance(event_id, str) or not event_id:
                raise IntegrityError("EVENT_ID_REQUIRED")
            if event_id in prospective:
                if prospective[event_id] != event:
                    raise IntegrityError("EVENT_ID_REUSED_WITH_OTHER_CONTENT")
                continue
            prospective[event_id] = event
            normalized.append(event)
        try:
            self.store.get(self._next_slot)
        except MissingObject:
            pass
        else:
            raise StaleWriter("SUCCESSOR_SLOT_ALREADY_COMMITTED")
        # Preflight is diagnostic only. Atomic write_once at the reserved slot
        # remains the actual arbiter if another writer commits after this read.
        observed_head = self.store.get(self._head['id'])
        _match(observed_head, self._head)
        if any(observed_head.get(k) != self._head.get(k) for k in OBSERVATION_KEYS):
            self.store.read(self._head['id'], self._head)
        # The state registry is an append-only accepted-ref index. Include new
        # file entries automatically, so adding a lineage receipt to the index
        # cannot accidentally leave its bytes outside the committed graph.
        indexed = [value for key, value in state["receipts"].items()
                   if key not in self._state["receipts"] and isinstance(value, dict)
                   and all(field in value for field in IDENTITY)
                   and value["parent"] == self.store.folder_id]
        checked, seen_receipts = [], {}
        for receipt in list(receipts or []) + indexed:
            if receipt["id"] in seen_receipts:
                _match(receipt, seen_receipts[receipt["id"]])
                continue
            self.store.read(receipt["id"], receipt)
            checked.append(copy.deepcopy(receipt))
            seen_receipts[receipt["id"]] = receipt
        if self._replay is not None and self._replay.sealed:
            self._replay.publish()
        state_ref, shard_cache, shard_refs, storage_profile = self._store_state(state)
        event_ref = self._blob(canonical(normalized), "events")
        checkpoint = {"kind": "qa007-r4-checkpoint", "schema_version": SCHEMA,
                      "root_id": self.root_id, "sequence": self._sequence + 1,
                      "previous": self._head, "state": state_ref, "events": event_ref,
                      "receipts": checked, "next_slot": self.store.generate_id(),
                      "writer_id": self.writer_id, "writer_epoch": self.writer_epoch,
                      "created_at": utc_now()}
        name = f"CHECKPOINT-{self._sequence + 1:09d}.json"
        try:
            committed = self.store.write_once(self._next_slot, name, canonical(checkpoint))
        except WriteConflict as exc:
            raise StaleWriter("SUCCESSOR_SLOT_WON_BY_ANOTHER_COMMIT") from exc
        except UncertainWrite as exc:
            self._pending = dict(exc.expected, uncertainty=exc.diagnostics)
            raise
        self._head, self._next_slot = committed, checkpoint["next_slot"]
        self._sequence += 1
        self._state, self._events = copy.deepcopy(state), prospective
        self._state_shard_cache, self._state_shard_refs = shard_cache, shard_refs
        self.state_storage_profile = storage_profile
        self._linked.update(ref['id'] for ref in shard_refs)
        self._linked.update((committed["id"], state_ref["id"], event_ref["id"]))
        self._linked.update(row["id"] for row in checked)
        return copy.deepcopy(committed)

    def reconcile_pending(self) -> dict[str, Any] | None:
        """Read the exact uncertain slot. Absence never silently resets it."""
        if self._pending is None:
            return None
        expected = self._pending
        try:
            self.store.read(expected["id"], expected)
        except MissingObject:
            raise UncertainWrite(expected, expected.get('uncertainty')) from None
        except IntegrityError as exc:
            raise StaleWriter("UNCERTAIN_SLOT_CONTAINS_A_DIFFERENT_COMMIT") from exc
        self._pending = None
        self._begun = False
        return self.store.get(expected["id"])

    def reconcile(self) -> dict[str, Any]:
        """Find unlinked evidence without adopting it or resetting operations.

        Controllers record events with a stable operation_id and phase INTENT,
        WRITE_UNCERTAIN, VERIFIED, COMMITTED, FAILED, or RECONCILED. A FAILED
        event resolves an intent only with outcome_known=true. A candidate can
        be reused only after matching its task/input revision and revalidation.
        """
        if not self._begun:
            self.begin()
        unlinked, unlinked_events, unexpected = [], [], []
        for row in self.store.children():
            if row["id"] in self._linked or row['name'].startswith(('PREPARE--','DIAGNOSTIC--','BLOB--journal-anchor--')):
                continue
            if row["name"].startswith("BLOB--events--"):
                try:
                    observed_events = self._read_json(row)
                    unlinked_events.append({"ref": row, "events": observed_events, "admitted": False})
                except Exception as exc:
                    unlinked_events.append({"ref": row, "events": None, "admitted": False,
                        "level": "L2", "error": _error_diagnostic(exc, 'ORPHAN_EVENT_READ', row['id'])})
            elif row["name"].startswith("BLOB--"):
                unlinked.append(row)
            else:
                unexpected.append(row)
        operations: dict[str, dict[str, Any]] = {}
        for event in self._events.values():
            if event.get("operation_id") and event.get("phase"):
                operations[event["operation_id"]] = event
        unresolved = []
        for event in operations.values():
            phase = str(event["phase"]).upper()
            # VERIFIED still needs its formal task/ledger commit. Recovery may
            # reuse that saved, verified result instead of fetching it again.
            resolved = phase in {"COMMITTED", "RECONCILED"}
            resolved = resolved or (phase == "FAILED" and event.get("outcome_known") is True)
            if not resolved:
                unresolved.append(copy.deepcopy(event))
        return {"head": self.head, "unlinked_blobs": unlinked,
                "unlinked_events": unlinked_events, "unexpected_objects": unexpected,
                "unresolved_intents": unresolved, "pending_write": copy.deepcopy(self._pending),
                "artifact_issues": copy.deepcopy(self.artifact_issues),
                "requires_reconciliation": bool(unlinked_events or unexpected or unresolved or self._pending or self.artifact_issues)}
