"""Content-based readback; Drive counters are observations, not data versions.

This checks the actual stored bytes and the registered object binding. It does
not certify market values. A caller may isolate a data object on failure while
retaining stricter handling for its master ledger and commit fence.
"""
from __future__ import annotations

import hashlib
import re
from typing import Any, Callable, Mapping


CONTENT_KEYS = ('id', 'parent', 'name', 'size', 'sha256')
OBSERVATION_KEYS = ('version', 'revision', 'modified_time')
SHA256 = re.compile(r'[0-9a-f]{64}\Z')


class ContentIdentityError(RuntimeError):
    def __init__(self, code: str, context: Mapping[str, Any] | None = None):
        self.code = code
        self.context = dict(context or {})
        super().__init__(code)


def normalize_metadata(m: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize an existing Drive file or a previously verified reference.

    Missing provider version/revision/hash fields remain absent. Never invent
    provider metadata. read_content can fill a new content reference from bytes.
    """
    result = {k: m[k] for k in CONTENT_KEYS + OBSERVATION_KEYS if k in m}
    if 'parents' in m:
        parents = m.get('parents')
        if not isinstance(parents, list) or len(parents) != 1:
            raise ContentIdentityError('OBJECT_PARENT_AMBIGUOUS')
        result['parent'] = parents[0]
    for source, target in (('sha256Checksum', 'sha256'),
                           ('headRevisionId', 'revision'),
                           ('modifiedTime', 'modified_time')):
        if m.get(source) is not None:
            result[target] = m[source]
    if 'size' in result:
        try:
            result['size'] = int(result['size'])
        except (ValueError, TypeError):
            raise ContentIdentityError('OBJECT_SIZE_INVALID') from None
        if result['size'] < 0:
            raise ContentIdentityError('OBJECT_SIZE_INVALID')
    if result.get('version') is not None:
        result['version'] = str(result['version'])
    if result.get('sha256') is not None and not SHA256.fullmatch(str(result['sha256'])):
        raise ContentIdentityError('OBJECT_HASH_INVALID')
    return result


def _scope(m: Mapping[str, Any], ref: Mapping[str, Any], object_id: str,
           expected: Mapping[str, Any], expected_parent: str | None,
           require_private: bool) -> None:
    if ref.get('id') != object_id or not ref.get('name') or not ref.get('parent'):
        raise ContentIdentityError('OBJECT_BINDING_INVALID', {'object_id': object_id})
    if m.get('trashed') is True:
        raise ContentIdentityError('OBJECT_TRASHED', {'object_id': object_id})
    if require_private and not (m.get('ownedByMe') is True and
                                m.get('shared') is False and m.get('trashed') is False):
        raise ContentIdentityError('OBJECT_PRIVATE_SCOPE_CHANGED', {'object_id': object_id})
    for key in ('id', 'parent', 'name'):
        if expected.get(key) is not None and ref.get(key) != expected[key]:
            raise ContentIdentityError('OBJECT_BINDING_CHANGED',
                                       {'object_id': object_id, 'field': key,
                                        'before': expected[key], 'after': ref.get(key)})
    if expected_parent is not None and ref['parent'] != expected_parent:
        raise ContentIdentityError('OBJECT_PARENT_CHANGED', {'object_id': object_id})


def read_content(get_metadata: Callable[[str], Mapping[str, Any]],
                 read_bytes: Callable[[str], bytes], object_id: str, *,
                 expected: Mapping[str, Any] | None = None,
                 expected_parent: str | None = None, max_attempts: int = 3,
                 record: Callable[[dict[str, Any]], None] | None = None,
                 require_private: bool = False) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    """Read actual bytes against one content identity, in at most three cycles.

    A changed version, revision ID or modification time alone is not a veto.
    If no expected or provider hash exists, two equal reads are required and
    the returned reference records the computed hash. This supports missing
    optional API fields without pretending they were provided by Google.

    Transport retries belong to the supplied client, never this helper. Bounded
    cycles are for metadata/content visibility races only. A known expected
    content mismatch or changed path is immediately isolated by the caller.
    """
    if type(max_attempts) is not int or not 1 <= max_attempts <= 3:
        raise ValueError('READBACK_ATTEMPTS_MUST_BE_1_TO_3')
    exp = normalize_metadata(expected or {})
    anchor = dict(exp)
    observations = []
    last_problem = None
    for cycle in range(1, max_attempts + 1):
        raw_before = get_metadata(object_id)
        before = normalize_metadata(raw_before)
        _scope(raw_before, before, object_id, anchor, expected_parent, require_private)
        for key in ('id', 'parent', 'name'):
            anchor.setdefault(key, before[key])
        data = read_bytes(object_id)
        if not isinstance(data, bytes):
            raise ContentIdentityError('CONTENT_NOT_BYTES', {'object_id': object_id})
        actual = hashlib.sha256(data).hexdigest()
        observed = {'id': object_id, 'parent': before['parent'], 'name': before['name'],
                    'size': len(data), 'sha256': actual}
        if exp.get('sha256') is not None and actual != exp['sha256']:
            raise ContentIdentityError('CONTENT_CHANGED',
                {'object_id': object_id, 'expected_sha256': exp['sha256'],
                 'actual_sha256': actual, 'phase': 'CONTENT_READ', 'cycle': cycle})
        if exp.get('size') is not None and len(data) != exp['size']:
            raise ContentIdentityError('CONTENT_SIZE_CHANGED',
                                       {'object_id': object_id, 'cycle': cycle})
        raw_after = get_metadata(object_id)
        after = normalize_metadata(raw_after)
        _scope(raw_after, after, object_id, anchor, expected_parent, require_private)
        observations.append({'before': before, 'after': after,
                             'actual_sha256': actual, 'actual_size': len(data)})
        inconsistent = [key for ref in (before, after) for key in ('size', 'sha256')
                        if ref.get(key) is not None and ref[key] != observed[key]]
        if inconsistent:
            # Preserve the original expected content. A later cycle may resolve
            # a stale metadata cache but may not replace the caller's binding.
            last_problem = {'object_id': object_id, 'cycle': cycle,
                            'observations': observations}
            continue
        if not exp.get('sha256') and not before.get('sha256') and not after.get('sha256'):
            again = read_bytes(object_id)
            if not isinstance(again, bytes) or again != data:
                last_problem = {'object_id': object_id, 'cycle': cycle,
                                'observations': observations,
                                'phase': 'SECOND_CONTENT_READ'}
                continue
            final_raw = get_metadata(object_id)
            final = normalize_metadata(final_raw)
            _scope(final_raw, final, object_id, anchor, expected_parent, require_private)
            if (final.get('sha256') not in (None, actual) or
                    final.get('size') not in (None, len(data))):
                last_problem = {'object_id': object_id, 'cycle': cycle,
                                'observations': observations,
                                'phase': 'FINAL_METADATA_READ'}
                continue
            after = final
        result = {**after, **observed}
        changes = {}
        for key in OBSERVATION_KEYS:
            original = exp.get(key, before.get(key))
            if original != after.get(key):
                changes[key] = {'before': original, 'after': after.get(key)}
        proof = {'kind': 'CONTENT_READBACK', 'object_id': object_id,
                 'sha256': actual, 'size': len(data), 'cycles': cycle,
                 'metadata_changes': changes,
                 'level': 'L1' if cycle > 1 else ('L0' if changes else None),
                 'content_matches_expected': exp.get('sha256') == actual,
                 'computed_hash': not bool(before.get('sha256') or after.get('sha256')),
                 'observations': observations}
        if record is not None:
            record(proof)
        return data, result, proof
    raise ContentIdentityError('CONTENT_UNSTABLE_AFTER_BOUNDED_READBACK', last_problem)
