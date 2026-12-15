"""Read-only evidence collection. CLEAR is an observation, never POST authority."""
import hashlib
import re

import transfer
from drive import DriveError, FOLDER, _escape
from journal import encode, sha


class _Blocked(Exception):
    """Private control flow. Only static reason codes may be passed here."""


def _check(condition, reason):
    if not condition:
        raise _Blocked(reason)


def _private(item):
    return (item.get('ownedByMe') is True and item.get('shared') is False
            and item.get('trashed') is False)


def probe_visible(d, probe):
    """Read the original probe pair and app-private marker, never recreate them."""
    try:
        digest = sha(encode(dict(type='marker-probe', origin=probe['run'], fixture=True)))
        if digest != probe['hash'] or probe['id'] == probe['target_id']:
            return False
        src, dst = d.get(probe['id']), d.get(probe['target_id'])
        return (src['id'] == probe['id'] and dst['id'] == probe['target_id']
                and _private(src) and _private(dst)
                and src['parents'] == dst['parents'] and len(src['parents']) == 1
                and dst['appProperties']['r3op'] == digest
                and all(sha(d.read(item['id'])) == digest for item in (src, dst)))
    except (DriveError, OSError, KeyError, TypeError, ValueError):
        return False


def _call(out, phase, fn, *args):
    # The existing transport returns decoded successes, not their HTTP status.
    # Distinguish local conditions from actual HTTP failures.
    event = dict(phase=phase, http=None, reason=None)
    out['observations'].append(event)
    out['phase'] = phase
    try:
        value = fn(*args)
    except DriveError as exc:
        local = exc.reason in ('incompleteSearch', 'paginationLoop', 'cooldown',
                               'missingOAuth', 'invalidOAuth')
        event.update(http=None if local else exc.code or None, reason=exc.reason,
                     limited=exc.limited, hard=exc.hard, transient=exc.transient)
        raise
    event['http'] = getattr(getattr(fn,'__self__',None), 'last_status', None)
    event['ok'] = True
    return value


def _pages(d, out, phase, query):
    """Restart only a rejected cursor, once. Bound loops even for distinct tokens."""
    for restart in range(2):
        found, seen, token = [], set(), None
        for _ in range(64):
            try:
                items, next_token = _call(out, phase, d.page, query, token)
            except DriveError as exc:
                if (not restart and token and exc.code == 400
                        and exc.reason in ('badRequest', 'invalid', 'invalidPageToken', 'httpError')):
                    out['observations'][-1]['restart'] = True
                    break
                raise
            _check(isinstance(items, list), 'invalid_page')
            out['observations'][-1]['ids'] = [f['id'] for f in items]
            found.extend(items)
            if next_token is None:
                return found
            _check(isinstance(next_token, str) and next_token and next_token not in seen,
                   'invalid_cursor')
            seen.add(next_token)
            token = next_token
        else:
            raise _Blocked('page_budget')
    raise _Blocked('invalid_cursor')


def _name_query(parent, name):
    return f"'{_escape(parent)}' in parents and trashed = false and name = '{_escape(name)}'"


def _ancestry(d, out, side, root, segments):
    node = _call(out, side + '_root', d.get, root)
    _check(node['id'] == root, 'root_mismatch')
    chain = out['ancestry'][side]
    for segment in [None, *segments]:
        if segment is not None:
            parent = node['id']
            hits = _pages(d, out, side + '_folder', _name_query(parent, segment))
            _check(len(hits) == 1, 'missing_or_ambiguous_folder')
            node = hits[0]
            _check(node['parents'] == [parent] and node['name'] == segment, 'wrong_folder')
        chain.append(node)
        caps = node.get('capabilities') or {}
        _check(node['mimeType'] == FOLDER and _private(node)
               and caps.get('canListChildren') is True, 'folder_access')
        if side == 'target':
            _check(caps.get('canAddChildren') is True, 'folder_not_writable')
    return node['id']


def _fingerprint(d, out, row, item, side):
    """Check both frozen digests. Read small original bytes only for absent metadata."""
    source = side.startswith('source')
    reason = 'SOURCE_CHANGED' if source else 'target_fingerprint'
    _check(_private(item), 'object_access')
    _check(item['name'] == row['name'] and item['mimeType'] == row['mimeType']
           and item['size'] == row['size'] and item['version'] and item['modifiedTime'], reason)
    if source:
        _check(all(item[key] == row[key] for key in transfer.IDENTITY), reason)
        _check(item['capabilities'].get('canCopy') is True, 'source_not_copyable')
    else:
        _check(item['parents'] == [out['parent']], 'wrong_target_parent')
        _check((item.get('appProperties') or {}).get('r3op') == out['op'], 'marker_conflict')
    _check(all(not item.get(k) or item[k] == row[k] for k in transfer.HASHES), reason)
    if all(item.get(k) for k in transfer.HASHES):
        return 'SHA256_SIZE'
    body = _call(out, side + '_bytes', d.read, item['id'])
    _check(len(body) == int(row['size']) and sha(body) == row['sha256Checksum']
           and hashlib.md5(body).hexdigest() == row['md5Checksum'], reason)
    after = _call(out, side + '_stable', d.get, item['id'])
    _check(transfer.same_source(item, after) and _private(after)
           and all(not after.get(k) or after[k] == row[k] for k in transfer.HASHES), reason)
    if source:
        out[side + '_stream_sha256'] = sha(body)
        out[side + '_stream_md5'] = hashlib.md5(body).hexdigest()
    if not source:
        _check((after.get('appProperties') or {}).get('r3op') == out['op'], 'marker_conflict')
    return 'STREAM_SHA256_SIZE'


def _inspect(d, row, src_root, dst_root, old, reserved_id, known_id, out):
    parts = row['path'].split('/')
    _check(src_root != dst_root and len(parts) >= 3 and parts[-1] == row['name']
           and all(p and p not in ('.', '..') for p in parts), 'unsafe_path')
    _check(re.fullmatch('[a-f0-9]{64}', row['sha256Checksum'])
           and re.fullmatch('[a-f0-9]{32}', row['md5Checksum']), 'missing_frozen_hash')
    legacy = old['state'] == 'COPY_RESULT_UNKNOWN'
    _check(old['id'] == row['id'] and old['path'] == row['path']
           and ((legacy and old['attempts'] == 1)
                or (old['state'] == 'HOLD' and old['attempts'] == 0)), 'invalid_predecessor')
    _check(not legacy or not reserved_id, 'legacy_reservation')
    _check(not known_id or not old.get('target_id') or old['target_id'] == known_id,
           'conflicting_known_id')
    known_id = known_id or old.get('target_id')
    candidates = out['candidates']
    # An ID from an intent can already have committed, even if all lists are stale.
    for key in dict.fromkeys([reserved_id, known_id]):
        if not key:
            continue
        _check(key != row['id'], 'source_as_target')
        try:
            direct = _call(out, 'direct_get', d.get, key)
        except DriveError as exc:
            out['observations'][-1]['id'] = key
            if exc.code != 404:
                raise
            continue
        _check(direct['id'] == key, 'wrong_direct_id')
        candidates[key] = direct

    before = out['source'] = _call(out, 'source_before', d.get, row['id'])
    out['source_version'] = before.get('version')
    _fingerprint(d, out, row, before, 'source_before')
    src = _ancestry(d, out, 'source', src_root, parts[:-1])
    _check(before['parents'] == [src], 'wrong_source_parent')
    parent = out['parent'] = _ancestry(d, out, 'target', dst_root, parts[:-1])
    _check(not {a['id'] for a in out['ancestry']['source']}.intersection(
        a['id'] for a in out['ancestry']['target']), 'overlapping_roots')
    op = out['op'] = transfer._op(row, parent)
    if legacy or old.get('parent') or old.get('op'):
        _check(old.get('parent') == parent and old.get('op') == op, 'predecessor_op')

    marker = f"appProperties has {{ key='r3op' and value='{op}' }}"
    queries = [('global_op', marker), ('parent_name', _name_query(parent, row['name'])),
               ('parent_op', f"'{_escape(parent)}' in parents and trashed = false and {marker}")]
    listed = []
    for phase, query in queries:
        listed.extend(_pages(d, out, phase, query))
    direct_ids = set(candidates)
    for item in listed:
        candidates.setdefault(item['id'], item)
    _check(len(candidates) <= 1, 'candidate_conflict')
    _check(not known_id or known_id in candidates, 'known_target_unconfirmed')
    if candidates:
        key, item = next(iter(candidates.items()))
        _check(key and key != row['id'], 'source_as_target')
        if key not in direct_ids:
            item = candidates[key] = _call(out, 'candidate_get', d.get, key)
        _check(item['id'] == key, 'wrong_direct_id')
        # Search index lag can omit a hit, never disregard a contradictory hit.
        for hit in listed:
            _check(all(hit[k] == item[k] for k in transfer.IDENTITY)
                   and hit['mimeType'] == item['mimeType'] and _private(hit)
                   and (hit.get('appProperties') or {}).get('r3op') == op
                   and all(not hit.get(k) or hit[k] == row[k] for k in transfer.HASHES),
                   'inconsistent_candidate')
        grade = _fingerprint(d, out, row, item, 'target')
    after = out['source_after'] = _call(out, 'source_after', d.get, row['id'])
    _fingerprint(d, out, row, after, 'source_after')
    if not candidates:
        _check(not legacy, 'legacy_no_candidate')
        out.update(decision='CLEAR', reason='no_visible_candidate')
        return
    target = {k: item.get(k) for k in transfer.IDENTITY + transfer.HASHES}
    if grade == 'STREAM_SHA256_SIZE':
        target['streamSha256'] = row['sha256Checksum']
    out.update(decision='VERIFIED', reason='matched', target_id=key, target=target,
               grade=grade, reserved_unused=bool(reserved_id and key != reserved_id))


def inspect_case(d, row, src_root, dst_root, old, reserved_id=None, known_id=None):
    """Collect private evidence only. Caller separately checks app visibility and plan."""
    out = dict(decision='BLOCKED', reason='unconfirmed', phase='input', http=None,
               observations=[], candidates={}, source_version=None, op=None,
               parent=None, ancestry=dict(source=[], target=[]))
    try:
        _inspect(d, row, src_root, dst_root, old, reserved_id, known_id, out)
    except _Blocked as exc:
        out['reason'] = str(exc)
    except DriveError as exc:
        out.update(reason=exc.reason, http=out['observations'][-1]['http'],
                   limited=exc.limited, hard=exc.hard, transient=exc.transient)
    except OSError:
        out['reason'] = 'transport'
    except (TypeError, KeyError, ValueError, AttributeError):
        out['reason'] = 'incomplete_evidence'
    return out
