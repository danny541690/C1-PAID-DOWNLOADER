"""Immutable, untrusted acceleration packs for QA007 checkpoint replay.

The storage service's private object listing supplies current content identities.
A pack only saves redundant media GETs: its checkpoint and event documents must
each regenerate the exact canonical size and SHA-256 of the independent objects.
The journal still walks from ROOT, checks every link, slot, event and writer,
and reads the actual boundary checkpoints and current state. A pack is never
an alternate head, an accepted receipt, a lock or a source of business facts.
"""
from __future__ import annotations

import gzip
import io
import re
import zlib
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Lock

from .journal import (IntegrityError, JournalError, _json, _match, _ref,
                      canonical, digest)

_PREFIX = 'BLOB--journal-anchor--'
_NAME = re.compile(r'BLOB--journal-anchor--([0-9]{9})-([0-9]{9})--([0-9a-f]{64})\.bin\Z')
_CHECKPOINT = re.compile(r'CHECKPOINT-([0-9]{9})\.json\Z')
_MAX_ROWS = 512
_MIN_ROWS = 32
_MAX_PACK = 3 * 1024 * 1024
_MAX_DECODED = 24 * 1024 * 1024
_COLD_WINDOW = 64


def _check_bytes(ref, data):
    if ref['size'] != len(data) or ref['sha256'] != digest(data):
        raise IntegrityError('REPLAY_ORIGINAL_CONTENT_CHANGED')


class Replay:
    """Used for one begin() and the following writer's first commit."""

    def __init__(self, store, root, rows, enabled):
        self.store = store
        self.root = root
        self.enabled = enabled
        self.refs = {}
        self.checkpoints = {}
        self.packs = {}
        self.ready = {}
        self.pending = []
        self._event_cache = OrderedDict()
        self._event_lock = Lock()
        self._event_bytes = 0
        self._pending_events = set()
        self.pending_size = 0
        self.sealed = []
        self.stats = dict(anchor_sequence=0, tail_entries=0, packs_read=0,
                          packs_written=0, fallbacks=0, prefetch_workers=1, sequence=0, event_hits=0)
        for row in rows:
            if row['id'] in self.refs:
                _match(row, self.refs[row['id']])
                continue
            self.refs[row['id']] = row
            m = _CHECKPOINT.fullmatch(row['name'])
            if m:
                seq = int(m[1])
                if seq in self.checkpoints:
                    raise IntegrityError('DUPLICATE_CHECKPOINT_SEQUENCE')
                self.checkpoints[seq] = row
            elif enabled and (m := _NAME.fullmatch(row['name'])):
                start, end = int(m[1]), int(m[2])
                if (start > 0 and 0 <= end-start < _MAX_ROWS
                        and row['size'] <= _MAX_PACK and row['sha256'] == m[3]):
                    self.packs.setdefault(start, []).append((end, row))

    def _header(self, first, last):
        return {'schema': 1, 'folder': self.store.folder_id, 'root': self.root['id'],
                'root_sha256': self.root['sha256'], 'first': first, 'last': last}

    def _pack(self, first, last, ref):
        data = self.store.read(ref['id'], ref)
        _check_bytes(ref, data)
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as source:
            unpacked = source.read(_MAX_DECODED + 1)
        if len(unpacked) > _MAX_DECODED:
            return None
        doc = _json(unpacked)
        if (not isinstance(doc, dict) or doc.get('header') != self._header(first, last)
                or not isinstance(doc.get('rows'), list)
                or len(doc['rows']) != last - first + 1):
            return None
        validated, payloads = {}, {}
        for number, pair in enumerate(doc['rows'], first):
            cp, events = pair
            origin = self.checkpoints[number]
            # No pack-provided hashes, counters or object IDs can override the
            # inventory. Missing bindings force a fresh replay of this range.
            _check_bytes(origin, canonical(cp))
            event_ref = self.refs[cp['events']['id']]
            _match(event_ref, cp['events'])
            if events is None:
                events = payloads[event_ref['id']]
            else:
                _check_bytes(event_ref, canonical(events))
                payloads[event_ref['id']] = events
            validated[number] = (origin, cp, events, True)
        # Read the actual sealed endpoint as well as every unsealed suffix.
        end_ref = self.checkpoints[last]
        _check_bytes(end_ref, self.store.read(end_ref['id'], end_ref))
        return validated

    def _try_anchor(self, first):
        options = self.packs.get(first, [])
        for end, ref in sorted(options, key=lambda p: (-p[0], p[1]['id']))[:2]:
            try:
                confirmed = self._pack(first, end, ref)
            except (JournalError, OSError, EOFError, KeyError, TypeError, ValueError,
                    IndexError, RecursionError, AttributeError, zlib.error):
                confirmed = None
            if confirmed is not None:
                self.ready = confirmed
                self.stats['packs_read'] += 1
                return True
            self.stats['fallbacks'] += 1
        return False

    def _read_pair(self, ref):
        cp = _json(self.store.read(ref['id'], ref))
        if not isinstance(cp, dict) or not isinstance(cp.get('events'), dict):
            raise IntegrityError('CHECKPOINT_DOCUMENT_INVALID')
        event_ref = cp['events']
        # A speculative read must never follow an untrusted pointer outside
        # the existing private journal. Actual admission remains sequential.
        if event_ref.get('parent') != self.store.folder_id:
            raise IntegrityError('CHECKPOINT_EVENT_SCOPE_INVALID')
        current = self.refs.get(event_ref.get('id'))
        if current:
            _match(current, event_ref)
        events = self._events(current or event_ref)
        return ref, cp, events, False

    def _events(self, ref):
        # Several checkpoints can reference the same content-addressed event
        # list. Share one in-flight read and keep a bounded set of validated
        # results. A forced direct audit deliberately bypasses this cache.
        size = ref['size']
        if not self.enabled or size > 8 * 1024 * 1024:
            return _json(self.store.read(ref['id'], ref))
        key = (ref['id'], ref['parent'], ref['name'], ref['sha256'], size)
        with self._event_lock:
            first = key not in self._event_cache
            if first:
                future = self._event_cache[key] = Future()
                self._event_bytes += size
                while self._event_bytes > 8 * 1024 * 1024 or len(self._event_cache) > 512:
                    evicted, _ = self._event_cache.popitem(last=False)
                    self._event_bytes -= evicted[-1]
            else:
                future = self._event_cache[key]
                self._event_cache.move_to_end(key)
                self.stats['event_hits'] += 1
        if first:
            try:
                future.set_result(_json(self.store.read(ref['id'], ref)))
            except BaseException as exc:
                future.set_exception(exc)
                raise
        return future.result()

    def _cold(self, first, ref):
        # The existing Drive client has one HTTP transport per thread and
        # one global API throttle. No new clients, credentials or retries.
        rows = [ref]
        if self.enabled and getattr(self.store, 'replaying', False):
            size = ref['size']
            for number in range(first+1, first+_COLD_WINDOW):
                row = self.checkpoints.get(number)
                if not row or number in self.packs or size+row['size'] > _MAX_PACK:
                    break
                rows.append(row)
                size += row['size']
        if len(rows) == 1:
            self.ready[first] = self._read_pair(ref)
            return
        workers = min(4, len(rows))
        self.stats['prefetch_workers'] = workers
        with ThreadPoolExecutor(max_workers=workers) as pool:
            self.ready = dict(enumerate(pool.map(self._read_pair, rows), first))

    def at(self, seq, ref):
        if seq in self.checkpoints:
            _match(self.checkpoints[seq], ref)
        if seq not in self.ready and not self._try_anchor(seq):
            self._cold(seq, ref)
        source, cp, events, packed = self.ready.pop(seq)
        _match(source, ref)
        if packed:
            self._seal()
            self.stats['anchor_sequence'] = seq
        elif self.enabled:
            pair = [cp, events]
            event_id = cp['events']['id']
            size = ref['size'] + 8
            if event_id not in self._pending_events:
                size += cp['events']['size']
            if self.pending_size + size > _MAX_DECODED - 1024:
                self._seal()
                size = ref['size'] + 8 + cp['events']['size']
            if size <= _MAX_DECODED - 1024:
                self.pending.append((seq, pair))
                self._pending_events.add(event_id)
                self.pending_size += size
                if len(self.pending) >= _MAX_ROWS:
                    self._seal()
        return cp, events

    def _seal(self):
        pending, self.pending = self.pending, []
        self.pending_size = 0
        self._pending_events.clear()
        if len(pending) >= _MIN_ROWS:
            self._encode(pending)

    def _encode(self, entries):
        first, last = entries[0][0], entries[-1][0]
        rows, known = [], set()
        for _, (cp, events) in entries:
            key = cp['events']['id']
            rows.append([cp, None if key in known else events])
            known.add(key)
        packed = gzip.compress(canonical({'header': self._header(first, last),
                                         'rows': rows}),
                               compresslevel=3, mtime=0)
        if len(packed) > _MAX_PACK:
            if len(entries) > 1:
                mid = len(entries)//2
                self._encode(entries[:mid])
                self._encode(entries[mid:])
            return
        name = f'{_PREFIX}{first:09d}-{last:09d}--{digest(packed)}.bin'
        self.sealed.append((name, packed))

    def finish(self, seq, slot):
        # A transient 404 at a known checkpoint must never truncate the chain.
        if (slot in self.refs or max(self.checkpoints, default=0) > seq
                or any(end > seq for options in self.packs.values() for end, _ in options)):
            raise IntegrityError('CHECKPOINT_GAP_OR_UNLINKED_SUCCESSOR')
        self.stats.update(sequence=seq, tail_entries=seq-self.stats['anchor_sequence'])
        self._seal()
        self.ready.clear()
        self._event_cache.clear()
        self.refs.clear()
        self.checkpoints.clear()
        self.packs.clear()

    def publish(self):
        """Only after writer/head checks, never during read-only begin().

        Cache objects are optional evidence, never formal checkpoints. An
        interrupted publish can only leave a subset of valid, reusable packs.
        PersistentStore records PREPARE before a POST and reconciles by that
        exact ID on a future attempt. No retry or fallback POST is issued here.
        """
        todo, self.sealed = self.sealed, []
        for name, data in todo:
            try:
                ref = self.store.write_once(self.store.generate_id(), name, data)
                _match(ref, _ref(ref['id'], self.store.folder_id, name, data))
                _check_bytes(ref, self.store.read(ref['id'], ref))
                self.stats['packs_written'] += 1
            except (JournalError, OSError) as exc:
                self.stats['pack_write_issue'] = type(exc).__name__
                break
