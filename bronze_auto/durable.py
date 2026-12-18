"""Immutable private write-ahead records for a single Hub committer."""
import json
from .journal import (ExistingDriveStore, IntegrityError, MissingObject, JournalError,
                      UncertainWrite, canonical, digest, _ref, _match, _id)


class PersistentStore(ExistingDriveStore):
    def __init__(self, drive, folder, project, writer):
        self.writer = writer
        self.pool, self.prepared, self.by_operation = [], {}, {}
        self.capture_context = None
        self.replaying = False
        self.initial = {}
        super().__init__(drive, folder, project)
        self._inventory()
        # Retain immutable bootstrap identity if the first root reply was lost.
        token=digest(b'ROOT.json')
        if token in self.prepared and not any(x['name']=='ROOT.json' for x in self.initial.values()):
            expected=self._record(self.prepared[token])['expected']
            self.reconcile_write(expected)
            self.initial[expected['id']]=self.drive.get(expected['id'])

    def _inventory(self):
        self.initial = {m['id']:m for m in self.drive.children(self.folder_id)}
        for m in self.initial.values():
            if m['name'].startswith('PREPARE--'):
                ref = self._reference(m)
                token, op = ref['name'].removesuffix('.json').split('--')[1:]
                if token in self.prepared:
                    raise IntegrityError('DUPLICATE_PREPARATION')
                self.prepared[token] = ref
                if op != 'none':
                    self.by_operation[op] = ref

    def generate_id(self):
        if not self.pool:
            self.pool.extend(self.drive.generate_ids(64))
        return _id(self.pool.pop())

    def _metadata(self, object_id):
        if self.replaying and object_id in self.initial:
            return self.initial[object_id]
        return super()._metadata(object_id)

    def children(self):
        if self.replaying:
            return [self._reference(m) for m in self.initial.values()]
        return super().children()

    def _record(self, ref):
        doc = json.loads(self.read(ref['id'], ref))
        if doc['expected']['parent'] != self.folder_id:
            raise IntegrityError('PREPARE_PARENT')
        return doc

    def recover_capture(self, op):
        ref = self.by_operation.get(op)
        if ref is None:
            return None
        rec = self._record(ref)
        if rec['context']['operation_id'] != op:
            raise IntegrityError('PREPARE_OPERATION')
        # A prior reservation cannot authorize a second create, even on 404.
        actual = self.reconcile_write(rec['expected'])
        return dict(rec['context'], raw=actual)

    def write_once(self, object_id, name, data):
        if not (name.startswith('BLOB--') or name == 'ROOT.json'):
            return super().write_once(object_id, name, data)
        token = digest(name.encode())
        if token in self.prepared:
            rec = self._record(self.prepared[token])
            expected = rec['expected']
            _match(expected, _ref(expected['id'], self.folder_id, name, data))
            return self.reconcile_write(expected)
        ctx = self.capture_context if name.startswith('BLOB--raw--') else None
        record = dict(writer=self.writer, expected=_ref(object_id, self.folder_id, name, data),
                      context=ctx, policy='RECONCILE_ONLY', post_budget_reserved=1)
        operation = ctx['operation_id'] if ctx else 'none'
        intent = super().write_once(self.generate_id(), 'PREPARE--'+token+'--'+operation+'.json',
                                    canonical(record))
        self.prepared[token] = intent
        if ctx:
            self.by_operation[operation] = intent
        try:
            return super().write_once(object_id, name, data)
        except UncertainWrite as exc:
            try:
                super().write_once(self.generate_id(), 'DIAGNOSTIC--'+token+'.json',
                                   canonical(dict(intent=intent, diagnostic=exc.diagnostics)))
            except Exception:
                # The durable PREPARE already disallows reallocation.
                pass
            raise


def recovered(c, key, row):
    fn = getattr(c.journal.store, 'recover_capture', None)
    if not fn:
        return False
    try:
        x = fn(row['operation_id'])
        if not x:
            return False
        if (x['task_key'] != key or x['attempt'] != row['active_attempt'] or
            x['request_sha256'] != digest(canonical(row['task']['request']))):
            raise ValueError('UNBOUND_CAPTURE')
        c._read(x['raw'])
    except Exception as exc:
        c.issue(key, 'STORAGE', 'EXACT_ID_RECONCILIATION_REQUIRED',
                {'operation':row['operation_id'], 'diagnostic':type(exc).__name__})
        return False
    envelope = c.journal.put_blob(canonical(x),kind='response')
    row.update(status='CAPTURED',pending_ref=x['raw'],response=x['response'])
    if envelope not in row['captures']:
        row['captures'].append(envelope)
    return [x['raw'],envelope]

