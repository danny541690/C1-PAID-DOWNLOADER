"""Bounded independent planning; no invented availability or new credentials."""
from copy import deepcopy
from datetime import date, timedelta
from .policy import encode, sha, stamp

OFFICIAL = ('TWSE', 'TPEx', 'MOPS', 'TAIFEX', 'TDCC', 'NDC')

def apply_controls(config, document):
    updated = deepcopy(config)
    if not isinstance(document, dict):
        raise ValueError('CONTROL_OBJECT_REQUIRED')
    for key in ('daily_enabled', 'history_enabled', 'repair_enabled'):
        if key in document:
            if type(document[key]) is not bool:
                raise ValueError('CONTROL_BOOLEAN_REQUIRED')
            updated[key] = document[key]
    if 'workers' in document:
        if type(document['workers']) is not int or not 1 <= document['workers'] <= 16:
            raise ValueError('WORKERS_MUST_BE_1_TO_16')
        updated['workers'] = document['workers']
    if 'lanes' in document:
        from .performance import controls
        updated['lanes']=deepcopy(controls(document['lanes']))
    if set(document) - {'workers','daily_enabled','history_enabled','repair_enabled','lanes','schema','project','version','updated_at','reason'}:
        raise ValueError('CONTROL_UNKNOWN_KEY')
    if set(document) & {'sources', 'quality_threshold', 'credentials', 'paths', 'code'}:
        raise ValueError('CONTROL_CANNOT_REDEFINE_DATA_SCOPE')
    return updated

def bind_legacy_tasks(controller, imported):
    from .controller import task_identity
    from .history import inherited_counters
    entries = controller.state['imports'].setdefault('legacy_scope_bindings', {})
    for old in imported.get('tasks', []):
        task = old.get('request_spec')
        if not isinstance(task, dict):
            continue
        try:
            key = task_identity(task)
        except (ValueError, KeyError, TypeError):
            continue
        previous = entries.get(key)
        if previous and previous.get('legacy_task_key') != old['task_key']:
            entries[key] = {'legacy_attempts_unknown': True, 'conflict': True}
        else:
            entries[key] = {**inherited_counters(old), 'legacy_task_key': old['task_key'],
                            'legacy_request_key': old.get('request_key')}
    return len(entries)

def apply_legacy_binding(controller, task, legacy_end):
    from .controller import task_identity
    task = deepcopy(task)
    binding = controller.state['imports'].get('legacy_scope_bindings', {}).get(task_identity(task))
    if binding:
        task.update(deepcopy(binding))
    elif task['period_end'] <= legacy_end:
        task['legacy_attempts_unknown'] = True
        task['dependency'] = 'LEGACY_REQUEST_HISTORY_UNBOUND'
    return task

def plan_history(controller, registry, specs, config, *, cutoff):
    """The search floor is not an assertion of official data availability."""
    if not config.get('history_enabled', True) or controller.state.get('maintenance', {}).get('history_paused'):
        return {'planned': 0, 'reason': 'HISTORY_PAUSED'}
    planning = controller.state.setdefault('historical_planning', {})
    cursor = int(planning.get('spec_cursor', 0))
    usable = [s for s in specs if s.get('provider') != 'FinMind_Free' and s.get('entity') != 'UNBOUND'
              and s.get('dataset') != 'publication_catalog'
              and not any(w in s.get('dataset', '').lower() for w in ('tick', 'minute'))]
    if not usable:
        return {'planned': 0, 'reason': 'CATALOG_BINDING_REQUIRED'}
    count = max(1, min(len(usable), int(config.get('history_specs_per_tick', 8))))
    floor = date.fromisoformat(config.get('history_search_floor', '1984-01-01'))
    latest = date.fromisoformat(cutoff) - timedelta(days=config.get('recent_days', 5) + 1)
    tasks, unknown = [], []
    for offset in range(count):
        spec = usable[(cursor + offset) % len(usable)]; signature = sha(encode(spec))
        previous = planning.setdefault('datasets', {}).get(signature, {})
        if previous.get('search_exhausted'):
            continue
        upper = date.fromisoformat(previous.get('next_end', str(latest)))
        hint = spec.get('history_start')
        bound = date.fromisoformat(hint) if hint else floor
        if upper < bound:
            planning['datasets'][signature] = {**previous, 'search_exhausted': True, 'availability_complete': False}
            continue
        lower = max(bound, upper - timedelta(days=max(1, int(config.get('history_chunk_days', 31))) - 1))
        result = registry.plan(spec, str(lower), str(upper))
        for task in result['tasks']:
            if task.get('period_mode') == 'CONTENT_OBSERVED':
                unknown.append({'provider': task['provider'], 'dataset': task['dataset'],
                                'code': 'HISTORICAL_SNAPSHOT_ROUTE_REQUIRED', 'start': str(lower), 'end': str(upper)})
                continue
            task = apply_legacy_binding(controller, task, config['legacy_scope_end'])
            task.update(window='history', work_kind='download'); tasks.append(task)
        unknown.extend(result['unknown'])
        planning['datasets'][signature] = {'next_end': str(lower - timedelta(days=1)),
            'last_range': [str(lower), str(upper)], 'search_exhausted': lower <= bound, 'availability_complete': False}
    planning['spec_cursor'] = (cursor + count) % len(usable)
    controller.enroll(tasks, unknown)
    return {'planned': len(tasks), 'catalog_observations': len(unknown), 'source_requests': 0}
