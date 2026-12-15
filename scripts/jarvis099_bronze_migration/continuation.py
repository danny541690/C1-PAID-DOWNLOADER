"""Continuation is opt-in, commit-pinned and serialized by Actions."""
from journal import require, now, sha, encode, TASK, REPO
from drive import FOLDER


def signature(r):
    return [r.get('batches', 0), sum(s.get('pages', 0) for s in r.get('scans', {}).values()),
            bool(r.get('runner_replay')), bool(r.get('audit'))]


def allowed(cp, info):
    r = cp.get('r3', {})
    if 'repair41' in r:
        return False  # Never fall back to ordinary R3 scheduling.
    if info['mode'] == 'inspect':
        return not r.get('enabled') and not cp.get('production_migration_complete')
    if info['mode'] == 'migrate':
        return True
    nxt = r.get('continuation')
    return (not cp.get('production_migration_complete') and cp['status'] == 'CONTINUE'
            and r.get('enabled') and nxt and nxt['sha'] == info['sha']
            and nxt['previous'] == r['owner']['run_id'] and nxt['previous'] != info['run_id']
            and not r.get('blockers') and nxt['signature'] == signature(r))


def enqueue(j, github, workflow, before):
    # Save a continuation token and publish all evidence before dispatch.
    r = j.r
    require(r.get('enabled') and not r.get('blockers') and not r.get('inflight')
            and not j.cp['production_migration_complete'], 'continuation_not_eligible')
    require(before != signature(r), 'no_progress')
    require(github('git/ref/heads/main')['object']['sha'] == j.info['sha'], 'main_changed')
    path = f'actions/workflows/{workflow}'
    for status in ('queued', 'pending', 'waiting', 'requested', 'in_progress'):
        runs = github(f'{path}/runs?status={status}&per_page=100')['workflow_runs']
        require(all(item['id'] == j.info['run_id'] for item in runs), 'other_run_queued')
    r['continuation'] = dict(sha=j.info['sha'], previous=j.info['run_id'],
                             saved=now(), signature=signature(r))
    r['active_slots'] = 0
    j.save('CONTINUE')
    # One submission only. If the response is lost, no second submission.
    github(path + '/dispatches', {'ref': 'main', 'inputs': {'mode': 'resume'}})
    print('Continuation request accepted', flush=True)


def index_success(j):
    require(j.r.get('audit') and all(not v for k, v in j.r['audit']['counts'].items()
                                    if k != 'delta'), 'audit_required')
    approved = {'task': TASK, 'scope': 'Bronze binary copy integrity only',
                'repo': REPO, 'execution': j.info, 'quality': 'inherited; no PIT or RAW approval',
                'reusable': ['paginated Drive listing', 'adaptive I/O pool',
                             'bounded intent recovery', 'bidirectional audit'],
                'evidence': j.r['audit']['counts'],
                'commit_url': f"https://github.com/{REPO}/commit/{j.info['sha']}"}
    for kind, parent in [('Bronze', j.index['id']), ('Reference', j.cp['reference_folder_id'])]:
        folder = j.d.get(parent)
        require(folder['ownedByMe'] and not folder['shared'] and not folder['trashed']
                and folder['capabilities']['canAddChildren'] and folder['mimeType'] == FOLDER,
                'index_not_private')
        if kind == 'Bronze':
            require(folder['parents'] == [j.cp['target_root_id']], 'index_moved')
        name = TASK + '-R3-' + j.info['sha'] + '.json'
        found = j.d.children(parent, name)
        if not found:
            found = [j.d.create(parent, name, encode(approved))]
        require(len(found) == 1 and not found[0]['shared'] and found[0]['parents'] == [parent],
                'index_conflict')
        data = j.d.read(found[0]['id'])
        if data != encode(approved):
            # An earlier publication may have been interrupted after creating the index.
            import json
            previous = json.loads(data)
            require(previous['execution']['sha'] == j.info['sha'] and
                    previous['task'] == TASK and previous['evidence'] == approved['evidence']
                    and previous['repo'] == REPO, 'index_content_conflict')
        j.r.setdefault('success_indexes', {})[kind] = dict(id=found[0]['id'], sha256=sha(data))


def enqueue_repair(j, github, workflow):
    """One explicit resume, on the same revision and repair phase only."""
    from plan41 import head
    s = j.r['repair41']
    require(s['phase'] in ('repair','audit') and s['sha'] == j.info['sha']
            and not s.get('inflight') and not j.cp.get('production_migration_complete')
            and github('git/ref/heads/main')['object']['sha'] == s['sha'], 'repair_ineligible')
    path = f'actions/workflows/{workflow}'
    for status in ('queued', 'pending', 'waiting', 'requested', 'in_progress'):
        runs = github(f'{path}/runs?status={status}&per_page=100')['workflow_runs']
        require(all(item['id'] == j.info['run_id'] for item in runs), 'other_run_queued')
    s['continuation'] = dict(previous=j.info, ledger_head=head(j.r),
                             **{k:s[k] for k in ('sha','phase','plan_hash','round','plan')})
    j.persist41('CONTINUE')
    github(path + '/dispatches', {'ref':'main','inputs':{'mode':'resume-repair41'}})
