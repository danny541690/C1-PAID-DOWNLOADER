"""Rebuild private summaries from a committed audit. No market or checkpoint writes.

The last immutable readback receipt acknowledges publication for one checkpoint
digest. Its absence leaves publication pending without reverting the data result.
"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

from drive import FOLDER
from journal import REPO, TASK, child, directory, encode, now, one, require, sha


# SHA-256 over the existing analysis directory, entry and pointer IDs, in order.
ENTRY_PIN = '9a872c3e33dc4d1b9eb5e4c4449f9b372e06362f2bb293e1ddc98d08f4481f88'
TAIPEI = timezone(timedelta(hours=8))


class Stale(Exception):
    """Read-only comparison found a missing or outdated projection."""


def _ref(meta, body):
    return dict(id=meta['id'], name=meta['name'], sha256=sha(body), bytes=len(body))


def _check(meta, parent, name):
    require(meta['name'] == name and meta['parents'] == [parent] and meta['ownedByMe']
            and not meta['shared'] and not meta['trashed'] and meta['mimeType'] != FOLDER,
            'publication_identity')


def _controls(j, cp):
    parent = directory(j.d, j.task, 'Analysis_41_20261215', create=False)
    shared = cp['shared_folder_id']
    entry = child(j.d, parent, '00_START_HERE.md')
    pointer = child(j.d, shared, TASK + '_Analysis41_LATEST.json')
    require(sha('|'.join([parent, entry['id'], pointer['id']]).encode()) == ENTRY_PIN,
            'publication_entry_pin')
    for meta, folder, name in ((entry, parent, '00_START_HERE.md'),
                               (pointer, shared, TASK + '_Analysis41_LATEST.json'),
                               (j.sfile, shared, 'CURRENT_STATE.json'), (j.result, j.task, 'result.md')):
        _check(meta, folder, name)
        require(meta['capabilities']['canEdit'], 'publication_not_writable')
    return dict(result=j.result, entry=entry, state=j.sfile, latest=pointer)


def _proof(j, status):
    raw = j.d.read(j.cfile['id'])
    cp = json.loads(raw)
    r, repair = cp['r3'], cp['r3']['repair41']
    audit = repair['audit']
    require(sha(raw) == j.cfile['sha256Checksum'] and cp['revision'] == j.cp['revision']
            and cp['task_id'] == TASK and cp['task_folder_id'] == j.task
            and r['evidence_folder'] == j.folder and not r.get('inflight')
            and cp['source_read_only'] and not cp['raw_entry_permitted_by_this_task']
            and cp['quality'] == 'COPY_INTEGRITY_ONLY', 'publication_stale_checkpoint')
    require(repair == j.r['repair41'] and r['counts'] == j.r['counts']
            and r['by_lane'] == j.r['by_lane'] and repair['phase'] == 'publication_pending'
            and status == cp['status'] and status in ('RECONCILED', 'PARTIAL_HOLD')
            and cp['production_migration_complete'] is (status == 'RECONCILED')
            and repair['baseline_digest'] and repair['verified_digest']
            and audit['generation'] and audit['done'] and audit['plan_hash'] == repair['plan_hash']
            and audit['status'] == status and audit['ledger_head'] and not repair.get('inflight')
            and all(audit['scans'][k]['done'] and audit['scans'][k]['tag'][0] == audit['generation']
                    for k in ('source_final', 'target_final')),
            'publication_proof')
    require(j.load(audit['report']) == {k: v for k, v in audit.items() if k != 'report'},
            'publication_audit_mismatch')
    counts, scope = r['counts'], r['scope']
    require(counts['verified'] + counts['pending'] + counts['hold'] + counts['failed']
            == cp['total_eligible_original_files'] == sum(scope['lanes'].values())
            and counts['unknown'] <= counts['hold'], 'publication_totals')
    if status == 'RECONCILED':
        require(counts['bytes'] == scope['bytes'] and
                not any(counts[k] for k in ('pending', 'hold', 'failed', 'unknown'))
                and all(r['by_lane'][k]['VERIFIED'] == n for k, n in scope['lanes'].items())
                and not any(v for k, v in audit['counts'].items() if k != 'delta'),
                'publication_incomplete')
    return cp, raw


def _artifact(j, write, parent, name, make, mime='application/json'):
    """Use one private immutable file per role and checkpoint. No create retry."""
    found = j.d.children(parent, name)
    if not found:
        if not write:
            raise Stale()
        j.guard()
        body = make(None)
        meta = j.d.create(parent, name, body, mime)
    else:
        meta = one(found, 'publication_duplicate')
    _check(meta, parent, name)
    raw = j.d.read(meta['id'])
    require(sha(raw) == meta['sha256Checksum'], 'publication_readback_digest')
    require(raw == (make(raw) if found else body), 'publication_archive_conflict')
    return _ref(meta, raw), raw


def _link(ref, label):
    return f"[{label}](https://drive.google.com/file/d/{ref['id']}/view)"


def _summary(cp, refs):
    r = cp['r3']
    counts, run, repair = r['counts'], r['owner'], r['repair41']
    audit, lanes = repair['audit'], r['by_lane']
    a = audit['counts']
    local = datetime.fromisoformat(cp['updated_utc']).astimezone(TAIPEI)
    github = 'https://github.com/' + REPO
    cases = refs['repair_summary']
    text = f"""# {TASK} · R4.1 搬運對帳

**{cp['status']}**　截至台北時間 {local:%Y-%m-%d %H:%M:%S}，斷點版本 {cp['revision']}。

本次 41 件例外中，已有 **{cases['verified']} 件**通過驗證，共 {cases['verified_bytes']:,} bytes。修復過程中確認送出的複製請求共 {cases['confirmed_posts']} 次。歷史與本次合計 {cases['uncertain_posts']} 次可能送出的請求無法確認是否生效，其中 {cases['historical_uncertain_posts']} 次來自舊紀錄。預留次數另列於明細。

全量已驗證 {counts['verified']:,} / {cp['total_eligible_original_files']:,} 件，共 {counts['bytes']:,} / {r['scope']['bytes']:,} bytes。
待處理 {counts['pending']:,} 件，失敗 {counts['failed']:,} 件，暫停 {counts['hold']:,} 件。暫停數已含 {counts['unknown']:,} 件複製結果不明。

| 來源 | 已驗證 | 固定母體 |
| --- | ---: | ---: |
"""
    for lane, total in sorted(r['scope']['lanes'].items()):
        text += f"| {lane} | {lanes[lane].get('VERIFIED', 0):,} | {total:,} |\n"
    text += f"""
本輪雙向對帳發現缺漏 {a['missing']:,}、衝突 {a['conflicts']:,}、重複 {a['duplicates']:,}、未歸屬 {a['extra']:,}、原範圍來源變動 {a['source_changed']:,}。
新增來源 {a['delta']:,} 件另列增量。對帳缺漏可能對應上述暫停項目，請依來源 ID 查閱明細。

"""
    if counts['unknown']:
        text += ('複製結果不明的項目仍缺乏可採認的目的副本證據。舊請求僅按原程式身分、'
                 '操作標記、目的資料夾及完整檔名查核，查無候選或 404 都無法證實舊請求未生效。'
                 '取得完整可核對的副本才可追加採認。若須重新送出，必須先有獨立未生效證據與另行授權。'
                 '逐件查詢結果、權限與阻礙見明細。\n\n')
    text += f"""## 查核與接手

- 本輪斷點由 [Run {run['run_id']}]({github}/actions/runs/{run['run_id']}/attempts/{run['attempt']}) 寫入，執行模式 `{run['mode']}`，第 {run['attempt']} 次。
- [程式差異]({github}/compare/1251ecf227b0864dec6074e594caca3aca2058f2...{run['sha']}) · [執行程式]({github}/commit/{run['sha']}) `{run['sha']}`，工作流程 `{run['workflow_sha']}`。
- 計畫摘要 `{repair['plan_hash']}`，對帳批次 `{audit['generation']}`。
- {_link(refs['csv'], '41 件逐項結果 CSV')} · {_link(refs['report'], '完整證據 JSON.gz')} · {_link(refs['runbook'], '接續手冊')} · {_link(refs['checkpoint'], '正式斷點')} · {_link(refs['manifest'], '本輪歸檔清單')}。
- 歸檔讀回收據存於任務的 R3_Evidence，檔名 `{refs['receipt_name']}`。須核對同一斷點摘要，才可確認發布完成。

驗收範圍為 COPY_INTEGRITY_ONLY，來源品質沿用原始標記，UNKNOWN 保留。RAW=false、PIT=false。歷史市場覆蓋與數值正確性仍須獨立驗證。

"""
    return text


RUNBOOK = """# R4.1 受控修復與接續手冊

1. 由共同入口進入，讀取 CURRENT_STATE、正式 checkpoint 與計畫，核對任務、版本、程式雜湊及上一次執行的 Run 和 attempt。確認前一執行已結束，沿用同一工作流程與唯一發布者。心跳逾時本身無法授權接手。
2. 以固定母體、歷史收據和前件鏈比對成功集合。原 HOLD 只記錄部分錯誤原因，欠缺確切端點或 HTTP 狀態時保留未知。以原 OAuth 應用程式重新檢查權限、目錄祖先、來源版本、指紋、操作標記和所有候選頁。
3. 對已授權的 40 件，固定目的 ID 並先持久保存計畫及每次預留。遇到逾時或 409，先直接讀取該 ID 再交叉查核。跨執行不換號，不退回可能已發送的額度。預留數與實際送出數分開記錄。預留上限三次，用盡後仍可只讀採認。
4. 舊 1 件結果不明的請求僅限只讀查核。重複查無或 404 不足以證實舊寫入未生效。取得唯一可信候選後核對指紋、父層、完整名稱與標記，通過才能追加採認。保留每次失敗、前件和後續條件。
5. 只接續正式斷點已接納的計畫、預留、收據與游標。遺失回應時先讀回權威版本。收據或市場檔案有新變動，另開對帳批次掃描兩端，增量另冊。缺證時保留 PARTIAL_HOLD，來源品質與 RAW、PIT 另案處理。
6. 僅發布中斷時，使用相同程式版本的 publish-only 補齊摘要。核對同一版本的歸檔清單、讀回收據與現行控制檔雜湊。收據是發布確認，修復階段 publication_pending 只記錄原發布請求。已確認的一致版本不再寫入。

歸檔保存作業證據與摘要，未包含完整逐字聊天。後續工具需要存取權並主動讀取共同入口，工具之間不會自動同步記憶。
"""


def _outputs(cp, before, refs, common):
    """All mutable products are pure functions of these immutable inputs."""
    r = cp['r3']
    repair = r['repair41']
    audit = repair['audit']
    local = datetime.fromisoformat(cp['updated_utc']).astimezone(TAIPEI)
    state = json.loads(before['state'])
    pointer = json.loads(before['latest'])
    state.setdefault('r3_provenance', {k: deepcopy(state.get(k)) for k in (
        'revision', 'checkpoint_revision', 'as_of_date_taipei', 'last_run', 'formal_run_id',
        'execution_repository', 'throughput', 'pool', 'last_batch_slots')})
    scans = {**r['scans'], **audit['scans']}
    inventory = {k: {n: v.get(n) for n in ('pages', 'objects', 'done', 'observed_until')}
                 for k, v in scans.items()}
    state.update(common)
    state.update(as_of_date_taipei=str(local.date()), revision=cp['revision'],
                 blockers=cp['blockers'], next=cp['next_actions'][0], inventory=inventory,
                 full_copy_progress_percent=cp['full_copy_progress_percent'],
                 total_eligible_original_files=cp['total_eligible_original_files'],
                 last_run=r['owner'], formal_run_id=r['formal_run_id'],
                 formal_run_role='original migration launch', last_batch_slots=0, pool=0,
                 throughput=None, counters=r['counts'], by_lane=r['by_lane'],
                 specification_status='R4.1_REPAIR', repair41=refs,
                 note='COPY_INTEGRITY_ONLY. UNKNOWN remains UNKNOWN. RAW=false. PIT=false.')
    state['execution_repository'].update(workflow_head_sha_observed=r['owner']['workflow_sha'],
                                         execution_sha=r['owner']['sha'])
    summary = _summary(cp, refs)
    suffix = "\n<!-- R41-PRIOR -->\n## 歷史資料（以下狀態僅供追溯）\n\n"
    md = {key: (summary + suffix + before[key].split(suffix, 1)[-1]).encode()
          for key in ('result', 'entry')}
    pointer.setdefault('prior_review', {k: deepcopy(pointer[k]) for k in (
        'analysis_status', 'production_repair_status', 'entry', 'manifest', 'receipt', 'updated_at_taipei')
        if k in pointer})
    pointer.update(common)
    pointer.update(manifest=refs['manifest'],
                   receipt=dict(name=refs['receipt_name'], parent_id=refs['evidence_folder']))
    pointer.update(updated_at_taipei=local.isoformat(), analysis_status='REVIEW_COMPLETE',
                   production_repair_status=cp['status'], production_evidence=refs,
                   last_run=r['owner'], revision=cp['revision'],
                   instructions='先核對共同入口、正式斷點及本輪發布收據。舊分析、舊清單與舊收據保留追溯。')
    pointer['entry'].update(sha256=sha(md['entry']), bytes=len(md['entry']))
    return dict(**md, state=encode(state), latest=encode(pointer))


def _project(j, status, write):
    """Caller validates replay and audit head before entering this projection."""
    j.guard()
    cp, raw = _proof(j, status)
    r = cp['r3']
    x = r['repair41']
    audit = x['audit']
    controls = _controls(j, cp)
    actual = {k: j.d.read(meta['id']) for k, meta in controls.items()}
    pointer = json.loads(actual['latest'])
    require(pointer['entry']['id'] == controls['entry']['id'] and pointer['task_id'] == TASK
            and pointer['folder_id'] == controls['entry']['parents'][0]
            and pointer.get('checkpoint_revision', 0) <= cp['revision']
            and json.loads(actual['state'])['checkpoint_revision'] <= cp['revision'],
            'publication_pointer')
    common = dict(task_id=TASK, checkpoint_revision=cp['revision'], status=status,
                  production_migration_complete=cp['production_migration_complete'],
                  updated_utc=cp['updated_utc'], checkpoint_sha256=sha(raw),
                  plan_hash=x['plan_hash'], generation=audit['generation'],
                  quality='COPY_INTEGRITY_ONLY', raw_entry_permitted_by_this_task=False,
                  pit_entry_permitted_by_this_task=False)
    refs = dict(checkpoint=_ref(j.cfile, raw), audit=audit['report'],
                **{k: x[k] for k in ('plan', 'draft', 'fixture', 'report', 'csv')})
    for key, ref in refs.items():
        body = raw if key == 'checkpoint' else j.d.read(ref['id'])
        require(len(body) == ref['bytes'] and sha(body) == ref['sha256'], 'publication_evidence')
    require(j.load(x['fixture'])['passed'] is True, 'publication_fixture')
    report = j.load(x['report'])
    rows = report['rows']
    require(report['task_id'] == TASK and report['csv'] == x['csv']
            and report['plan_hash'] == x['plan_hash'] and report['plan'] == x['plan']
            and report['audit_generation'] == audit['generation'] and report['audit_report'] == audit['report']
            and report['quality'] == cp['quality'] and report['pit'] is False and report['raw'] is False
            and report['summary']['cases'] == len(rows) == len({row['source_id'] for row in rows}) == 41
            and report['summary']['verified'] == sum(row['new_state'] == 'VERIFIED' for row in rows)
            and (status != 'RECONCILED' or report['summary']['verified'] == 41),
            'publication_report')
    refs['repair_summary'] = report['summary']
    base = f"{TASK}-R41-{cp['revision']}-{sha(raw)[:16]}-"

    def store(name, make, parent=j.folder, mime='application/json'):
        return _artifact(j, write, parent, base + name, make, mime)

    # Preserve exact original bodies before the first mutable update. A restart
    # after any one update must continue from these same inputs.
    def before_body(prior):
        before = json.loads(prior) if prior is not None else {
            k: v.decode() for k, v in actual.items()}
        require(before['checkpoint'].encode() == raw if prior is not None else
                all(sha(actual[k]) == item['sha256Checksum'] for k, item in controls.items()),
                'publication_snapshot')
        before['checkpoint'] = raw.decode()
        return encode(before)

    refs['snapshot'], snapshot = store('before.json', before_body)
    before = json.loads(snapshot)
    require(json.loads(before['state'])['active_task_id'] == TASK
            and json.loads(before['state'])['instruction_revision'] == 'R3_PAID_REPO_BINDING'
            and json.loads(before['latest'])['entry']['id'] == controls['entry']['id'],
            'publication_originals')
    refs['runbook'], _ = store('runbook.md', lambda _: RUNBOOK.encode(), mime='text/markdown')
    refs['success_indexes'] = {}
    if status == 'RECONCILED':
        for kind, parent in (('Bronze', j.index['id']), ('Reference', cp['reference_folder_id'])):
            folder = j.d.get(parent)
            require(folder['mimeType'] == FOLDER and folder['ownedByMe'] and not folder['shared']
                    and not folder['trashed'] and folder['capabilities']['canAddChildren']
                    and (kind != 'Bronze' or folder['parents'] == [cp['target_root_id']]),
                    'publication_index_parent')
            record = dict(common, index=kind, repo=REPO, run=r['owner'], audit=audit['counts'],
                          scope='Bronze copy integrity', reusable=['reserved ID', 'ledger', 'audit'],
                          runbook=refs['runbook'], proof=refs['audit'])
            refs['success_indexes'][kind], _ = store(kind + '.json', lambda _: encode(record), parent)
    refs['receipt_name'] = base + 'readback.json'
    refs['evidence_folder'] = j.folder
    manifest = dict(common, files=refs.copy(), execution=r['owner'], run_history=x['run_history'],
                    baseline_digest=x['baseline_digest'], verified_digest=x['verified_digest'],
                    ledger_head=audit['ledger_head'], audit_counts=audit['counts'],
                    ledger_pages=r['ledger_pages'], ledger_tail=r['ledger_tail'],
                    scope=cp['source_snapshot_manifest'], full_chat_transcript_exported=False)
    refs['manifest'], _ = store('manifest.json', lambda _: encode(manifest))
    expected = _outputs(cp, before, refs, common)
    missing = [k for k, body in expected.items() if body != actual[k]]
    if missing:
        if not write:
            raise Stale()
        require(all(actual[k] == before[k].encode() for k in missing),
                'publication_external_change')
        require(j.d.read(j.cfile['id']) == raw, 'publication_checkpoint_changed')
        for key in missing:
            j.update(controls[key], expected[key])
    require(j.d.read(j.cfile['id']) == raw, 'publication_checkpoint_changed')
    for key, meta in controls.items():
        require(j.d.read(meta['id']) == expected[key], 'publication_summary_readback')
    checked = {k: _ref(meta, expected[k]) for k, meta in controls.items()}

    def receipt(prior):
        record = json.loads(prior) if prior is not None else dict(publisher=j.info, checked=now())
        return encode(dict(common, manifest=refs['manifest'], controls=checked,
                           publisher=record['publisher'], checked=record['checked'],
                           publication_pending=False, readback='VERIFIED'))

    refs['receipt'], _ = store('readback.json', receipt)
    if write:
        j.state.clear()
        j.state.update(json.loads(expected['state']))
    return refs


def consistent(j, status):
    """Read-only. A missing acknowledgement or stale summary needs publication."""
    try:
        _project(j, status, False)
    except Stale:
        return False
    return True


def publish(j, status):
    """Idempotently publish the controller's verified checkpoint revision."""
    return _project(j, status, True)
