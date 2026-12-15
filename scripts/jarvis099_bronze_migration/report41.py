"""Private 41-item outcome table derived from the replayed canonical ledger."""
import csv
import io
from collections import Counter
from uuid import uuid4

from journal import TASK, encode, now, require, sha


def _next(state, legacy, attempts):
    if state == 'VERIFIED':
        return '保留收據與目的副本，僅供對帳。'
    if legacy:
        return ('僅限只讀核對原操作標記與可信目的 ID。未取得舊請求未生效的獨立證據'
                '及另行授權前，禁止重新複製。')
    if attempts >= 3:
        return '預留已達上限。只讀核對固定目的 ID 及候選，不得再送出複製請求。'
    if state == 'COPY_RESULT_UNKNOWN':
        return '先直接讀取原預留 ID，核對標記及全部候選。任何新請求均須重新授權及預留次數。'
    return '查明阻礙並再次核對來源指紋、權限及目的候選，保留原計畫與預留 ID。'


def _row(s, sid, case, current, receipt, events):
    source, old = case['source'], case['original']
    legacy = old['state'] == 'COPY_RESULT_UNKNOWN'
    verified = current['state'] == 'VERIFIED'
    attempts = current['attempts']
    require(source['id'] == old['id'] == current['id'] == sid
            and (events[-1] if events else old) == current
            and old['attempts'] <= attempts <= 3, 'report_identity')
    posts = Counter(e['post'] for e in events)
    # The pre-repair UNKNOWN consumed a reservation without a confirmed outcome.
    # A later read-only adoption does not rewrite that historical observation.
    uncertain = int(legacy) + posts['uncertain']
    require(set(posts) <= {'none', 'confirmed', 'uncertain'}
            and posts['confirmed'] + uncertain <= attempts, 'report_post_budget')
    preflight = case.get('preflight') or {}
    obs = current.get('observation') or preflight
    target_chain = preflight.get('ancestry', {}).get('target') or []
    folder_caps = target_chain[-1].get('capabilities', {}) if target_chain else {}
    source_caps = preflight.get('source', {}).get('capabilities', {})
    auth = current.get('authorization') or {}
    original = case['original_predecessor']
    predecessor = auth.get('current_predecessor', original)
    parents = source['parents']
    require(len(parents) == 1 and (not verified or current.get('target_id')), 'report_target')
    return dict(
        case_no=case['case_no'], source_id=sid, source_name=source['name'], path=source['path'],
        source_parent=parents[0], bytes=int(source['size']), sha256=source['sha256Checksum'],
        md5=source['md5Checksum'], frozen_version=source['version'], modified=source['modifiedTime'],
        observed_version=obs.get('source_version'), quality=old.get('quality', 'UNKNOWN'),
        preflight_version=preflight.get('source_version'), can_copy=source_caps.get('canCopy'),
        can_list=folder_caps.get('canListChildren'), can_add=folder_caps.get('canAddChildren'),
        preflight_decision=preflight.get('decision'), preflight_phase=preflight.get('phase'),
        preflight_http=preflight.get('http'), preflight_reason=preflight.get('reason'),
        old_state=old['state'], new_state=current['state'],
        old_attempts=old['attempts'], new_attempts=attempts, remaining_budget=3 - attempts,
        confirmed_posts=posts['confirmed'], uncertain_posts=uncertain,
        historical_uncertain_posts=int(legacy), post_upper_bound=posts['confirmed'] + uncertain,
        actions=case['actions'], reserved_target_id=case.get('reserved_target_id'),
        verified_target_id=current.get('target_id') if verified else None,
        reserved_unused=obs.get('reserved_unused'), parent=case['parent'], old_op=old.get('op'),
        op=case['op'], old_phase=old.get('phase'), old_http=old.get('http'), old_reason=old.get('reason'),
        old_copy_error=old.get('copy_error'), http=current.get('http'), reason=current.get('reason'),
        phase=current.get('phase'), grade=current.get('grade'),
        original_predecessor=original, current_predecessor=predecessor, latest_receipt=receipt,
        audit_generation=s.get('audit',{}).get('generation'),
        plan=s['plan'], plan_hash=s['plan_hash'], round=s['round'],
        evidence_sha256=sha(encode(events)), event_count=len(events),
        next_action=_next(current['state'], legacy, attempts))


def _cell(value):
    if isinstance(value, (dict, list, tuple)):
        return encode(value).decode()
    # Preserve exact unescaped values in the private JSON document.
    if isinstance(value, str) and value.lstrip().startswith(('=', '+', '-', '@')):
        return "'" + value
    return value


def _csv(rows):
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows({k: _cell(v) for k, v in row.items()} for row in rows)
    return stream.getvalue().encode('utf-8-sig')


def save_report(j, cases, latest, predecessors, events):
    """Write private evidence, then stage both refs together for the publisher."""
    j.guard()
    s = j.r['repair41']
    require(len(cases) == 41 and {int(c['case_no']) for c in cases.values()} == set(range(1, 42)),
            'report_scope')
    order = sorted(cases, key=lambda k: int(cases[k]['case_no']))
    rows = [_row(s, key, cases[key], latest[key], predecessors[key], events.get(key, []))
            for key in order]
    totals = Counter(row['new_state'] for row in rows)
    summary = dict(cases=len(rows), states=dict(totals), verified=totals['VERIFIED'],
                   bytes=sum(row['bytes'] for row in rows),
                   verified_bytes=sum(row['bytes'] for row in rows if row['new_state'] == 'VERIFIED'),
                   confirmed_posts=sum(row['confirmed_posts'] for row in rows),
                   uncertain_posts=sum(row['uncertain_posts'] for row in rows),
                   historical_uncertain_posts=sum(row['historical_uncertain_posts'] for row in rows))
    raw = _csv(rows)
    name = f"{TASK}-R41-{j.info['run_id']}-{uuid4().hex}.csv"
    item = j.d.create(j.folder, name, raw, 'text/csv')
    require(item['parents'] == [j.folder] and item['name'] == name and item['mimeType'] == 'text/csv'
            and item['ownedByMe'] and not item['shared'] and not item['trashed']
            and j.d.read(item['id']) == raw, 'report_csv_readback')
    ref = dict(id=item['id'], name=name, sha256=sha(raw), bytes=len(raw))
    report = dict(task_id=TASK, schema='repair41-report-v1', created=now(), run=j.info,
                  quality='COPY_INTEGRITY_ONLY', raw=False, pit=False, csv=ref,
                  audit_generation=s.get('audit',{}).get('generation'),
                  audit_report=s.get('audit',{}).get('report'),
                  summary=summary, rows=rows, events={key: events.get(key, []) for key in order},
                  **{k: s.get(k) for k in ('plan', 'plan_hash', 'round', 'run_history', 'fixture',
                                          'draft', 'baseline_digest', 'verified_digest')})
    proof = j.blob('repair41-report', report)
    s.update(csv=ref, report=proof)
