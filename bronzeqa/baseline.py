"""Read-only, fail-closed reconstruction of the R4.1 source-to-target map.

The parent passes state & checkpoint from journal.locate() and Drive.read. Use the
migration modules of the audited repository, never a copy operation or publisher.
No production write, no user-specific Drive ID and no fallback to the old inventory.
A new revision requires new reviewed control digests.
"""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
import csv
import hashlib
import io
import json

READER_COMMIT = "0068c603d8fb71832b9b5bfeb808c83c602e8501"
STATE = "c6551b35d77aa5273d9797f6d1cb5c9420bb6aed2c70a860eb101deedd397568"
CHECKPOINT = "2de3076c635d9c6c8ec4327908b85d0f71638eb9cfdb9165b54a05ff4e5b1138"
PLAN = "92bef2729bd14f6067f4c33086d410304d118ac5570211901854aad59d06a018"
PROTECTED = "6ab1c0ea02d6314521f1d107fcba0dfedb4fdab6b955824b43bac3b506fd763d"
MAPPING_SHA256 = "7e172fe8d27e64fa4777da3b024a5116a63ff5306bad824b3ad2440fcf57a5e0"
UNCONFIRMED = "ef491dcafd733f1c6f896128ea694d25fd7da167aca3d015a92958a95821b0ab"


def _require(ok, code):
    if not ok:
        raise ValueError(code)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _json(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _controls(state, cp):
    _require(_sha(_json(state)) == STATE, "state_changed")
    _require(_sha(_json(cp)) == CHECKPOINT == state["checkpoint_sha256"], "checkpoint_changed")
    r = cp["r3"]
    s = r["repair41"]
    _require(cp["revision"] == state["checkpoint_revision"] == 5232 and
             cp["status"] == state["status"] == "PARTIAL_HOLD" and
             not cp["raw_entry_permitted_by_this_task"] and
             cp["task_id"] == state["active_task_id"] == "FD-BRONZE-MIG-001" and
             cp["source_read_only"] and cp["total_eligible_original_files"] == 205077 and
             not r.get("inflight") and not s.get("inflight") and
             s["phase"] == "publication_pending" and
             s["sha"] == READER_COMMIT and s["plan_hash"] == PLAN and
             s["verified_digest"] == PROTECTED == s["verified_digest_after"] and
             r["counts"] == state["counters"] and r["by_lane"] == state["by_lane"],
             "migration_scope")


def _bind(mapping, used, source, target):
    _require(type(source) is str and type(target) is str and source and target and
             source != target and source not in mapping and target not in used
             and source not in used and target not in mapping, "duplicate_or_overlapping_id")
    mapping[source] = target
    used.add(target)


def _protected(reader, plan):
    """Read each signed-by-digest R4.1 shard once, in pinned source-ID order."""
    mapping, used, tree = {}, set(), hashlib.sha256()
    refs = plan["protected"]
    _require(len(refs) == len({ref["id"] for ref in refs}) == 21, "shard_count")
    prev = ""
    with ThreadPoolExecutor(max_workers=4) as pool:
        for shard in pool.map(reader.load, refs):
            for line in shard:
                sid, _, tid, _, _, _ = line
                _require(prev < sid, "protected_order")
                _bind(mapping, used, sid, tid)
                tree.update(_json(line) + b"\n")
                prev = sid
    _require(tree.hexdigest() == PROTECTED and len(mapping) == 205036, "protected_mapping")
    return mapping, used


def _case_evidence(reader, draft, mapping, used, p):
    sidecar = draft["sidecar"]
    for key, pin in (("spec", p.SPEC), ("trace", p.TRACE)):
        ref = sidecar[key]
        raw = reader.d.read(ref["id"])
        _require(len(raw) == ref["bytes"] and _sha(raw) == pin == ref["sha256"], "sidecar_changed")
    trace = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    _require(len(trace) == 41 and
             p.digest(sorted(row["source_id"] for row in trace)) == p.CASES, "case_set")
    refs = {c["original_predecessor"]["ref"]["id"]: c["original_predecessor"]["ref"]
            for c in draft["cases"].values()}
    with ThreadPoolExecutor(max_workers=4) as pool:
        original = dict(zip(refs, pool.map(reader.load, refs.values())))
    cases, latest = {}, {}
    for row in trace:
        sid = row["source_id"]
        _require(sid not in mapping and sid not in used, "case_overlap")
        case = draft["cases"][sid]
        predecessor = case["original_predecessor"]
        ref, idx = predecessor["ref"], predecessor["index"]
        _require(refs[ref["id"]] == ref and type(idx) is int and idx >= 0, "case_pointer")
        old = original[ref["id"]]["receipts"][idx]
        _require(old == case["original"] and p.digest(old) == predecessor["sha256"], "prior_receipt")
        cases[sid] = p.original_case(row, case["source"], old, (ref, idx))
        latest[sid] = old
    # Gate uses by_id only as a guard on source identifiers in this compact path.
    return dict(cases=cases, latest=latest, by_id=dict.fromkeys(mapping.keys() | cases.keys()),
                sidecar=sidecar, verified=PROTECTED, targets=used)


def get_mapping(state, checkpoint, download):
    """Return only 205,076 VERIFIED pairs for revision 5232. download(id) -> bytes.

    This reconstructs the protected prefix from 21 immutable slices, rechecks all
    41 predecessor rows, and replays the 13 repair batches with the original Gate.
    The single unknown copy must stay unassigned. Parent checks live metadata,
    hashes, parent folders, the original inventory join and control drift.
    """
    _controls(state, checkpoint)
    import audit41
    import plan41 as p
    import repair41
    from gate41 import Gate
    reader = p.Reader(SimpleNamespace(read=download), checkpoint, {"sha": READER_COMMIT})
    r = reader.r
    s = r["repair41"]
    plan, draft = reader.load(s["plan"]), reader.load(s["draft"])
    base = reader.load(plan["base"])
    _require(p.digest(plan) == PLAN and plan["sha"] == READER_COMMIT and
             p.digest(base) == s["baseline_digest"] == p.BASE and
             draft["owner"] == base["r3"]["owner"] and
             plan["draft"] == s["draft"] and plan["fixture"] == s["fixture"] and
             plan["round"] == s["round"] and
             p.digest(dict(ledger_pages=r["ledger_pages"],ledger_tail=r["ledger_tail"][:30],
                           pilots=r["pilots"])) == p.PREFIX, "repair_ancestry")
    repair41.validate_fixture(reader.load(s["fixture"]), r["evidence_folder"], READER_COMMIT)
    audit = s["audit"]
    _require(audit["binding"] == audit41._scope(reader, PLAN, p.head(r)) and
             audit["generation"] == audit41._generation(audit) and
             audit["done"] and audit["status"] == checkpoint["status"] and
             audit["totals"] == audit41._totals(reader) and
             not audit["raw"] and not audit["pit"] and
             reader.load(audit["report"]) == {k:v for k,v in audit.items() if k!="report"},
             "audit_proof")
    mapping, used = _protected(reader, plan)
    evidence = _case_evidence(reader, draft, mapping, used, p)
    gate = Gate(reader, evidence, draft, plan)
    tail = r["ledger_tail"][30:]
    _require(len(tail) == len({ref["id"] for ref in tail}) == 13 and
             tail[-1] == r["last_receipt"], "repair_tail")
    for ref in tail:
        gate.advance(reader.load(ref), ref)
    blocked = []
    for sid, item in gate.latest.items():
        _require(gate.events[sid] and item["id"] == sid, "missing_or_wrong_receipt")
        if item["state"] == "VERIFIED":
            _bind(mapping, used, sid, item["target_id"])
        else:
            _require(item["state"] == "COPY_RESULT_UNKNOWN" and not item.get("target_id") and
                     item["attempts"] == 1 and _sha(sid.encode()) == UNCONFIRMED,
                     "unexpected_hold")
            blocked.append(sid)
    _require(len(blocked) == 1 and len(mapping) == r["counts"]["verified"] == 205076 and
             used == gate.used and not used.intersection(evidence["by_id"]), "mapping_census")
    for label in ("hold", "missing"):
        _require(list(audit41._rows(reader, audit["refs"][label], audit["generation"], label))
                 == blocked, "hold_disagreement")
    _require(_sha(_json(mapping)) == MAPPING_SHA256, "mapping_changed")
    return mapping
