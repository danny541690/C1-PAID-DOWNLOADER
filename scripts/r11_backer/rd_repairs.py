"""Keep the original failure identity through a bounded physical repair."""

from . import rd_contracts, rd_governance as gov
from .release_rehearsal import require


def staged_original_matches(row, witnesses):
    item = row["item"]
    witness = witnesses[item["dataset"]].get("reusable_capture")
    if not witness:
        return False
    return any(child["parameters"] == witness["query"] for child in rd_contracts.adjust(item, witnesses))


def reconcile(runtime, control, selected, witnesses, *, target):
    roster = gov.document(runtime.sealed, runtime.rd["evidence_folder_id"], gov.REPAIRS, runtime.rd["repair_roster"])
    require(roster["spec_sha256"] == gov.SPEC_SHA and roster["master"] == runtime.rd["master"], "RD_ROSTER_MASTER_BINDING")
    rows = roster["repairs"]
    if stream := runtime.rd.get("stream"):
        extra = gov.document(runtime.sealed, runtime.rd["evidence_folder_id"], gov.STREAM_REPAIRS, stream["additional_repairs"])
        require(extra["master"] == stream["master"] and extra["spec_sha256"] == gov.SPEC_SHA, "RD_STREAM_ROSTER_BINDING")
        rows = list({r["item"]["request_id"]: r for r in [*rows, *extra["repairs"]]}.values())
    require(len({row["item"]["request_id"] for row in rows}) == len(rows), "RD_ROSTER_DUPLICATE_PARENT")
    new_option_witness = witnesses.get(rd_contracts.OPTIONS, {})
    reopen = (set(new_option_witness.get("reopen_parent_ids", [])) - set(control.get("rd_option_repairs_acted", [])) -
              set(control.get("rd_repairs_fixed", [])))
    checked = set(control.get("rd_repairs_acted", [])) - reopen
    candidates = [r for r in rows if r["item"]["request_id"] not in checked and r["item"]["dataset"] in witnesses
                  and r["incident"]["code"] in rd_contracts.DETERMINISTIC | {"RD_DATASET_CONTRACT_ISOLATED"}]
    candidates.sort(key=lambda row: (not staged_original_matches(row, witnesses), row["item"]["request_id"] not in reopen))
    repaired, parents = [], 0
    budget = max(20 if new_option_witness.get("revision") == rd_contracts.OPTION_REPAIR else 8, target // 20)
    seen = {row["request_id"] for row in selected}
    if len(selected) >= 1024:
        return [], not candidates
    for row in candidates:
        item, incident = row["item"], row["incident"]
        parent = {"request_id": item["request_id"], "error_id": incident["error_id"],
                  "original_contract_version": item["contract_version"], "original_query": item["parameters"],
                  "original_status": row.get("state", "REPAIR"),
                  "origin_batch": row["ordinal"], "evidence_file_id": row["error_file_id"], "evidence_sha256": row["error_sha256"]}
        fragments = rd_contracts.adjust(item, witnesses, repair=parent)
        if len(fragments) == 1 and fragments[0]["request_id"] == item["request_id"]:
            continue
        if seen.intersection(x["request_id"] for x in fragments) or len(repaired) + len(fragments) > min(budget, 1024 - len(selected)):
            continue
        repaired.extend(x | {"legacy_repair": True} for x in fragments)
        seen.update(x["request_id"] for x in fragments)
        parents += 1
    return repaired, parents == len(candidates)


def seed_circuit(runtime, committed, witnesses, report):
    roster = gov.document(runtime.sealed, runtime.rd["evidence_folder_id"], gov.REPAIRS, runtime.rd["repair_roster"])
    circuit = dict(committed)
    for row in roster["repairs"]:
        item, incident = row["item"], row["incident"]
        if item["dataset"] not in witnesses and item["dataset"] in report["datasets"] and incident["code"] in rd_contracts.DETERMINISTIC:
            rd_contracts.mark_failure(circuit, item, incident["code"])
    return circuit
