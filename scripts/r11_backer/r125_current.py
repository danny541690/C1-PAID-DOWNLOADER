"""Resolve CURRENT through the same reserved successor operation as the R12.5 Master."""
import argparse
import json

from . import r125_controller as io
from .cross_run_ledger import DriveJournal
from .drive_pilot import token
from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .r122_intake import Drive, require, roots

CURRENT="r125_current"
FORMAT="R125_CURRENT_V1"


def journal(drive):
    work,_=roots(drive)
    r125=drive.child(work,"R12_5",folder=True)["id"]
    control=drive.child(r125,"CONTROL",folder=True)["id"]
    return DriveJournal(drive.child(control,"B00_MASTER",folder=True)["id"],drive.access)


def pointer(head, *, predecessor, identity, manifest, audit, terminal):
    return {"format":FORMAT,"sequence":head["sequence"]+1,"master_file_id":head["next_id"],"previous":predecessor,
            "identity":identity,"manifest":manifest,"independent_audit":audit,"terminal_state":terminal["state"],
            "remaining":terminal["remaining"]}


def resolve(drive, master_journal):
    current=master_journal.head()
    require(current is not None,"R125_CURRENT_MASTER_NOT_PRESENT")
    p=current["state"].get(CURRENT)
    if not p:
        return current,None
    require(p["format"]==FORMAT and p["sequence"]==current["sequence"] and
            current["previous"]==p["previous"]["sha256"] and master_journal.load(p["master_file_id"],p["sequence"])==current,
            "R125_CURRENT_NOT_THE_LEGAL_HEAD")
    audit=io.read(drive,p["independent_audit"])
    manifest=io.read(drive,p["manifest"])
    require(audit["identity"]==p["identity"]==manifest["identity"]==current["state"]["terminal_fact"]["identity"] and
            audit["payload"]["manifest"]==p["manifest"] and audit["payload"]["pass"] is True and
            p["remaining"]==current["state"]["terminal_fact"]["remaining"],"R125_CURRENT_UNAUDITED_POINTER")
    if mark := current["state"].get("r125_bronze_repair"):
        require(mark["identity"]==p["identity"] and mark["audit"]==p["independent_audit"] and
                mark["task_id"]==manifest["payload"]["task_id"] and
                all(x["policy"]=="BRONZE_ONLY" and x["raw_entries"]==0 for x in (mark,audit["payload"],manifest["payload"])),
                "R125_CURRENT_BRONZE_SCOPE_OR_AUDIT_MISMATCH")
    return current,p


def publish(drive, master_journal, previous, state, expected):
    if (latest:=master_journal.head())!=previous:
        require(latest["state"].get(CURRENT)==expected,"R125_CURRENT_COMPETING_MASTER")
        return latest
    require(state[CURRENT]==expected and expected["master_file_id"]==previous["next_id"] and
            previous["sequence"]+1==expected["sequence"],"R125_CURRENT_COMMIT_FENCE")
    winner=master_journal.append_and_load(previous,state)
    require(winner["state"]==state and winner["previous"]==digest(encode(previous)),"R125_CURRENT_CAS_WINNER")
    return winner


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--require-current",action="store_true")
    args=parser.parse_args()
    with recovery_policy():
        drive=Drive(token())
        state,p=resolve(drive,journal(drive))
    require(p or not args.require_current,"R125_CURRENT_NOT_YET_PUBLISHED")
    print(json.dumps({"master_sequence":state["sequence"],"current":p}))

if __name__=="__main__":
    main()
