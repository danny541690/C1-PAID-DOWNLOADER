"""JARVIS shared 15-minute tick. No external dispatch, no model calls.
R3.2 only consumes the existing anchored R3.1 campaign. No bootstrap.
"""
import json, os, re, subprocess, sys, time
from . import qa007 as hub
from .qa007_store import (REPO, BRANCH, PROJECT, SCOPE, POLICY, Drive, digest, need,
                          descend, child, sha, private, Stop)
from .qa007_scope import DOC, HISTORY, GATE, inv

PIN = "9533410c528c860a0c7f5c8c1ac47ddd89a1982d"
FLOW = ".github/workflows/jarvis-hub.yml"

DEPLOY_BASE = "f4d9ccf0766c6f3db32370e8406e44d63226e835"
WORKER_BASE = "f2c81c735b7e2589c64af1511ff2f205331d38bb"
R3 = "338595e3600c539a61c7eee8ea83b66f6ccf9307"
CHANGES = {"bronzeqa/AGENTS.md", "bronzeqa/qa007_pulse.py", "bronzeqa/qa007.py",
           "bronzeqa/qa007_store.py", "bronzeqa_tests/test_qa007_r3.py"}


def deployment_push(e, event):
    return (e["GITHUB_EVENT_NAME"] == "push" and event.get("before") == DEPLOY_BASE
            and event.get("ref") == "refs/heads/main" and not event.get("forced", True)
            and not event.get("created", True) and not event.get("deleted", True)
            and event.get("after") == e["GITHUB_SHA"]
            and event.get("repository", {}).get("full_name") == REPO)


def admit(e, git):
    sha1 = e["QA_REVISION"]
    need(re.fullmatch("[0-9a-f]{40}", sha1) and e["GITHUB_REPOSITORY"] == REPO
         and e["GITHUB_REF"] == "refs/heads/main" and e["GITHUB_EVENT_NAME"] in
         ("push", "workflow_dispatch", "schedule") and e["GITHUB_WORKFLOW_REF"] ==
         REPO + "/" + FLOW + "@refs/heads/main" and e["GITHUB_RUN_ATTEMPT"] == "1"
         and e["GITHUB_RUN_ID"].isdecimal(), "PULSE_REF")
    if e["GITHUB_EVENT_NAME"] == "push":
        with open(e["GITHUB_EVENT_PATH"], encoding="utf-8") as src:
            need(deployment_push(e, json.load(src)), "UNAPPROVED_PUSH")
    need(git("rev-parse", "HEAD") == sha1, "PULSE_VERSION")
    for rev, parent in (("HEAD", WORKER_BASE), ("HEAD^", R3), ("HEAD^^", PIN),
                        ("HEAD^^^", hub.PREVIOUS_SHA), ("HEAD^^^^", hub.BASE)):
        need(git("show", "-s", "--format=%P", rev) == parent, "PULSE_VERSION")
    need(not git("status", "--porcelain"), "PULSE_TREE")
    delta = git("diff", "--no-renames", "--name-status", WORKER_BASE, "HEAD")
    need(set(delta.splitlines()) == {"M\t"+f for f in CHANGES} |
         {"A\tbronzeqa/qa007_recovery.py", "A\tbronzeqa_tests/test_qa007_recovery.py"}, "PULSE_SCOPE")
    return sha1


def choose(tail, now, orphan=False):
    state=tail["state"]
    if state in ("TERMINAL","BLOCKED"): return state
    if orphan: return "RECONCILE_ONLY"
    if not 1<=tail["job"]<POLICY["max_jobs"]: return "LIMIT"
    if state=="CONTINUE":
        need(tail["next_job"]==tail["job"]+1 and tail["processed"]>0,"BAD_HANDOFF")
        return "CONTINUE"
    if state not in ("BATCH","FROZEN","PRIORITY"):return "RECONCILE_ONLY"
    if now<=tail["lease_until"]+900:return "WAIT_LEASE"
    return "RECOVER"

def terminal(run):
    need(str(run).isdecimal(),"PREV_RUN_ID")
    raw=subprocess.check_output(["gh","api",f"repos/{REPO}/actions/runs/{run}"],
                                timeout=30,stderr=subprocess.DEVNULL)
    v=json.loads(raw)
    return (str(v["id"])==str(run) and v["path"]==FLOW and v["head_branch"]=="main"
            and v["status"]=="completed" and v["run_attempt"]==1
            and v["conclusion"] in ("success","failure","cancelled","timed_out"))

def plan(d,p,revision,tick,allow_start,ended=None):
    if d.children(p,"QA007_CURRENT.json"):return "CLOSED",None
    snap=digest(["R3",revision,DOC,HISTORY,GATE])
    dirs=[x for x in d.children(p) if x["name"].startswith(snap+"-")]
    if not dirs:
        # Neither a lost bootstrap response nor a changed release resets the campaign.
        if any(x["name"].startswith("R3-CAMPAIGN-") for x in d.children(p)):
            return "RECONCILE_ONLY", None
        if not allow_start:return "NOT_STARTED",None
        return "START",(snap,tick,1,False)
    need(len(dirs)==1,"AMBIGUOUS_ROOT")
    name=dirs[0]["name"]
    run=name[len(snap)+1:]
    need(run.isdecimal() and private(dirs[0]),"BAD_ROOT")
    folder=descend(d,p,name)
    root=json.loads(child(d,folder,"B00-ROOT.json"))
    need(root["snapshot"]==snap and root["env"]["run"]==run and
         root["env"]["commit"]==revision and root["env"]["raw_authorized"] is False,"ROOT_CHANGED")
    names=[v["name"] for v in d.children(folder)]
    need(len(names)==len(set(names)),"DUPLICATE_NAMES")
    checkpoints=sorted(k for k in names if re.fullmatch(r"CHECKPOINT-[0-9]{6}\.json",k))
    if not checkpoints:return "RECONCILE_ONLY",None
    tail=json.loads(child(d,folder,checkpoints[-1]))
    need(tail["snapshot"]==snap and tail["raw_authorized"] is False,"TAIL_CHANGED")
    if tail["state"]=="BLOCKED":return "BLOCKED",None
    if any(k.startswith("BLOCKED-") for k in names) and not tail.get("executor"):
        return "RECONCILE_ONLY",None
    if tail["state"]=="TERMINAL":
        # A crash between TERMINAL and its private disposition needs reconciliation.
        if "CANDIDATE_ONLY.json" not in names or len(tail["artifacts"]) != 1:
            return "RECONCILE_ONLY", None
        disposition=json.loads(child(d,folder,"CANDIDATE_ONLY.json"))
        receipt=tail["artifacts"][0]
        link=disposition["checkpoint"]
        need(receipt["name"]=="RECEIPT.json" and disposition["receipt"]==receipt
             and disposition["raw_authorized"] is False and link["name"]==checkpoints[-1]
             and link["id"]==hub.one(d,folder,checkpoints[-1])
             and link["sha256"]==digest(tail) and receipt["id"]==hub.one(d,folder,receipt["name"]),
             "TERMINAL_LINK")
        result=json.loads(child(d,folder,receipt["name"],receipt["sha256"]))
        need(result["snapshot"]==snap and result["run"]==run and result["commit"]==revision
             and result["processed"]==tail["processed"] and result["raw_authorized"] is False,
             "TERMINAL_RECEIPT")
        if result["execution"]!="SCAN_ENDED" or result["unprocessed"]:
            return "PARTIAL_STOP",None
    decision=choose(tail,time.time())
    if decision not in ("CONTINUE","RECOVER"):return decision,None
    if not (ended or terminal)(tail["tick"]):return "WAIT_WORKER",None
    return decision,(snap,run,tail["job"]+1,decision=="RECOVER")

def pulse(e,d,revision):
    # Keep the original bootstrap contract solely for isolated regression fixtures.
    need(not isinstance(d, Drive), "BOOTSTRAP_DISABLED")
    cp,state,_,_,_,_=hub.locate(d)
    inv.pinned(hub.encode(cp),"checkpoint")
    inv.pinned(hub.encode(state),"state")
    p=descend(d,cp["shared_folder_id"],"Tasks",PROJECT)
    need(sha(p.encode())==SCOPE,"PULSE_PROJECT")
    tick=e["GITHUB_RUN_ID"]
    action,args=plan(d,p,revision,tick,e["GITHUB_EVENT_NAME"]=="push")
    if not args:return action
    snap,run,n,recover=args
    if n==1:
        # Establish read-only dependencies before recording any new intent.
        hub.predecessor(d,p)
        current=json.loads(child(d,descend(d,cp["shared_folder_id"],"Tasks",
                                           "FD-BRONZE-DAILY-001","R3_RUNS"),"CURRENT.json"))
        need(current["active"] is None and current["revision"]==9
             and current["latest"]["run"]=="49972575963"
             and current["latest"]["status"]=="FINISHED" and current["raw_authorized"] is False,
             "NEW_DAILY_REBASE_REQUIRED")
        # Stable campaign marker. An interrupted bootstrap is never recreated by cron.
        from .qa007_store import fixed,encode
        fixed(d,d.generate_ids(1)[0],p,"R3-CAMPAIGN-"+revision+".json",
              encode(dict(root=run,snapshot=snap,commit=revision,raw_authorized=False)))
    marker=json.loads(child(d,p,"R3-CAMPAIGN-"+revision+".json"))
    need(marker==dict(root=run,snapshot=snap,commit=revision,raw_authorized=False),"PULSE_MARKER")
    env=dict(commit=revision,branch=BRANCH,repo=REPO,run=run,attempt=1,policy=POLICY,
             url="https://github.com/"+REPO+"/actions/runs/"+run,raw_authorized=False)
    more=hub.execute(d,env,n,tick=tick,recover=recover)
    if more:
        return "CONTINUE"
    verdict,_=plan(d,p,revision,tick,False)
    need(verdict in ("TERMINAL","CLOSED","PARTIAL_STOP"),"FINAL_RECEIPT_MISSING")
    return verdict

def main():
    os.umask(0o077)
    try:
        revision=admit(os.environ,lambda *a:subprocess.check_output(["git",*a]).decode().strip())
        if sys.argv[1:]==["--verify"]:return
        need(sys.argv[1:]==["--tick"],"PULSE_ARGUMENT")
        from .qa007_recovery import resume
        result=resume(os.environ,Drive(),revision,terminal)
        print("QA007_R32",result)
        if result in ("BLOCKED","RECONCILE_ONLY","LIMIT","PARTIAL_STOP"):sys.exit(1)
    except Exception as exc:
        print("QA007_R32_BLOCKED",hub.safe(exc))
        sys.exit(1)
if __name__=="__main__":main()
