"""JARVIS shared 15-minute tick. No external dispatch, no model calls.
Only an explicitly dispatched first job may open a root. Later ticks can consume
a committed CONTINUE or a clean expired read checkpoint under a new fenced lease.
"""
import json, os, re, subprocess, sys, time
from . import qa007 as hub
from .qa007_store import (REPO, BRANCH, PROJECT, SCOPE, POLICY, Drive, digest, need,
                          descend, child, sha, private, Stop)
from .qa007_scope import DOC, HISTORY, GATE, inv

PIN = "9533410c528c860a0c7f5c8c1ac47ddd89a1982d"
FLOW = ".github/workflows/jarvis-hub.yml"

def admit(e, git):
    sha1=e["QA_REVISION"]
    need(re.fullmatch("[0-9a-f]{40}",sha1) and e["GITHUB_REPOSITORY"]==REPO and
         e["GITHUB_REF"]=="refs/heads/main" and e["GITHUB_EVENT_NAME"] in
         ("workflow_dispatch","schedule") and e["GITHUB_WORKFLOW_REF"]==
         REPO+"/"+FLOW+"@refs/heads/main" and e["GITHUB_RUN_ATTEMPT"]=="1" and
         e["GITHUB_RUN_ID"].isdecimal() and e["QA_ENABLED_SHA"]==sha1, "PULSE_REF")
    need(git("rev-parse","HEAD")==sha1 and git("show","-s","--format=%P","HEAD")==PIN
         and git("show","-s","--format=%P","HEAD^")==hub.PREVIOUS_SHA
         and git("show","-s","--format=%P","HEAD^^")==hub.BASE, "PULSE_VERSION")
    need(not git("status","--porcelain"),"PULSE_TREE")
    for line in git("diff","--no-renames","--name-status",PIN,"HEAD").splitlines():
        op,path=line.split("\t")
        need(op in ("A","M") and re.fullmatch(
            r"bronzeqa/(?:AGENTS\.md|qa007(?:_store|_pulse|_fix)?\.py)|bronzeqa_tests/test_qa007_r3\.py",path),
            "PULSE_SCOPE")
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

def plan(d,p,revision,tick,manual,ended=None):
    if d.children(p,"QA007_CURRENT.json"):return "CLOSED",None
    snap=digest(["R3",revision,DOC,HISTORY,GATE])
    dirs=[x for x in d.children(p) if x["name"].startswith(snap+"-")]
    if not dirs:
        if not manual:return "NOT_STARTED",None
        # A second code revision cannot implicitly reset a campaign budget.
        need(not any(x["name"].startswith("R3-CAMPAIGN-") for x in d.children(p)),
             "EXISTING_CAMPAIGN")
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
    if any(k.startswith("BLOCKED-") for k in names):return "BLOCKED",None
    decision=choose(tail,time.time())
    if decision not in ("CONTINUE","RECOVER"):return decision,None
    if not (ended or terminal)(tail["tick"]):return "WAIT_WORKER",None
    return decision,(snap,run,tail["job"]+1,decision=="RECOVER")

def pulse(e,d,revision):
    cp,state,_,_,_,_=hub.locate(d)
    inv.pinned(hub.encode(cp),"checkpoint")
    inv.pinned(hub.encode(state),"state")
    p=descend(d,cp["shared_folder_id"],"Tasks",PROJECT)
    need(sha(p.encode())==SCOPE,"PULSE_PROJECT")
    tick=e["GITHUB_RUN_ID"]
    action,args=plan(d,p,revision,tick,e["GITHUB_EVENT_NAME"]=="workflow_dispatch")
    if not args:return action
    snap,run,n,recover=args
    if n==1:
        # Stable campaign marker. An interrupted bootstrap is never recreated by cron.
        from .qa007_store import fixed,encode
        fixed(d,d.generate_ids(1)[0],p,"R3-CAMPAIGN-"+revision+".json",
              encode(dict(root=run,snapshot=snap,commit=revision,raw_authorized=False)))
    marker=json.loads(child(d,p,"R3-CAMPAIGN-"+revision+".json"))
    need(marker==dict(root=run,snapshot=snap,commit=revision,raw_authorized=False),"PULSE_MARKER")
    env=dict(commit=revision,branch=BRANCH,repo=REPO,run=run,attempt=1,policy=POLICY,
             url="https://github.com/"+REPO+"/actions/runs/"+run,raw_authorized=False)
    return ("CONTINUE" if hub.execute(d,env,n,tick=tick,recover=recover)
            else "TERMINAL_CHECK_RECEIPT")

def main():
    os.umask(0o077)
    try:
        revision=admit(os.environ,lambda *a:subprocess.check_output(["git",*a]).decode().strip())
        if sys.argv[1:]==["--verify"]:return
        need(sys.argv[1:]==["--tick"],"PULSE_ARGUMENT")
        result=pulse(os.environ,Drive(),revision)
        print("QA007_R3",result)
        if result in ("BLOCKED","RECONCILE_ONLY","LIMIT"):sys.exit(1)
    except Exception as exc:
        print("QA007_R3_BLOCKED",hub.safe(exc))
        sys.exit(1)
if __name__=="__main__":main()
