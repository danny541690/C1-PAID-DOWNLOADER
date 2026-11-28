"""Bind the Bronze revision, frozen workflow inventory, and tested deployment."""

import json
import os
from pathlib import PurePosixPath
import re
import subprocess

from .bronze_capture import POLICY
from .final_readiness_v2 import original, private_path
from .integration_pilot import digest
from .release_rehearsal import require
from .test_archive import GitHub

SPEC_SHA = "4c6d54e1e3dbf019966156d0b1d4f25a494d5557bf15d7f7c7c6f4f289736a78"
SPEC_FILE = "1LD1VqrBdNzc_9HRcAMKr4Tq_ZUjyijJB"
SPEC_NAME = "R12_1_V26_RB_BRONZE_CAPTURE_AND_FULL_HISTORY.md"
DEPLOY_TAG = "r12-v26rb-production"
R_REPORT = "1QpXdRp8cNDvMM8xhFrfH9QROj5AdmxqX"
R_SHA = "83165826557e04a8459821dee75213a03bb31a86089c7b310d3216413f6bd71e"
R_RUN = 46131624269
R_ORIGIN = 46131270654
R_COMMIT = "c899409fe049aa5fa575d55bece9dcc99517d7f1"
RB_MARKER = "[r12-v26rb-integration]"
FREEZE_MODULES = ("scripts.r11_backer.final_readiness_v2 G", "scripts.r11_backer.autonomous_closeout_v25 ",
                  "scripts.r11_backer.executable_closeout_v26 ")
FINMIND_SECRET = re.compile(r"secrets\[['\"]([A-Za-z0-9_]*FINMIND[A-Za-z0-9_]*)['\"]\]|secrets\.([A-Za-z0-9_]*FINMIND[A-Za-z0-9_]*)", re.I)
DISABLED = {"disabled_manually", "disabled_inactivity"}
ACTIVE_RUN_STATES = ("queued", "requested", "waiting", "pending", "in_progress")


def source_refs(cwd=None):
    def git(*arguments):
        return subprocess.check_output(["git", *arguments], cwd=cwd, text=True, timeout=60).splitlines()

    refs = [x for x in git("for-each-ref", "--format=%(refname)", "refs/remotes/origin/") if not x.endswith("/HEAD")]
    require(refs, "BRONZE_REPOSITORY_REFS_UNAVAILABLE")
    documents, cache = {}, {}
    for ref in refs:
        for entry in git("ls-tree", "-r", ref, "--", ".github/workflows"):
            attr, path = entry.split("\t", 1)
            blob = attr.split()[2]
            if blob not in cache:
                raw = "\n".join(git("cat-file", "-p", blob))
                secret_names = sorted({left or right for left, right in FINMIND_SECRET.findall(raw)})
                old_preflight = any(signature in raw for signature in FREEZE_MODULES)
                cache[blob] = (secret_names, old_preflight)
            secret_names, old_preflight = cache[blob]
            if secret_names or old_preflight:
                entry = documents.setdefault(PurePosixPath(path).name, {"refs": [], "finmind_secret_names": set(), "preflight": False})
                entry["refs"].append(ref.removeprefix("refs/remotes/origin/"))
                entry["finmind_secret_names"].update(secret_names)
                entry["preflight"] |= old_preflight
    for value in documents.values():
        value["finmind_secret_names"] = sorted(value["finmind_secret_names"])
    return {"refs_checked": len(refs), "routes": documents}


def version(sealed):
    folder = private_path(sealed.access, sealed.task, SPEC_SHA)
    fid, raw = original(sealed.access, folder, SPEC_NAME)
    require(fid == SPEC_FILE and digest(raw) == SPEC_SHA, "BRONZE_POLICY_SPEC_SHA")
    return folder


def prior_integration(sealed):
    folder = private_path(sealed.access, sealed.version, "V2_6_R", f"{R_ORIGIN}_1")
    fid, raw = original(sealed.access, folder, "PRODUCTION_RELEASE_INTEGRATION_REPORT.json")
    value = json.loads(raw)
    require(fid == R_REPORT and digest(raw) == R_SHA and value["run_id"] == R_RUN and value["commit"] == R_COMMIT and
            value["result"] == "READY_FOR_PRODUCTION_LAUNCH", "BRONZE_PREDECESSOR_REPORT")
    return value


def runtime_isolation(sealed, workflow):
    from .full_release_evidence import V25_CONSUMERS

    github = GitHub()
    prior = original(sealed.access, sealed.prior, "CONSUMER_INVENTORY.json")[1]
    require(digest(prior) == V25_CONSUMERS, "BRONZE_PRIOR_CONSUMERS_SHA")
    legacy = {row["workflow"]: row["id"] for row in json.loads(prior)["legacy_workflows"]}
    routes = source_refs()
    catalog = {PurePosixPath(row["path"]).name: row for row in github.pages("/actions/workflows", "workflows")}
    candidates = (set(routes["routes"]) | set(legacy)) - {workflow}
    require(candidates <= catalog.keys() and all(catalog[name]["state"] in DISABLED for name in candidates),
            "BRONZE_CONFLICTING_WORKFLOW_ENABLED")
    require(all(catalog[name]["id"] == workflow_id for name, workflow_id in legacy.items()), "BRONZE_LEGACY_WORKFLOW_ID_CHANGED")
    active = []
    for state in ACTIVE_RUN_STATES:
        for row in github.pages("/actions/runs", "workflow_runs", status=state):
            if row["id"] != int(os.environ["GITHUB_RUN_ID"]) and PurePosixPath(row["path"].split("@", 1)[0]).name in candidates:
                active.append(row["id"])
    require(not active and catalog[workflow]["state"] == "active", "BRONZE_CONFLICTING_WORKFLOW_IN_FLIGHT")
    return {"refs_checked": routes["refs_checked"], "verified_disabled": {k: catalog[k]["id"] for k in sorted(candidates)},
            "production_workflow_id": catalog[workflow]["id"], "conflicting_runs": active}


def verify_release(sealed, record, workflow):
    root = version(sealed)
    prior_integration(sealed)
    require(record["policy"] == POLICY and record["spec_sha256"] == SPEC_SHA and record["spec_file_id"] == SPEC_FILE,
            "BRONZE_RELEASE_POLICY_BINDING")
    name = f"{int(record['qualification_report_folder_run'])}_1"
    proofs = private_path(sealed.access, root, name)
    fid, raw = original(sealed.access, proofs, "BRONZE_INTEGRATION_REPORT.json")
    report = json.loads(raw)
    require(fid == record["bronze_report_file_id"] and digest(raw) == record["bronze_report_sha256"] and
            report["result"] == "READY_FOR_PRODUCTION_LAUNCH" and report["commit"] == record["code_commit"] and
            report["spec_sha256"] == SPEC_SHA and report["run_id"] == record["qualification_run"], "BRONZE_FINAL_DEPLOYMENT_EVIDENCE")
    github = GitHub()
    run = github.json(f"/actions/runs/{report['run_id']}")
    require(run["conclusion"] == "success" and run["head_sha"] == report["commit"] and
            run["path"].split("@", 1)[0].endswith(workflow), "BRONZE_FINAL_QUALIFICATION_RUN")
    fid, raw = original(sealed.access, root, "WORKFLOW_ISOLATION_REPORT.json")
    isolation = json.loads(raw)
    require(fid == record["isolation_report_file_id"] and digest(raw) == record["isolation_report_sha256"] and
            isolation["status"] == "VERIFIED" and not isolation["remaining_conflicts"], "BRONZE_ISOLATION_REPORT_BINDING")
    return root
