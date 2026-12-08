"""Read complete Actions histories and turn failure logs into private evidence."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import re
from subprocess import PIPE, run
from time import sleep
from urllib.parse import urlencode

from .integration_pilot import digest, encode

REPOSITORIES = ("danny541690/C1-PAID-DOWNLOADER", "danny541690/C1-RAW-DOWNLOADER")
START = "2026-11-23T16:00:00Z"
FIELDS = ("id", "name", "display_title", "path", "workflow_id", "event", "status", "conclusion",
          "created_at", "updated_at", "run_started_at", "head_branch", "head_sha", "run_attempt", "html_url")
FAILED = {"failure", "timed_out", "action_required", "startup_failure", "stale"}
ERRORS = (
    ("CANONICAL_JSON_ROUND_TRIP", r"LEDGER_READBACK|ARTIFACT_SHA_READBACK|R124_ARTIFACT_SHA"),
    ("ACTION_AUTHORITY", r"Resource not accessible by integration|GH_TOKEN is required|HTTP 403|ACTION_PERMISSION"),
    ("API_RATE_OR_ACCOUNT", r"WAIT_PROVIDER|RATE_LIMIT|HTTP (402|429)|STOP_AUTH|API_QUOTA"),
    ("DRIVE_TRANSIENT", r"HTTP (500|502|503|504)|IncompleteRead|ConnectionResetError|Drive.*Timeout"),
    ("DRIVE_RESOURCE_OR_JOURNAL", r"JOURNAL_|DRIVE_EXPECTED_SHA|DRIVE_CAPACITY|WAIT_CAPACITY|WRITE_INTENT"),
    ("RELEASE_OR_MANIFEST", r"RELEASE_|MANIFEST_|BOUNDARY_|R12[345]_[A-Z_]*SCOPE"),
    ("NATIVE_RESPONSE_OR_DATE", r"NATIVE_RESPONSE_LIMIT|WRONG_RESPONSE_PERIOD|BRONZE_.*(?:SCHEMA|TRUNCAT)|TXO.*(?:CAPACITY|WINDOW)"),
    ("SYNTAX_OR_TEST_REGRESSION", r"SyntaxError|NameError|AssertionError|pytest.*failed|FAILED \\("),
    ("RUNNER_OR_INFRASTRUCTURE", r"runner has received a shutdown|Operation canceled|Runner.*lost|Timeout exceeded"),
)


def public_error_log(body):
    """Keep file/function and controlled classes, while leaving full logs at their authenticated URLs."""
    decoded = body.decode("utf-8", "replace")
    categories = [name for name, pattern in ERRORS if re.search(pattern, decoded, re.I)]
    trail = []
    for line in decoded.splitlines():
        line = re.sub(r"^\S+Z\s+", "", line.strip())
        exact = re.search(r'File "[^"\n]*/(scripts/[A-Za-z0-9_./-]+\.py)", line (\d+), in ([A-Za-z0-9_<>]+)$', line)
        label = re.fullmatch(r"(ValueError|RuntimeError|HTTPError|KeyError): ([A-Z][A-Z0-9_]{3,130})", line)
        if exact:
            trail.append({"file":exact[1], "line":int(exact[2]), "function":exact[3]})
        if label:
            trail.append({"error_type":label[1], "code":label[2]})
    return {"sha256":digest(body), "bytes":len(body), "categories":categories or ["UNCLASSIFIED_LOG"],
            "trace":trail[-24:]}


def github(path, *, pages=False, binary=False):
    command = ["gh","api"]
    if pages:
        command += ["--paginate"]
    command.append(path)
    for delay in (0, 1, 3):
        if delay:
            sleep(delay)
        attempt = run(command, stdout=PIPE, stderr=PIPE, timeout=100, check=False)
        if attempt.returncode == 0:
            if binary:
                return attempt.stdout
            if not pages:
                return json.loads(attempt.stdout)
            remainder = attempt.stdout.decode("utf-8").lstrip()
            decoder = json.JSONDecoder()
            decoded = []
            while remainder:
                page, offset = decoder.raw_decode(remainder)
                decoded.append(page)
                remainder = remainder[offset:].lstrip()
            return decoded
        if b"Forbidden" in attempt.stderr or b"Not Found" in attempt.stderr:
            break
    raise RuntimeError("GITHUB_ENDPOINT_UNAVAILABLE")


def page_rows(route, key):
    pages = github(route, pages=True)
    rows = [row for page in pages for row in page[key]]
    total = pages[0]["total_count"] if pages else 0
    if len({row["id"] for row in rows}) != len(rows) or len(rows) != total:
        raise ValueError("GITHUB_PAGINATION_COUNT")
    return rows, len(pages)


def run_jobs(repository, item, *, retrieve_logs):
    url = f"repos/{repository}/actions/runs/{item['id']}/jobs?filter=all&per_page=100"
    try:
        jobs, pages = page_rows(url, "jobs")
    except (RuntimeError, ValueError):
        return {"run_id": item["id"], "jobs":[], "pagination_complete":False}
    result = []
    for row in jobs:
        fields = ("id","name","status","conclusion","run_attempt","head_sha","started_at","completed_at","html_url")
        job = {k:row.get(k) for k in fields}
        job["steps"] = [{k:s[k] for k in ("name","status","conclusion","number")} for s in row.get("steps", [])]
        if row["conclusion"] in FAILED:
            job["log_state"] = "AVAILABLE_VIA_GITHUB_JOB"
            if retrieve_logs:
                try:
                    job["log"] = public_error_log(github(f"repos/{repository}/actions/jobs/{row['id']}/logs",binary=True))
                    job["log_state"] = "READ_AND_CLASSIFIED"
                except RuntimeError:
                    job["log_state"] = "LOG_ACCESS_UNAVAILABLE"
        result.append(job)
    return {"run_id":item["id"],"jobs":result,"pagination_complete":True,"pages":pages}


def capture(through, *, retrieve_logs=False):
    summary = {}
    for repo in REPOSITORIES:
        start = f"repos/{repo}/actions"
        workflows, workflow_pages = page_rows(f"{start}/workflows?per_page=100","workflows")
        query = urlencode({"created":f"{START}..{through}", "per_page":100})
        found, pages = page_rows(f"{start}/runs?{query}", "workflow_runs")
        with ThreadPoolExecutor(max_workers=8) as pool:
            details = list(pool.map(lambda item:run_jobs(repo,item,retrieve_logs=retrieve_logs), found))
        runs = []
        for item, jobs in zip(found, details):
            pref = {k:item.get(k) for k in FIELDS}
            pref["head_commit"] = {k:(item.get("head_commit") or {}).get(k) for k in ("id","message","timestamp")}
            runs.append(pref|jobs)
        summary[repo] = {"through":through,"from":START,"workflows":workflows,"workflow_pages":workflow_pages,
                         "run_pages":pages,"runs":runs,"conclusions":dict(Counter(x["conclusion"] for x in runs)),
                         "all_job_pages_read":all(x["pagination_complete"] for x in runs)}
    return summary


def failures_with_recoveries(history):
    rows = []
    for repo, inventory in history.items():
        groups = defaultdict(list)
        for item in sorted(inventory["runs"],key=lambda q:q["created_at"]):
            groups[item["workflow_id"],item["head_branch"]].append(item)
        for group in groups.values():
            for i, record in enumerate(group):
                if record["conclusion"] not in FAILED:
                    continue
                following = next((r for r in group[i+1:] if r["status"]=="completed" and r["conclusion"]=="success"),None)
                failed = [x for x in record["jobs"] if x["conclusion"] in FAILED]
                rows.append({"repo":repo,"failure":record["id"],"workflow":record["name"],"commit":record["head_sha"],
                    "workflow_id":record["workflow_id"],"failed_jobs":failed,
                    "next_success_observation":{k:following[k] for k in ("id","head_sha","html_url")} if following else None,
                    "root_cause_linkage":any(x.get("log") for x in failed)})
    return rows


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--through",default=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    parser.add_argument("--logs",action="store_true")
    args=parser.parse_args()
    items=capture(args.through,retrieve_logs=args.logs)
    args.output.write_bytes(gzip.compress(encode(items),mtime=0))
    print(json.dumps({repo:{"runs":len(record["runs"]),"pages":record["run_pages"],
                           "conclusions":record["conclusions"],"job_pages_complete":record["all_job_pages_read"]}
                      for repo,record in items.items()}))


if __name__=="__main__":
    main()
