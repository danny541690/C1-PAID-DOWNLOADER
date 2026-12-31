"""Run inside an existing authorized C1 checkout, never in the cloud data job.
Publish only a pinned worker reference and stage wiring. No reset or force push.
"""
from pathlib import Path
import hashlib
import os
import re
import subprocess
import sys
import tempfile

FILE='.github/workflows/jarvis-hub.yml'
OLD='048d9b03d3540bd5540978c08fa2386d6f599f34a3fe383c5ceecb664f29ab9e'
BRANCH='codex/investment-v1-bootstrap'
REPO='danny541690/C1-PAID-DOWNLOADER'


def check(ok,why):
    if not ok:
        raise SystemExit(why)


def wire(source,worker):
    check(re.fullmatch('[0-9a-f]{40}',worker),'BAD_WORKER')
    check(hashlib.sha256(source).hexdigest()==OLD,'HUB_HAS_CHANGED_REVIEW_DIFF')
    s=source.decode()
    s=s.replace('Bronze Auto R5.2','R5.2 + Investment V1.1')
    s=s.replace('68a969c2705e569376834e5cb6cd9926e742e8a5',worker)
    s=s.replace('  stage1:\n','  stage1:\n    outputs:\n      stage2_required: ${{ steps.bronze_tick.outputs.stage2_required }}\n')
    s=s.replace('receipts, stage 1\n','receipts, stage 1\n        id: bronze_tick\n')
    s=s.replace("if: needs.stage1.result == 'success'", "if: needs.stage1.result == 'success' && github.event_name != 'push' && needs.stage1.outputs.stage2_required != 'false'")
    s+="""
  investment:
    needs: [stage1, stage2]
    if: >-
      always() && !cancelled() && github.ref == 'refs/heads/main' &&
      github.event_name != 'push' && needs.stage1.result == 'success' &&
      (needs.stage2.result == 'success' || needs.stage2.result == 'skipped')
    runs-on: ubuntu-24.04
    timeout-minutes: 35
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
        with:
          ref: ${{ env.BRONZE_WORKER_SHA }}
          persist-credentials: false
          fetch-depth: 1
      - name: Verify immutable Investment V1 runtime
        run: |
          set -euo pipefail
          test "$(git rev-parse HEAD)" = "$BRONZE_WORKER_SHA"
          python3 -B -m bronze_auto verify-release
      - name: Continue frozen Bronze inventory in private candidate partitions
        env:
          GOOGLE_CLIENT_ID: ${{ secrets.GOOGLE_CLIENT_ID }}
          GOOGLE_CLIENT_SECRET: ${{ secrets.GOOGLE_CLIENT_SECRET }}
          GOOGLE_REFRESH_TOKEN: ${{ secrets.GOOGLE_REFRESH_TOKEN }}
        run: python3 -B -m bronze_auto investment continue --seconds 480 --workers 3
"""
    check(s.count('cron:')==1 and s.count(worker)==1 and s.count('id: bronze_tick')==1 and
          s.count('permissions:')==1 and 'write' not in s.split('permissions:')[1].split('concurrency:')[0],
          'SCHEDULE_DRIFT')
    return s.encode()


def git(*args,env=None,data=None):
    return subprocess.run(['git',*args],check=True,input=data,stdout=subprocess.PIPE,env=env).stdout


def activate():
    check(sys.version_info>=(3,11),'PYTHON_3_11_REQUIRED')
    origin=git('remote','get-url','--push','origin').decode().strip()
    check(origin.removesuffix('.git').endswith(('/'+REPO,':'+REPO)) and
          re.match(r'^(https://(github.com|git.chatgpt-team.site)/|git@github.com:|ssh://git@github.com/)',origin),
          'UNEXPECTED_ORIGIN')
    worker=git('rev-parse','HEAD').decode().strip()
    check(git('ls-remote','origin','refs/heads/'+BRANCH).decode().split()[0]==worker,'CANDIDATE_MOVED')
    check(not git('status','--porcelain'),'CLEAN_WORKTREE_REQUIRED')
    git('fetch','--no-tags','origin','refs/heads/main')
    old=git('rev-parse','FETCH_HEAD').decode().strip()
    source=git('show',old+':'+FILE)
    if ("BRONZE_WORKER_SHA: '"+worker+"'").encode() in source and b'investment continue' in source:
        print('Already activated. No repeat push.')
        return
    payload=wire(source,worker)
    env=dict(os.environ,PYTHONPATH=str(Path.cwd())+os.pathsep+str(Path.cwd()/'vendor_daily'),
             PYTHONDONTWRITEBYTECODE='1')
    for args in (['-m','bronze_auto','verify-release'],
                 ['-m','unittest','bronze_auto.test_fast_journal','bronze_auto.test_idle_gate','bronze_auto.test_r52'],
                 ['test1/run.py','selftest']):
        subprocess.run([sys.executable,'-B',*args],env=env,check=True)
    with tempfile.TemporaryDirectory() as folder:
        e=dict(os.environ,GIT_INDEX_FILE=str(Path(folder)/'deploy.index'))
        git('read-tree',old,env=e)
        blob=git('hash-object','-w','--stdin',data=payload).decode().strip()
        git('update-index','--add','--cacheinfo','100644,'+blob+','+FILE,env=e)
        tree=git('write-tree',env=e).decode().strip()
        check(git('diff','--name-only',old,tree).decode().strip()==FILE,'DEPLOY_SCOPE')
        new=git('commit-tree',tree,'-p',old,'-m','Pin tested Investment V1.1 worker and preserve single QA007 schedule').decode().strip()
    # Normal fast-forward only. If another commit won, stop rather than force.
    git('push','origin',new+':refs/heads/main')
    check(git('ls-remote','origin','refs/heads/main').decode().split()[0]==new,'VERIFY_PUSH')
    print('PINNED',worker,'HUB',new,'PREVIOUS',old,'Next scheduled tick executes the work.')


if __name__=='__main__':
    activate()
