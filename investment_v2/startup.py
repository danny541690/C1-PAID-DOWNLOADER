import os
import subprocess
import json
from pathlib import Path
from bronze_auto.controller import task_identity
from .driveio import Context
from .ledger import Book, require

POLICY=json.loads(Path(__file__).with_name('policy.json').read_text())

def start(mode):
    require(os.getenv('GITHUB_REPOSITORY')=='danny541690/C1-PAID-DOWNLOADER' and
            os.getenv('GITHUB_REF') in ('refs/heads/codex/investment-v2','refs/heads/main')
            and os.getenv('GITHUB_EVENT_NAME') in ('workflow_dispatch','schedule')
            and os.getenv('GITHUB_JOB')=='hub' and os.getenv('GITHUB_ACTIONS')=='true','HUB_ONLY')
    rev=os.environ['GITHUB_SHA']
    if mode=='bronze_audit':
        branch=os.environ['GITHUB_REF']
        require(os.getenv('GITHUB_EVENT_NAME')!='schedule' or branch=='refs/heads/main','SCHEDULER_REF')
        if branch=='refs/heads/main':
            rev=os.environ['BRONZE_WORKER_SHA']
        require(subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip()==rev,'CHECKOUT_DRIFT')
        rules=POLICY[mode]
        require(rules['downstream'] is False and rules['release'] is False and
                rules['source_attempts']==POLICY['max_attempts']==3,'BRONZE_ONLY')
    ctx=Context()
    rid=os.environ['GITHUB_RUN_ID']+'-'+os.environ['GITHUB_RUN_ATTEMPT']
    epoch=int(os.environ['GITHUB_RUN_NUMBER'])*10000+int(os.environ['GITHUB_RUN_ATTEMPT'])
    book=Book(ctx.ledger,rid,epoch,rev,mode)
    book.log('CONTEXT',mode=mode,sources=ctx.sources,workflow=os.environ['GITHUB_SHA'])
    return ctx,book

def probe(ctx,b):
    from . import pilot,backer
    if backer.closed(b.state):
        return {'status':'HOLD','reason':'BACKER_PAUSED'}
    targets=[k for k,x in ctx.cp['tasks'].items() if x['task']['provider']=='FinMind_Backer'
             and x['task']['period']=='2026-12-23' and x['task']['dataset']=='TaiwanStockPrice']
    require(len(targets)==1,'SCOPE')
    k=targets[0]
    if b.state.get('pilot') or k in b.state['attempts']:
        return b.state.get('pilot',{'status':'HOLD','reason':'SEE_CURRENT_LEDGER'})
    a=ctx.cp['attempts'][k]
    require(a['incident_download']<a['limit_download'],'PRIOR_BUDGET')
    b.state['pilot']=dict(status='HOLD',reason='UNCERTAIN_PROBE')
    b.state['attempts'][k]=dict(a,incident_download=a['incident_download']+1,
                                  lifetime_download=a['lifetime_download']+1)
    b.commit('PROBE_INTENT',key=k)
    result=pilot.run(ctx.cp)
    b.state['pilot']=result
    if result['reason'] in ('PILOT_AUTH_REQUIRED','PILOT_DATASET_DENIED'):
        backer.pause(b,result['reason'])
    b.commit('PROBE_RESULT',key=k,result=result)
    return result

def public_probe():
    step='STARTUP'
    try:
        c,b=start('pilot')
        step='RECOVERY'
        require(not b.state['pending'],'RECONCILE_FIRST')
        step='PROBE'
        result=probe(c,b)
        print('pilot',result['status'],result['reason'])
        if result['status']!='ACCEPTED':
            raise SystemExit(2)
    except Exception as e:
        print('HOLD',step,type(e).__name__)
        raise SystemExit(1) from None

if __name__=='__main__':
    public_probe()
