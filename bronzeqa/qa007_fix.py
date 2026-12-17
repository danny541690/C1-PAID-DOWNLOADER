"""Reversible TPEx 2024 date index corrections. Never alter the source or whitelist."""
import datetime as dt
import http.client
import json
import re
import time
from collections import defaultdict,Counter
from urllib.parse import urlsplit
from . import refetch
from .qa007_store import POLICY, need, Stop, sha, encode, digest, read, utc

COLUMNS=["代號","名稱","收盤","漲跌","開盤","最高","最低","均價","成交股數","成交金額(元)","成交筆數"]
CAP=16*1024*1024

def verify(body, day):
    t=dt.date.fromisoformat(day)
    if t.year!=2024 or day!=t.isoformat() or not 0<len(body)<=CAP:raise ValueError("DATE")
    try:
        refetch._validate("TPEx","prices",day,body)
        doc=json.loads(body,object_pairs_hook=refetch._unique)
        tab=doc["tables"][0]
        rows=tab["data"]
        assertable=(tab["title"].strip()=="上櫃股票行情" and
                    tab["date"]==f"{t.year-1911}/{t:%m/%d}" and
                    [h.strip() for h in tab["fields"][:11]]==COLUMNS and
                    not any(q.get("hasMore") or q.get("nextPageToken") for q in (tab,doc))
                    and len(rows)>0 and int(tab["totalCount"])==len(rows))
        if not assertable:raise ValueError("TABLE")
        codes=set()
        for r in rows:
            code=r[0].strip()
            if not code or code in codes or not r[1].strip():raise ValueError("KEY")
            codes.add(code)
            for n in (8,9,10):
                if not re.fullmatch(r"\d+|\d{1,3}(,\d{3})+",str(r[n]).strip()):raise ValueError("COUNT")
            nums=[str(r[n]).strip().replace(",","") for n in (4,5,6,2)]
            if all(x in ("--","---") for x in nums):continue
            if not all(re.fullmatch(r"\d+(\.\d+)?",x) for x in nums):raise ValueError("PRICE")
            op,hi,lo,cl=map(float,nums)
            if not (0<lo<=min(op,cl)<=max(op,cl)<=hi):raise ValueError("PRICE_RANGE")
        return dict(day=day,sha256=sha(body),rows=len(rows),ids=digest(sorted(codes)))
    except (KeyError,IndexError,TypeError,AttributeError,refetch._Review) as exc:
        raise ValueError("CANDIDATE_FORMAT") from exc

def one_get(day):
    # No configurable URL, token, proxy or automatic retry/redirect.
    need(re.fullmatch(r"2024-\d\d-\d\d",day),"TPEx_DATE")
    url=refetch._build("TPEx","prices",day)
    u=urlsplit(url)
    need(refetch.is_allowed_url(url) and u.netloc=="www.tpex.org.tw"
         and u.path=="/www/zh-tw/afterTrading/dailyQuotes","TPEx_URL")
    c=http.client.HTTPSConnection(u.hostname,timeout=20)
    try:
        c.request("GET",u.path+"?"+u.query,headers={"Accept":"application/json","Accept-Encoding":"identity"})
        r=c.getresponse()
        return r.status,r.read(CAP+1) if r.status==200 else b""
    finally:c.close()

def fetch(j,day,ledger,transport,sleep,previous):
    key=digest(["TPEx","prices","dailyQuotes",day,"all"])
    prefix="TPEx-"+key
    if any(k.startswith(prefix) for k in j.cache):return "RECONCILE_ONLY",None
    if previous is None or type(previous)!=int or previous<0:return "HISTORY_UNCERTAIN",None
    for i in range(previous+1,POLICY["new_attempts"]+1):
        if ledger["paused"] or ledger["calls"]>=POLICY["max_remote"] or time.time()+180>=j.until:
            return "BUDGET_OR_PAUSE",None
        stem=prefix+"-"+str(i)
        sleep(2**i)
        receipt=j.put(stem+".intent",encode(dict(request_key=key,attempt=i,day=day,at=utc(),kind="OFFICIAL_GET")))
        ledger["receipts"].append(receipt)
        ledger["calls"]+=1
        ledger["retries"]+=int(i>1)
        try:
            code,b=transport(day)
        except (OSError,http.client.HTTPException):
            code,b=0,b""
        result=dict(request_key=key,attempt=i,status=code,at=utc(),intent=receipt["sha256"])
        verified=None
        if code==200:
            try:verified=verify(b,day)
            except ValueError:result["problem"]="BODY_REJECTED"
            if verified:
                dest=j.put(stem+".json",b)
                ledger["receipts"].append(dest)
                check=verify(j.load(dest["name"],dest["sha256"]),day)
                need(check==verified,"CORRECTION_READBACK")
                verified.update(file=dest["id"],kind="OFFICIAL_STAGED")
                result["proof"]=verified
        ledger["receipts"].append(j.put(stem+".result",encode(result)))
        if verified:return "CANDIDATE_READ_BACK",verified
        if code in (401,403,429,0):
            ledger["paused"]=True
            return "RECONCILE_ONLY" if not code else "PAUSE_SOURCE",None
        if code not in (500,502,503,504,522,525):return "HOLD_RESPONSE",None
    return "ATTEMPT_LIMIT",None

def repair(j,d,wrong,days,archive,found,stable,*,transport=one_get,sleep=time.sleep,counts=None):
    ledger=dict(calls=0,retries=0,paused=False,receipts=[],overlay=[],issues=[],raw_authorized=False)
    if not stable:
        ledger["deferred"]="SNAPSHOT_OR_BATCH_INCOMPLETE"
        return ledger
    calendar={x["day"]:x["calendar"] for x in days}
    groups=defaultdict(list)
    for row in wrong:groups[row["target"]].append(row)
    for day,rows in sorted(groups.items()):
        targets=[w for w in rows if (a:=archive.get(w["file_id"],{})).get("sha256")==w["bad_sha256"]
                 and a.get("source")=="TPEx" and a.get("inspection",{}).get("date_min")==w["observed"]
                 and w["observed"]!=day]
        case=dict(day=day,records=len(rows),confirmed=len(targets),resolution="HOLD",business_accepted=False)
        ledger["issues"].append(case)
        if not targets or calendar.get(day)!="OBSERVED" or not day.startswith("2024-"):continue
        if time.time()+240>=j.until:case["resolution"]="HOLD_TIME";continue
        ids=sorted({i for w in rows for i in w["candidate_file_ids"].split("|") if i})
        proofs={}
        uncertain=False
        damaged=0
        for i in ids:
            r=archive.get(i,{})
            if not r.get("sha256") or r.get("source")!="TPEx" or not r.get("destination"):
                uncertain=True
                continue
            m=d.get(r["destination"])
            need(m["version"]==r["version"] and int(m["size"])==r["bytes"],"LOCAL_DRIFT")
            if int(m["size"])>CAP:uncertain=True;continue
            data=read(d,m["parents"][0],m,r["sha256"])
            try:proof=verify(data,day)
            except ValueError:
                # An unrecognised layout is never by itself evidence of a corrupt file.
                if r["sha256"] in {w["bad_sha256"] for w in rows}:damaged+=1
                else:uncertain=True
                continue
            if r.get("inspection",{}).get("status")=="ERROR" or day not in r.get("quote_days",{}):
                uncertain=True
                continue
            proof.update(file=r["destination"],kind="LOCAL_READ_BACK")
            proofs[r["sha256"]]=proof
        case.update(candidates=len(ids),valid_versions=len(proofs))
        winner=None
        if uncertain or len(proofs)>1:
            case["resolution"]="UNRESOLVED_OR_CONFLICT"
        elif len(proofs)==1:
            winner=next(iter(proofs.values()))
        elif ids and damaged==len(ids) and len(targets)==len(rows):
            # An independent, already bound source observation elsewhere wins over a request.
            if any(day in x.get("quote_days",()) for x in found.values()):
                case["resolution"]="OTHER_LOCAL_OBSERVATION_REVIEW"
                continue
            case["resolution"],winner=fetch(j,day,ledger,transport,sleep,(counts or {}).get(day))
        if winner:
            case["resolution"]="DATE_INDEX_CORRECTED_ONLY"
            for w in targets:
                ledger["overlay"].append(dict(issue=digest(["TPEx",w["file_id"],day]),
                    old_file=w["file_id"],old_sha=w["bad_sha256"],new=winner,
                    scope="TPEx_DATE_LOOKUP_ONLY",business_accepted=False,raw_authorized=False))
    ledger["states"]=Counter(r["resolution"] for r in ledger["issues"])
    return ledger

def verified_attempts(j):
    """Optional historical GET ledger pinned by the deployment, never inferred from absent files."""
    import os
    from .qa007_store import child
    pin=os.getenv("QA_REQUESTS_SHA","")
    if not re.fullmatch("[0-9a-f]{64}",pin):return {}
    body=child(j.d,j.project,"QA007_R3_REQUESTS.json",pin)
    manifest=json.loads(body,object_pairs_hook=refetch._unique)
    need(manifest["schema"]=="TPEx-GET-HISTORY-1" and manifest["project"]=="FD-BRONZE-QA-007",
         "REQUEST_LEDGER")
    result={}
    for row in manifest["rows"]:
        day=row["day"]
        if (row.get("state") not in ("NEW_CONFIRMED_GAP","CONFIRMED_DAMAGE") or
            not row.get("history_complete") is True or row.get("pending") is not False):
            continue
        need(day not in result and re.fullmatch(r"2024-\d\d-\d\d",day)
             and row["key"]==digest(["TPEx","prices","dailyQuotes",day,"all"])
             and all(re.fullmatch("[a-f0-9]{64}",v) for v in row["attempt_receipts"])
             and len(set(row["attempt_receipts"]))==len(row["attempt_receipts"])
             and re.fullmatch("[0-9a-f]{64}",row["basis_sha256"]),"BAD_ATTEMPT_HISTORY")
        result[day]=len(row["attempt_receipts"])
    return result
