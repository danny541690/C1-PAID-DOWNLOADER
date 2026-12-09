"""Collect P4 public evidence with durable accounting for every HTTP attempt."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
from http.client import IncompleteRead
import json
from pathlib import Path
import sqlite3
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import Request, build_opener
from zipfile import ZIP_DEFLATED, ZipFile

from .integration_pilot import digest, encode
from .live_preflight import NoRedirect
from .r122_intake import require

HOSTS={
    "www.taifex.com.tw":"TAIFEX","taifex.com.tw":"TAIFEX","www.twse.com.tw":"TWSE",
    "twse-regulation.twse.com.tw":"TWSE","www.tpex.org.tw":"TPEx","eshop.tpex.org.tw":"TPEx",
    "finmind.github.io":"FinMind Backer","rate.bot.com.tw":"Bank of Taiwan",
    "mops.twse.com.tw":"MOPS","www.tdcc.com.tw":"TDCC","data.gov.tw":"TDCC","index.ndc.gov.tw":"NDC",
    "www.eia.gov":"EIA","home.treasury.gov":"US_TREASURY","data.bis.org":"BIS",
}
LIMIT=300
MAX_BODY=7_000_000


def iso_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def host(url):
    target=urlsplit(url)
    require(target.scheme=="https" and target.hostname in HOSTS and target.username is None and
            target.password is None and target.port in {None,443} and not target.fragment,"P4_PUBLIC_HOST")
    return target.hostname


def open_store(path):
    book=sqlite3.connect(path,isolation_level=None)
    book.execute("PRAGMA synchronous=FULL")
    book.execute("PRAGMA journal_mode=WAL")
    book.execute("CREATE TABLE IF NOT EXISTS attempts (id INTEGER PRIMARY KEY, task TEXT, url TEXT, started TEXT, outcome TEXT, body BLOB)")
    return book


def reserve(book, task, url):
    book.execute("BEGIN IMMEDIATE")
    try:
        require(book.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]<LIMIT,"P4_PUBLIC_BUDGET_EXHAUSTED")
        row=book.execute("INSERT INTO attempts(task,url,started) VALUES (?,?,?)",(task,url,iso_now())).lastrowid
        book.execute("COMMIT")
        return row
    except BaseException:
        book.execute("ROLLBACK")
        raise


def fetch(url, *, include_retry=False):
    request=Request(url,headers={"Accept-Encoding":"identity","User-Agent":"JARVIS/0.98 public dated evidence"})
    try:
        response=build_opener(NoRedirect()).open(request,timeout=15)
    except HTTPError as error:
        response=error
    except (URLError,TimeoutError,OSError) as error:
        return {"state":"UNKNOWN_TRANSPORT_OUTCOME","detail":type(error).__name__},None
    with closing(response):
        fields={"http":response.code,"content_type":response.headers.get("Content-Type"),
                "http_last_modified":response.headers.get("Last-Modified"),
                "location":response.headers.get("Location"),"retrieved_at":iso_now()}
        if include_retry:
            fields["retry_after"] = response.headers.get("Retry-After")
        try:
            body=response.read(MAX_BODY+1)
        except (OSError,IncompleteRead) as error:
            return fields|{"state":"INCOMPLETE_TRANSPORT","detail":type(error).__name__},None
        length=response.headers.get("Content-Length")
        if len(body)>MAX_BODY or length and length.isdigit() and int(length)!=len(body):
            return fields|{"state":"INCOMPLETE_TRANSPORT"},None
        return fields|{"state":"ARCHIVED" if response.code==200 else "NON_SUCCESS_RESPONSE",
                       "sha256":digest(body),"size":len(body)},body


def collect(book, tasks):
    for task in tasks:
        name=task["id"]
        original=task["url"]
        authority=host(original)
        saved=book.execute("SELECT url,outcome FROM attempts WHERE task=? ORDER BY id",(name,)).fetchall()
        if saved and any(outcome is None for _,outcome in saved):
            continue
        url=original
        if saved:
            last_url,last=saved[-1]
            last=json.loads(last)
            if last.get("http") not in {301,302,303,307,308} or not last.get("location"):
                continue
            url=urljoin(last_url,last["location"])
        for _ in range(len(saved),4):
            try:
                if HOSTS[host(url)]!=HOSTS[authority]:
                    break
            except ValueError:
                break
            if book.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]>=LIMIT:
                return
            attempt=reserve(book,name,url)
            result,raw=fetch(url)
            book.execute("UPDATE attempts SET outcome=?,body=? WHERE id=? AND outcome IS NULL",
                         (json.dumps(result,sort_keys=True),raw,attempt))
            sleep(.55)
            if result.get("http") not in {301,302,303,307,308} or not result.get("location"):
                break
            follow=urljoin(url,result["location"])
            if follow==url:
                break
            url=follow


def seal(book, tasks, path):
    rows=[]
    with ZipFile(path,"w",ZIP_DEFLATED) as archive:
        for ident,name,url,started,result,raw in book.execute("SELECT * FROM attempts ORDER BY id"):
            outcome=json.loads(result) if result else {"state":"UNKNOWN_TRANSPORT_OUTCOME"}
            row={"attempt":ident,"task":name,"url":url,"request_started_at":started}|outcome
            if raw is not None:
                row["member"]=f"HTTP_{ident:04d}.raw"
                archive.writestr(row["member"],raw)
            rows.append(row)
        archive.writestr("INDEX.json",encode({"schema":"P4_PUBLIC_DURABLE_HTTP_V1","tasks":tasks,"attempts":rows,"max_http":LIMIT}))
    return rows


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("store",type=Path)
    cli.add_argument("plan",type=Path)
    cli.add_argument("archive",type=Path)
    ns=cli.parse_args()
    tasks=json.loads(ns.plan.read_bytes())
    require(len({row["id"] for row in tasks})==len(tasks),"P4_PUBLIC_TASK_IDENTITY")
    with closing(open_store(ns.store)) as book:
        collect(book,tasks)
        rows=seal(book,tasks,ns.archive)
    print(json.dumps({"public_http_charged":len(rows),"http_200":sum(row.get("http")==200 for row in rows),
                      "tasks":len(tasks),"archive_sha256":digest(ns.archive.read_bytes())},ensure_ascii=False))
if __name__=="__main__":
    main()
