"""Evidence provenance and exact dated parsers, preserving native values."""
from collections import defaultdict
from datetime import date
from html import unescape
from io import BytesIO
import json
import re
from urllib.parse import urlsplit
from zipfile import ZipFile

from . import r125_controller as io, r125_p4_public as public, r125_p4_rules as rule
from . import r125_p3_contracts as bronze, r123_supplemental, r125_p2_replay, r125_sources
from .integration_pilot import digest
from .r122_intake import require

PARSER="P4_DATED_PUBLISHER_PARSERS_V1"
FX_NOTICE="finmind_correction_publication"
PAGINATION={"nextPage","nextPageToken","hasMore","totalPages","truncated"}


def text(raw):
    return " ".join(unescape(re.sub(r"<[^>]+>"," ",raw.decode("utf-8","replace"))).split())


def original_time(meta):
    # Only properties written to the original acquisition log are eligible.
    for name in ("original_retrieved_at","retrieved_utc","retrieved_at","observed_at","acquired"):
        value=meta.get(name)
        if isinstance(value,str) and re.match(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}",value):
            return value
    return None


def object_id(ref, member, sha):
    return rule.identity([ref["id"],member,sha])


def source_record(name, source, url, ref, member, raw, meta, reverified, *, grade="ARCHIVED_NATIVE_BYTES",
                  published_at=None, observed_date=None, effective_at=None, vintage=None, limitations=()):
    return {"evidence_id":object_id(ref,member,digest(raw)),"source_key":name,"source":source,"source_url":url,
            "archive":ref,"member":member,"member_sha256":digest(raw),"archive_sha256":ref["sha256"],
            "original_retrieved_at":original_time(meta),"reverified_at":reverified,"observed_date":observed_date,
            "published_at":published_at,"effective_at":effective_at,"vintage":vintage,"parser_version":PARSER,
            "evidence_grade":grade,"limitations":list(limitations)}


class Registry:
    """Load exact private archives once; rebuild original member links and acquisition metadata."""
    def __init__(self, drive, acquire_at, refs):
        self.drive=drive
        self.reverified=acquire_at
        self.refs={}
        self.zips={}
        self.entries={}
        self.manifests=defaultdict(dict)
        self.by_name=defaultdict(list)
        self.mismatches=[]
        for manifest, archive, key in refs:
            obj=io.read(drive,manifest)
            for name,item in obj[key].items():
                member=item.get("member",name)
                self.manifests[archive["id"]][member]=item|{"source_key":name}

    def open(self, ref):
        if ref["id"] not in self.zips:
            self.zips[ref["id"]]=ZipFile(BytesIO(io.exact_bytes(self.drive,ref)))
            self.refs[ref["id"]]=ref
        require(self.refs[ref["id"]]==ref,"P4_ARCHIVE_CONFLICTING_PROVENANCE")
        return self.zips[ref["id"]]

    def locate(self, ref, name, member, sha):
        archive=self.open(ref)
        choices=self.manifests[ref["id"]]
        if "INDEX.json" in archive.namelist() and not choices:
            data=json.loads(archive.read("INDEX.json"))
            values=data if isinstance(data,list) else (data.get("actual_inputs") or data.get("meta") or [])
            for row in values:
                fn=row.get("member") or row["id"]+".raw"
                choices[fn]=row
        for fn,meta in choices.items():
            if meta.get("sha256")==sha and (fn==member or name==meta.get("source_key") or
                 name==meta.get("id") or name in meta.get("keys",())) and fn in archive.namelist():
                return fn,meta,archive.read(fn)
        if member and member in archive.namelist():
            return member,choices.get(member,{}),archive.read(member)
        return None,None,None

    def add_old(self, original):
        anchor=original.get("original_archive") or original.get("archive")
        name=original.get("source_key")
        if not anchor or not name or not original.get("sha256"):
            return None
        file,metadata,raw=self.locate(anchor,name,original.get("member"),original["sha256"])
        if raw is None or digest(raw)!=original["sha256"]:
            self.mismatches.append({"source_key":name,"archive":anchor,"sha256":original["sha256"],"reason":"ORIGINAL_MEMBER_ABSENT_OR_SHA_MISMATCH"})
            return None
        raw_meta=metadata|({"original_retrieved_at":original.get("retrieved_at")} if original.get("retrieved_at") else {})
        url=original.get("url") or metadata.get("url")
        native_source=original.get("origin") or original.get("source")
        if native_source=="UNCATALOGUED_PUBLISHER" or not native_source:
            native_source=metadata.get("source") or metadata.get("publisher") or (public.HOSTS.get(urlsplit(url).hostname) if url else None)
        record=source_record(name,native_source,url,anchor,file,raw,raw_meta,self.reverified,
                published_at=metadata.get("published_date"),effective_at=metadata.get("effective_date"),
                vintage=metadata.get("published_date") or metadata.get("revision") or original.get("revision_reference"))
        return self.add(record,raw)

    def add(self, record, raw):
        evidence_id=record["evidence_id"]
        previous=self.entries.get(evidence_id)
        if previous:
            return previous[0]
        self.entries[evidence_id]=(record,raw)
        self.by_name[record["source_key"]].append(evidence_id)
        return record

    def of(self, name):
        return [self.entries[x] for x in self.by_name[name]]

    def originals(self, rows):
        linked={}
        for row in rows:
            linked[row["case_id"]]=[record["evidence_id"] for ref in row["evidence"].get("official_sources",())
                                    if (record:=self.add_old(ref))]
        return linked

    def add_books(self, books, wanted):
        for key in sorted(wanted & set(books)):
            item=books[key]
            self.add_old(r125_p2_replay.evidence_ref(books,key))

    def ingest_public(self, ref):
        archive=self.open(ref)
        data=json.loads(archive.read("INDEX.json"))
        require(data["schema"]=="P4_PUBLIC_DURABLE_HTTP_V1" and data["max_http"]==rule.LIMITS["official_http"] and
                 len(data["attempts"])<=data["max_http"],"P4_OFFICIAL_ATTEMPT_CAP")
        require([r["attempt"] for r in data["attempts"]]==list(range(1,len(data["attempts"])+1)),"P4_OFFICIAL_ATTEMPT_CONTINUITY")
        ids={r["id"]:r["url"] for r in data["tasks"]}
        for entry in data["attempts"]:
            require(entry["task"] in ids and public.HOSTS[public.host(ids[entry["task"]])]==
                    public.HOSTS[public.host(entry["url"])],"P4_OFFICIAL_SOURCE_PIN")
            if not entry.get("member"):
                continue
            raw=archive.read(entry["member"])
            require(len(raw)==entry["size"] and digest(raw)==entry["sha256"],"P4_OFFICIAL_ATTEMPT_RAW_DIGEST")
            if entry["http"]==200 and entry["state"]=="ARCHIVED":
                m=source_record(entry["task"],public.HOSTS[public.host(entry["url"])],entry["url"],ref,entry["member"],
                                raw,entry,self.reverified,grade="PUBLIC_HTTP_BODY_UNCLASSIFIED")
                self.add(m,raw)
        return data


def exact_tpex_month(raw, issuer, month):
    try:
        body=json.loads(raw)
        tables=body.get("tables",[])
        t=tables[0] if len(tables)==1 else {}
        fields=t.get("fields",[])
        expected=month.replace("-","")+"01"
        if (body.get("stat")!="ok" or body.get("code")!=issuer or body.get("date")!=expected or t.get("date")!=expected or
            not t.get("subtitle","").startswith(issuer+" ") or t.get("title")!="個股日成交資訊" or
            fields[:3]!=["日 期","成交仟股","成交仟元"] or len(fields)!=9 or body.get("flagField")!="仟股" or
            set(body)&PAGINATION or set(t)&PAGINATION or type(t.get("totalCount")) is not int or
            t["totalCount"]!=len(t.get("data",[])) or not t["totalCount"]):
            return None
        native={}
        for row in t["data"]:
            civil=r123_supplemental.observation_date(row[0])
            if len(row)!=len(fields) or civil[:7]!=month or civil in native:
                return None
            volume=int(row[1].replace(",",""))
            if volume<0:
                return None
            native[civil]={"native_row":row,"positive_volume":volume>0}
        return {"month":month,"issuer":issuer,"field_names":fields,"volume_unit":"THOUSAND_SHARES_NATIVE",
                "turnover_unit":"THOUSAND_TWD_NATIVE","rows":len(native),"positive_rows":sum(v["positive_volume"] for v in native.values()),
                "positive_dates":sorted(k for k,v in native.items() if v["positive_volume"]),
                "saturday_dates":sorted(k for k in native if date.fromisoformat(k).weekday()==5),
                "native":native,"scope":"TPEx_DAILY_DATA_AS_PUBLISHED_EXCLUDES_BLOCK_TRADES"}
    except (AttributeError,KeyError,TypeError,ValueError,IndexError):
        return None


def fx_notice(raw):
    """Extract explicitly named days from the ZAR bulletin, keeping non-enumerated ranges apart."""
    html=raw.decode("utf-8","replace")
    sections=re.split(r'<h[234][^>]*id="(\d{4}-\d{2}-\d{2})"[^>]*>',html)
    for published,body in zip(sections[1::2],sections[2::2],strict=True):
        if "TaiwanExchangeRate" not in body or "全期與銀行牌告逐日比對" not in body or "API 已更新" not in body:
            continue
        line=re.search(r"<li>\s*<strong>ZAR</strong>(.*?)</li>",body,re.S)
        if not line:
            continue
        native=text(line[1].encode())
        range_and_dates=re.search(r"(\d{4}-\d{2}-\d{2})\s*~\s*(\d{4}-\d{2}-\d{2})([^；]*)",native)
        if not range_and_dates:
            continue
        reported=text(body.encode())
        other=re.search(r"(\d{4}-\d{2}-\d{2})\s*~\s*(\d{4}-\d{2}-\d{2})\s*共\s*(\d+)\s*個交易日",reported)
        dates=sorted(set(re.findall(r"\d{4}-\d{2}-\d{2}",range_and_dates[3])))
        if set(rule.ZAR_PRIORITY)<=set(dates) and all(bronze.day(d) for d in dates):
            return {"dataset":bronze.FX,"currency":"ZAR","published_at":published,"explicit_days":dates,
                    "zar_unenumerated_window":[range_and_dates[1],range_and_dates[2]],
                    "other_correction_window":list(other.groups()[:2]) if other else None,
                    "other_correction_day_count":int(other[3]) if other else None,
                    "other_days_individually_established":False}
    return None


def documented_start(raw, dataset):
    pattern=r'<h[2-4]\b[^>]*id="'+re.escape(dataset.lower())+r'"[^>]*>.*?</h[2-4]>(.*?)(?=<h[2-4]\b|\Z)'
    section=re.search(pattern,raw.decode("utf-8","replace"),re.S)
    if section and (match:=re.search(r"資料區間\s*[：:]\s*(\d{4}-\d{2}-\d{2})",text(section[1].encode()))):
        return match[1]
    return None


def large_series_start(raw):
    clean=text(raw)
    literal=re.search(r"(?:資料|統計)(?:自|始於|起始(?:日|時間)?[：:]?)\s*(?:自)?\s*(2004\s*[年/.-]\s*0?7\s*[月/.-]\s*0?1|(?:民國)?93\s*[年/.-]\s*0?7\s*[月/.-]\s*0?1)",clean)
    return "2004-07-01" if literal and "未沖銷部位" in clean else None


def fee_month(raw,month):
    try:
        parsed=r123_supplemental.monthly_fee_table(raw,month)
        if not parsed:
            return None
        doc=json.loads(raw)
        fields=doc.get("fields",())
        declared=doc.get("total",doc.get("totalCount"))
        count=sum(map(len,parsed.values()))
        if declared is not None and declared!=count:
            return None
        if not fields or "日期" not in fields[0] or not any("費率" in f for f in fields):
            return None
        return {"month":month,"fields":fields,"publication_rows":count,"days":parsed,"dedicated_fee_platform":True}
    except (KeyError,IndexError,TypeError,ValueError):
        return None


def exact_native_cbdas(raw,scope,license_ref):
    """Admit a publisher-signed/archived schema only with the exact licensed daily record."""
    if not license_ref or not license_ref.get("verified_delivery") or not license_ref.get("schema_fields"):
        return None
    try:
        doc=json.loads(raw)
        target=scope["target_start"]
        if (scope["target_end"]!=target or doc["product"]!="CBDAS002" or doc["date"]!=target or
            doc["fields"]!=license_ref["schema_fields"] or type(doc["totalCount"]) is not int or
            doc["totalCount"]!=len(doc["rows"]) or any(len(row)!=len(doc["fields"]) for row in doc["rows"]) or set(doc)&PAGINATION):
            return None
        return {"publisher_rows":doc["totalCount"],"scope":target,"explicit_no_trade":doc["totalCount"]==0 and
                doc.get("publication_state")=="COMPLETE_DAILY_ZERO_ROWS"}
    except (KeyError,TypeError,ValueError):
        return None
