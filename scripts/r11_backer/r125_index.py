"""Index accepted originals and audit complete institutional case intervals."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from hashlib import sha256
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile
import gzip
import json

from .drive_retry import recovery_policy
from .integration_pilot import digest, encode
from .r122_intake import require
from .r122_verify import read_capture
from .r124_adjudicate import WIDE
from .r125_sources import BI, DV, FX, WEIGHTS, issuer_markets

LONG = "TaiwanStockInstitutionalInvestorsBuySell"
EARLIEST_CHECKS = {BI, DV, FX, WEIGHTS, "TaiwanStockCapitalReductionReferencePrice", "TaiwanStockTradingDate"}


def original_row(dataset, query, receipt, source_version):
    proof = receipt["proof"]
    require(receipt["request_id"] and receipt["receipt_id"] and receipt["files"],"R125_RECEIPT_IDENTITY")
    return {"dataset":dataset,"source":"FinMind Backer","version":source_version,"query":query,
            "query_start":query.get("start_date"),"query_end":query.get("end_date") or query.get("start_date"),
            "entity":query.get("data_id"),"request_id":receipt["request_id"],"receipt_id":receipt["receipt_id"],
            "contract_version":receipt.get("contract_version"),"coverage_ids":receipt.get("coverage_ids",[]),
            "row_count":proof["rows"],"actual_start":proof.get("actual_start"),"actual_end":proof.get("actual_end"),
            "files":[{k:x[k] for k in ("file_id","raw_sha","packed_sha","bytes","raw_bytes","position") if k in x}
                     for x in receipt["files"]],"verification":"ACCEPTED_RECEIPT_AND_ARCHIVE_SHA"}


def receipt_archive(raw, expected_sha, supplements):
    require(digest(raw)==expected_sha,"R125_PAID_RECEIPT_ARCHIVE_SHA")
    scopes = defaultdict(list)
    request_ids, receipt_ids = set(), set()

    def add(dataset,query,receipt,version):
        q = original_row(dataset,query,receipt,version)
        require(q["request_id"] not in request_ids and q["receipt_id"] not in receipt_ids,"R125_RECEIPT_DUPLICATE")
        request_ids.add(q["request_id"])
        receipt_ids.add(q["receipt_id"])
        scopes[dataset].append(q)

    with gzip.GzipFile(fileobj=BytesIO(raw)) as handle:
        for line in handle:
            row = json.loads(line)
            if receipt := row.get("receipt"):
                require(row["id"]==receipt["request_id"],"R125_RECEIPT_TASK_MISMATCH")
                add(row["dataset"],row["query"],receipt,"0.98 R12.1")
    for version,b10 in supplements:
        for receipt in b10["receipts"].values():
            params = receipt["files"][0].get("params",{})
            ds = receipt.get("dataset") or params["dataset"]
            add(ds,params,receipt,version)
    return scopes


def shards(scopes):
    """Keep buckets small without duplicating the accepted original bytes."""
    for bucket in range(4):
        selected = {ds:items for ds,items in scopes.items() if sha256(ds.encode()).digest()[0]%4==bucket}
        stream = BytesIO()
        with ZipFile(stream,"w",ZIP_DEFLATED,compresslevel=4) as archive:
            for name, items in sorted(selected.items()):
                for offset in range(0,len(items),20000):
                    data = b"".join(encode(x)+b"\n" for x in items[offset:offset+20000])
                    archive.writestr(f"{name}.{offset//20000:02d}.jsonl",data)
        yield f"R125_BACKER_RECEIPT_INDEX_{bucket}.zip",stream.getvalue()


def legacy_evidence(matrix, historical_log_index):
    output = []
    for tag,row in matrix["sources"].items():
        version = next((v for p,v in (("v093","0.93"),("v097","0.97"),("v098","0.98")) if tag.startswith(p)),None)
        if not version or not row.get("sha256"):
            continue
        output.append({"version":version,"source":row["source"],"source_key":tag,
                       "url":row["url"],"file_id":row["url"].split("/d/")[-1].split("/")[0],
                       "sha256":row["sha256"],"bytes":row["size"],"scope":row.get("valid_interval"),
                       "kind":"ARCHIVED_DOCUMENT_OR_ORIGINAL_BYTES"})
    return {"archived_versions":output,"prior_exact_capture_readbacks":matrix["original_reuse_audit"],
            "historical_runs":historical_log_index["run_history"],"historical_blob_kind":"VERIFIED_BYTES_WITH_SCOPED_METADATA"}


def days(start, end):
    current = date.fromisoformat(start)
    last = date.fromisoformat(end)
    while current<=last:
        yield current.isoformat()
        current += timedelta(days=1)


def wide_plan(cases, axes, sources):
    """Every day of each case keeps a disposition, even if source evidence is absent."""
    scoped = [r for r in cases if not r["case_closed"] and r.get("dataset")==WIDE]
    calendar = set(axes["trading_dates"])
    originals = {}
    for receipt in sources.get(LONG,[]):
        start,end = receipt["actual_start"],receipt["actual_end"]
        if not receipt["row_count"] or not start or start!=end or receipt["query"].get("data_id"):
            continue
        if start in originals:
            require(originals[start]["files"]==receipt["files"],"R125_LONG_MULTI_CAPTURE_VERSION")
        originals[start] = receipt
    supports = defaultdict(set)
    coverage = {}
    for row in scoped:
        q = row["query"]
        start, end = q["start_date"],q.get("end_date",q["start_date"])
        symbol = q["data_id"]
        roster = list(days(start,end))
        coverage[row["case_id"]] = {"entity":symbol,"start":start,"end":end,"calendar_days":len(roster),
            "expected_session_days":[day for day in roster if day in calendar or day in originals],
            "without_joint_session_witness":[day for day in roster if day not in calendar and day not in originals],
            "known_markets":issuer_markets(axes,symbol,start,end),"authority":"R12_FROZEN_EXCHANGE_CALENDAR"}
        for day in coverage[row["case_id"]]["expected_session_days"]:
            supports[day].add(symbol)
    return coverage,[{"day":day,"entities":sorted(ids),"archive":originals.get(day)} for day,ids in sorted(supports.items())]


def read_native(drive, source):
    receipt = {"receipt_id":source["receipt_id"],"request_id":source["request_id"],"dataset":source["dataset"],
               "files":source["files"],"proof":{"rows":source["row_count"]}}
    items = read_capture(drive,{"receipt":receipt})
    require(len(items)==source["row_count"],"R125_ORIGINAL_INDEX_COUNT")
    return items


def read_wide_work(drive, tasks):
    def one(task):
        with recovery_policy():
            keep = {k:v for k,v in task.items() if k!="archive"}
            source = task["archive"]
            if source is None:
                return keep | {"state":"LONG_EXACT_DAY_NOT_IN_INDEX"}
            try:
                native = read_native(drive,source)
            except (ValueError,OSError):
                return keep | {"state":"LONG_ORIGINAL_READBACK_BLOCKED","receipt_id":source["receipt_id"],"files":source["files"]}
            if any(row.get("date")!=task["day"] for row in native):
                return keep | {"state":"LONG_DATE_MISMATCH","receipt_id":source["receipt_id"],"files":source["files"]}
            selected = set(task["entities"])
            present = defaultdict(set)
            for row in native:
                ident = str(row.get("stock_id") or "")
                if ident in selected:
                    present[ident].add(str(row.get("name") or row.get("institutional_investors") or "UNKNOWN"))
            return keep | {"state":"LONG_EXACT_DAY_DUAL_SHA","receipt_id":source["receipt_id"],
                           "request_id":source["request_id"],"files":source["files"],
                           "presence":{k:sorted(v) for k,v in present.items()},"row_count":len(native)}

    with ThreadPoolExecutor(max_workers=10) as pool:
        return list(pool.map(one,tasks))


def wide_summary(coverage, daily, official):
    by_day = {r["day"]:r for r in daily}
    result = {}
    for case,scope in coverage.items():
        symbol = scope["entity"]
        totals, days_by_state = defaultdict(int), defaultdict(list)
        for day in scope["expected_session_days"]:
            row = by_day.get(day,{})
            state = row.get("state","LONG_AUDIT_PENDING")
            totals[state]+=1
            days_by_state[state].append(day)
            if symbol in row.get("presence",{}):
                totals["LIVE_LONG_INSTITUTIONAL_ACTIVITY"]+=1
                days_by_state["LIVE_LONG_INSTITUTIONAL_ACTIVITY"].append(day)
            for market in scope["known_markets"]:
                observed = official.get((market,day))
                if observed is not None:
                    key = f"{market}_OFFICIAL_"+("POSITIVE" if symbol in observed else "NO_MATCH_PUBLISHED")
                    totals[key]+=1
                    days_by_state[key].append(day)
        result[case] = scope|{"session_day_count":len(scope["expected_session_days"]),
                              "state_counts":dict(totals),"days_by_state":dict(days_by_state),
                              "archive_positive_is_not_wide_availability":True}
    return result


def query_shape(item, actual, *, mode=None):
    start, end = item.get("query_start"), item.get("query_end")
    if not start:
        return "SNAPSHOT_OR_UNDATED_QUERY"
    if any(day < start or end and day > end for day in actual):
        return "RETURNED_OUTSIDE_QUERY_BOUNDS"
    if not actual:
        return "VERIFIED_EMPTY_RESPONSE"
    if start == end:
        return "LEGAL_SINGLE_DAY" if item.get("query", {}).get("end_date") or mode == "MARKET_DAY" else "START_ONLY_CONTRACT_UNPROVEN"
    if mode == "EVENT_RANGE":
        return "SPARSE_EVENT_RANGE"
    if end and end > start and actual == [start]:
        return "MULTIDAY_RETURNED_START_ONLY"
    return "OBSERVED_RANGE"


def inspect_original(drive, item, *, mode=None):
    with recovery_policy():
        try:
            rows = read_native(drive, item)
        except (OSError, ValueError, RuntimeError, EOFError) as exc:
            return item | {"status": "READBACK_UNAVAILABLE", "error_class": type(exc).__name__}
    actual = sorted({str(x["date"]) for x in rows if x.get("date")})
    return item | {"status": "DUAL_SHA_ORIGINAL_READBACK", "native_dates": actual,
                   "fields": sorted({key for row in rows for key in row}), "raw_rows": len(rows),
                   "query_shape": query_shape(item, actual, mode=mode)}


def suspicious(drive, scope):
    """Inspect the entire eligible receipt set; P2 persists the batches as it walks them."""
    output = {}
    for dataset in sorted(EARLIEST_CHECKS):
        eligible = scope.get(dataset, [])
        observations = [inspect_original(drive, item) for item in eligible]
        positive = [row for row in observations if row.get("native_dates")]
        shapes = {row["query_shape"] for row in positive}
        if shapes == {"MULTIDAY_RETURNED_START_ONLY"}:
            term = "RANGE_ONLY_RETURNED_START_DAY"
        elif dataset == BI and len(positive) == 1 and len(positive[0]["native_dates"]) == 1:
            term = "ONLY_ONE_RELEASE_MONTH_ACQUIRED"
        else:
            term = "AUDIT_ARCHIVE_QUERY_MODE"
        unreadable = sum(row["status"] != "DUAL_SHA_ORIGINAL_READBACK" for row in observations)
        output[dataset] = {"findings": term, "observations": observations, "receipt_count": len(eligible),
                           "eligible": len(eligible), "scanned": len(eligible), "unreadable": unreadable, "remaining": 0}
    return output
