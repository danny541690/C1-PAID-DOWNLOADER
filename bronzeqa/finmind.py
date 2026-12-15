"""One paid Backer request per proven, unadjusted MARKET_DAY. Quarantine only.

Caller must first try the original by stored hash, verify file permissions and
persist request intents across processes. No retries, redirects or token in URL.
"""
import datetime as dt
import hashlib
import http.client
import json
import os
import re
from decimal import Decimal
from threading import Lock

from .baseline import UNCONFIRMED

_HOST = "api.finmindtrade.com"
_PATH = "/api/v4/data"
_ENDPOINT = "https://" + _HOST + _PATH
_SOURCE = "FinMind_Backer"
_DATASET = "TaiwanStockPrice"
_PREFIX = _DATASET + "__MARKET_DAY__"
_PIN = "1e73a864f8c5384ae6c500cbf87358e778dc919335f1c6ad33dba4bd24f86061"
_MAX = 24 * 1024 * 1024
_NUM = set("Trading_Volume Trading_money Trading_turnover open max min close spread".split())
_FIELDS = _NUM | {"stock_id", "date"}
_lock = Lock()
_bound = frozenset()
_attempted = set()
_paused = False


def _sha(b):
    return hashlib.sha256(b).hexdigest()


def _digest(obj):
    return _sha(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode())


def _key(r):
    return r["file_id"], r["relative_path"], r["stored_sha256"], int(r["stored_bytes"])


def _day(r):
    # Historical bulk_manifest.request_id and executable_manifest_v26.VERSION,
    # C1-PAID-DOWNLOADER commit 6bcbd69c7b68fe357cf340649cdac312f025b92c.
    if (r["source"], r["dataset"], r["archive_kind"]) != (_SOURCE, _DATASET, "gzip"):
        raise ValueError("FM_SCOPE")
    path = r["relative_path"]
    day = dt.date.fromisoformat(path.split("/")[-1].split("__")[2]).isoformat()
    obj = {"endpoint": _ENDPOINT, "mode": "MARKET_DAY", "capture": None,
           "parameters": {"dataset": _DATASET, "start_date": day},
           "source_version": "FinMind_v4_native_history_v26"}
    expected = (f"{day[:4]}/{_SOURCE}/{day[:7]}/{_PREFIX}{day}__{day}__"
                f"{_digest(obj)}__r12_1.json.gz")
    if path != expected or r["folder_period"] != day[:7]:
        raise ValueError("FM_REQUEST_BINDING")
    return day


def bind_fm_index(index: dict) -> None:
    """Bind the entire paid daily subset once, before processing any batches."""
    global _bound
    with _lock:
        _bound = frozenset()
        keys = []
        for sid, r in index.items():
            if (r["source"] == _SOURCE and r["dataset"] == _DATASET
                    and r["relative_path"].split("/")[-1].startswith(_PREFIX)):
                if sid != r["file_id"]:
                    raise ValueError("FM_IDENTITY")
                _day(r)
                keys.append(_key(r))
        if len(keys) != 6911 or _digest(sorted(keys)) != _PIN:
            raise ValueError("FM_INDEX_DRIFT")
        _bound = frozenset(keys)


class _Review(Exception):
    """Contains only fixed reason codes."""


def _get(day, token):
    conn = http.client.HTTPSConnection(_HOST, timeout=45)
    try:
        conn.set_debuglevel(0)
        conn.request("GET", _PATH + "?dataset=TaiwanStockPrice&start_date=" + day,
                     headers={"Authorization": "Bearer " + token,
                              "Accept": "application/json", "Accept-Encoding": "identity"})
        res = conn.getresponse()
        if res.status != 200 or res.getheader("Retry-After") is not None:
            raise _Review("FINMIND_HTTP_REVIEW")
        if (res.getheader("Content-Type", "").split(";")[0].strip().lower() != "application/json"
                or res.getheader("Content-Encoding", "identity").lower() != "identity"):
            raise _Review("FINMIND_CONTENT_TYPE")
        length = res.getheader("Content-Length")
        if length is not None and not 0 < int(length) <= _MAX:
            raise _Review("FINMIND_SIZE")
        raw = res.read(_MAX + 1)
        if not 0 < len(raw) <= _MAX or (length is not None and len(raw) != int(length)):
            raise _Review("FINMIND_SIZE")
        return raw
    finally:
        conn.close()


def _unique(items):
    obj = dict(items)
    if len(obj) != len(items):
        raise _Review("FINMIND_DUPLICATE_KEY")
    return obj


def _validate(raw, day, token):
    if token.encode() in raw:
        raise _Review("FINMIND_UNSAFE_RESPONSE")
    obj = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique, parse_float=Decimal)
    if (type(obj) is not dict or obj.keys() != {"msg", "status", "data"}
            or type(obj["status"]) is not int or obj["status"] != 200 or obj["msg"] != "success"
            or type(obj["data"]) is not list or not obj["data"]):
        raise _Review("FINMIND_API_REVIEW")
    seen = set()
    suspect = 0
    for r in obj["data"]:
        if (type(r) is not dict or r.keys() != _FIELDS or r["date"] != day
                or type(r["stock_id"]) is not str or not re.fullmatch("[A-Za-z0-9]{1,64}", r["stock_id"])
                or token in r["stock_id"] or r["stock_id"] in seen):
            raise _Review("FINMIND_ROW_SCOPE")
        seen.add(r["stock_id"])
        for k in _NUM:
            v = r[k]
            if (type(v) not in (int, Decimal) or not Decimal(v).is_finite()
                    or (k != "spread" and v < 0)):
                raise _Review("FINMIND_NUMERIC")
        # Some historical venue series use reference opens. Preserve them for review.
        vals = [r[k] for k in ("open", "close", "min", "max") if r[k]]
        if vals and ((r["min"] and r["min"] > min(vals)) or (r["max"] and r["max"] < max(vals))):
            suspect += 1
    return {"records": len(seen), "range_review": suspect}


def refetch_fm(meta: dict) -> tuple[dict, bytes]:
    """One GET at most. On an ambiguous response, stop the process's paid lane."""
    global _paused
    counts = {"requests": 0, "records": 0}
    detail = {"counts": counts}

    def review(code):
        return dict(detail, status="REVIEW", issues=[code]), b""

    with _lock:
        try:
            day = _day(meta)
            if (meta.get("scope") != "frozen" or _key(meta) not in _bound
                    or _sha(meta["file_id"].encode()) == UNCONFIRMED
                    or set(meta.get("pre", ())) - {"MAPPED_MISSING", "METADATA_MISMATCH"}
                    or day > dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat()):
                return review("FINMIND_NOT_BOUND")
        except Exception:
            return review("FINMIND_REQUEST_UNPROVEN")
        if _paused or day in _attempted:
            return review("FINMIND_ACCESS_PAUSED")
        token = os.environ.get("FINMIND_BACKER_TOKEN", "")
        if not re.fullmatch(r"[a-zA-Z0-9._~+/-]+=*", token):
            return review("FINMIND_AUTH_REQUIRED")
        detail.update(period=day, category=_DATASET, scope="ORIGINAL_RESPONSE",
                      source_url=_ENDPOINT + "?dataset=TaiwanStockPrice&start_date=" + day)
        _attempted.add(day)
        counts["requests"] = 1
        try:
            raw = _get(day, token)
            counts.update(_validate(raw, day, token))
        except _Review as exc:
            _paused = True
            return review(str(exc))
        except Exception:
            _paused = True
            return dict(detail, status="ERROR", issues=["FINMIND_TRANSPORT_OR_JSON"]), b""
        issues = ["NEW_VERSION_REVIEW_REQUIRED"]
        if counts["range_review"]:
            issues.append("OHLC_RANGE_REVIEW")
        return dict(detail, status="CANDIDATE", issues=issues, sha256=_sha(raw), bytes=len(raw)), raw
