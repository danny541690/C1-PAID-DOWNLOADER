"""FinMind additions to the QA007 registry. Hub owns requests, budgets and commits.

Only an ACCEPTED preview's prepared body can be persisted. verify() requires the
independent storage readback before commit. No response text is used as a log.
"""
import datetime as dt
import hashlib
import http.client
import json
import math
import os
import re
from zoneinfo import ZoneInfo

from bronze_auto.sources import SourceRegistry, default_specs, inspect_payload

BACK = "FinMind_Backer"
FREE = "FinMind_Free"
PRICE = "TaiwanStockPrice"
FIELDS = {
    PRICE: ("open", "max", "min", "close", "Trading_Volume"),
    PRICE+"Adj": ("open", "max", "min", "close", "Trading_Volume"),
    "TaiwanStockMarketValue": ("market_value",),
    "TaiwanStockPER": ("PBR", "PER", "dividend_yield"),
    "TaiwanStockShareholding": ("ForeignInvestmentShares", "NumberOfSharesIssued"),
    "TaiwanStockDayTrading": ("Volume", "BuyAmount", "SellAmount"),
    "TaiwanStockMarginPurchaseShortSale": ("MarginPurchaseTodayBalance", "ShortSaleTodayBalance"),
}


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def plan(begin, now):
    """Weekday candidates only. Hub applies the actual exchange calendar."""
    if now.tzinfo:
        now = now.astimezone(ZoneInfo("Asia/Taipei"))
    end = now.date() - dt.timedelta(days=int(now.hour < 21))
    tasks, unknown = [], []
    if end < dt.date.fromisoformat(begin):
        return tasks, unknown
    registry = SourceRegistry()
    specs = {s["dataset"]: s for s in default_specs() if s["provider"] == BACK}
    for dataset in FIELDS:
        if dataset not in specs or specs[dataset].get("entity") == "UNBOUND":
            unknown.append(dict(provider=BACK, dataset=dataset, code="MARKET_ROUTE_UNBOUND"))
            continue
        result = registry.plan(specs[dataset], begin, end.isoformat())
        unknown.extend(result["unknown"])
        for t in result["tasks"]:
            if t["api_mode"] != "MARKET_DAY":
                unknown.append(dict(provider=BACK, dataset=dataset, code="MARKET_CONTRACT_CHANGED"))
            elif dt.date.fromisoformat(t["period"]).weekday() < 5:
                tasks.append(dict(t, window="latest", work_kind="download"))
    return tasks, unknown


def free_tasks(state, read):
    """Require a live QA007 gap plus its two original hashed basis receipts."""
    tasks, unknown, seen = [], [], set()

    def verified(ref):
        if not ref["id"] or not ref["parent"]:
            raise ValueError
        raw = read(ref)
        if len(raw) != int(ref["size"]) or _sha(raw) != ref["sha256"]:
            raise ValueError
        return raw

    for key, ref in state.get("gap_receipts", {}).items():
        try:
            proof = json.loads(verified(ref))
            src = state["tasks"][proof["source_task"]]
            if src["status"] in {"VERIFIED", "SOURCE_VERIFIED", "ADMITTED_99"}:
                continue
            basis = proof["basis_evidence"]
            if src["acceptance"] != basis[0]:
                continue  # superseded comparison
            scope = proof["original"]
            provider, day, entity = proof["official_provider"], proof["period_start"], proof["entity"]
            if not (proof["kind"] == "OFFICIAL_GAP" and proof["population_known"] is True
                    and proof["availability"] == "AVAILABLE" and proof["status"] in ("MISSING", "INVALID")
                    and proof["missing_native_keys"] == [key] and proof["target_dataset"] == PRICE
                    and proof["session"] == scope["session"] == "ALL_REPORTED"
                    and provider == proof["market"] == scope["provider"] == scope["market"]
                    and (provider, scope["dataset"]) in {("TWSE", "prices_indices"), ("TPEx", "prices")}
                    and day == proof["period_end"] == scope["period"] == dt.date.fromisoformat(day).isoformat()
                    and re.fullmatch(r"[1-9][0-9]{3}", entity) and isinstance(basis, list)
                    and len(basis) == 2 and basis[0]["id"] != basis[1]["id"]
                    and all(src["task"][k] == scope[k] for k in ("provider", "dataset", "period"))):
                raise ValueError
            for b in basis:
                verified(b)
            if (day, entity) in seen:
                continue
            spec = dict(provider=FREE, dataset=PRICE, market=provider, entity=entity,
                        gap_evidence=ref, frequency="DAY")
            result = SourceRegistry().plan(spec, day, day)
            unknown.extend(result["unknown"])
            for t in result["tasks"]:
                tasks.append(dict(t, window=src["task"].get("window", "latest"), work_kind="gap"))
                seen.add((day, entity))
        except Exception:
            unknown.append(dict(provider=FREE, dataset=PRICE, code="FREE_GAP_EVIDENCE_UNPROVEN",
                                key_sha256=_sha(str(key).encode())))
    return tasks, unknown


def _classify(http, doc):
    msg = str(doc.get("msg", "")).lower()
    code = str(http if http != 200 else doc.get("status", 200))
    if any(x in msg for x in ("subscription expired", "plan expired", "membership expired",
                              "your level is free", "payment required", "方案已到期", "權限已過期")):
        return "AUTH", "FINMIND_PLAN_EXPIRED", "PROVIDER"
    if code in ("402", "429") or "request limit" in msg or "request reach" in msg or "quota" in msg:
        return "QUOTA", "FINMIND_SHARED_QUOTA", "FinMind_shared"
    if "ip banned" in msg or "ip is banned" in msg or code == "403" and "ban" in msg:
        return "QUOTA", "FINMIND_IP_HOLD", "FinMind_shared"
    if "your level is register" in msg:
        return "AUTH", "FINMIND_REGISTER_ONLY", "PROVIDER"
    if "tokenleveltoolow" in msg or "update your user level" in msg or "level too low" in msg:
        return "AUTH", "FINMIND_DATASET_LEVEL", "DATASET"
    if code in ("401", "403") or "tokenillegal" in msg or "token" in msg and any(
            word in msg for word in ("invalid", "illegal", "expired", "wrong")):
        return "AUTH", "FINMIND_AUTH", "PROVIDER"
    if code.startswith("5") or code in ("408", "0", "None"):
        return "RETRY", "FINMIND_TEMPORARY", "TASK"
    if code != "200":
        return "HOLD", "FINMIND_REQUEST_REJECTED", "TASK"
    return None


def account(role):
    """Check usage only. This endpoint cannot prove MARKET_DAY authorisation."""
    name = {BACK: "FINMIND_BACKER_TOKEN", FREE: "FINMIND_FREE_TOKEN"}.get(role)
    value = os.environ.get(name, "").strip() if name else ""
    if not value:
        return dict(state="AUTH", remaining=None, reason="MISSING_ROLE_TOKEN")
    conn = None
    try:
        conn = http.client.HTTPSConnection("api.web.finmindtrade.com", timeout=20)
        conn.request("GET", "/v2/user_info", headers={"Authorization": "Bearer " + value})
        response = conn.getresponse()
        raw = response.read(65537)
        try:
            doc = json.loads(raw)
        except ValueError:
            doc = {"msg": raw[:4096].decode("utf-8", "ignore")}
        error = _classify(response.status, doc if isinstance(doc, dict) else {})
        if error:
            state, reason, scope = error
            return dict(state=state if state in ("AUTH", "QUOTA") else "UNKNOWN",
                        remaining=0 if state == "QUOTA" else None, reason=reason, scope=scope)
        if not isinstance(doc, dict) or len(raw) > 65536:
            raise ValueError
        # Optional role hints can deny access. An absent or positive hint alone never reopens a gate.
        if role == BACK and any(str(doc.get(k,"")).strip().lower() in ("free","register","registered","expired")
                                for k in ("level","user_level","plan","membership")):
            return dict(state="AUTH",remaining=None,reason="FINMIND_REGISTER_ONLY")
        counts = [doc[k] for k in ("api_request_limit", "user_count")]
        if not all(re.fullmatch(r"[0-9]+", str(n)) for n in counts):
            raise ValueError
        limit, used = map(int, counts)
        remaining = max(0, limit - used)
        return dict(state="OK" if remaining else "QUOTA", remaining=remaining, limit=limit,
                    used=used, reason="USAGE_ONLY" if remaining else "FINMIND_SHARED_QUOTA")
    except Exception:
        return dict(state="UNKNOWN", remaining=None, reason="FINMIND_USAGE_UNKNOWN")
    finally:
        if conn is not None:
            conn.close()


def _reject(*_):
    raise ValueError


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs) or any(k.lower() in {
            "token", "token_tail", "access_token", "authorization", "api_key", "password"
    } for k in obj):
        raise ValueError
    return obj


def _finite(s):
    x = float(s)
    return x if math.isfinite(x) else _reject()


def _decode(raw):
    """Slice at JSON member boundaries, never reserialize a number or a row."""
    text = raw.decode("utf-8-sig")
    parser = json.JSONDecoder(object_pairs_hook=_unique, parse_constant=_reject, parse_float=_finite)
    skip = re.compile(r"[ \r\n\t]*").match
    i = skip(text, 0).end()
    if text[i] != "{":
        raise ValueError
    doc, safe, data = {}, [], b""
    while True:
        start = skip(text, i+1).end()
        key, i = parser.raw_decode(text, start)
        i = skip(text, i).end()
        if not isinstance(key, str) or key in doc or text[i] != ":":
            raise ValueError
        pos = skip(text, i+1).end()
        doc[key], i = parser.raw_decode(text, pos)
        if key != "token_tail":
            safe.append(text[start:i])
        if key == "data":
            data = text[pos:i].encode()
        i = skip(text, i).end()
        if text[i] == "}":
            if skip(text, i+1).end() != len(text):
                raise ValueError
            break
        if text[i] != ",":
            raise ValueError
    body = ("{" + ",".join(safe) + "}").encode() if "token_tail" in doc else raw
    return doc, body, data


def prepare(task, response):
    """Call once immediately after HTTP, before logging or persisting anything."""
    raw = response.get("body", b"")
    http = response.get("status")
    meta = dict(original_sha256=_sha(raw), original_size=len(raw), raw_preserved=False,
                pit_verified=False, population_verified=False)
    out = dict(body=b"", headers={}, status=http, complete=response.get("complete", True),
               truncated=response.get("truncated", False), request_url=task.get("request_url"),
               observed_at=response.get("observed_at"), finmind_evidence=meta)

    def end(status, reason, scope="TASK", count=0):
        out["finmind_result"] = dict(status=status, reason=reason, scope=scope,
                                     row_count=count, period=task.get("period"), meta=meta)
        return out

    if out["complete"] is not True or out["truncated"]:
        return end("RETRY", "FINMIND_TRUNCATED")
    if response.get("request_url", task.get("request_url")) != task.get("request_url"):
        return end("HOLD", "FINMIND_ROUTE_MISMATCH")
    try:
        doc, body, data = _decode(raw)
    except (ValueError, IndexError, TypeError, RecursionError):
        failure = _classify(http, {"msg": raw[:4096].decode("utf-8", "ignore")}) if http != 200 else None
        return end(*(failure or ("HOLD", "FINMIND_BAD_JSON")))
    failure = _classify(http, doc)
    if failure:
        return end(*failure)
    if (http != 200 or doc.get("status") != 200 or doc.get("msg", "success") != "success"
            or set(doc) - {"msg", "status", "token_tail", "data"} or not isinstance(doc.get("data"), list)):
        return end("HOLD", "FINMIND_ENVELOPE")
    dataset, day, provider = task["dataset"], task["period"], task["provider"]
    if (dataset not in FIELDS or provider not in (FREE, BACK)
            or provider == FREE and (dataset != PRICE or not task.get("gap_evidence")
                                     or task.get("entity") in ("", None, "all", "UNBOUND"))
            or provider == BACK and task.get("entity", "all") != "all"):
        return end("HOLD", "FINMIND_SCOPE")
    if not doc["data"]:
        return end("EMPTY", "EMPTY_NOT_PROOF_OF_ABSENCE")
    seen = set()
    fields = FIELDS[dataset]
    for row in doc["data"]:
        if not isinstance(row, dict) or row.get("date") != day:
            return end("HOLD", "FINMIND_DATE")
        stock = row.get("stock_id")
        if not isinstance(stock, str) or not stock.strip() or stock != stock.strip():
            return end("HOLD", "FINMIND_ENTITY")
        if provider == FREE and stock != task["entity"]:
            return end("HOLD", "FINMIND_FREE_ENTITY")
        if stock in seen:
            return end("HOLD", "FINMIND_DUPLICATE_KEY")
        if not all(k in row and type(row[k]) in (int, float) for k in fields):
            return end("HOLD", "FINMIND_NATIVE_SCHEMA")
        seen.add(stock)
    if body != raw:
        check, cleaned, actual = _decode(body)
        if actual != data or cleaned != body or check["data"] != doc["data"] or "token_tail" in check:
            return end("HOLD", "FINMIND_REDACTION_MISMATCH")
    meta.update(stored_sha256=_sha(body), stored_size=len(body), raw_preserved=body == raw,
                redacted=body != raw, data_sha256=_sha(data), dataset=dataset, provider=provider,
                capability="THIS_DATASET_SCOPE_ONLY", adjusted=dataset == PRICE+"Adj")
    out["body"] = body
    return end("ACCEPTED", "FINMIND_NATIVE_CANDIDATE", count=len(seen))


def inspect(task, response):
    if "finmind_result" not in response:
        response = prepare(task, response)
    return dict(response["finmind_result"])


def verify(task, response, readback):
    """Reparse cloud bytes using independent QA007 native decoder."""
    result = inspect(task, response)
    if result["status"] != "ACCEPTED":
        return result
    if not isinstance(readback, bytes) or _sha(readback) != result["meta"]["stored_sha256"]:
        return dict(result, status="HOLD", reason="FINMIND_READBACK_MISMATCH")
    parsed = inspect_payload(task, readback, {"status": 200, "complete": True})
    if (parsed.get("status") != "PARSED" or not parsed.get("eligible_for_acceptance")
            or parsed.get("row_count") != result["row_count"] or parsed.get("actual_periods") != [task["period"]]
            or result["meta"]["dataset"] != task["dataset"] or result["meta"]["provider"] != task["provider"]):
        return dict(result, status="HOLD", reason="FINMIND_INDEPENDENT_PARSE")
    return dict(result, reason="FINMIND_NATIVE_READBACK_VERIFIED",
                meta=dict(result["meta"], native_key_sha256=parsed["native_key_sha256"]))
