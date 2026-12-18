"""Append-only source request ledger. Drive operations are never source attempts."""

import http.client, urllib.parse, json, threading, time, datetime as dt, re, email.utils
from .access import (
    BACK,
    FREE,
    TZ,
    private,
    readback,
    credentials,
    require,
    safe,
    stamp,
    sha,
    encode,
    DriveError,
    account,
)
from .state import fixed, unique
from .pilot import folder
from .adapters import route, validate, HOSTS, DAILY, decode
from .plan import CONFIG
from .policy import DOWNLOADS, MAX_LEDGER, GENERATIONS
from .quality import number
from .content import native


def classify(code, b):
    text = b[:4096].lower()
    if b"tokenillegal" in text or b"token is illegal" in text:
        return "AUTH_INVALID"
    if b"tokenleveltoolow" in text:
        return "ENTITLEMENT_INACTIVE"
    if b"ip banned" in text or b"ip is banned" in text:
        return "IP_BANNED"
    if code in (402, 429) or b"request reach" in text or b"quota exceeded" in text:
        return "DEFERRED_QUOTA"
    if code == 408 or 500 <= code < 600:
        return "TRANSIENT"
    if code != 200:
        return "HTTP_" + str(code)
    if not b.strip() or b"access denied" in text or b"request rejected" in text:
        return "FALSE_SUCCESS"
    return "RECEIVED"


def retry_delay(value):
    try:
        return max(1, int(value))
    except Exception:
        try:
            return max(
                1,
                int(email.utils.parsedate_to_datetime(value).timestamp() - time.time()),
            )
        except Exception:
            return 3600


def params(row):
    return [row["source"], row["dataset"], row["period"], row.get("scope", "")]


def logical(row):
    return sha(
        encode(
            [
                *params(row),
                row["mode"],
                row["frequency"],
                row.get("source_version", "original"),
                row.get("page", 1),
            ]
        )
    )


def request(row, maxbytes):
    s, k, t, scope = params(row)
    url, body = route(s, k, t, scope)
    u = urllib.parse.urlsplit(url)
    require(u.scheme == "https" and u.netloc in HOSTS, "HOST_SCOPE")
    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; BronzeDaily/3.0)",
        "Accept-Encoding": "identity",
    }
    if body:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    if s in (FREE, BACK):
        require(u.netloc == "api.finmindtrade.com" and credentials(s), "TOKEN_MISSING")
        headers["Authorization"] = "Bearer " + credentials(s)
    c = http.client.HTTPSConnection(
        u.netloc, timeout=75 if s in (*DAILY, "TAIFEX") else 30
    )
    src = dict(
        url=url,
        body_sha=sha(body or b""),
        http=None,
        bytes=0,
        sent=False,
        started=stamp(),
    )
    t0 = time.monotonic()
    try:
        c.connect()
        src["sent"] = None
        c.request(
            "POST" if body else "GET",
            u.path + ("?" + u.query if u.query else ""),
            body=body,
            headers=headers,
        )
        src["sent"] = True
        r = c.getresponse()
        src.update(
            http=r.status,
            retry_after=r.getheader("Retry-After"),
            last_modified=r.getheader("Last-Modified"),
        )
        b = r.read(maxbytes)
        src.update(bytes=len(b), sha256=sha(b))
        if s in (FREE, BACK) and credentials(s).encode() in b:
            return dict(src, reason="SECRET_ECHO"), b""
        return dict(
            src, reason="SIZE_LIMIT" if len(b) >= maxbytes else classify(r.status, b)
        ), b
    except Exception as e:
        return dict(
            src,
            reason="TRANSPORT_UNCERTAIN"
            if src["sent"] is not False
            else "CONNECT_FAILED",
            cause=safe(e),
            detail=(
                str(e)[:180]
                if isinstance(e, (TimeoutError, ConnectionResetError))
                and s not in (FREE, BACK)
                else safe(e)
            ),
        ), b""
    finally:
        c.close()


def login():
    seen = {}
    auth = {}
    for s in (BACK, FREE):
        t = credentials(s)
        if t not in seen:
            seen[t] = dict(account(s), checked=stamp(), role=s)
        auth[s] = dict(seen[t], reused=seen[t]["role"] != s)
    return auth


def budget(todo, auth, space):
    fm = min(
        [max(0, v["limit"] - v["used"] - 5) for v in auth.values() if "limit" in v]
        or [0]
    )
    official = sum(x["source"] not in (BACK, FREE) for x in todo)
    fm = min(DOWNLOADS * (len(todo) - official), fm)
    limit = DOWNLOADS * official + fm
    return dict(
        max_http_requests=limit,
        max_finmind_requests=fm,
        max_download_bytes=min(space // 2, limit * CONFIG["max_response_bytes"]),
        pool="conservative_shared",
        per_service_seconds=CONFIG["per_provider_seconds"],
        parallel=CONFIG["source_threads"],
        max_attempts=DOWNLOADS,
        attempted=0,
        sent=0,
        bytes=0,
        fm=0,
        uncertain=0,
    )


def eligibility(login_state, reason, was_enabled=False):
    if was_enabled:
        return "ELIGIBLE"
    if reason == "CAPTURED":
        return "ELIGIBLE"
    if login_state == "TOKEN_MISSING":
        return "SKIPPED_TOKEN_MISSING"
    if reason in ("DEFERRED_QUOTA", "IP_BANNED") or login_state in (
        "DEFERRED_QUOTA",
        "IP_BANNED",
    ):
        return reason if reason in ("DEFERRED_QUOTA", "IP_BANNED") else login_state
    if reason == "AUTH_INVALID" or login_state == "AUTH_INVALID":
        return "SKIPPED_AUTH_INVALID"
    if reason == "ENTITLEMENT_INACTIVE":
        return "SKIPPED_ENTITLEMENT_INACTIVE"
    return "SKIPPED_ENTITLEMENT_UNKNOWN"


def admissible(raw, x):
    s, k, t, scope = params(x)
    b = raw
    v = validate(s, k, t, b, scope)
    require(v["period"] == t, "PAYLOAD_PERIOD")
    census = x.get("native_key_evidence")
    known = None
    if census and census.get("verified") is True:
        require(
            census.get("scope") == params(x)
            and census.get("published_at")
            and census.get("source_hash")
            and census["source_hash"] != sha(b)
            and census["keys_sha"] == sha(encode(census["keys"]))
            and census["keys"],
            "UNIVERSE_EVIDENCE",
        )
        known = [tuple(k) if isinstance(k, list) else k for k in census["keys"]]
        require(len(known) == len(set(known)), "DUPLICATE_CENSUS")
    return native(s, k, t, b, v, known=known)


def can_recover(last, now, evidence=None):
    if not evidence or last.get("generation", 1) >= GENERATIONS:
        return False
    reasons = {
        "AUTH_INVALID": "AUTH_RESTORED",
        "ENTITLEMENT_INACTIVE": "MODE_RESTORED",
        "DEFERRED_QUOTA": "QUOTA_RESTORED",
        "IP_BANNED": "SERVICE_RESTORED",
        "TRANSIENT": "SERVICE_RESTORED",
        "CONNECT_FAILED": "SERVICE_RESTORED",
    }
    return bool(
        evidence.get("type") in reasons.values()
        and reasons.get(last.get("reason")) == evidence["type"]
        and evidence.get("key") == last.get("key")
        and evidence.get("previous") == sha(encode(last))
        and evidence.get("verified") is True
        and evidence.get("proof_sha")
        and last.get("fetched_at", "") < evidence.get("at", "") <= now
        and (last.get("next_retry_at") or "") <= now
    )


def resume_capture(d, intent):
    try:
        m = private(d.get(intent["reserved_id"]))
    except DriveError as e:
        if e.code == 404:
            return None
        raise
    props = m.get("appProperties", {})
    require(
        m["parents"][0] in (intent["parent"], intent["isolation"])
        and props.get("key") == intent["key"]
        and props.get("sha") == m["sha256Checksum"],
        "RECONCILE_ONLY",
    )
    b = readback(d, m)
    good = m["parents"] == [intent["parent"]]
    proof = admissible(b, intent["unit"]) if good else None
    return dict(
        intent,
        reason="CAPTURED" if good else props.get("reason", "ISOLATED"),
        recovered=True,
        proof=proof,
        version=m["version"],
        sent=True,
        http=int(props["http"]),
        bytes=len(b),
        sha256=sha(b),
        file=m["id"],
        stored_at=m["modifiedTime"],
        fetched_at=props["at"],
        folder=m["parents"][0],
    )


def retry_safe(d, last, x):
    # Only public read-only requests with a terminal ledger entry and no stored payload.
    s, k, t, scope = params(x)
    if not (s in DAILY or s == "TAIFEX" and k in ("fut", "opt")):
        return False
    if (
        last.get("reason") != "TRANSPORT_UNCERTAIN"
        or last.get("cause") != "TimeoutError"
        or not last.get("sent")
        or last.get("bytes") != 0
        or last.get("file")
        or last.get("sha256")
        or last.get("http") not in (None, 200)
    ):
        return False
    if (
        last.get("key") != logical(x)
        or not 0 < last.get("lifetime_attempt", 0) < MAX_LEDGER
        or not 0
        < last.get("incident_attempt", last.get("lifetime_attempt", 0))
        < DOWNLOADS
        or (
            last.get("generation", 1) == 1
            and last.get("incident_attempt", last["lifetime_attempt"])
            != last["lifetime_attempt"]
        )
        or last["lifetime_attempt"] > DOWNLOADS * last.get("generation", 1)
    ):
        return False
    url, body = route(s, k, t, scope)
    if last.get("url") != url or last.get("body_sha") != sha(body or b""):
        return False
    if body and (s != "TAIFEX" or not url.endswith(("/futDataDown", "/optDataDown"))):
        return False
    try:
        d.get(last["reserved_id"])
    except DriveError as e:
        return e.code == 404
    return False


class Transport:
    def __init__(self, d, root, base, info, budget, auth, work):
        self.d, self.info, self.b, self.auth = d, info, budget, auth
        self.lock = threading.Lock()
        self.halt = {}
        self.ids = []
        self.reserved = 0
        self.journal = folder(d, base, "requests")
        self.quarantine = folder(d, base, "isolated")
        self.files = unique(d, self.journal)
        self.parents = {}
        self.clocks = {}
        self.root = root
        self.dirs = {(): root}
        for x in work:
            tag = (x["source"], x["period"][:7])
            if tag in self.parents:
                continue
            try:
                s, ym = tag
                require(
                    s in (*DAILY, "TAIFEX", "TDCC", "MOPS", "NDC", FREE, BACK)
                    and re.fullmatch("20[0-9]{2}-[0-9]{2}", ym),
                    "PATH",
                )
                path = ()
                for n in [ym[:4], s, ym]:
                    if path + (n,) not in self.dirs:
                        self.dirs[path + (n,)] = folder(d, self.dirs[path], n)
                    path += (n,)
                self.parents[tag] = self.dirs[path]
            except Exception:
                self.parents[tag] = None

    def alloc(self):
        with self.lock:
            if not self.ids:
                self.ids = self.d.generate_ids(100)
            return self.ids.pop()

    def write(self, n, x):
        require(n not in self.files, "JOURNAL_CONFLICT")
        self.files[n] = fixed(self.d, self.journal, n, encode(x), self.alloc())

    def old(self, n):
        return json.loads(readback(self.d, self.files[n]))

    def restore(self, work):
        """Rebuild counters from the append-only journal after interruption."""
        if not self.files:
            return
        from concurrent.futures import ThreadPoolExecutor

        allowed = {logical(x): x for x in work}
        names = [
            n
            for n in self.files
            if n.endswith(".intent") and n.partition("-")[0] in allowed
        ]

        def ledger(name):
            intent = self.old(name)
            if intent["update_id"] != self.info["update_id"]:
                return
            key = intent["key"]
            x = allowed[key]
            s, k, t, _ = params(x)
            n = intent["lifetime_attempt"]
            require(
                key == logical(intent["unit"])
                and name == f"{key}-{n}.intent"
                and n <= MAX_LEDGER
                and self.parents.get((s, t[:7])) == intent["parent"],
                "INTENT_DRIFT",
            )
            rec = name[:-7] + ".receipt"
            if rec in self.files:
                z = self.old(rec)
                require(
                    all(
                        z[a] == intent[a]
                        for a in (
                            "update_id",
                            "lifetime_attempt",
                            "key",
                            "reserved_id",
                            "unit",
                        )
                    ),
                    "JOURNAL_DRIFT",
                )
                return z
            result = resume_capture(self.d, intent)
            if result:
                self.write(rec, result)
                return result
            return dict(intent, reason="UNKNOWN_RECONCILE_ONLY", bytes=0, sent=None)

        with ThreadPoolExecutor(8) as pool:
            rows = [v for v in pool.map(ledger, names) if v]
        used = dict(attempted=len(rows), sent=0, bytes=0, fm=0, uncertain=0)
        for v in rows:
            s = v["unit"]["source"]
            reason = v["reason"]
            used["sent"] += int(v["sent"] is True)
            used["bytes"] += v["bytes"]
            used["fm"] += int(v["sent"] is not False and s in (FREE, BACK))
            used["uncertain"] += int(
                v["sent"] is None or reason == "TRANSPORT_UNCERTAIN"
            )
            if reason in ("IP_BANNED", "DEFERRED_QUOTA", "AUTH_INVALID"):
                self.halt["FinMind" if s in (FREE, BACK) else s] = reason
            elif reason in (
                "ENTITLEMENT_INACTIVE",
                "HTTP_401",
                "HTTP_403",
                "INVALID_MIXED_WARRANT",
            ):
                self.halt[s, v["unit"]["dataset"]] = reason
        for key, value in used.items():
            self.b[key] = max(self.b[key], value)
        require(
            self.b["attempted"] <= self.b["max_http_requests"]
            and self.b["fm"] <= self.b["max_finmind_requests"]
            and self.b["bytes"] <= self.b["max_download_bytes"],
            "BUDGET_DRIFT",
        )

    def issue(self, x):
        s, k, t, scope = params(x)
        key = logical(x)
        service = "FinMind" if s in (BACK, FREE) else s
        par = self.parents.get((s, t[:7]))

        def pending(reason):
            return dict(unit=x, key=key, reason=reason, sent=False, bytes=0)

        if not par:
            return pending("FOLDER_CONFLICT")
        last = {}
        generation = 1
        inc_attempt = 1
        recovery = None
        for n in range(1, MAX_LEDGER + 1):
            stem = f"{key}-{n}"
            result = stem + ".receipt"
            name = stem + ".intent"
            if result in self.files:
                require(name in self.files, "RECEIPT_WITHOUT_INTENT")
                last = self.old(result)
                require(
                    last["key"] == key
                    and last["lifetime_attempt"] == n
                    and logical(last["unit"]) == key,
                    "LEDGER_DRIFT",
                )
                if last["reason"] == "CAPTURED":
                    m = private(self.d.get(last["file"]))
                    require(
                        m["parents"] == [par] and m["sha256Checksum"] == last["sha256"],
                        "STORED_DRIFT",
                    )
                    admissible(readback(self.d, m), x)
                    return dict(last, reused=True)
                continue
            require(
                not any(
                    t.startswith(key + "-") and int(t.split("-")[1].split(".")[0]) > n
                    for t in self.files
                ),
                "LEDGER_HOLE",
            )
            if name in self.files:
                z = resume_capture(self.d, self.old(name))
                if not z:
                    return pending("UNKNOWN_RECONCILE_ONLY")
                self.write(result, z)
                return z
            if last:
                generation = last.get("generation", 1)
                prev = last.get("incident_attempt", last["lifetime_attempt"])
                inc_attempt = prev + 1
                recovery = last.get("recovery_evidence")
                ev = self.info.get("recovery", {}).get(key)
                if (last.get("next_retry_at") or "") > stamp():
                    return last
                if (
                    last["reason"]
                    in (
                        "AUTH_INVALID",
                        "ENTITLEMENT_INACTIVE",
                        "DEFERRED_QUOTA",
                        "IP_BANNED",
                    )
                    or inc_attempt > DOWNLOADS
                ):
                    if not can_recover(last, stamp(), ev):
                        return last
                    generation += 1
                    inc_attempt = 1
                    recovery = ev
                elif last["reason"] == "TRANSPORT_UNCERTAIN":
                    if key not in self.info.get(
                        "reconciled_keys", []
                    ) or not retry_safe(self.d, last, x):
                        return last
                elif last["reason"] not in (
                    "TRANSIENT",
                    "CONNECT_FAILED",
                    "FALSE_SUCCESS",
                    "DEFERRED_QUOTA",
                ):
                    return last
            if inc_attempt > DOWNLOADS or generation > GENERATIONS:
                return last
            if service in self.halt or (s, k) in self.halt:
                return pending(self.halt.get(service, self.halt.get((s, k))))
            if (
                service == "FinMind"
                and self.auth[s]["state"] != "PENDING_CAPABILITY_CHECK"
            ):
                return pending(self.auth[s]["state"])
            cap = CONFIG["max_response_bytes"]
            with self.lock:
                b = self.b
                if (
                    b["attempted"] >= b["max_http_requests"]
                    or b["bytes"] + self.reserved + cap > b["max_download_bytes"]
                ):
                    return pending("BUDGET")
                if service == "FinMind" and b["fm"] >= b["max_finmind_requests"]:
                    return pending("DEFERRED_QUOTA")
                self.reserved += cap
                b["attempted"] += 1
                if service == "FinMind":
                    b["fm"] += 1
            intent = dict(
                key=key,
                unit=x,
                parent=par,
                isolation=self.quarantine,
                reserved_id=self.alloc(),
                lifetime_attempt=n,
                generation=generation,
                incident_attempt=inc_attempt,
                recovery_evidence=recovery,
                commit=self.info.get("commit"),
                update_id=self.info["update_id"],
                job=self.info["job"],
                run=self.info["run"],
                at=stamp(),
            )
            self.write(name, intent)
            time.sleep(max(0, self.clocks.get(service, 0) - time.monotonic()))
            self.clocks[service] = time.monotonic() + CONFIG["per_provider_seconds"]
            src, body = request(x, cap)
            with self.lock:
                self.reserved -= cap
                b["bytes"] += src["bytes"]
                b["sent"] += int(src["sent"] is True)
                b["uncertain"] += int(
                    src["sent"] is None or src["reason"] == "TRANSPORT_UNCERTAIN"
                )
                if service == "FinMind" and src["sent"] is False:
                    b["fm"] -= 1
            reason = src["reason"]
            proof = None
            if reason == "RECEIVED":
                try:
                    proof = admissible(body, x)
                    reason = "CAPTURED"
                except Exception as e:
                    reason = "INVALID_" + safe(e)
            last = dict(intent, **src)
            last.update(
                reason=reason,
                fetched_at=stamp(),
                published_at=x.get("published_at"),
                proof=proof,
            )
            if reason in ("IP_BANNED", "DEFERRED_QUOTA", "AUTH_INVALID"):
                self.halt[service] = reason
            if reason in (
                "ENTITLEMENT_INACTIVE",
                "HTTP_401",
                "HTTP_403",
                "INVALID_MIXED_WARRANT",
            ):
                self.halt[s, k] = reason
            if (
                reason in ("IP_BANNED", "DEFERRED_QUOTA")
                or inc_attempt == DOWNLOADS
                and reason in ("TRANSIENT", "CONNECT_FAILED")
            ):
                last["next_retry_at"] = (
                    dt.datetime.now(TZ)
                    + dt.timedelta(seconds=retry_delay(src.get("retry_after")))
                ).isoformat(timespec="seconds")
            if body:
                target = par if proof else self.quarantine
                ext = (
                    {"MOPS": "html", "TAIFEX": "csv"}.get(s, "json") if proof else "bin"
                )
                fname = f"R3_{k}_{t}_{key[:16]}_{sha(body)}.{ext}"
                if not proof:
                    fname = f"isolated-{key}-{n}-{sha(body)}.bin"
                m = fixed(
                    self.d,
                    target,
                    fname,
                    body,
                    intent["reserved_id"],
                    "application/octet-stream",
                    dict(
                        key=key,
                        sha=sha(body),
                        http=str(src["http"]),
                        at=last["fetched_at"],
                        reason=reason,
                    ),
                )
                last.update(
                    file=m["id"],
                    folder=target,
                    version=m["version"],
                    stored_at=m["modifiedTime"],
                )
            self.write(result, last)
            if (
                reason == "TRANSPORT_UNCERTAIN"
                and key in self.info.get("reconciled_keys", [])
                and inc_attempt < DOWNLOADS
            ):
                time.sleep(2 ** min(inc_attempt, 4))
                continue
            if (
                reason not in ("TRANSIENT", "CONNECT_FAILED", "FALSE_SUCCESS")
                or inc_attempt == DOWNLOADS
            ):
                return last
            time.sleep(2 ** min(inc_attempt, 4))
        return last
