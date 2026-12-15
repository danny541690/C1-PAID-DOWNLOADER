"""One controller-wide Drive client, with one transport per I/O thread.

OAuth, multipart encoding, quota distinctions and read-only retry semantics
adapted from scripts/r11_backer/{drive_pilot,drive_retry,quota}.py at
ecc9313ad578be9dfbed81a6b8e28d17adae4b74. No legacy roots or retry wrappers.
The controller owns durable write attempts and uncertain-result recovery.
"""
import hashlib
import json
import math
import os
import threading
import time
from email.utils import parsedate_to_datetime
from http.client import HTTPException, HTTPSConnection, IncompleteRead
from random import uniform
from urllib.parse import quote, urlencode
from uuid import uuid4

FOLDER = "application/vnd.google-apps.folder"
FIELDS = ("id,name,mimeType,parents,size,md5Checksum,sha256Checksum,modifiedTime,"
          "version,trashed,appProperties,ownedByMe,shared,"
          "capabilities(canAddChildren,canEdit,canListChildren,canDownload,canCopy)")
FILES = "/drive/v3/files"
UPLOAD = "/upload/drive/v3/files"
RATE = {"rateLimitExceeded", "userRateLimitExceeded", "RATE_LIMIT_EXCEEDED",
        "sharingRateLimitExceeded"}
GLOBAL = {"storageQuotaExceeded", "dailyLimitExceeded", "dailyLimitExceededUnreg",
          "activeItemCreationLimitExceeded", "authError", "invalid_grant",
          "invalid_client", "insufficientPermissions", "accessNotConfigured",
          "missingOAuth", "invalidOAuth", "quotaExceeded", "cooldown"}
KNOWN = GLOBAL | RATE | {"notFound", "insufficientFilePermissions", "forbidden",
                         "cannotCopyFile", "fileNotDownloadable", "domainPolicy",
                         "teamDriveFileLimitExceeded", "numChildrenInNonRootLimitExceeded",
                         "alreadyExists", "fileAlreadyExists", "conflict", "invalidPageToken",
                         "badRequest", "backendError", "internalError", "invalid"}


class DriveError(Exception):
    def __init__(self, code, reason, retry_after=0):
        self.code, self.reason = code, reason
        self.retry_after = retry_after
        self.hard = code == 401 or reason in GLOBAL
        self.limited = not self.hard and (code == 429 or (code == 403 and reason in RATE))
        self.transient = not self.hard and (
            self.limited or code in (0, 408) or 500 <= code < 600)
        super().__init__(f"Drive {code} {reason}")


def _retry_after(header):
    value = (header or "").strip()
    if value.isascii() and value.isdecimal() and len(value) <= 12:
        return int(value)
    try:
        stamp = parsedate_to_datetime(value)
        if stamp.tzinfo:
            return max(0, stamp.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        pass
    return 0


def _reason(body):
    # Never include server messages, IDs, raw responses or URLs in exceptions.
    try:
        err = json.loads(body)["error"]
        if isinstance(err, str):
            return err if err in KNOWN else "httpError"
        for entry in err.get("errors", []) + err.get("details", []):
            if entry.get("reason") in KNOWN:
                return entry["reason"]
    except (ValueError, KeyError, AttributeError, TypeError):
        pass
    return "httpError"


def _escape(value):
    return value.replace("\\", "\\\\").replace("'", "\\'")


class Drive:
    def __init__(self):
        self._sessions = threading.local()
        self._refresh = threading.Lock()
        self._access, self._expiry = None, 0
        self._gate = threading.Lock()
        self._rps, self._next, self._last_cut = 12.0, 0.0, -60.0
        self._latencies = []
        self._errors = self._limited = self._retries = 0

    def slow(self):
        with self._gate:
            self._cut()

    def _cut(self):
        now = time.monotonic()
        if now - self._last_cut >= 15:
            self._rps = max(1.0, self._rps / 2)
            self._last_cut = now

    def faster(self):
        with self._gate:
            if time.monotonic() - self._last_cut >= 60:
                self._rps = min(24.0, self._rps + 2)

    def metrics(self):
        with self._gate:
            latencies, self._latencies = self._latencies, []
            n = len(latencies)
            result = {"requests": n, "rps": self._rps, "errors": self._errors,
                      "limited": self._limited, "retries": self._retries}
            self._errors = self._limited = self._retries = 0
        result["p95"] = sorted(latencies)[math.ceil(n * .95) - 1] if n else 0.0
        return result

    def _slot(self):
        # No advance reservations. A rate-limit response must also delay waiters.
        while True:
            with self._gate:
                now = time.monotonic()
                delay = self._next - now
                if delay <= 0:
                    self._next = now + 1 / self._rps
                    return now
                if delay > 120:
                    raise DriveError(429, "cooldown", math.ceil(delay))
            time.sleep(delay)

    def _token(self):
        with self._refresh:
            if time.monotonic() >= self._expiry:
                form = {k: os.getenv("GOOGLE_" + k.upper())
                        for k in ("client_id", "client_secret", "refresh_token")}
                if not all(form.values()):
                    raise DriveError(401, "missingOAuth")
                form["grant_type"] = "refresh_token"
                reply = self._send("POST", "/token", {}, urlencode(form).encode(),
                                   "application/x-www-form-urlencoded", oauth=True)
                if not reply.get("access_token"):
                    raise DriveError(401, "invalidOAuth")
                self._access = reply["access_token"]
                self._expiry = time.monotonic() + int(reply.get("expires_in", 3600)) - 120
            return self._access

    def _once(self, host, method, path, body, headers, mode):
        # http.client does not follow redirects or resend writes on disconnect.
        conn = getattr(self._sessions, host, None)
        if conn is None:
            conn = HTTPSConnection(host, timeout=40)
            setattr(self._sessions, host, conn)
        try:
            conn.request(method, path, body=body, headers=headers)
            with conn.getresponse() as response:
                if host == "www.googleapis.com":
                    self._sessions.status = response.status
                if response.status not in (200, 201):
                    reason = _reason(response.read(16384))
                    delay = _retry_after(response.getheader("Retry-After"))
                    raise DriveError(response.status, reason, delay)
                if mode == "sha":
                    digest = hashlib.sha256()
                    while chunk := response.read(1024 * 1024):
                        digest.update(chunk)
                    if response.length:
                        raise IncompleteRead(b"")
                    return digest.hexdigest()
                data = response.read()
                if mode == "bytes":
                    return data
                result = json.loads(data)
                if not isinstance(result, dict):
                    raise ValueError()
                return result
        except DriveError:
            conn.close()
            raise
        except (OSError, ValueError, HTTPException):
            conn.close()
        raise DriveError(0, "transport")

    def _send(self, method, path, params, body=None, mime=None, *, mode="json", oauth=False):
        host = "oauth2.googleapis.com" if oauth else "www.googleapis.com"
        headers = {"Accept-Encoding": "identity"}
        if mime:
            headers["Content-Type"] = mime
        if not oauth:
            self._sessions.status = None
            headers["Authorization"] = "Bearer " + self._token()
        # Allocation and copy each have one network attempt. Token exchange is
        # separate from read retries and never wraps a write.
        limit = 3 if oauth or (method == "GET" and path != FILES + "/generateIds") else 1
        if params:
            path += "?" + urlencode(params)
        for index in range(limit):
            self._sessions.status = None
            start = self._slot()
            try:
                result = self._once(host, method, path, body, headers, mode)
            except DriveError as exc:
                delay = max(exc.retry_after, 2 ** index * uniform(1, 1.5))
                retry = exc.transient and index + 1 < limit and delay <= 120
                with self._gate:
                    self._latencies.append(time.monotonic() - start)
                    self._errors += 1
                    self._limited += int(exc.limited)
                    self._retries += int(retry)
                    if exc.limited:
                        self._cut()
                    if exc.limited or exc.retry_after:
                        self._next = max(self._next, time.monotonic() + delay)
                if not retry:
                    raise
                time.sleep(delay)
            else:
                with self._gate:
                    self._latencies.append(time.monotonic() - start)
                return result

    @property
    def last_status(self):
        """Last Drive HTTP response code on this thread, excluding OAuth."""
        return getattr(self._sessions, "status", None)

    def about(self):
        return self._send("GET", "/drive/v3/about", {"fields": "storageQuota"})["storageQuota"]

    def get(self, file_id):
        return self._send("GET", FILES + "/" + quote(file_id, safe=""), {"fields": FIELDS})

    def page(self, q, token=None):
        params = {"q": q, "pageSize": 1000, "spaces": "drive",
                  "fields": f"nextPageToken,incompleteSearch,files({FIELDS})"}
        if token:
            params["pageToken"] = token
        result = self._send("GET", FILES, params)
        if result.get("incompleteSearch") or not isinstance(result.get("files"), list):
            raise DriveError(409, "incompleteSearch")
        return result["files"], result.get("nextPageToken")

    def children(self, parent, name=None):
        q = f"'{_escape(parent)}' in parents and trashed = false"
        if name is not None:
            q += f" and name = '{_escape(name)}'"
        rows, seen, token = [], set(), None
        while True:
            page, token = self.page(q, token)
            rows.extend(page)
            if not token:
                return rows
            if token in seen:
                raise DriveError(409, "paginationLoop")
            seen.add(token)

    def read(self, file_id):
        return self._send("GET", FILES + "/" + quote(file_id, safe=""), {"alt": "media"},
                          mode="bytes")

    def sha256(self, file_id):
        return self._send("GET", FILES + "/" + quote(file_id, safe=""), {"alt": "media"},
                          mode="sha")

    def copy(self, source_id, parent, name, op):
        path = FILES + "/" + quote(source_id, safe="") + "/copy"
        metadata = {"parents": [parent], "name": name, "appProperties": {"r3op": op}}
        return self._send("POST", path, {"fields": FIELDS},
                          json.dumps(metadata).encode(), "application/json")

    def generate_ids(self, n):
        if type(n) is not int or not 1 <= n <= 1000:
            raise ValueError("invalid_id_count")
        ids = self._send("GET", FILES + "/generateIds",
                         {"count": n, "space": "drive", "type": "files", "fields": "ids"}).get("ids")
        if (not isinstance(ids, list) or len(ids) != n
                or not all(isinstance(i, str) and i.strip() for i in ids) or len(set(ids)) != n):
            raise ValueError("invalid_generated_ids")
        return ids

    def copy_fixed(self, source_id, parent, name, op, reserved_id):
        if (not all(isinstance(i, str) and i.strip() for i in (source_id, parent, name, op, reserved_id))
                or reserved_id in (source_id, parent)):
            raise ValueError("invalid_fixed_copy")
        path = FILES + "/" + quote(source_id, safe="") + "/copy"
        metadata = {"id": reserved_id, "parents": [parent], "name": name,
                    "appProperties": {"r3op": op}}
        return self._send("POST", path, {"fields": FIELDS},
                          json.dumps(metadata).encode(), "application/json")

    def mkdir(self, parent, name):
        metadata = {"parents": [parent], "name": name, "mimeType": FOLDER}
        return self._send("POST", FILES, {"fields": FIELDS},
                          json.dumps(metadata).encode(), "application/json")

    def create(self, parent, name, data, mime="application/json"):
        metadata = {"parents": [parent], "name": name, "mimeType": mime}
        boundary = uuid4().hex
        body = (f"--{boundary}\r\nContent-Type: application/json\r\n\r\n".encode()
                + json.dumps(metadata).encode()
                + f"\r\n--{boundary}\r\nContent-Type: {mime}\r\n\r\n".encode()
                + data + f"\r\n--{boundary}--\r\n".encode())
        return self._send("POST", UPLOAD, {"fields": FIELDS, "uploadType": "multipart"},
                          body, f"multipart/related; boundary={boundary}")

    def update(self, file_id, data, mime="application/json"):
        return self._send("PATCH", UPLOAD + "/" + quote(file_id, safe=""),
                          {"fields": FIELDS, "uploadType": "media"}, data, mime)
