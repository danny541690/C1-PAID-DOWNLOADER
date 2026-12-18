"""QA007 private append-only journal. Immutable preallocated slots arbitrate commits."""

import json, os, sys, time, gzip, io, zipfile, hashlib, re
from pathlib import Path
from datetime import datetime, timezone, timedelta
from .inventory import private, need, encode, sha, Stop, FOLDER
from .storage import one, descend, utc

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "scripts/jarvis099_bronze_migration")
)
from drive import Drive as BaseDrive, DriveError, UPLOAD, FIELDS, FILES, KNOWN
from urllib.parse import quote


class Drive(BaseDrive):
    def page(self, q, token=None):
        # The same controller-wide token bucket covers listing, reads and writes.
        params = dict(q=q, pageSize=1000, spaces="drive",
                      fields=f"nextPageToken,incompleteSearch,files({FIELDS},headRevisionId)")
        if token:
            params["pageToken"] = token
        result = self._send("GET", FILES, params)
        need(not result.get("incompleteSearch") and isinstance(result.get("files"), list),
             "INCOMPLETE_SEARCH")
        return result["files"], result.get("nextPageToken")

    def get(self, file_id):
        return self._send(
            "GET",
            FILES + "/" + quote(file_id, safe=""),
            {"fields": FIELDS + ",headRevisionId"},
        )


from uuid import uuid4

BASE = "776746eaf090e4604152c684f52f6e5f14961d10"
PROJECT = "FD-BRONZE-QA-007"
SCOPE = "0cfe91f0ebae683036b5c80d132a5e57401950fd563208bd8bbe0915b10c2f21"
REPO = "danny541690/C1-PAID-DOWNLOADER"
BRANCH = "codex/bronze-qa-007"
MODE = "qa007-r2"
WF = ".github/workflows/jarvis099-bronze-migration.yml"
POLICY = dict(
    release="QA007-R3.1",
    max_jobs=8,
    minutes=292,
    workers=4,
    drive_qps=12,
    batch=480,
    new_attempts=3,
    r4_downloads=5,
    r4_repairs=5,
    max_remote=12,  # One bounded final repair pass for the frozen campaign.
    heartbeat_minutes=15,
    paid=0,
    raw_authorized=False,
    since="1984-01-01",
    fixed_end="2026-12-16",
    denominator="independent",
    strict_percent=99,
)
LANES = (
    "TWSE",
    "TPEx",
    "MOPS",
    "TAIFEX",
    "TDCC",
    "NDC",
    "FinMind_Free",
    "FinMind_Backer",
)


def digest(v):
    return sha(encode(v))


def packed(x):
    return gzip.compress(encode(x), compresslevel=3, mtime=0)


def unpack(b):
    return json.loads(gzip.decompress(b))


def stable(m):
    return {
        k: m.get(k)
        for k in (
            "id",
            "modifiedTime",
            "headRevisionId",
            "parents",
            "name",
            "version",
            "size",
            "sha256Checksum",
            "shared",
            "trashed",
            "ownedByMe",
        )
    }


def read(d, parent, m, expected=None):
    need(
        private(m)
        and m["parents"] == [parent]
        and m.get("version")
        and m.get("sha256Checksum"),
        "PRIVATE_FILE",
    )
    b = d.read(m["id"])
    need(
        len(b) == int(m["size"])
        and sha(b) == m["sha256Checksum"]
        and (not expected or expected == sha(b)),
        "READBACK",
    )
    need(stable(m) == stable(d.get(m["id"])), "VERSION_DRIFT")
    return b


def child(d, p, n, h=None):
    return read(d, p, d.get(one(d, p, n)), h)


def ref(m):
    return dict(
        id=m["id"],
        parent=m["parents"][0],
        version=m["version"],
        revision=m.get("headRevisionId"),
        modified=m.get("modifiedTime"),
        name=m["name"],
        size=int(m["size"]),
        sha256=m["sha256Checksum"],
    )


def reconcile(d, parent, original, changes, *, payload=False):
    """File.version can advance independently of headRevisionId. Never waive a revision fence."""
    m = d.get(original["id"])
    need(
        private(m) and m["parents"] == [parent] and original["parent"] == parent,
        "LINK_PRIVACY",
    )
    current = ref(m)
    identity = ("id", "parent", "name", "size", "sha256", "modified", "revision")
    need(
        all(current[f] == original[f] for f in identity),
        "HEAD_CONTENT_OR_METADATA_CHANGED",
    )
    moved = current["version"] != original["version"]
    if moved:
        need(
            int(current["version"]) > int(original["version"])
            and current["revision"]
            and current["modified"],
            "HEAD_VERSION_UNPROVEN",
        )
    data = read(d, parent, m, original["sha256"]) if moved or payload else None
    if moved:
        changes.append(dict(before=original, after=current, proof=sha(data), at=utc()))
    return m, data


def diagnostic(exc):
    # Only the original allowlisted Drive reason is retained. Never serialize
    # request headers, URLs, server text, arbitrary exception arguments or tokens.
    if isinstance(exc, DriveError):
        return dict(code=exc.code, reason=exc.reason if exc.reason in KNOWN | {
            "transport", "httpError", "incompleteSearch", "paginationLoop"
        } else "REDACTED", transient=exc.transient, retry_after=exc.retry_after)
    if isinstance(exc,(TimeoutError,ConnectionError)):
        return dict(code=0,reason=type(exc).__name__,transient=True)
    return dict(code=None, reason="READBACK_CONFLICT", transient=False)


def fixed(d, fid, p, n, b):
    # A single POST. An ambiguous return (including 409) is reconciled at exactly the reserved id.
    boundary = uuid4().hex
    meta = encode(dict(id=fid, parents=[p], name=n))
    body = (
        f"--{boundary}\r\nContent-Type: application/json\r\n\r\n".encode()
        + meta
        + f"\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n".encode()
        + b
        + f"\r\n--{boundary}--\r\n".encode()
    )
    try:
        d._send(
            "POST",
            UPLOAD,
            {"uploadType": "multipart", "fields": FIELDS},
            body,
            "multipart/related; boundary=" + boundary,
        )
    except (DriveError, TimeoutError, ConnectionError) as exc:
        first = diagnostic(exc)
    else:
        first = None
    log = getattr(d, "write_events", None)
    errors = []
    event = dict(file_id=fid, parent=p, name=n, sha256=sha(b), size=len(b),
                 stage="POST_THEN_VERIFY", first_post_error=first,
                 post_attempts=1, get_errors=errors, **getattr(d, "write_context", {}))
    try:
        for probe in range(1, 4):
            try:
                m = d.get(fid)
                need(m["name"] == n and m["id"] == fid and
                     read(d, p, m, sha(b)) == b, "SLOT_LOST")
                event.update(outcome="READ_BACK", proof=ref(m))
                return ref(m)
            except (DriveError, Stop, KeyError) as exc:
                errors.append(dict(probe=probe, **diagnostic(exc)))
                if not isinstance(exc, DriveError) or exc.code != 404 or probe == 3:
                    event["outcome"] = "UNCONFIRMED"
                    raise
                time.sleep(2 ** (probe-1))
    finally:
        if log is not None and (first or errors):
            log.append(dict(at=utc(), **event))


class Journal:
    def __init__(self, d, project, snapshot, env, job):
        self.d, self.project, self.snapshot, self.env, self.job = (
            d,
            project,
            snapshot,
            env,
            job,
        )
        need(
            private(d.get(project)) and sha(project.encode()) == SCOPE,
            "PROJECT_BINDING",
        )
        name = snapshot + "-" + env["run"]
        folders = d.children(project, name)
        if not folders:
            need(job == 1, "NO_RUN")
            try:
                d.mkdir(project, name)
            except DriveError:
                pass
        self.folder = descend(d, project, name)
        self.cache = {}
        for f in d.children(self.folder):
            need(
                private(f)
                and f["parents"] == [self.folder]
                and f["name"] not in self.cache,
                "JOURNAL_CONFLICT",
            )
            self.cache[f["name"]] = f
        self.owner = env["run"] + "-" + str(job) + "-" + env["commit"]
        self.until = time.time() + POLICY["minutes"] * 60 + 600
        self.ids = []
        self.changes = []

    def alloc(self):
        if not self.ids:
            self.ids = self.d.generate_ids(100)
        return self.ids.pop()

    def load(self, n, expected=None):
        m = self.cache[n]
        if "headRevisionId" not in m:
            cur = self.d.get(m["id"])
            need(
                private(cur)
                and cur["name"] == n
                and cur["parents"] == [self.folder]
                and cur["sha256Checksum"] == m["sha256Checksum"]
                and cur.get("modifiedTime") == m.get("modifiedTime")
                and int(cur["version"]) >= int(m["version"]),
                "LIST_DRIFT",
            )
            m = cur
        cur, raw = reconcile(self.d, self.folder, ref(m), self.changes, payload=True)
        need(not expected or sha(raw) == expected, "LINK_DIGEST")
        self.cache[n] = cur
        return raw

    def put(self, n, b, fid=None):
        if n in self.cache:
            r = ref(self.cache[n])
            need(
                (not fid or r["id"] == fid) and self.load(n, sha(b)) == b,
                "IMMUTABLE_COLLISION",
            )
            return r
        r = fixed(self.d, fid or self.alloc(), self.folder, n, b)
        m, _ = reconcile(self.d, self.folder, r, self.changes)
        self.cache[n] = m
        return r

    def start(self, *, tick=None, recover=False):
        self.tick = tick or self.env["run"]
        n = "B00-ROOT.json"
        if n not in self.cache:
            need(self.job == 1, "NO_LEASE")
            self.put(
                n,
                encode(
                    dict(
                        env=self.env,
                        snapshot=self.snapshot,
                        slot=self.alloc(),
                        raw_authorized=False,
                    )
                ),
            )
        root = json.loads(self.load(n))
        need(
            root["env"] == self.env
            and root["snapshot"] == self.snapshot
            and one(self.d, self.folder, n) == self.cache[n]["id"],
            "ROOT_CHANGED",
        )
        self.seq = 0
        self.slot = root["slot"]
        self.last = ref(self.cache[n])
        self.links = []
        for key in sorted(
            k for k in self.cache if re.fullmatch("CHECKPOINT-[0-9]{6}.json", k)
        ):
            need(
                key == self.next_name() and self.cache[key]["id"] == self.slot,
                "CHECKPOINT_FORK",
            )
            cp = json.loads(self.load(key))
            need(
                cp["previous"]["id"] == self.last["id"]
                and cp["previous"]["name"] == self.last["name"]
                and cp["snapshot"] == self.snapshot
                and cp["raw_authorized"] is False,
                "BAD_LINK",
            )
            reconcile(self.d, self.folder, cp["previous"], self.changes)
            for f in cp["artifacts"]:
                listed = self.cache[f["name"]]
                need(listed["id"] == f["id"], "CHANGED_EVIDENCE")
                current, _ = reconcile(self.d, self.folder, f, self.changes)
                self.cache[f["name"]] = current
            self.seq += 1
            self.last = ref(self.cache[key])
            self.links.append(cp)
            self.slot = cp["slot"]
        if self.links:
            tail=self.links[-1]
            need(tail["job"]+1==self.job, "STALE_OWNER")
            if tick is not None:
                linked={"B00-ROOT.json"} | {f["name"] for c in self.links for f in c["artifacts"]}
                linked.update(c["previous"]["name"] for c in self.links)
                linked.add(self.last["name"])
                need(set(self.cache)==linked, "UNLINKED_WRITE")
                # A missing listing alone cannot prove a reserved slot is safe.
                try:
                    self.d.get(self.slot)
                except DriveError as exc:
                    need(exc.code==404, "SLOT_UNCERTAIN")
                else:
                    raise Stop("SLOT_OCCUPIED")
            if recover:
                need(tick and tail["state"] in ("BATCH","PRIORITY","FROZEN")
                     and time.time()>tail["lease_until"]+900 and tail["tick"]!=tick,
                     "LEASE_NOT_EXPIRED")
                self.recovering=True
            else:
                need(tail["state"]=="CONTINUE" and tail.get("next_job")==self.job,"STALE_OWNER")
        else:
            need(self.job == 1, "OWNER_NOT_INITIAL")
        self.advance("LEASE", [], self.links[-1]["processed"] if self.links else 0)

    def next_name(self):
        return "CHECKPOINT-%06d.json" % (self.seq + 1)

    def advance(self, state, files, done, **details):
        need(
            time.time() < self.until
            and (
                not self.links
                or state == "LEASE"
                and (self.links[-1]["state"] == "CONTINUE" or getattr(self,"recovering",False))
                and self.links[-1]["job"] + 1 == self.job
                or self.links[-1]["owner"] == self.owner
                and self.links[-1]["state"] not in ("CONTINUE", "TERMINAL", "BLOCKED")
            ),
            "STALE_LEASE",
        )
        reconcile(self.d, self.folder, self.last, self.changes)
        need(not self.d.children(self.folder, self.next_name()), "NEXT_SLOT_OCCUPIED")
        need(time.time() < self.until, "LEASE_EXPIRED")
        cp = dict(
            metadata_revalidations=list(self.changes),
            previous=self.last,
            slot=self.alloc(),
            snapshot=self.snapshot,
            job=self.job,
            owner=self.owner,
            lease_until=self.until,
            tick=self.tick,
            recovered=state=="LEASE" and getattr(self,"recovering",False),
            state=state,
            artifacts=files,
            processed=done,
            at=utc(),
            raw_authorized=False,
            **details,
        )
        if hasattr(self, "executor"):
            cp.update(executor=self.executor, write_events=list(self.d.write_events),
                      window=1+(self.job-1)//POLICY["max_jobs"], release="R3.2")
            self.checkpoint_pending = True
        self.last = self.put(self.next_name(), encode(cp), self.slot)
        if hasattr(self, "executor"):
            self.checkpoint_pending = False
            del self.d.write_events[:len(cp["write_events"])]
        self.changes.clear()
        self.slot = cp["slot"]
        self.seq += 1
        self.links.append(cp)
        return self.last

    def publish(self, receipt):
        need(
            self.links[-1]["state"] == "TERMINAL"
            and self.links[-1]["owner"] == self.owner
            and time.time() < self.until,
            "INVALID_WRITER",
        )
        reconcile(self.d, self.folder, self.last, self.changes, payload=True)
        reconcile(self.d, self.folder, receipt, self.changes, payload=True)
        need(not self.d.children(self.project, "QA007_CURRENT.json"), "OTHER_COMMIT")
        pointer = encode(
            dict(
                self.env,
                snapshot=self.snapshot,
                checkpoint=self.last,
                metadata_revalidations=self.changes,
                receipt=receipt,
                raw_authorized=False,
            )
        )
        return fixed(self.d, self.slot, self.project, "QA007_CURRENT.json", pointer)
