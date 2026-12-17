"""QA007 private append-only journal. Immutable preallocated slots arbitrate commits."""

import json, os, sys, time, gzip, io, zipfile, hashlib, re
from pathlib import Path
from datetime import datetime, timezone, timedelta
from .inventory import private, need, encode, sha, Stop, FOLDER
from .storage import one, descend, utc

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "scripts/jarvis099_bronze_migration")
)
from drive import Drive, DriveError, UPLOAD, FIELDS
from uuid import uuid4

BASE = "776746eaf090e4604152c684f52f6e5f14961d10"
PROJECT = "FD-BRONZE-QA-007"
SCOPE = "0cfe91f0ebae683036b5c80d132a5e57401950fd563208bd8bbe0915b10c2f21"
REPO = "danny541690/C1-PAID-DOWNLOADER"
BRANCH = "codex/bronze-qa-007"
MODE = "qa007-r2"
WF = ".github/workflows/jarvis099-bronze-migration.yml"
POLICY = dict(
    release="QA007-R2",
    max_jobs=8,
    minutes=292,
    workers=4,
    drive_qps=12,
    batch=480,
    new_attempts=3,
    r4_downloads=5,
    r4_repairs=5,
    max_remote=0,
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
        name=m["name"],
        size=int(m["size"]),
        sha256=m["sha256Checksum"],
    )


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
    except DriveError:
        pass
    m = d.get(fid)
    need(m["name"] == n and m["id"] == fid and read(d, p, m, sha(b)) == b, "SLOT_LOST")
    return ref(m)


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

    def alloc(self):
        if not self.ids:
            self.ids = self.d.generate_ids(100)
        return self.ids.pop()

    def load(self, n, expected=None):
        return read(self.d, self.folder, self.cache[n], expected)

    def put(self, n, b, fid=None):
        if n in self.cache:
            r = ref(self.cache[n])
            need(
                (not fid or r["id"] == fid) and self.load(n, sha(b)) == b,
                "IMMUTABLE_COLLISION",
            )
            return r
        r = fixed(self.d, fid or self.alloc(), self.folder, n, b)
        m = self.d.get(r["id"])
        need(ref(m) == r, "AFTER_WRITE_DRIFT")
        self.cache[n] = m
        return r

    def start(self):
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
                cp["previous"] == self.last
                and cp["snapshot"] == self.snapshot
                and cp["raw_authorized"] is False,
                "BAD_LINK",
            )
            for f in cp["artifacts"]:
                need(ref(self.cache[f["name"]]) == f, "CHANGED_EVIDENCE")
            self.seq += 1
            self.last = ref(self.cache[key])
            self.links.append(cp)
            self.slot = cp["slot"]
        if self.links:
            need(
                self.links[-1]["job"] + 1 == self.job == self.links[-1].get("next_job")
                and self.links[-1]["state"] == "CONTINUE",
                "STALE_OWNER",
            )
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
                and self.links[-1]["state"] == "CONTINUE"
                and self.links[-1]["job"] + 1 == self.job
                or self.links[-1]["owner"] == self.owner
                and self.links[-1]["state"] not in ("CONTINUE", "TERMINAL", "BLOCKED")
            ),
            "STALE_LEASE",
        )
        need(
            ref(self.d.get(self.last["id"])) == self.last
            and not self.d.children(self.folder, self.next_name()),
            "STALE_HEAD",
        )
        cp = dict(
            previous=self.last,
            slot=self.alloc(),
            snapshot=self.snapshot,
            job=self.job,
            owner=self.owner,
            lease_until=self.until,
            state=state,
            artifacts=files,
            processed=done,
            at=utc(),
            raw_authorized=False,
            **details,
        )
        self.last = self.put(self.next_name(), encode(cp), self.slot)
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
        need(
            ref(self.d.get(self.last["id"])) == self.last
            and ref(self.d.get(receipt["id"])) == receipt,
            "HEAD_CHANGED",
        )
        need(not self.d.children(self.project, "QA007_CURRENT.json"), "OTHER_COMMIT")
        pointer = encode(
            dict(
                self.env,
                snapshot=self.snapshot,
                checkpoint=self.last,
                receipt=receipt,
                raw_authorized=False,
            )
        )
        return fixed(self.d, self.slot, self.project, "QA007_CURRENT.json", pointer)
