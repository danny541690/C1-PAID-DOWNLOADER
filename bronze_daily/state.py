"""Single workflow concurrency group, immutable Drive receipts and fenced CURRENT."""

from .access import one, private, readback, put, stamp, sha, require, encode, DriveError
from .pilot import folder
from .stock import pack, unpack
from drive import FIELDS, UPLOAD
import json, uuid, threading, time


def fixed(d, par, name, body, fid, mime="application/json", props=None):
    # The generated Drive ID can succeed only once. Never retry an uncertain POST.
    tag = uuid.uuid4().hex
    meta = dict(
        id=fid, name=name, parents=[par], mimeType=mime, appProperties=props or {}
    )
    wire = (
        f"--{tag}\r\nContent-Type: application/json\r\n\r\n".encode()
        + encode(meta)
        + f"\r\n--{tag}\r\nContent-Type: {mime}\r\n\r\n".encode()
        + body
        + f"\r\n--{tag}--\r\n".encode()
    )
    try:
        m = d._send(
            "POST",
            UPLOAD,
            {"fields": FIELDS, "uploadType": "multipart"},
            wire,
            "multipart/related; boundary=" + tag,
        )
    except DriveError:
        m = d.get(fid)
    require(
        m["id"] == fid
        and m["parents"] == [par]
        and m["name"] == name
        and m["sha256Checksum"] == sha(body)
        and readback(d, m) == body,
        "WRITE_UNCERTAIN",
    )
    return m


def unique(d, parent):
    files = d.children(parent)
    out = {r["name"]: private(r) for r in files}
    require(
        len(files) == len(out) and all(r["parents"] == [parent] for r in files),
        "NAME_CONFLICT",
    )
    return out


def load(d, par, n):
    m = one(d, par, n)
    b = readback(d, m)
    return unpack(b) if n.endswith(".gz") else json.loads(b)


def record(d, par, n, obj):
    zipped = n.endswith(".gz")
    b = pack(obj) if zipped else encode(obj)
    return dict(
        name=n,
        id=put(d, par, n, b, "application/gzip" if zipped else "application/json"),
        sha256=sha(b),
        size=len(b),
    )


class Lease:
    """A scheduled, manual or resumed job claims the *same* preallocated ID.
    A stale process cannot rotate an already claimed head. The workflow also
    serializes job groups, including automatic retries.
    """

    def __init__(self, d, p, info):
        self.d = d
        self.base = folder(d, p, "R3_RUNS")
        self.owner = dict(
            run=info["run"],
            attempt=info["attempt"],
            job=info["job"],
            nonce=uuid.uuid4().hex,
        )
        if not d.children(self.base, "CURRENT.json"):
            record(
                d,
                self.base,
                "CURRENT.json",
                dict(next=d.generate_ids(1)[0], revision=0),
            )
        m = one(d, self.base, "CURRENT.json")
        self.fid = m["id"]
        head = json.loads(readback(d, m))
        self.prev = head
        old = head.get("active")
        if old:
            require(old["commit"] == info["commit"], "ACTIVE_VERSION_DRIFT")
        name = "lease-" + str(head["revision"]) + ".json"
        fixed(d, self.base, name, encode(self.owner), head["next"])
        self.digest = m["sha256Checksum"]
        self.next = d.generate_ids(1)[0]
        self.rotate(dict(head, writer=self.owner, next=self.next))

    def check(self):
        m = private(self.d.get(self.fid))
        require(
            m["parents"] == [self.base]
            and m["name"] == "CURRENT.json"
            and m["sha256Checksum"] == self.digest,
            "STALE_WRITER",
        )

    def rotate(self, pointer):
        self.check()
        obj = dict(
            pointer,
            revision=self.prev["revision"] + 1,
            at=stamp(),
            raw_authorized=False,
        )
        b = encode(obj)
        try:
            self.d.update(self.fid, b)
        except DriveError:
            pass
        r = one(self.d, self.base, "CURRENT.json")
        require(r["id"] == self.fid and readback(self.d, r) == b, "POINTER_UNCERTAIN")
        self.digest = sha(b)

    def publish(self, active, latest):
        self.rotate(
            dict(
                active=active,
                latest=latest,
                last_success=self.prev.get("last_success"),
                next=self.next,
            )
        )
