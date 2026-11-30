"""Write a reserved Drive object through a private, recoverable upload session."""

from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, build_opener

from .drive_pilot import find, read_drive_bytes
from .integration_pilot import digest, encode
from .live_preflight import NoRedirect
from .live_recovery_canary import read_json_file, write_json
from .release_rehearsal import require

THRESHOLD = 5 * 1024 * 1024
CHUNK = 1024 * 1024
MAX_SESSIONS = 6
CONTROL_IDS = MAX_SESSIONS + 1
UPLOAD = "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable"


def check_uri(uri):
    parts = urlparse(uri)
    require(parts.scheme == "https" and parts.netloc in {"www.googleapis.com", "drive.google.com"} and
            parts.path.startswith("/upload/drive/") and bool(parse_qs(parts.query).get("upload_id")), "RD_DRIVE_SESSION_HOST")
    return uri


def opener(request):
    return build_opener(NoRedirect()).open(request, timeout=25)


def start(intent, access):
    meta = {"id": intent["file_id"], "name": intent["name"], "parents": [intent["parent"]], "mimeType": intent["mime"]}
    request = Request(UPLOAD, method="POST", data=encode(meta), headers={
        "Authorization": f"Bearer {access}", "Content-Type": "application/json; charset=UTF-8",
        "X-Upload-Content-Type": intent["mime"], "X-Upload-Content-Length": str(intent["bytes"]),
    })
    with opener(request) as response:
        require(response.status in {200, 201}, "RD_DRIVE_SESSION_START")
        return check_uri(response.headers["Location"])


def status(uri, access, size, offset=None, body=b""):
    interval = f"bytes */{size}" if offset is None else f"bytes {offset}-{offset + len(body) - 1}/{size}"
    req = Request(check_uri(uri), method="PUT", data=body, headers={
        "Authorization": f"Bearer {access}", "Content-Range": interval, "Content-Length": str(len(body)),
    })
    try:
        with opener(req) as response:
            require(response.status in {200, 201}, "RD_DRIVE_RESUMABLE_STATUS")
            return size
    except HTTPError as error:
        if error.code == 404:
            return None
        if error.code != 308:
            raise
        value = error.headers.get("Range")
        if not value:
            return 0
        require(value.startswith("bytes=0-") and value[8:].isdecimal(), "RD_DRIVE_RESUMABLE_RANGE")
        committed = int(value[8:]) + 1
        require(0 < committed < size, "RD_DRIVE_RESUMABLE_OFFSET")
        return committed


def resumable(directory, parent, name, mime, access, packed, *, file_id, item, raw_sha, control_ids=None):
    if control_ids is not None:
        from .drive_retry import reserved_writes

        prefix = f"RD_UPLOAD_{file_id}"
        names = [f"{prefix}_INTENT.json", *(f"{prefix}_{i}.json" for i in range(MAX_SESSIONS))]
        require(len(set(control_ids)) == len(control_ids) == CONTROL_IDS, "DRIVE_RESUMABLE_RESERVED_CONTROL_IDS")
        with reserved_writes({directory: dict(zip(names, control_ids, strict=True))}):
            return _resumable(directory, parent, name, mime, access, packed, file_id=file_id, item=item, raw_sha=raw_sha)
    return _resumable(directory, parent, name, mime, access, packed, file_id=file_id, item=item, raw_sha=raw_sha)


def _resumable(directory, parent, name, mime, access, packed, *, file_id, item, raw_sha):
    from .bulk_batch import metadata, verified_path

    streamed = hasattr(packed, "chunk_at")
    zip_sha = packed.gzip_sha if streamed else digest(packed)
    intent = {"file_id": file_id, "parent": parent, "name": name, "mime": mime, "bytes": len(packed),
              "gzip_sha256": zip_sha, "raw_sha256": raw_sha, "task_id": item["task_id"], "request_id": item["request_id"]}
    control = f"RD_UPLOAD_{file_id}"
    write_json(directory, f"{control}_INTENT.json", intent, access)

    def adopted():
        info = metadata(file_id, access)
        if not info:
            return False
        verified_path(info, file_id, parent, name, mime)
        if streamed:
            from .rd_large import download

            require(download(file_id, access, len(packed)) == (len(packed), zip_sha), "RD_DRIVE_RESUMABLE_SHA")
        else:
            require(read_drive_bytes(file_id, access, len(packed)) == packed, "RD_DRIVE_RESUMABLE_SHA")
        return True

    if adopted():
        return file_id
    require(not find(parent, name, access), "RD_DRIVE_OTHER_FILE_WITH_NAME")
    for generation in range(MAX_SESSIONS):
        label = f"{control}_{generation}.json"
        if find(directory, label, access):
            existing = read_json_file(directory, label, access)
            require(existing["intent_sha256"] == digest(encode(intent)), "RD_DRIVE_SESSION_INTENT")
            uri = existing["private_upload_session"]
        else:
            uri = start(intent, access)
            write_json(directory, label, {"intent_sha256": digest(encode(intent)), "private_upload_session": uri}, access)
        offset = status(uri, access, len(packed))
        if offset is None:
            if adopted():
                return file_id
            continue
        while offset < len(packed):
            block = packed.chunk_at(offset, CHUNK) if streamed else packed[offset:offset + CHUNK]
            following = status(uri, access, len(packed), offset=offset, body=block)
            if following is None:
                break
            require(offset < following <= offset + len(block), "RD_DRIVE_UPLOAD_PROGRESS")
            offset = following
        if adopted():
            return file_id
        # The outer durable task retry handles an ambiguous last acknowledgement.
        from .drive_retry import RetryDue
        from time import time

        raise RetryDue("DRIVE_RESUMABLE_READBACK", TimeoutError("reserved Drive object not visible"), time())
    require(False, "RD_DRIVE_RESUMABLE_EXHAUSTED")
