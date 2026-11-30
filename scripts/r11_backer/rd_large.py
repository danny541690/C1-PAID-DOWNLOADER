"""Lossless, disk-backed capture for a verified large Finance Balance Sheet day."""

from collections import Counter
import gzip
import hashlib
from math import isfinite
from tempfile import TemporaryFile
from urllib.parse import urlencode
from urllib.request import Request

from . import bronze_capture, bulk_manifest, rd_json_stream, rd_stream
from .drive_pilot import BASE
from .integration_pilot import digest, encode
from .live_preflight import NoRedirect, build_opener
from .release_rehearsal import require
from .v2_recovery import metadata, verified_path
from .v2_registry import key_value

MAX_ROWS = 600_000
ARCHIVE_MIME = "application/gzip"


def enabled(item):
    return item["source_version"] == bulk_manifest.RD_LARGE_VERSION


class Meter:
    def __init__(self, stream, limit):
        self.stream, self.limit = stream, limit
        self.count = 0
        self.sha = hashlib.sha256()

    def read(self, length):
        chunk = self.stream.read(length)
        self.count += len(chunk)
        require(self.count <= self.limit, "NATIVE_RESPONSE_LIMIT")
        self.sha.update(chunk)
        return chunk


class PackedOriginal:
    def __init__(self, file, size, sha, *, raw_sha=None, compression=0, encoding="identity"):
        self.file, self.size, self.gzip_sha = file, size, sha
        self.raw_sha, self.compression, self.encoding = raw_sha, compression, encoding

    def __len__(self):
        return self.size

    def chunk_at(self, offset, count):
        self.file.seek(offset)
        return self.file.read(count)

    def close(self):
        self.file.close()


class IgnoreRaw:
    def write(self, data):
        return len(data)


class Observations:
    def __init__(self, item, rule):
        self.item, self.rule = item, rule
        self.rows, self.first, self.last = 0, None, None
        self.fields, self.missing, self.keys = set(), set(), set()
        self.occurrences = Counter()
        self.nonfinite = 0

    def observe(self, row):
        self.rows += 1
        require(self.rows <= MAX_ROWS and isinstance(row, dict), "RD_STREAM_ROW_BOUND_OR_SHAPE")
        day = bronze_capture.observation(self.rule, row)
        require(day == self.item["start"], "RD_RESPONSE_OUTSIDE_REVISED_WINDOW")
        row_sha = digest(encode(row))
        self.first = self.first or row_sha
        self.last = row_sha
        self.fields.update(row)
        self.missing.update(set(self.rule.fields) - row.keys())
        self.nonfinite += sum(isinstance(value, float) and not isfinite(value) for value in row.values())
        if self.rule.key_policy == "native_unique":
            key = [row.get(field) for field in self.rule.key_fields]
            if not key or not all(map(key_value, key)):
                return
            if self.rule.date_field in self.rule.key_fields:
                key[self.rule.key_fields.index(self.rule.date_field)] = day
        else:
            self.occurrences[row_sha] += 1
            key = [row_sha, self.occurrences[row_sha]]
        self.keys.add(digest(encode([self.item["dataset"], None, key])))


def inspect(item, packed):
    rule = bulk_manifest.check_window(item)
    require(enabled(item) and rule.page_field is None, "RD_STREAM_CONTRACT")
    packed.file.seek(0)
    with gzip.GzipFile(fileobj=packed.file) as stream:
        metered = Meter(stream, item["raw_limit"])
        observed = Observations(item, rule)
        envelope = rd_json_stream.envelope(metered, observed.observe)
    extent = {"status": envelope.get("status"), "retry_after": envelope.get("retry_after"),
              "success_envelope": isinstance(envelope.get("data"), list), "raw_bytes": metered.count,
              "raw_sha": metered.sha.hexdigest()}
    if type(extent["status"]) is not int or extent["status"] != 200 or not extent["success_envelope"]:
        return extent
    require(envelope.get("dataset", item["dataset"]) == item["dataset"], "BRONZE_WRONG_RESPONSE_DATASET")
    for label in ("parameters", "query"):
        echoed = envelope.get(label)
        if isinstance(echoed, dict):
            require(all(key not in echoed or echoed[key] == value for key, value in item["parameters"].items()),
                    "BRONZE_WRONG_RESPONSE_QUERY")
    require(not {"truncated", "partial", "is_truncated"}.intersection(k for k, v in envelope.items() if v) and
            not bronze_capture.PAGE_MARKERS.intersection(envelope), "BRONZE_INCOMPLETE_PAGINATION")
    issues = {}
    if observed.missing:
        issues["MISSING_SOURCE_COLUMNS"] = sorted(observed.missing)
    if observed.nonfinite:
        issues["NONFINITE_SOURCE_VALUE"] = observed.nonfinite
    if other := sorted(envelope.keys() - {"status", "msg", "data"}):
        issues["SOURCE_ENVELOPE_VARIANT"] = other
    return extent | {"rows": observed.rows, "fields": sorted(observed.fields), "first_sha": observed.first, "last_sha": observed.last,
                     "actual_start": item["start"] if observed.rows else None, "actual_end": item["end"] if observed.rows else None,
                     "observed_key_count": len(observed.keys), "observed_key_set_sha256": digest(encode(sorted(observed.keys))),
                     "issues": issues}


def opener(request):
    return build_opener(NoRedirect()).open(request, timeout=40)


def capture(auth, item):
    require(enabled(item) and auth, "RD_LARGE_QUERY_NOT_RELEASED")
    request = Request(f"{bulk_manifest.ENDPOINT}?{urlencode(item['parameters'])}", headers={
        "Authorization": f"Bearer {auth}", "Accept": "application/json", "Accept-Encoding": "identity"})
    packed_file = TemporaryFile()
    try:
        with opener(request) as response:
            require(response.status == 200 and not response.headers.get("Content-Range") and
                    not response.headers.get("Link"), "PARTIAL_HTTP_RESPONSE")
            encoding = response.headers.get("Content-Encoding", "identity").lower()
            require(encoding in {"identity", "gzip"}, "UNEXPECTED_ENCODING")
            length = response.headers.get("Content-Length")
            require(length is None or length.isdecimal() and len(length) < 12, "INVALID_CONTENT_LENGTH")
            if encoding == "gzip":
                source = Meter(response, bulk_manifest.packed_limit(item))
                with gzip.GzipFile(fileobj=source) as decoded:
                    _, raw_sha, compression = rd_stream.copy_and_compress(decoded, IgnoreRaw(), packed_file, item["raw_limit"])
                observed = source.count
            else:
                observed, raw_sha, compression = rd_stream.copy_and_compress(response, IgnoreRaw(), packed_file, item["raw_limit"])
            require(length is None or int(length) == observed, "TRUNCATED_CONTENT_LENGTH")
        size = packed_file.tell()
        packed_file.seek(0)
        packed_sha = hashlib.file_digest(packed_file, "sha256").hexdigest()
        packed = PackedOriginal(packed_file, size, packed_sha, raw_sha=raw_sha, compression=compression, encoding=encoding)
        proof = inspect(item, packed)
        require(proof["raw_sha"] == raw_sha, "RD_STREAM_CAPTURE_SHA")
        return packed, proof
    except Exception:
        packed_file.close()
        raise


def download(file_id, access, limit, *, output=None):
    from .drive_retry import retry_read

    request = Request(f"{BASE}/files/{file_id}?alt=media", headers={
        "Authorization": f"Bearer {access}", "Accept-Encoding": "identity"})
    def read():
        if output is not None:
            output.seek(0)
            output.truncate()
        with opener(request) as response:
            stream = Meter(response, limit)
            while data := stream.read(rd_stream.CHUNK):
                if output is not None:
                    output.write(data)
            length = response.headers.get("Content-Length")
            require(length is None or length.isdecimal() and int(length) == stream.count, "TRUNCATED_CONTENT_LENGTH")
        return stream.count, stream.sha.hexdigest()

    return retry_read(read, "DRIVE_STREAM_READBACK")


def readback(parent, name, file_id, item, access):
    from urllib.error import HTTPError

    info = metadata(file_id, access)
    if not info:
        raise HTTPError("private-drive", 404, "reserved file missing", None, None)
    verified_path(info, file_id, parent, name, ARCHIVE_MIME)
    file = TemporaryFile()
    try:
        size, sha = download(file_id, access, bulk_manifest.packed_limit(item), output=file)
        pending = PackedOriginal(file, size, sha)
        observed = inspect(item, pending)
        pending.raw_sha = observed["raw_sha"]
        require(observed["status"] == 200 and observed["success_envelope"], "BRONZE_API_NOT_SUCCESSFUL")
        return pending, observed
    except Exception:
        file.close()
        raise


def page(item, pending, packed, layout):
    require(layout["status"] == 200 and layout["success_envelope"], "BRONZE_API_NOT_SUCCESSFUL")
    require(pending["params"] == item["parameters"] and pending["position"] == 0, "BRONZE_WRONG_QUERY_PARAMETERS")
    return {"position": 0, "attempt": pending["attempt"], "params": pending["params"], "staging_id": pending["id"], "next": None,
            "raw_sha": layout["raw_sha"], "packed_sha": packed.gzip_sha, "raw_bytes": layout["raw_bytes"], "bytes": len(packed),
            "transport_content_encoding": packed.encoding}


def receipt(batch, item, task, access):
    from . import bulk_batch, rd_upload

    require(len(task["pages"]) == 1, "BRONZE_INCOMPLETE_PAGINATION")
    record = task["pages"][0]
    source = record | {"id": record["staging_id"]}
    stage = task.get("rd_external_stage")
    if stage:
        require(stage["file_id"] == source["id"] and stage["reservation_id"], "RD_STREAM_EXTERNAL_STAGE_BINDING")
    stage_parent, stage_name = (stage["parent"], stage["name"]) if stage else (batch["stage"], bulk_batch.stage_name(item, source))
    packed, layout = readback(stage_parent, stage_name, record["staging_id"], item, access)
    try:
        packed.encoding = record["transport_content_encoding"]
        require(page(item, source, packed, layout) == record, "BRONZE_STAGE_RECOVERY_SHA")
        parent, fid = item["destination"], item["destination_ids"][0]
        name = bulk_manifest.page_label(item, 0)
        result_id = rd_upload.resumable(batch["stage"], parent, name, ARCHIVE_MIME, access, packed,
                                       file_id=fid, item=item, raw_sha=layout["raw_sha"],
                                       control_ids=item["upload_control_ids"][0] if "upload_control_ids" in item else None)
        committed, check = readback(parent, name, result_id, item, access)
        try:
            require(committed.gzip_sha == packed.gzip_sha and check == layout and len(committed) == len(packed), "BRONZE_DRIVE_READBACK_MISMATCH")
        finally:
            committed.close()
        coverage = "OBSERVED_ONLY" if layout["rows"] else "EMPTY_UNCLASSIFIED"
        issues = dict(layout["issues"])
        if not layout["rows"]:
            issues["EMPTY_UNCLASSIFIED"] = {"request": item["parameters"]}
        proof = {k: layout[k] for k in ("rows", "raw_sha", "first_sha", "last_sha", "fields", "actual_start", "actual_end",
                                        "observed_key_count", "observed_key_set_sha256")}
        proof |= {"status": bronze_capture.VERIFIED, "policy": bronze_capture.POLICY, "bytes": len(packed),
                  "packed_sha": packed.gzip_sha, "pages": [{k: v for k, v in proof.items() if k in {"rows", "raw_sha"}} |
                                                        {"packed_sha": packed.gzip_sha}],
                  "empty_classification": None if layout["rows"] else coverage, "quality_state": "QUALITY_PENDING",
                  "comparison_state": "NOT_CHECKED", "issues": issues, "historical_coverage": coverage,
                  "request_id": item["request_id"], "contract_version": item["contract_version"], "capture_at": item["capture_at"],
                  "coverage_sha256": digest(encode(item["coverage"])),
                  "checks": {"V01": "QUERY_BOUND", "V02": "API_SUCCESS_COMPLETE_PAGE_CHAIN", "V03": "RAW_SHA256",
                             "V04": "GZIP_SHA256", "V05": "ORIGINAL_METADATA", "V06": "DRIVE_FILE_ID_AND_BYTE_READBACK",
                             "V07": "RECEIPT_BOUND_TO_REQUEST_AND_CHECKPOINT"}}
        receipt_id = bulk_manifest.receipt_id(item["request_id"], [result_id], [layout["raw_sha"]], [packed.gzip_sha])
        fields = {k: record[k] for k in ("position", "params", "raw_sha", "packed_sha", "raw_bytes", "bytes",
                                         "transport_content_encoding")}
        return {"request_id": item["request_id"], "receipt_id": receipt_id, "file_id": result_id,
                "files": [fields | {"file_id": result_id}], "contract_version": item["contract_version"],
                "folder_id": parent, "anchor_month": item["anchor_month"], "covered_months": item["coverage"]["requested_months"],
                "coverage_ids": item["coverage"]["coverage_ids"], "capture_at": item["capture_at"], "dataset": item["dataset"], "proof": proof}
    finally:
        packed.close()
