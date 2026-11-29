"""Bounded, lossless response transfer into disk-backed raw and gzip spools."""

import gzip
import hashlib
from tempfile import SpooledTemporaryFile
from time import monotonic

from .release_rehearsal import require

CHUNK = 128 * 1024
MEMORY_SPOOL = 2 * 1024 * 1024


def copy_and_compress(source, raw_file, gzip_file, bound):
    """Stream decoded provider bytes unchanged and hash exactly those bytes."""
    count = 0
    gzip_seconds = 0.0
    sha = hashlib.sha256()
    with gzip.GzipFile(filename="", fileobj=gzip_file, mode="wb", mtime=0) as packed:
        while chunk := source.read(min(CHUNK, bound + 1 - count)):
            count += len(chunk)
            require(count <= bound, "NATIVE_RESPONSE_LIMIT")
            sha.update(chunk)
            raw_file.write(chunk)
            began = monotonic()
            packed.write(chunk)
            gzip_seconds += monotonic() - began
    require(count > 0, "RD_EMPTY_HTTP_BODY")
    return count, sha.hexdigest(), gzip_seconds


def compact(source, bound):
    with SpooledTemporaryFile(max_size=MEMORY_SPOOL) as raw, SpooledTemporaryFile(max_size=MEMORY_SPOOL) as packed:
        count, sha, gzip_seconds = copy_and_compress(source, raw, packed, bound)
        raw.seek(0)
        packed.seek(0)
        return raw.read(), packed.read(), count, sha, gzip_seconds
