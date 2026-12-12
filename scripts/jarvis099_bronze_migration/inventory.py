"""Observed, resumable Drive inventory and two-way reconciliation.

A folder's next token is committed with its rows. The queue contains unfinished
folder pages only; file rows are emitted to private immutable chunks.
"""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import re
import time

from drive import FOLDER

_ADMIN = {"00_Shared_Data", "01_GitHub"}
_MARKET = (".zip", ".gz", ".gzip", ".csv", ".tsv", ".xlsx", ".xls",
           ".json", ".jsonl", ".xml", ".html", ".htm", ".pdf", ".rar", ".7z",
           ".txt", ".dat", ".bin", ".ods", ".ndjson")
_TEST = re.compile(r"(^|[^a-z0-9])(pilot|canary|tests?|synthetic|fixtures?|sandbox|sample)([^a-z0-9]|$)")
_CONTROL = re.compile(r"(^|[^a-z0-9])(checkpoints?|control|ledger[s]?|current|logs?|"
                      r"receipts?|config|audit|readme|state)([^a-z0-9]|$)")
_SIDECAR = re.compile(r"(^|[^a-z0-9])(manifests?|metadata|sidecars?|sha256|md5|checksums?|"
                      r"quality|lineage|provenance)([^a-z0-9]|$)")


def classify(row):
    if row["mimeType"] == FOLDER:
        return "folder"
    path = row["path"].casefold()
    parts = path.split("/")
    if row.get("unsafe_path"):
        return "unknown"
    if parts[0] == "github_daily_update":
        return "daily"
    if _TEST.search(path):
        return "pilot"
    if _SIDECAR.search(path):
        return "sidecar"
    if (_CONTROL.search(path) or parts[-1] in ("summary.json", "report.json")
            or path.endswith((".md", ".log", ".yml", ".yaml"))):
        return "control"
    # Arbitrary real lanes and years are eligible. Never dereference shortcuts
    # or infer that a native document is a binary from its display name.
    if (len(parts) >= 3 and re.fullmatch(r"[0-9]{4}", parts[0])
            and not row["mimeType"].startswith("application/vnd.google-apps.")
            and row.get("size") is not None and path.endswith(_MARKET)):
        return "original"
    return "unknown"


def _row(item, prefix, unsafe):
    name = item["name"]
    parts = (prefix + "/" + name if prefix else name).split("/")
    tags = item.get("appProperties") or {}
    row = dict(item, path="/".join(parts), lane=parts[1] if len(parts) > 1 else parts[0],
               quality=tags.get("source_quality") or tags.get("quality") or "UNKNOWN")
    if unsafe or name in ("", ".", "..") or "/" in name or chr(92) in name or chr(0) in name:
        row["unsafe_path"] = True
    row["category"] = classify(row)
    return row


def scan(d, root, kind, state, save, stop):
    if kind not in ("source", "target", "source_final", "target_final"):
        raise ValueError("inventory kind")
    if state.setdefault("root", root) != root or state.setdefault("kind", kind) != kind:
        raise ValueError("different inventory scope")
    if state.get("done"):
        return
    queue = deque(state.get("queue", [(root, "", None, False)]))
    # Bound the lifetime of cursor hashes to folders still being paged.
    seen = {k: set(v) for k, v in state.get("cursors", {}).items()}
    pages = 0
    rows = []
    last = time.monotonic()

    def read(entry):
        parent, _, token, _ = entry
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", parent):
            raise ValueError("invalid folder identifier")
        return d.page(f"'{parent}' in parents and trashed = false", token)

    def flush():
        nonlocal pages, rows, last
        snapshot = dict(state, queue=list(queue), done=not queue,
                        cursors={k: sorted(v) for k, v in seen.items()},
                        pages=state.get("pages", 0) + pages,
                        count=state.get("count", 0) + len(rows))
        old = dict(state)
        state.update(snapshot)
        try:
            save(rows, state)
        except Exception:
            state.clear()
            state.update(old)
            raise
        pages, rows, last = 0, [], time.monotonic()

    with ThreadPoolExecutor(max_workers=4) as pool:
        while queue and not stop():
            # Keep the whole in-flight set on the queue until all reads return.
            # On interrupted lists, only prior complete batches advance.
            batch = [queue[i] for i in range(min(len(queue), 4, 25 - pages))]
            try:
                result = list(pool.map(read, batch))
            except Exception:
                if pages:
                    flush()
                raise
            for items, token in result:
                parent, prefix, used_token, unsafe = queue.popleft()
                if token:
                    digest = hashlib.sha256(token.encode()).hexdigest()
                    history = seen.setdefault(parent, set())
                    if token == used_token or digest in history:
                        raise ValueError("non-advancing folder cursor")
                    history.add(digest)
                    queue.append((parent, prefix, token, unsafe))
                else:
                    seen.pop(parent, None)
                for item in items:
                    row = _row(item, prefix, unsafe)
                    rows.append(row)
                    if row["category"] != "folder":
                        continue
                    if kind.startswith("target") and not prefix and row["name"] in _ADMIN:
                        continue
                    queue.append((row["id"], row["path"], None, row.get("unsafe_path", False)))
                pages += 1
            if pages >= 25 or len(rows) >= 5000 or time.monotonic() - last >= 90:
                flush()
        if pages or "done" not in state:
            flush()


def ambiguous(rows):
    """IDs disallowed for dispatch, including descendants of duplicate folders."""
    ids = Counter(r["id"] for r in rows)
    paths = Counter(r["path"] for r in rows)
    blocked = {r["path"] for r in rows
               if ids[r["id"]] != 1 or paths[r["path"]] != 1 or r.get("unsafe_path")}
    if not blocked:
        return set()
    result = set()
    for row in rows:
        path = row["path"]
        while path:
            if path in blocked:
                result.add(row["id"])
                break
            path = path.rpartition("/")[0]
    return result


def reconcile(source_rows, target_rows, final_source_rows, receipts):
    """Return private discrepancy lists. New source IDs don't change scope."""
    from transfer import same_source, matches

    report = {k: [] for k in ("missing", "duplicates", "conflicts", "extra", "failed",
                              "hold", "source_changed", "delta", "unknown")}
    for side, rows in (("source", source_rows), ("target", target_rows),
                       ("source_final", final_source_rows)):
        bad = ambiguous(rows)
        report["duplicates"].extend({"side": side, "id": r["id"], "path": r["path"]}
                                    for r in rows if r["id"] in bad)
    initial_ids = {r["id"] for r in source_rows}
    current = {r["id"]: r for r in final_source_rows}
    targets = {r["path"]: r for r in target_rows}
    expected = set()
    report["delta"] = [r["id"] for r in final_source_rows if r["id"] not in initial_ids]
    for row in source_rows:
        sid, path = row["id"], row["path"]
        if row["category"] == "unknown":
            report["unknown"].append(sid)
        if row["category"] != "original":
            continue
        live = current.get(sid)
        if not live or live["path"] != path or not same_source(row, live):
            report["source_changed"].append(sid)
        receipt = receipts.get(sid, {})
        state = receipt.get("state")
        if state != "VERIFIED":
            report["failed" if state == "FAILED" else "hold"].append(sid)
        target = targets.get(path)
        if not target or target["category"] == "folder":
            report["missing"].append(sid)
            continue
        if (state != "VERIFIED" or target["id"] != receipt.get("target_id")
                or receipt.get("id") != sid or receipt.get("path") != path
                or not same_source(receipt.get("source", {}), row)
                or target.get("parents") != [receipt.get("parent")]
                or not _verified_content(row, target, receipt, matches, same_source)):
            report["conflicts"].append(sid)
            continue
        expected.add(target["id"])
    report["extra"] = [r["id"] for r in target_rows
                       if r["category"] != "folder" and r["id"] not in expected]
    return report


def _verified_content(row, target, receipt, matches, same_source):
    if matches(row, target):
        return True
    # No common provider hash. A streamed receipt is reusable only for
    # precisely the same source and target revisions.
    stored = receipt.get("target", {})
    sha = stored.get("streamSha256")
    common = any(row.get(k) and target.get(k) for k in ("md5Checksum", "sha256Checksum"))
    return bool(receipt.get("grade") == "STREAM_SHA256_SIZE" and not common
                and sha and stored.get("version") and same_source(stored, target)
                and all(not item.get("sha256Checksum") or item["sha256Checksum"] == sha
                        for item in (row, target))
                and row.get("size") == target.get("size"))
