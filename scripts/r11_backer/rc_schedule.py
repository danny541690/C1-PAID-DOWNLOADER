"""Interleave the frozen manifest without revisiting ranges before the committed cursor."""

from collections import defaultdict, deque
from itertools import islice

from . import executable_manifest_v26 as manifest
from . import rd_series
from .bulk_manifest import check_window, overlap_decision
from .release_rehearsal import require

LANES = tuple(f"B{number:02d}" for number in range(1, 9))
INITIAL_BATCH = 256
MAX_BATCH = 1024


def migrate(index, rows, old):
    require(old["queue"] == "normal" and old["manifest_sha256"] == manifest.origin(index)["manifest_sha256"], "RC_CURSOR_ANCHOR")
    group, offset = old["dataset_offset"], old["window_offset"]
    require(type(group) is int and 0 <= group <= len(rows) and type(offset) is int and offset >= 0 and
            (offset <= rows[group]["normal_counts"]["requests"] if group < len(rows) else offset == 0), "RC_CURSOR_RANGE")
    consumed = [row["normal_counts"]["requests"] if pos < group else offset if pos == group else 0 for pos, row in enumerate(rows)]
    return {"sealed": old["manifest_sha256"], "offsets": consumed, "lane_turn": 0, "dataset_turn": {}, "legacy_anchor": old}


def render(index, read, old, saved, *, limit, known_requests=(), captured_at, series_revision=None):
    _, shards, axes = manifest.read_inputs(index, read)
    rows = shards["rows"]
    cursor = saved or migrate(index, rows, old)
    require(1 <= limit <= MAX_BATCH and cursor["sealed"] == old["manifest_sha256"] and cursor["legacy_anchor"] == old and
            len(cursor["offsets"]) == len(rows) and 0 <= cursor["lane_turn"] < len(LANES), "RC_CURSOR_BINDING")
    counts = [row["normal_counts"]["requests"] for row in rows]
    offsets, previous = list(cursor["offsets"]), dict(cursor["dataset_turn"])
    streams, lanes = {}, defaultdict(deque)
    revision = cursor.get("index_series_revision")
    if series_revision and revision:
        require(revision["source"] == series_revision, "RD_INDEX_REVISION_CHANGED")
    for pos, (row, total, offset) in enumerate(zip(rows, counts, offsets, strict=True)):
        if series_revision and row["dataset"] == rd_series.DATASET:
            pairs = rd_series.replacement(row, axes, series_revision)
            require(type(offset) is int and 0 <= offset <= total + len(pairs), "RC_DATASET_CURSOR_RANGE")
            if revision is None:
                require(offset <= total, "RD_INDEX_MISSING_REVISION")
                revision = rd_series.revision_event(row, offset, pairs, series_revision)
            else:
                require(offset >= total and revision == rd_series.revision_event(row, revision["old_cursor"], pairs, series_revision),
                        "RD_INDEX_REVISION_CURSOR")
            counts[pos] += len(pairs)
            offsets[pos] = max(offset, total)
            streams[pos] = iter(pairs[offsets[pos] - total:])
        else:
            require(type(offset) is int and 0 <= offset <= total, "RC_DATASET_CURSOR_RANGE")
            streams[pos] = islice(((spec, params) for spec in row["normal"] for params in manifest.parameters(spec, axes)), offset, None)
        if offsets[pos] < counts[pos]:
            candidate_lanes = {plan["lane"] for plan in row["normal"]}
            require(len(candidate_lanes) == 1 and candidate_lanes <= set(LANES), "RC_DATASET_LANE_BINDING")
            lanes[candidate_lanes.pop()].append(pos)
    if series_revision:
        require(revision is not None, "RD_INDEX_SERIES_ROW_MISSING")
    for lane, queue in lanes.items():
        if lane in previous:
            first = next((n for n, value in enumerate(queue) if value > previous[lane]), 0)
            queue.rotate(-first)
    seen, coverage, selected, holds = set(known_requests), set(), [], []
    turn = cursor["lane_turn"]
    while any(lanes.values()) and len(selected) < limit:
        lane = LANES[turn]
        turn = (turn + 1) % len(LANES)
        if not lanes[lane]:
            continue
        pos = lanes[lane].popleft()
        candidate = next(streams[pos], None)
        require(candidate is not None, "RC_MANIFEST_COUNT_MISMATCH")
        offsets[pos] += 1
        previous[lane] = pos
        if offsets[pos] < counts[pos]:
            lanes[lane].append(pos)
        item = manifest.item_from(*candidate, captured_at)
        check_window(item)
        decision, intersection = overlap_decision(item, seen, coverage)
        if decision == "UNIQUE":
            selected.append(item)
            seen.update(filter(None, (item["request_id"], item.get("legacy_query_key"))))
            coverage.update(item["coverage"]["coverage_ids"])
        elif intersection:
            holds.append({"request_id": item["request_id"], "reason": decision, "coverage_ids": sorted(intersection)})
    latest = cursor | {"offsets": offsets, "lane_turn": turn, "dataset_turn": previous}
    if revision:
        latest["index_series_revision"] = revision
    return selected, cursor, latest, offsets == counts, holds


def batch_target(current, *, warnings=False, saturated=False):
    if warnings:
        return max(INITIAL_BATCH, current // 2)
    return min(MAX_BATCH, max(INITIAL_BATCH, current + (64 if saturated else 0)))
