"""Compile the two native total-return indices over the unchanged sealed interval."""

from . import executable_manifest_v26 as manifest
from .integration_pilot import digest, encode
from .release_rehearsal import require

DATASET = "TaiwanStockTotalReturnIndex"
SERIES = ("TAIEX", "TPEx")
REVISION = "TOTAL_RETURN_INDEX_NATIVE_SERIES_V1"
SOURCE = "RD_TOTAL_RETURN_INDEX_CONTRACT.json"


def replacement(row, axes, source):
    original, = row["normal"]
    require(row["dataset"] == DATASET == original["dataset"] and original["scope"] == "ISSUER_HISTORY" and
            original["interval"][0] == "2003-01-01" and row["exploration_counts"]["requests"] == 0 and
            original["contract"]["identity_field"] == "stock_id" and
            "data_id" in original["contract"]["required_parameters"], "RD_INDEX_FROZEN_PLAN")
    plan = original | {"scope": "EXPLICIT", "mode": "SERIES_RANGE", "name": REVISION,
                       "identities": SERIES, "documentation": original["documentation"] +
                       [source | {"dataset": DATASET, "revision": REVISION}]}
    parameters = sorted(manifest.parameters(plan, axes), key=lambda value: (value["start_date"], value["data_id"]))
    require(parameters and {value["data_id"] for value in parameters} == set(SERIES), "RD_INDEX_SERIES_SCOPE")
    return [(plan, value) for value in parameters]


def revision_event(row, prior_offset, replacement_pairs, source):
    previous_count = row["normal_counts"]["requests"]
    return {"dataset": DATASET, "reason": "ISSUER_AXIS_NOT_VALID_FOR_INDEX_SERIES", "source": source,
            "old_mode": "ENTITY_RANGE", "logical_lane": replacement_pairs[0][0]["lane"], "new_mode": "SERIES_RANGE",
            "previous_frozen_sequence_sha256": row["normal_counts"]["request_sequence_sha256"],
            "superseded_dispatches": previous_count - prior_offset, "old_cursor": prior_offset,
            "replacement_count": len(replacement_pairs), "identities": list(SERIES),
            "replacement_sequence_sha256": digest(encode([value for _, value in replacement_pairs])),
            "active_interval": replacement_pairs[0][0]["interval"]}
