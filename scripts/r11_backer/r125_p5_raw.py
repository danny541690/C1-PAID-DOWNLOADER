"""RAW-R2 partition handoff and independently verifiable row-conserving sample."""
from io import BytesIO
import os

from . import r125_p5_rules as rules
from .integration_pilot import digest, encode
from .r122_intake import require

PARSER = "P5_NATIVE_JSON_LINEAGE_V1"


def require_raw_scope():
    if os.environ.get("R125_EXECUTION_POLICY") == "BRONZE_ONLY":
        raise PermissionError("P5_BRONZE_ONLY_RAW_ENTRY_DENIED")


def partition(dataset, rows, source, contract, *, proof, release=None, rules_ref=None):
    require_raw_scope()
    dates = sorted({row.get("date") for row in rows if isinstance(row.get("date"), str)})
    edition = source.get("edition")
    commitments = [{"file_id": p["file_id"], "raw_sha256": p["raw_sha"], "packed_sha256": p["packed_sha"]}
                   for p in source["files"]]
    identity = rules.canonical([dataset, source["receipt_id"], edition, commitments, dates])
    # A G01 receipt can be handed over for this precise payload. Key/value/PIT certification is separate.
    g01 = bool(commitments and proof.get("dual_sha") and proof.get("native_transport_accepted"))
    schema = {"fields": sorted({k for row in rows for k in row}), "native_key": contract["native_key"],
              "unit": contract["unit"], "null_semantics": contract["null_semantics"]}
    pinned_schema = proof.get("schema_evidence")
    scope_known = bool(dates and all(isinstance(r.get("date"), str) and r["date"] in dates for r in rows) and
                       all(key in schema["fields"] for key in schema["native_key"]) and schema["native_key"])
    different_month = len({d[:7] for d in dates}) != 1
    qualified = bool(g01 and scope_known and pinned_schema and schema["unit"] not in (None,"UNKNOWN") and
                     schema["null_semantics"] not in (None,"UNKNOWN") and not different_month and not proof.get("parser_conflict"))
    authorized = bool(release and release.get("authorization") == "D-006_RAW_R2_G02_SCOPE_RELEASE" and
                      release.get("raw_r2") == rules_ref and identity in release.get("partitions", []) and
                      release.get("approved_parser") == PARSER and release.get("destination_id"))
    return {"partition_id": identity, "dataset": dataset, "source": "FinMind Backer", "receipt_id": source["receipt_id"],
            "request_id": source["request_id"], "observed_dates": dates, "params": source["query"],
            "rows": len(rows), "files": commitments, "parser": PARSER, "schema": schema,
            "schema_id": rules.canonical(schema), "schema_evidence": pinned_schema, "g01_original": "PASS" if g01 else "HOLD",
            "g02_candidate": qualified, "raw_write_authorized": bool(qualified and authorized),
            "g02_state": "AUTHORIZED_SCOPE" if qualified and authorized else
                         ("AWAITING_EXISTING_PARTITION_RELEASE" if qualified else "MISSING_PARTITION_PROOF"),
            "raw_r2": rules_ref, "revision": edition, "published_at": proof.get("published_at"),
            "available_at": proof.get("historically_available_at"), "pit": proof.get("pit", "UNKNOWN"),
            "backtest_eligible": proof.get("pit") == "PASS", "supersedes": proof.get("supersedes"),
            "conflicts": proof.get("conflicts", []), "native_multiset_sha256": rules.canonical(sorted(rules.multiset(rows).items())),
            "lineage": {"native_ordinal": "ZERO_BASED_ORIGINAL_STREAM_ORDER",
                        "row_fingerprint": "SHA256_CANONICAL_NATIVE_ROW",
                        "raw_null_policy": "ORIGINAL_JSON_TOKENS_PRESERVED",
                        "multiplicity": "KEEP_ALL_OBSERVED_ROWS"}}


def parquet(part, pages, *, isolated=False):
    require_raw_scope()
    import pyarrow as pa
    import pyarrow.parquet as pq

    require((part["raw_write_authorized"] or isolated and part["g02_candidate"]) and
            len(pages) == len(part["files"]), "P5_RAW_PARTITION_ADMISSION")
    captured = []
    data = {"source_file_id": [], "raw_sha256": [], "packed_sha256": [], "native_row_ordinal": [],
            "row_sha256": [], "observed_date": [], "native_json": []}
    for proof, rows in zip(part["files"], pages, strict=True):
        for index, row in enumerate(rows):
            raw = encode(row)
            captured.append(row)
            for k, v in (("source_file_id", proof["file_id"]), ("raw_sha256", proof["raw_sha256"]),
                         ("packed_sha256", proof["packed_sha256"]), ("native_row_ordinal", index),
                         ("row_sha256", digest(raw)), ("observed_date", row["date"]), ("native_json", raw)):
                data[k].append(v)
    require(len(captured) == part["rows"] and
            rules.canonical(sorted(rules.multiset(captured).items())) == part["native_multiset_sha256"],
            "P5_RAW_INPUT_ROW_CONSERVATION")
    schema = pa.schema([("source_file_id", pa.string()), ("raw_sha256", pa.string()), ("packed_sha256", pa.string()),
                       ("native_row_ordinal", pa.uint64()), ("row_sha256", pa.string()), ("observed_date", pa.string()),
                       ("native_json", pa.binary())], metadata={
                           b"p5_raw_partition": part["partition_id"].encode(),
                           b"p5_schema": part["schema_id"].encode(), b"p5_parser": PARSER.encode(),
                           b"source_data_policy": b"native JSON per row; approvals required for RAW publication"})
    output = BytesIO()
    pq.write_table(pa.Table.from_pydict(data, schema=schema), output, compression="zstd")
    packed = output.getvalue()
    observed = pq.ParquetFile(BytesIO(packed)).read()
    require(observed.schema == schema and observed.to_pydict() == data, "P5_RAW_PARQUET_INDEPENDENT_READBACK")
    return packed, {"rows_in": len(captured), "rows_out": observed.num_rows, "sha256": digest(packed),
                    "parquet_readback": True, "isolated": isolated}
