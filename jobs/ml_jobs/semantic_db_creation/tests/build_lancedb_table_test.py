import json

import pyarrow as pa
import pyarrow.parquet as pq
from build_lancedb_table import (
    LANCEDB_COLUMNS,
    MANIFEST_FILENAME,
    SOURCE_PASSTHROUGH_METADATA_COLUMNS,
    SOURCE_STRING_METADATA_COLUMNS,
    parquet_batch_generator,
    prune_old_versions,
    versioned_uri,
    write_latest_manifest,
)


def test_versioned_uri_builds_immutable_path():
    assert versioned_uri("gs://b/semantic_search_lancedb/", "20260102T120000") == (
        "gs://b/semantic_search_lancedb/versions/20260102T120000"
    )


def test_write_latest_manifest(tmp_path):
    root = f"file://{tmp_path}"
    version_uri = versioned_uri(root, "20260102T120000")

    write_latest_manifest(root, "20260102T120000", version_uri, "items", 42)

    manifest = json.loads((tmp_path / MANIFEST_FILENAME).read_text())
    assert manifest["version"] == "20260102T120000"
    assert manifest["uri"] == version_uri
    assert manifest["table"] == "items"
    assert manifest["row_count"] == 42
    assert "created_at" in manifest


def test_prune_old_versions_keeps_most_recent(tmp_path):
    versions = tmp_path / "versions"
    names = [
        "20260101T000000",
        "20260102T000000",
        "20260103T000000",
        "20260104T000000",
    ]
    for name in names:
        (versions / name).mkdir(parents=True)

    prune_old_versions(f"file://{tmp_path}", keep=2)

    remaining = sorted(p.name for p in versions.iterdir())
    assert remaining == ["20260103T000000", "20260104T000000"]


def test_prune_old_versions_disabled_when_keep_is_zero(tmp_path):
    versions = tmp_path / "versions"
    (versions / "20260101T000000").mkdir(parents=True)

    prune_old_versions(f"file://{tmp_path}", keep=0)

    assert (versions / "20260101T000000").exists()


def test_parquet_batch_generator_casts_is_geolocated_to_float32(tmp_path):
    """`is_geolocated` must be float32 1.0 / 0.0 (null -> 0.0), like the
    two_tower / graph tables, so the API's `{"is_geolocated": {"$eq": 1.0}}`
    filter resolves on the semantic retrieval too."""
    n_rows = 3
    data = {
        "item_id": ["a", "b", "c"],
        "emb": pa.array([[0.1, 0.2]] * n_rows, pa.list_(pa.float64())),
        "offer_name": ["n"] * n_rows,
        "offer_description": ["d"] * n_rows,
        "is_geolocated": pa.array([True, False, None], pa.bool_()),
        **{col: ["x"] * n_rows for col in SOURCE_STRING_METADATA_COLUMNS},
        **{
            col: pa.array([1.0] * n_rows, pa.float64())
            for col in SOURCE_PASSTHROUGH_METADATA_COLUMNS
        },
    }
    pq.write_table(pa.table(data), tmp_path / "part.parquet")

    batches = list(
        parquet_batch_generator(
            str(tmp_path), batch_size=10, emb_size=2, vector_column_name="emb"
        )
    )

    assert len(batches) == 1
    batch = batches[0]
    assert batch.column_names == LANCEDB_COLUMNS
    assert batch.schema.field("is_geolocated").type == pa.float32()
    assert batch.column("is_geolocated").to_pylist() == [1.0, 0.0, 0.0]
