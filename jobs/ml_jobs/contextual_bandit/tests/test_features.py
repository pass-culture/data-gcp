import pytest
from src.features import (
    SNAPSHOT_TRANSFORM_VERSION,
    SnapshotScalarTransformer,
)


@pytest.fixture
def schema():
    return {
        "version": SNAPSHOT_TRANSFORM_VERSION,
        "features": [
            {"kind": "constant", "name": "bias", "value": 1.0},
            {"kind": "numeric", "name": "hour", "path": "request.hour"},
            {
                "kind": "categorical",
                "name": "device",
                "path": "request.device",
                "categories": ["ios", "android"],
            },
            {
                "kind": "vector",
                "name": "user_embedding",
                "path": "user.embedding",
                "dimension": 2,
            },
        ],
    }


def test_snapshot_transform_is_deterministic_and_serializable(schema):
    transformer = SnapshotScalarTransformer(schema)
    snapshot = {
        "request": {"hour": 15, "device": "android"},
        "user": {"embedding": [0.25, -0.5]},
    }
    expected = {
        "bias": 1.0,
        "hour": 15.0,
        "device::ios": 0.0,
        "device::android": 1.0,
        "user_embedding::0": 0.25,
        "user_embedding::1": -0.5,
    }
    assert transformer.transform(snapshot) == expected
    assert (
        SnapshotScalarTransformer(transformer.to_dict()).transform(snapshot) == expected
    )
    assert transformer.feature_names == tuple(expected)


@pytest.mark.parametrize(
    ("snapshot", "message"),
    [
        (
            {"request": {"device": "android"}, "user": {"embedding": [0.1, 0.2]}},
            "missing",
        ),
        (
            {
                "request": {"hour": 1, "device": "unknown"},
                "user": {"embedding": [0.1, 0.2]},
            },
            "unknown category",
        ),
        (
            {
                "request": {"hour": 1, "device": "ios"},
                "user": {"embedding": [0.1]},
            },
            "exactly 2",
        ),
        (
            {
                "request": {"hour": True, "device": "ios"},
                "user": {"embedding": [0.1, 0.2]},
            },
            "finite JSON number",
        ),
    ],
)
def test_missing_or_invalid_snapshot_values_fail_closed(schema, snapshot, message):
    with pytest.raises(ValueError, match=message):
        SnapshotScalarTransformer(schema).transform(snapshot)


def test_transform_schema_rejects_unknown_versions_and_colliding_names(schema):
    schema["version"] = "unversioned"
    with pytest.raises(ValueError, match="version"):
        SnapshotScalarTransformer(schema)

    colliding_schema = {
        "version": SNAPSHOT_TRANSFORM_VERSION,
        "features": [
            {"kind": "numeric", "name": "a::ios", "path": "a"},
            {
                "kind": "categorical",
                "name": "a",
                "path": "b",
                "categories": ["ios"],
            },
        ],
    }
    with pytest.raises(ValueError, match="unique"):
        SnapshotScalarTransformer(colliding_schema)
