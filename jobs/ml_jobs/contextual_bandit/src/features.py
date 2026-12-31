"""Versioned transformations from logged JSON snapshots to scalar policy features."""

import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

SNAPSHOT_TRANSFORM_VERSION = "snapshot_scalar_v1"


class SnapshotScalarTransformer:
    """Apply a strict, artifact-backed scalar feature schema to a context snapshot.

    The schema is deliberately explicit: missing values, unknown categories, and
    embedding dimension mismatches are errors rather than implicit imputations.
    """

    def __init__(self, schema: Mapping[str, Any]) -> None:
        if schema.get("version") != SNAPSHOT_TRANSFORM_VERSION:
            raise ValueError(
                f"feature schema version must be {SNAPSHOT_TRANSFORM_VERSION!r}"
            )
        raw_features = schema.get("features")
        if not isinstance(raw_features, list) or not raw_features:
            raise ValueError("feature schema must contain a non-empty features list")

        normalized_features = []
        feature_names = []
        for index, raw in enumerate(raw_features):
            if not isinstance(raw, Mapping):
                raise ValueError(f"feature definition {index} must be an object")
            feature = dict(raw)
            kind = feature.get("kind")
            name = feature.get("name")
            if not isinstance(name, str) or not name:
                raise ValueError(f"feature definition {index} needs a non-empty name")

            if kind == "numeric":
                self._validate_keys(feature, {"kind", "name", "path"}, index)
                self._validate_path(feature.get("path"), index)
                output_names = [name]
            elif kind == "categorical":
                self._validate_keys(
                    feature, {"kind", "name", "path", "categories"}, index
                )
                self._validate_path(feature.get("path"), index)
                categories = feature.get("categories")
                if (
                    not isinstance(categories, list)
                    or not categories
                    or any(
                        not isinstance(value, str) or not value for value in categories
                    )
                    or len(set(categories)) != len(categories)
                ):
                    raise ValueError(
                        f"categorical feature {name!r} needs unique non-empty string categories"
                    )
                output_names = [f"{name}::{category}" for category in categories]
            elif kind == "vector":
                self._validate_keys(
                    feature, {"kind", "name", "path", "dimension"}, index
                )
                self._validate_path(feature.get("path"), index)
                dimension = feature.get("dimension")
                if (
                    not isinstance(dimension, int)
                    or isinstance(dimension, bool)
                    or dimension < 1
                ):
                    raise ValueError(
                        f"vector feature {name!r} needs a positive integer dimension"
                    )
                output_names = [f"{name}::{i}" for i in range(dimension)]
            elif kind == "constant":
                self._validate_keys(feature, {"kind", "name", "value"}, index)
                self._validate_number(feature.get("value"), f"constant {name!r}")
                output_names = [name]
            else:
                raise ValueError(f"feature definition {index} has unsupported kind")

            feature_names.extend(output_names)
            normalized_features.append(feature)

        if len(set(feature_names)) != len(feature_names):
            raise ValueError("transformed feature names must be unique")
        self._schema = {
            "version": SNAPSHOT_TRANSFORM_VERSION,
            "features": normalized_features,
        }
        self.feature_names = tuple(feature_names)

    @staticmethod
    def _validate_keys(
        feature: Mapping[str, Any], expected: set[str], index: int
    ) -> None:
        if set(feature) != expected:
            raise ValueError(
                f"feature definition {index} keys must be exactly {sorted(expected)}"
            )

    @staticmethod
    def _validate_path(path: Any, index: int) -> None:
        if (
            not isinstance(path, str)
            or not path
            or any(not part for part in path.split("."))
        ):
            raise ValueError(f"feature definition {index} needs a valid dot path")

    @staticmethod
    def _validate_number(value: Any, label: str) -> float:
        if (
            isinstance(value, (bool, np.bool_))
            or not isinstance(value, (int, float, np.integer, np.floating))
            or not math.isfinite(value)
        ):
            raise ValueError(f"{label} must be a finite JSON number")
        return float(value)

    @classmethod
    def from_file(cls, path: str | Path) -> "SnapshotScalarTransformer":
        try:
            schema = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"could not read feature schema at {path}") from exc
        if not isinstance(schema, Mapping):
            raise ValueError("feature schema JSON must be an object")
        return cls(schema)

    def to_dict(self) -> dict[str, Any]:
        """Return the exact schema embedded with training and serving artifacts."""
        return json.loads(json.dumps(self._schema, allow_nan=False))

    @staticmethod
    def _value_at_path(snapshot: Mapping[str, Any], path: str) -> Any:
        value: Any = snapshot
        for part in path.split("."):
            if not isinstance(value, Mapping) or part not in value:
                raise ValueError(f"context_snapshot is missing required path {path!r}")
            value = value[part]
        return value

    def transform(self, context_snapshot: Mapping[str, Any]) -> dict[str, float]:
        """Transform one logged JSON object without fetching or imputing features."""
        if not isinstance(context_snapshot, Mapping):
            raise ValueError("context_snapshot must be a JSON object")
        output: dict[str, float] = {}
        for feature in self._schema["features"]:
            name = feature["name"]
            kind = feature["kind"]
            if kind == "constant":
                output[name] = self._validate_number(
                    feature["value"], f"constant {name!r}"
                )
                continue

            value = self._value_at_path(context_snapshot, feature["path"])
            if kind == "numeric":
                output[name] = self._validate_number(value, f"feature {name!r}")
            elif kind == "categorical":
                categories = feature["categories"]
                if not isinstance(value, str) or value not in categories:
                    raise ValueError(
                        f"feature {name!r} has a missing or unknown category"
                    )
                for category in categories:
                    output[f"{name}::{category}"] = float(value == category)
            else:
                if (
                    not isinstance(value, (Sequence, np.ndarray))
                    or isinstance(value, (str, bytes))
                    or len(value) != feature["dimension"]
                ):
                    raise ValueError(
                        f"vector feature {name!r} must have exactly "
                        f"{feature['dimension']} values"
                    )
                for index, element in enumerate(value):
                    output[f"{name}::{index}"] = self._validate_number(
                        element, f"feature {name!r}[{index}]"
                    )
        return output
