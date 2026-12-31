"""Local training/evaluation input validation for logged MAB decision rows."""

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from numbers import Integral, Real
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.constants import ARM_IDS


@dataclass(frozen=True)
class DecisionRow:
    """A normalized row from the upstream decision/reward mart export."""

    identity: tuple[str, int]
    context_snapshot: Mapping[str, Any]
    eligible_arms: tuple[str, ...]
    arm_id: str
    view_item: int
    reward: float | None
    decision_type: str
    propensity: float | None = None
    selection_probabilities: Mapping[str, float] | None = None


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    try:
        result = pd.isna(value)
    except (TypeError, ValueError):
        return False
    return isinstance(result, (bool, np.bool_)) and bool(result)


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _decode_json(value: Any, label: str) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value, object_pairs_hook=_reject_duplicate_json_keys)
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError(f"{label} must contain valid JSON") from exc
    return value


def _as_finite_number(value: Any, label: str) -> float:
    if (
        isinstance(value, (bool, np.bool_))
        or not isinstance(value, (Real, np.integer, np.floating))
        or not math.isfinite(value)
    ):
        raise ValueError(f"{label} must be a finite number")
    return float(value)


def _as_view_item(value: Any) -> int:
    if isinstance(value, (bool, np.bool_)):
        return int(value)
    if (
        not isinstance(value, (Integral, np.integer, Real, np.floating))
        or not math.isfinite(value)
        or int(value) != value
        or int(value) not in (0, 1)
    ):
        raise ValueError("ViewItem must be exactly 0 or 1")
    return int(value)


def _as_eligible_arms(value: Any) -> tuple[str, ...]:
    parsed = _decode_json(value, "eligible_arms")
    if (
        not isinstance(parsed, (Sequence, np.ndarray))
        or isinstance(parsed, (str, bytes))
        or len(parsed) == 0
        or any(not isinstance(arm, str) or arm not in ARM_IDS for arm in parsed)
        or len(set(parsed)) != len(parsed)
    ):
        raise ValueError(
            "eligible_arms must be a non-empty unique subset of the v1 arm IDs"
        )
    return tuple(parsed)


def _as_selection_probabilities(value: Any) -> Mapping[str, float]:
    parsed = _decode_json(value, "selection_probabilities")
    if not isinstance(parsed, Mapping):
        raise ValueError("selection_probabilities must be a JSON object")
    if any(not isinstance(arm, str) for arm in parsed):
        raise ValueError("selection_probabilities keys must be arm IDs")
    return parsed


def validate_decision_frame(
    frame: pd.DataFrame, *, require_probabilities: bool = False
) -> list[DecisionRow]:
    """Validate a local export; fallback/incomplete rows are errors, never filtered."""
    required = {
        "reco_call_id",
        "rank_position",
        "context_snapshot",
        "eligible_arms",
        "arm_id",
        "ViewItem",
        "reward",
        "decision_type",
    }
    if require_probabilities:
        required.update({"propensity", "selection_probabilities"})
    missing_columns = required - set(frame.columns)
    if missing_columns:
        raise ValueError(
            "input is missing required decision columns: " f"{sorted(missing_columns)}"
        )
    if frame.empty:
        raise ValueError("input contains no decision rows")

    records: list[DecisionRow] = []
    identities: set[tuple[str, int]] = set()
    for row_number, raw in enumerate(frame.to_dict(orient="records"), start=1):
        decision_type = raw["decision_type"]
        if _is_missing(decision_type) or not isinstance(decision_type, str):
            raise ValueError(f"row {row_number}: decision_type is missing or invalid")
        if not decision_type.strip():
            raise ValueError(f"row {row_number}: decision_type cannot be empty")
        if decision_type.strip().casefold() == "fallback":
            raise ValueError(
                f"row {row_number}: fallback rows must be excluded upstream"
            )

        call_id = raw["reco_call_id"]
        if _is_missing(call_id) or not isinstance(call_id, str) or not call_id:
            raise ValueError(f"row {row_number}: reco_call_id is missing or invalid")
        rank = raw["rank_position"]
        if (
            _is_missing(rank)
            or isinstance(rank, (bool, np.bool_))
            or not isinstance(rank, (Integral, np.integer, Real, np.floating))
            or not math.isfinite(rank)
            or int(rank) != rank
            or int(rank) < 1
        ):
            raise ValueError(
                f"row {row_number}: rank_position must be a positive integer"
            )
        identity = (call_id, int(rank))
        if identity in identities:
            raise ValueError(
                f"row {row_number}: duplicate decision key (reco_call_id, rank_position)"
            )
        identities.add(identity)

        snapshot = _decode_json(raw["context_snapshot"], "context_snapshot")
        if not isinstance(snapshot, Mapping):
            raise ValueError(
                f"row {row_number}: context_snapshot must be a valid JSON object"
            )
        eligible_arms = _as_eligible_arms(raw["eligible_arms"])
        arm_id = raw["arm_id"]
        if not isinstance(arm_id, str) or arm_id not in ARM_IDS:
            raise ValueError(f"row {row_number}: arm_id is not a configured v1 arm")
        if arm_id not in eligible_arms:
            raise ValueError(f"row {row_number}: logged arm is not in eligible_arms")

        view_item = _as_view_item(raw["ViewItem"])
        reward_value = raw["reward"]
        if _is_missing(reward_value):
            reward = None
        else:
            reward = _as_finite_number(reward_value, f"row {row_number}: reward")
        if view_item == 1 and reward is None:
            raise ValueError(f"row {row_number}: seen items require a finite reward")
        if view_item == 0 and reward is not None:
            raise ValueError(
                f"row {row_number}: unseen items must have NULL reward and are not fitted"
            )

        propensity = None
        probabilities = None
        if require_probabilities:
            propensity = _as_finite_number(
                raw["propensity"], f"row {row_number}: propensity"
            )
            probabilities = _as_selection_probabilities(raw["selection_probabilities"])

        records.append(
            DecisionRow(
                identity=identity,
                context_snapshot=snapshot,
                eligible_arms=eligible_arms,
                arm_id=arm_id,
                view_item=view_item,
                reward=reward,
                decision_type=decision_type,
                propensity=propensity,
                selection_probabilities=probabilities,
            )
        )
    return records


def read_local_frame(path: str | Path) -> pd.DataFrame:
    """Read a local CSV, JSONL, or Parquet file; remote URIs are intentionally denied."""
    input_path = Path(path)
    if "://" in str(path):
        raise ValueError(
            "only local input paths are supported; export parquet locally first"
        )
    if not input_path.is_file():
        raise FileNotFoundError(f"local input file does not exist: {input_path}")
    suffix = input_path.suffix.casefold()
    if suffix == ".parquet":
        return pd.read_parquet(input_path)
    if suffix == ".csv":
        return pd.read_csv(input_path)
    if suffix in {".jsonl", ".ndjson"}:
        return pd.read_json(input_path, lines=True)
    raise ValueError("input must be a local .parquet, .csv, or .jsonl file")


def file_fingerprint(path: str | Path) -> str:
    """Return a content SHA-256 used to bind policy artifacts to their fit input."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as input_file:
        for chunk in iter(lambda: input_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def require_evaluation_disjoint(
    evaluation_rows: Sequence[DecisionRow],
    *training_sets: tuple[str, Sequence[DecisionRow]],
) -> None:
    """Reject evaluation decisions seen during target-policy or reward-model fitting."""
    evaluation_ids = {row.identity for row in evaluation_rows}
    for label, rows in training_sets:
        overlap = evaluation_ids.intersection(row.identity for row in rows)
        if overlap:
            raise ValueError(
                f"evaluation data overlaps {label} on {len(overlap)} decision key(s)"
            )
