"""Persistence and Vertex-compatible JSON export structures (no GCP client)."""

import json
import math
import os
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from src.constants import ARM_IDS
from src.features import SnapshotScalarTransformer
from src.policies import ContextualThompsonSampling

ARTIFACT_VERSION = "contextual_mab_vertex_json_v1"


@dataclass(frozen=True)
class PolicyArtifact:
    model_version: str
    feature_transformer: SnapshotScalarTransformer
    policy: ContextualThompsonSampling
    w_click: float
    w_div: float
    training_data_fingerprint: str
    training_rows: int
    reward_components_used: bool


def _validate_weight(value: float, name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        raise ValueError(f"{name} must be a finite number")
    return float(value)


def save_policy_artifact(
    policy: ContextualThompsonSampling,
    feature_transformer: SnapshotScalarTransformer,
    path: str | Path,
    *,
    model_version: str,
    w_click: float,
    w_div: float,
    training_data_fingerprint: str,
    training_rows: int,
    reward_components_used: bool = False,
) -> None:
    """Write a portable JSON policy package suitable for a custom Vertex handler."""
    if policy.arms != ARM_IDS:
        raise ValueError(f"v1 policy arms must be exactly {ARM_IDS}")
    if policy.feature_names != feature_transformer.feature_names:
        raise ValueError(
            "policy feature_names must match the snapshot transform output"
        )
    if not isinstance(model_version, str) or not model_version:
        raise ValueError("model_version must be a non-empty string")
    if (
        not isinstance(training_data_fingerprint, str)
        or len(training_data_fingerprint) != 64
        or any(char not in "0123456789abcdef" for char in training_data_fingerprint)
    ):
        raise ValueError("training_data_fingerprint must be a lowercase SHA-256")
    if (
        not isinstance(training_rows, int)
        or isinstance(training_rows, bool)
        or training_rows < 1
    ):
        raise ValueError("training_rows must be a positive integer")
    if not isinstance(reward_components_used, bool):
        raise ValueError("reward_components_used must be a boolean")

    with tempfile.TemporaryDirectory() as temporary_directory:
        policy_path = Path(temporary_directory) / "policy.json"
        policy.save(policy_path)
        policy_state = json.loads(policy_path.read_text(encoding="utf-8"))

    payload = {
        "artifact_version": ARTIFACT_VERSION,
        "model_version": model_version,
        "arm_ids": list(ARM_IDS),
        "feature_transform": feature_transformer.to_dict(),
        "policy": policy_state,
        "policy_config": {
            "algorithm": "ContextualThompsonSampling",
            "w_click": _validate_weight(w_click, "w_click"),
            "w_div": _validate_weight(w_div, "w_div"),
        },
        "training": {
            "data_fingerprint": training_data_fingerprint,
            "seen_training_rows": training_rows,
            "reward_components_used": reward_components_used,
        },
    }

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=output_path.parent,
            prefix=f".{output_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as output_file:
            temporary_path = Path(output_file.name)
            json.dump(payload, output_file, allow_nan=False, sort_keys=True)
            output_file.write("\n")
        os.replace(temporary_path, output_path)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def load_policy_artifact(path: str | Path) -> PolicyArtifact:
    """Load and validate a JSON artifact locally, without Vertex or GCP access."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"could not read policy artifact at {path}") from exc
    if (
        not isinstance(payload, Mapping)
        or payload.get("artifact_version") != ARTIFACT_VERSION
    ):
        raise ValueError(f"unsupported policy artifact; expected {ARTIFACT_VERSION}")
    if payload.get("arm_ids") != list(ARM_IDS):
        raise ValueError(f"artifact arm_ids must be exactly {list(ARM_IDS)}")
    model_version = payload.get("model_version")
    if not isinstance(model_version, str) or not model_version:
        raise ValueError("artifact model_version must be a non-empty string")
    policy_config = payload.get("policy_config")
    if (
        not isinstance(policy_config, Mapping)
        or policy_config.get("algorithm") != "ContextualThompsonSampling"
    ):
        raise ValueError("v1 artifact policy must use ContextualThompsonSampling")
    training = payload.get("training")
    if not isinstance(training, Mapping):
        raise ValueError("artifact training metadata is missing")
    training_fingerprint = training.get("data_fingerprint")
    training_rows = training.get("seen_training_rows")
    if (
        not isinstance(training_fingerprint, str)
        or len(training_fingerprint) != 64
        or any(char not in "0123456789abcdef" for char in training_fingerprint)
    ):
        raise ValueError("artifact training fingerprint must be a lowercase SHA-256")
    if (
        not isinstance(training_rows, int)
        or isinstance(training_rows, bool)
        or training_rows < 1
    ):
        raise ValueError("artifact seen_training_rows must be a positive integer")
    reward_components_used = training.get("reward_components_used")
    if not isinstance(reward_components_used, bool):
        raise ValueError("artifact reward_components_used must be a boolean")
    feature_transform = payload.get("feature_transform")
    if not isinstance(feature_transform, Mapping):
        raise ValueError("artifact feature_transform must be an object")
    transformer = SnapshotScalarTransformer(feature_transform)
    policy_state = payload.get("policy")
    if not isinstance(policy_state, Mapping):
        raise ValueError("artifact policy state must be an object")
    if tuple(policy_state.get("arms", ())) != ARM_IDS:
        raise ValueError(f"artifact policy arms must be exactly {ARM_IDS}")
    with tempfile.TemporaryDirectory() as temporary_directory:
        policy_path = Path(temporary_directory) / "policy.json"
        policy_path.write_text(json.dumps(policy_state), encoding="utf-8")
        policy = ContextualThompsonSampling.load(policy_path)
    if policy.feature_names != transformer.feature_names:
        raise ValueError("artifact policy features do not match feature_transform")

    return PolicyArtifact(
        model_version=model_version,
        feature_transformer=transformer,
        policy=policy,
        w_click=_validate_weight(policy_config.get("w_click"), "w_click"),
        w_div=_validate_weight(policy_config.get("w_div"), "w_div"),
        training_data_fingerprint=training_fingerprint,
        training_rows=training_rows,
        reward_components_used=reward_components_used,
    )
