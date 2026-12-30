"""Local-only offline training and evaluation orchestration."""

import json
from collections import Counter
from pathlib import Path
from typing import Any

from src.artifacts import load_policy_artifact, save_policy_artifact
from src.constants import ARM_IDS
from src.decision_data import (
    DecisionRow,
    file_fingerprint,
    read_local_frame,
    require_evaluation_disjoint,
    validate_decision_frame,
)
from src.evaluation import LoggedEvent, evaluate
from src.features import SnapshotScalarTransformer
from src.policies import ContextualThompsonSampling, TrainingExample
from src.reward_model import DisjointLinearRewardModel
from src.rewards import RewardWeights


def _with_configured_reward(frame, weights: RewardWeights):
    has_click = "ConsultOffer" in frame.columns
    has_diversity = "diversity_gain" in frame.columns
    if has_click != has_diversity:
        raise ValueError(
            "reward re-weighting needs both ConsultOffer and diversity_gain columns"
        )
    if not has_click:
        return frame, False

    rewarded_frame = frame.copy()
    rewarded_frame["reward"] = [
        weights.calculate(
            row.get("ViewItem"), row.get("ConsultOffer"), row.get("diversity_gain")
        )
        for row in rewarded_frame.to_dict(orient="records")
    ]
    return rewarded_frame, True


def _training_examples(
    rows: list[DecisionRow], transformer: SnapshotScalarTransformer
) -> list[TrainingExample]:
    examples = []
    for row in rows:
        transformed = transformer.transform(row.context_snapshot)
        if row.view_item == 1:
            if row.reward is None:
                raise ValueError("seen training rows need a finite reward")
            examples.append(
                TrainingExample(
                    context_snapshot=transformed,
                    arm_id=row.arm_id,
                    reward=row.reward,
                    ViewItem=1,
                )
            )
    if not examples:
        raise ValueError("training input has no seen rows with ViewItem = 1")
    arm_counts = Counter(example.arm_id for example in examples)
    missing_arms = [arm for arm in ARM_IDS if arm_counts[arm] == 0]
    if missing_arms:
        raise ValueError(
            "training input needs seen examples for each v1 arm; "
            f"missing {missing_arms}"
        )
    return examples


def train_policy(
    *,
    input_path: str | Path,
    feature_schema_path: str | Path,
    output_path: str | Path,
    model_version: str,
    w_click: float,
    w_div: float,
    seed: int,
    n_samples: int,
) -> int:
    """Fit v1 CTS using only logged snapshots and seen-item rewards."""
    transformer = SnapshotScalarTransformer.from_file(feature_schema_path)
    weights = RewardWeights(w_click=w_click, w_div=w_div)
    frame, reward_components_used = _with_configured_reward(
        read_local_frame(input_path), weights
    )
    rows = validate_decision_frame(frame)
    examples = _training_examples(rows, transformer)
    policy = ContextualThompsonSampling(
        ARM_IDS,
        transformer.feature_names,
        seed=seed,
        n_samples=n_samples,
    )
    policy.fit(examples)
    save_policy_artifact(
        policy,
        transformer,
        output_path,
        model_version=model_version,
        w_click=w_click,
        w_div=w_div,
        training_data_fingerprint=file_fingerprint(input_path),
        training_rows=len(examples),
        reward_components_used=reward_components_used,
    )
    return len(examples)


def _assert_seen(rows: list[DecisionRow], label: str) -> None:
    unseen = [row for row in rows if row.view_item != 1]
    if unseen:
        raise ValueError(
            f"{label} must contain only seen evaluation items (ViewItem = 1); "
            f"found {len(unseen)} unseen row(s)"
        )


def evaluate_policy(
    *,
    policy_path: str | Path,
    policy_training_data_path: str | Path,
    reward_model_data_path: str | Path,
    evaluation_data_path: str | Path,
    output_path: str | Path,
    reward_model_alpha: float = 1.0,
    w_click: float | None = None,
    w_div: float | None = None,
) -> dict[str, Any]:
    """Evaluate a fixed artifact against held-out data with independent DR fitting."""
    artifact = load_policy_artifact(policy_path)

    training_weights = RewardWeights(artifact.w_click, artifact.w_div)
    effective_weights = RewardWeights(
        artifact.w_click if w_click is None else w_click,
        artifact.w_div if w_div is None else w_div,
    )
    weights_changed = (
        effective_weights.w_click != training_weights.w_click
        or effective_weights.w_div != training_weights.w_div
    )

    policy_training_frame, _ = _with_configured_reward(
        read_local_frame(policy_training_data_path), training_weights
    )
    policy_training_rows = validate_decision_frame(policy_training_frame)
    if (
        file_fingerprint(policy_training_data_path)
        != artifact.training_data_fingerprint
    ):
        raise ValueError(
            "policy-training-data does not match the dataset fingerprint in the artifact"
        )
    reward_frame, reward_components_used = _with_configured_reward(
        read_local_frame(reward_model_data_path), effective_weights
    )
    evaluation_frame, evaluation_components_used = _with_configured_reward(
        read_local_frame(evaluation_data_path), effective_weights
    )
    if weights_changed and not (reward_components_used and evaluation_components_used):
        raise ValueError(
            "changing evaluation weights requires ConsultOffer and diversity_gain "
            "in both reward-model and evaluation data"
        )
    reward_rows = validate_decision_frame(reward_frame)
    evaluation_rows = validate_decision_frame(
        evaluation_frame, require_probabilities=True
    )
    _assert_seen(evaluation_rows, "evaluation data")
    require_evaluation_disjoint(
        evaluation_rows,
        ("target-policy training data", policy_training_rows),
        ("reward-model fitting data", reward_rows),
    )

    reward_examples = _training_examples(reward_rows, artifact.feature_transformer)
    reward_model = DisjointLinearRewardModel(
        ARM_IDS,
        artifact.feature_transformer.feature_names,
        alpha=reward_model_alpha,
    )
    reward_model.fit(reward_examples)

    events = []
    for row in evaluation_rows:
        if row.propensity is None or row.selection_probabilities is None:
            raise ValueError(
                "evaluation rows need scalar propensity and full selection_probabilities"
            )
        if row.reward is None:
            raise ValueError("evaluation rows need finite observed rewards")
        events.append(
            LoggedEvent(
                context_snapshot=artifact.feature_transformer.transform(
                    row.context_snapshot
                ),
                eligible_arms=row.eligible_arms,
                arm_id=row.arm_id,
                reward=row.reward,
                propensity=row.propensity,
                selection_probabilities=row.selection_probabilities,
                decision_type=row.decision_type,
                ViewItem=row.view_item,
            )
        )

    metrics = evaluate(artifact.policy, events, reward_model.predict)
    report = {
        "model_version": artifact.model_version,
        "n_events": metrics.n_events,
        "ips": metrics.ips,
        "dr": metrics.dr,
        "overlap_verified": metrics.overlap_verified,
        "w_click": artifact.w_click,
        "w_div": artifact.w_div,
        "evaluation_w_click": effective_weights.w_click,
        "evaluation_w_div": effective_weights.w_div,
        "policy_training_components_used": artifact.reward_components_used,
        "reward_model_components_used": reward_components_used,
        "evaluation_components_used": evaluation_components_used,
        "reward_model_alpha": reward_model_alpha,
        "policy_training_data_fingerprint": artifact.training_data_fingerprint,
        "reward_model_data_fingerprint": file_fingerprint(reward_model_data_path),
        "evaluation_data_fingerprint": file_fingerprint(evaluation_data_path),
    }
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(report, allow_nan=False, indent=2) + "\n", encoding="utf-8"
    )
    return report
