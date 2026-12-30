import json

import pandas as pd
import pytest
from src.artifacts import load_policy_artifact
from src.constants import ARM_IDS
from src.workflows import evaluate_policy, train_policy


def decision(call_id, arm, x, reward):
    return {
        "reco_call_id": call_id,
        "rank_position": 1,
        "context_snapshot": {"x": float(x)},
        "eligible_arms": list(ARM_IDS),
        "arm_id": arm,
        "ViewItem": 1,
        "reward": float(reward),
        "decision_type": "bandit",
        "propensity": 1 / len(ARM_IDS),
        "selection_probabilities": {arm_id: 1 / len(ARM_IDS) for arm_id in ARM_IDS},
    }


def write_parquet(path, rows):
    pd.DataFrame(rows).to_parquet(path, index=False)
    return path


def test_local_parquet_train_evaluate_uses_independent_fits(tmp_path):
    schema_path = tmp_path / "feature-schema.json"
    schema_path.write_text(
        json.dumps(
            {
                "version": "snapshot_scalar_v1",
                "features": [
                    {"kind": "constant", "name": "bias", "value": 1.0},
                    {"kind": "numeric", "name": "x", "path": "x"},
                ],
            }
        ),
        encoding="utf-8",
    )
    unseen = decision("policy-unseen", ARM_IDS[0], 99, 0)
    unseen["ViewItem"] = 0
    unseen["reward"] = None
    training_path = write_parquet(
        tmp_path / "policy-training.parquet",
        [
            *[
                decision(f"policy-{index}", arm, index, 0.3 + index / 10)
                for index, arm in enumerate(ARM_IDS)
            ],
            unseen,
        ],
    )
    reward_path = write_parquet(
        tmp_path / "reward-training.parquet",
        [
            decision(f"reward-{index}", arm, index, 0.2 + index / 20)
            for index, arm in enumerate(ARM_IDS * 2)
        ],
    )
    evaluation_path = write_parquet(
        tmp_path / "held-out.parquet",
        [
            decision(f"held-out-{index}", arm, index + 10, 0.1)
            for index, arm in enumerate(ARM_IDS)
        ],
    )
    policy_path = tmp_path / "policy.json"
    assert (
        train_policy(
            input_path=training_path,
            feature_schema_path=schema_path,
            output_path=policy_path,
            model_version="test-policy",
            w_click=1,
            w_div=1,
            seed=5,
            n_samples=256,
        )
        == 3
    )

    report_path = tmp_path / "evaluation.json"
    report = evaluate_policy(
        policy_path=policy_path,
        policy_training_data_path=training_path,
        reward_model_data_path=reward_path,
        evaluation_data_path=evaluation_path,
        output_path=report_path,
    )
    assert report["n_events"] == 3
    assert report["overlap_verified"]
    assert report["model_version"] == "test-policy"
    assert json.loads(report_path.read_text(encoding="utf-8")) == report


def test_evaluation_data_cannot_overlap_policy_fit_rows(tmp_path):
    schema_path = tmp_path / "schema.json"
    schema_path.write_text(
        json.dumps(
            {
                "version": "snapshot_scalar_v1",
                "features": [{"kind": "constant", "name": "bias", "value": 1.0}],
            }
        ),
        encoding="utf-8",
    )
    policy_rows = [
        decision(f"same-{index}", arm, 0, 0.5) for index, arm in enumerate(ARM_IDS)
    ]
    policy_path_data = write_parquet(tmp_path / "policy-training.parquet", policy_rows)
    policy_path = tmp_path / "policy.json"
    train_policy(
        input_path=policy_path_data,
        feature_schema_path=schema_path,
        output_path=policy_path,
        model_version="test-policy",
        w_click=1,
        w_div=1,
        seed=3,
        n_samples=64,
    )
    reward_path = write_parquet(
        tmp_path / "reward-training.parquet",
        [
            decision(f"reward-{index}", arm, 0, 0.5)
            for index, arm in enumerate(ARM_IDS * 2)
        ],
    )
    evaluation_path = write_parquet(
        tmp_path / "held-out.parquet",
        [decision("same-0", ARM_IDS[0], 0, 0.5)],
    )
    with pytest.raises(ValueError, match="overlaps target-policy training"):
        evaluate_policy(
            policy_path=policy_path,
            policy_training_data_path=policy_path_data,
            reward_model_data_path=reward_path,
            evaluation_data_path=evaluation_path,
            output_path=tmp_path / "metrics.json",
        )


def test_scalar_only_evaluation_data_fails_clear_overlap_validation(tmp_path):
    schema_path = tmp_path / "schema.json"
    schema_path.write_text(
        json.dumps(
            {
                "version": "snapshot_scalar_v1",
                "features": [{"kind": "constant", "name": "bias", "value": 1.0}],
            }
        ),
        encoding="utf-8",
    )
    policy_rows = [
        decision(f"policy-{index}", arm, 0, 0.5) for index, arm in enumerate(ARM_IDS)
    ]
    policy_data = write_parquet(tmp_path / "policy-training.parquet", policy_rows)
    policy_path = tmp_path / "policy.json"
    train_policy(
        input_path=policy_data,
        feature_schema_path=schema_path,
        output_path=policy_path,
        model_version="test-policy",
        w_click=1,
        w_div=1,
        seed=3,
        n_samples=64,
    )
    reward_path = write_parquet(
        tmp_path / "reward-training.parquet",
        [
            decision(f"reward-{index}", arm, 0, 0.5)
            for index, arm in enumerate(ARM_IDS * 2)
        ],
    )
    scalar_only = decision("evaluation-0", ARM_IDS[0], 0, 0.5)
    del scalar_only["selection_probabilities"]
    eval_path = write_parquet(tmp_path / "evaluation.parquet", [scalar_only])
    with pytest.raises(ValueError, match="selection_probabilities"):
        evaluate_policy(
            policy_path=policy_path,
            policy_training_data_path=policy_data,
            reward_model_data_path=reward_path,
            evaluation_data_path=eval_path,
            output_path=tmp_path / "metrics.json",
        )


def test_reward_components_can_be_reweighted_without_changing_arm_definitions(
    tmp_path,
):
    schema_path = tmp_path / "schema.json"
    schema_path.write_text(
        json.dumps(
            {
                "version": "snapshot_scalar_v1",
                "features": [{"kind": "constant", "name": "bias", "value": 1.0}],
            }
        ),
        encoding="utf-8",
    )

    def component_row(call_id, arm, click, gain):
        record = decision(call_id, arm, 0, 0)
        record.pop("reward")
        record["ConsultOffer"] = click
        record["diversity_gain"] = gain
        return record

    policy_data = write_parquet(
        tmp_path / "policy-components.parquet",
        [component_row(f"policy-{i}", arm, 1, 0.2) for i, arm in enumerate(ARM_IDS)],
    )
    policy_path = tmp_path / "policy.json"
    train_policy(
        input_path=policy_data,
        feature_schema_path=schema_path,
        output_path=policy_path,
        model_version="weighted-policy",
        w_click=1,
        w_div=1,
        seed=3,
        n_samples=64,
    )
    artifact = load_policy_artifact(policy_path)
    assert artifact.reward_components_used

    reward_data = write_parquet(
        tmp_path / "reward-components.parquet",
        [
            component_row(f"reward-{i}", arm, 1, 0.3)
            for i, arm in enumerate(ARM_IDS * 2)
        ],
    )
    evaluation_data = write_parquet(
        tmp_path / "evaluation-components.parquet",
        [
            component_row(f"evaluation-{i}", arm, 1, 0.4)
            for i, arm in enumerate(ARM_IDS)
        ],
    )
    report = evaluate_policy(
        policy_path=policy_path,
        policy_training_data_path=policy_data,
        reward_model_data_path=reward_data,
        evaluation_data_path=evaluation_data,
        output_path=tmp_path / "metrics.json",
        w_click=2,
        w_div=0.5,
    )
    assert report["evaluation_w_click"] == 2
    assert report["evaluation_w_div"] == 0.5
    assert report["reward_model_components_used"]
    assert report["evaluation_components_used"]


def test_precomputed_rewards_cannot_be_reweighted_without_components(tmp_path):
    schema_path = tmp_path / "schema.json"
    schema_path.write_text(
        json.dumps(
            {
                "version": "snapshot_scalar_v1",
                "features": [{"kind": "constant", "name": "bias", "value": 1.0}],
            }
        ),
        encoding="utf-8",
    )
    policy_data = write_parquet(
        tmp_path / "policy-training.parquet",
        [decision(f"policy-{i}", arm, 0, 0.5) for i, arm in enumerate(ARM_IDS)],
    )
    policy_path = tmp_path / "policy.json"
    train_policy(
        input_path=policy_data,
        feature_schema_path=schema_path,
        output_path=policy_path,
        model_version="fixed-policy",
        w_click=1,
        w_div=1,
        seed=3,
        n_samples=64,
    )
    reward_data = write_parquet(
        tmp_path / "reward-training.parquet",
        [decision(f"reward-{i}", arm, 0, 0.5) for i, arm in enumerate(ARM_IDS * 2)],
    )
    evaluation_data = write_parquet(
        tmp_path / "evaluation.parquet",
        [decision("evaluation-0", ARM_IDS[0], 0, 0.5)],
    )
    with pytest.raises(ValueError, match="requires ConsultOffer and diversity_gain"):
        evaluate_policy(
            policy_path=policy_path,
            policy_training_data_path=policy_data,
            reward_model_data_path=reward_data,
            evaluation_data_path=evaluation_data,
            output_path=tmp_path / "metrics.json",
            w_div=0.5,
        )
