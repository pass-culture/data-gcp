import hashlib

import pytest
from src.artifacts import load_policy_artifact, save_policy_artifact
from src.constants import ARM_IDS
from src.features import SNAPSHOT_TRANSFORM_VERSION, SnapshotScalarTransformer
from src.policies import ContextualThompsonSampling, TrainingExample
from src.serving import predict_request


@pytest.fixture
def transformer():
    return SnapshotScalarTransformer(
        {
            "version": SNAPSHOT_TRANSFORM_VERSION,
            "features": [
                {"kind": "constant", "name": "bias", "value": 1.0},
                {"kind": "numeric", "name": "hour", "path": "hour"},
            ],
        }
    )


def test_artifact_round_trip_is_ready_for_json_prediction(transformer, tmp_path):
    policy = ContextualThompsonSampling(ARM_IDS, transformer.feature_names, seed=42)
    policy.fit(
        [
            TrainingExample(
                {"bias": 1.0, "hour": float(index)},
                arm,
                0.5,
                1,
            )
            for index, arm in enumerate(ARM_IDS)
        ]
    )
    artifact_path = tmp_path / "vertex-policy.json"
    save_policy_artifact(
        policy,
        transformer,
        artifact_path,
        model_version="test-cts",
        w_click=1,
        w_div=1,
        training_data_fingerprint=hashlib.sha256(b"local-training").hexdigest(),
        training_rows=3,
    )
    artifact = load_policy_artifact(artifact_path)
    response = predict_request(
        artifact,
        {
            "instances": [
                {
                    "context_snapshot": {"hour": 12},
                    "eligible_arms": [ARM_IDS[0], ARM_IDS[2]],
                }
            ]
        },
    )
    assert set(response) == {"predictions"}
    result = response["predictions"][0]
    assert result["arm_id"] in {ARM_IDS[0], ARM_IDS[2]}
    assert result["propensity"] == result["selection_probabilities"][result["arm_id"]]
    assert set(result["selection_probabilities"]) == {ARM_IDS[0], ARM_IDS[2]}
    assert sum(result["selection_probabilities"].values()) == pytest.approx(1.0)
    assert result["model_version"] == "test-cts"
    assert artifact.w_click == artifact.w_div == 1


def test_export_requires_exact_v1_arm_ids(transformer, tmp_path):
    policy = ContextualThompsonSampling(["user_based"], transformer.feature_names)
    with pytest.raises(ValueError, match="exactly"):
        save_policy_artifact(
            policy,
            transformer,
            tmp_path / "invalid.json",
            model_version="bad",
            w_click=1,
            w_div=1,
            training_data_fingerprint=hashlib.sha256(b"training").hexdigest(),
            training_rows=1,
        )
