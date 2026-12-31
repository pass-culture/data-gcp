import numpy as np
import pytest
from src.constants import ARM_IDS
from src.policies import ContextualThompsonSampling, LinUCB, TrainingExample


@pytest.fixture(params=[LinUCB, ContextualThompsonSampling])
def policy(request):
    return request.param(["a", "b", "c"], ["bias", "feature"], seed=42)


def test_mask_and_propensity_match_selection(policy):
    snapshot = {"bias": 1.0, "feature": 0.5}
    probabilities = policy.predict_proba(snapshot, ["c", "a"])
    assert set(probabilities) == {"a", "c"}
    assert sum(probabilities.values()) == pytest.approx(1)
    for _ in range(50):
        selection = policy.select_arm(snapshot, ["c", "a"])
        assert selection.arm_id in probabilities
        assert selection.propensity == probabilities[selection.arm_id]


@pytest.mark.parametrize("eligible", [[], ["a", "a"], ["unknown"]])
def test_invalid_masks_are_rejected(policy, eligible):
    with pytest.raises(ValueError, match="eligible_arms"):
        policy.predict_proba({"bias": 1, "feature": 0}, eligible)


def test_only_viewed_snapshot_is_used_and_fit_is_incremental(policy):
    snapshot = {"bias": 1.0, "feature": 0.5}
    baseline = policy.matrices["a"].copy()
    policy.fit(
        [
            TrainingExample(snapshot, "a", 1.0, 1),
            TrainingExample({"feature": 999}, "a", 100.0, 0),
        ]
    )
    expected = baseline + np.outer([1.0, 0.5], [1.0, 0.5])
    np.testing.assert_allclose(policy.matrices["a"], expected)
    np.testing.assert_allclose(policy.vectors["a"], [1.0, 0.5])
    policy.fit([TrainingExample(snapshot, "a", 1.0, 1)])
    np.testing.assert_allclose(policy.matrices["a"], 2 * expected - baseline)


@pytest.mark.parametrize(
    "bad",
    [
        TrainingExample({"bias": 1.0}, "a", 1.0, 1),
        TrainingExample({"bias": 1.0, "feature": float("nan")}, "a", 1.0, 1),
        TrainingExample({"bias": 1.0, "feature": 1.0}, "unknown", 1.0, 1),
        TrainingExample({"bias": 1.0, "feature": 1.0}, "a", float("nan"), 1),
        TrainingExample({"bias": 1.0, "feature": 1.0}, "a", 1.0, 2),
    ],
)
def test_invalid_training_batch_is_atomic(policy, bad):
    before = policy.matrices["a"].copy()
    good = TrainingExample({"bias": 1.0, "feature": 1.0}, "a", 1.0, 1)
    with pytest.raises(ValueError):
        policy.fit([good, bad])
    np.testing.assert_array_equal(policy.matrices["a"], before)


def test_save_load_preserves_predictions_and_rng(policy, tmp_path):
    snapshot = {"bias": 1.0, "feature": 0.5}
    policy.fit([TrainingExample(snapshot, "a", 1.0, 1)])
    policy.select_arm(snapshot, ["a", "b"])
    path = tmp_path / "policy.json"
    policy.save(path)
    loaded = type(policy).load(path)
    assert loaded.predict_proba(snapshot, ["a", "b"]) == policy.predict_proba(
        snapshot, ["a", "b"]
    )
    assert [loaded.select_arm(snapshot, ["a", "b"]) for _ in range(20)] == [
        policy.select_arm(snapshot, ["a", "b"]) for _ in range(20)
    ]


def test_load_rejects_another_algorithm(tmp_path):
    path = tmp_path / "policy.json"
    LinUCB(["a"], ["x"]).save(path)
    with pytest.raises(ValueError, match="saved policy"):
        ContextualThompsonSampling.load(path)


def test_thompson_selection_matches_reported_probabilities():
    policy = ContextualThompsonSampling(["a", "b"], ["x"], seed=19, n_samples=128)
    policy.fit([TrainingExample({"x": 1}, "a", 0.6, 1)])
    expected = policy.predict_proba({"x": 1}, ["a", "b"])["a"]
    selections = [policy.select_arm({"x": 1}, ["a", "b"]) for _ in range(3000)]
    assert 0 < expected < 1
    assert np.mean(
        [selection.arm_id == "a" for selection in selections]
    ) == pytest.approx(expected, abs=0.03)
    assert all(
        selection.propensity
        == policy.predict_proba({"x": 1}, ["a", "b"])[selection.arm_id]
        for selection in selections
    )


@pytest.mark.parametrize("policy_type", [LinUCB, ContextualThompsonSampling])
def test_synthetic_contextual_regret_decreases(policy_type):
    rng = np.random.default_rng(2026)
    policy = policy_type(["a", "b"], ["bias", "feature"], seed=17, exploration=0.5)
    regret = []
    for _ in range(1000):
        feature = float(rng.choice([-1, 1]))
        snapshot = {"bias": 1.0, "feature": feature}
        expected = {"a": 0.5 + 0.4 * feature, "b": 0.5 - 0.4 * feature}
        arm = policy.select_arm(snapshot, ["a", "b"]).arm_id
        regret.append(max(expected.values()) - expected[arm])
        reward = float(rng.random() < expected[arm])
        policy.fit([TrainingExample(snapshot, arm, reward, 1)])
    assert np.mean(regret[-200:]) < np.mean(regret[:200]) * 0.5


def test_v1_cts_three_arm_simulation_regret_decreases_over_time():
    rng = np.random.default_rng(2026)
    policy = ContextualThompsonSampling(
        ARM_IDS,
        ["bias", "feature"],
        seed=17,
        exploration=0.5,
        n_samples=2048,
    )
    regret = []
    for _ in range(1200):
        feature = float(rng.choice([-1, 1]))
        snapshot = {"bias": 1.0, "feature": feature}
        expected = {
            ARM_IDS[0]: 0.5 + 0.4 * feature,
            ARM_IDS[1]: 0.5 - 0.4 * feature,
            ARM_IDS[2]: 0.1,
        }
        selected_arm = policy.select_arm(snapshot, ARM_IDS).arm_id
        regret.append(max(expected.values()) - expected[selected_arm])
        observed_reward = float(rng.random() < expected[selected_arm])
        policy.fit(
            [TrainingExample(snapshot, selected_arm, observed_reward, ViewItem=1)]
        )

    assert np.mean(regret[-200:]) < np.mean(regret[:200]) * 0.5
