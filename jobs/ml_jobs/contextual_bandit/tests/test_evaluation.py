import pytest
from src.evaluation import LoggedEvent, evaluate
from src.policies import LinUCB, TrainingExample


def reward_model(snapshot, eligible_arms):
    return {arm: {"a": 0.7, "b": 0.2}[arm] for arm in eligible_arms}


def test_ips_and_dr_use_logged_propensities_and_mask():
    policy = LinUCB(["a", "b"], ["x"])
    policy.fit([TrainingExample({"x": 1}, "a", 1, 1)])
    events = [
        LoggedEvent(
            {"x": 1},
            ["a", "b"],
            "a",
            1,
            0.5,
            {"a": 0.5, "b": 0.5},
        ),
        LoggedEvent(
            {"x": 1},
            ["a", "b"],
            "b",
            1,
            0.5,
            {"a": 0.5, "b": 0.5},
        ),
        LoggedEvent({"x": 1}, ["b"], "b", 0, 1, {"b": 1}),
    ]
    result = evaluate(policy, events, reward_model)
    assert result.n_events == 3
    assert result.overlap_verified
    assert result.ips == pytest.approx(2 / 3)
    assert result.dr == pytest.approx((0.7 + 2 * 0.3 + 0.7 + 0.2 - 0.2) / 3)


def test_stochastic_policy_uses_target_action_probability():
    policy = LinUCB(["a", "b"], ["x"])
    event = LoggedEvent(
        {"x": 1},
        ["a", "b"],
        "a",
        1,
        0.25,
        {"a": 0.25, "b": 0.75},
    )
    result = evaluate(policy, [event], reward_model)
    assert result.ips == pytest.approx(2)
    assert result.dr == pytest.approx(0.45 + 2 * 0.3)


@pytest.mark.parametrize(
    "events",
    [
        [],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 0, {"a": 1})],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 1.1, {"a": 1})],
        [LoggedEvent({"x": 1}, ["a"], "b", 1, 0.5, {"a": 0.5, "b": 0.5})],
        [LoggedEvent({"x": 1}, ["a", "a"], "a", 1, 0.5, {"a": 1})],
        [LoggedEvent({"x": 1}, ["a"], "a", float("nan"), 0.5, {"a": 1})],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 1, {"a": 0.5})],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 1, {"a": 1}, "fallback")],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 1, {"a": 1}, ViewItem=0)],
    ],
)
def test_invalid_logged_events_rejected(events):
    with pytest.raises(ValueError):
        evaluate(LinUCB(["a", "b"], ["x"]), events, reward_model)


def test_full_probability_map_is_required_to_verify_overlap():
    event = LoggedEvent({"x": 1}, ["a", "b"], "a", 1, 0.5)
    with pytest.raises(ValueError, match="full selection_probabilities"):
        evaluate(LinUCB(["a", "b"], ["x"]), [event], reward_model)


def test_zero_logging_probability_for_target_supported_arm_is_rejected():
    event = LoggedEvent(
        {"x": 1},
        ["a", "b"],
        "a",
        1,
        1,
        {"a": 1, "b": 0},
    )
    with pytest.raises(ValueError, match="zero propensity"):
        evaluate(LinUCB(["a", "b"], ["x"]), [event], reward_model)


def test_scalar_propensity_must_match_full_probability_map():
    event = LoggedEvent(
        {"x": 1},
        ["a", "b"],
        "a",
        1,
        0.25,
        {"a": 0.5, "b": 0.5},
    )
    with pytest.raises(ValueError, match="must match"):
        evaluate(LinUCB(["a", "b"], ["x"]), [event], reward_model)


def test_logging_map_must_cover_exactly_eligible_arms_and_sum_to_one():
    policy = LinUCB(["a", "b"], ["x"])
    incomplete = LoggedEvent(
        {"x": 1},
        ["a", "b"],
        "a",
        1,
        0.5,
        {"a": 0.5},
    )
    with pytest.raises(ValueError, match="exactly eligible_arms"):
        evaluate(policy, [incomplete], reward_model)

    unsummed = LoggedEvent(
        {"x": 1},
        ["a", "b"],
        "a",
        1,
        0.5,
        {"a": 0.5, "b": 0.25},
    )
    with pytest.raises(ValueError, match="sum to one"):
        evaluate(policy, [unsummed], reward_model)


def test_reward_model_must_cover_all_eligible_arms():
    event = LoggedEvent({"x": 1}, ["a", "b"], "a", 1, 0.5, {"a": 0.5, "b": 0.5})
    with pytest.raises(ValueError, match="reward model"):
        evaluate(LinUCB(["a", "b"], ["x"]), [event], lambda snapshot, arms: {"a": 0.1})


def test_reward_model_predictions_must_be_finite():
    event = LoggedEvent({"x": 1}, ["a"], "a", 1, 1, {"a": 1})
    with pytest.raises(ValueError, match="finite"):
        evaluate(
            LinUCB(["a", "b"], ["x"]),
            [event],
            lambda snapshot, arms: {"a": float("nan")},
        )
