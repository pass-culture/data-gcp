import pytest
from src.evaluation import LoggedEvent, evaluate
from src.policies import LinUCB, TrainingExample


def reward_model(snapshot, eligible_arms):
    return {arm: {"a": 0.7, "b": 0.2}[arm] for arm in eligible_arms}


def test_ips_and_dr_use_logged_propensities_and_mask():
    policy = LinUCB(["a", "b"], ["x"])
    policy.fit([TrainingExample({"x": 1}, "a", 1, 1)])
    events = [
        LoggedEvent({"x": 1}, ["a", "b"], "a", 1, 0.5),
        LoggedEvent({"x": 1}, ["a", "b"], "b", 1, 0.5),
        LoggedEvent({"x": 1}, ["b"], "b", 0, 1),
    ]
    result = evaluate(policy, events, reward_model)
    assert result.n_events == 3
    assert result.ips == pytest.approx(2 / 3)
    assert result.dr == pytest.approx((0.7 + 2 * 0.3 + 0.7 + 0.2 - 0.2) / 3)


def test_stochastic_policy_uses_target_action_probability():
    policy = LinUCB(["a", "b"], ["x"])
    event = LoggedEvent({"x": 1}, ["a", "b"], "a", 1, 0.25)
    result = evaluate(policy, [event], reward_model)
    assert result.ips == pytest.approx(2)
    assert result.dr == pytest.approx(0.45 + 2 * 0.3)


@pytest.mark.parametrize(
    "events",
    [
        [],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 0)],
        [LoggedEvent({"x": 1}, ["a"], "a", 1, 1.1)],
        [LoggedEvent({"x": 1}, ["a"], "b", 1, 0.5)],
        [LoggedEvent({"x": 1}, ["a", "a"], "a", 1, 0.5)],
        [LoggedEvent({"x": 1}, ["a"], "a", float("nan"), 0.5)],
    ],
)
def test_invalid_logged_events_rejected(events):
    with pytest.raises(ValueError):
        evaluate(LinUCB(["a", "b"], ["x"]), events, reward_model)


def test_reward_model_must_cover_all_eligible_arms():
    event = LoggedEvent({"x": 1}, ["a", "b"], "a", 1, 0.5)
    with pytest.raises(ValueError, match="reward model"):
        evaluate(LinUCB(["a", "b"], ["x"]), [event], lambda snapshot, arms: {"a": 0.1})
