import pytest
from src.rewards import RewardWeights


def test_reward_composition_uses_configured_adr_001_weights():
    assert RewardWeights(w_click=1, w_div=1).calculate(1, 1, 0.25) == pytest.approx(
        1.25
    )
    assert RewardWeights(w_click=2, w_div=0.5).calculate(1, 1, 0.25) == pytest.approx(
        2.125
    )
    assert RewardWeights().calculate(1, 0, None) == 0
    assert RewardWeights().calculate(0, 0, None) is None


@pytest.mark.parametrize(
    ("view_item", "consult_offer", "diversity_gain"),
    [
        (0, 1, 0.5),
        (1, 1, None),
        (1, 1, 1.1),
        (1, 2, 0.5),
    ],
)
def test_reward_components_are_validated(view_item, consult_offer, diversity_gain):
    with pytest.raises(ValueError):
        RewardWeights().calculate(view_item, consult_offer, diversity_gain)
