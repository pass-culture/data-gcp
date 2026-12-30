import pandas as pd
import pytest
from src.constants import ARM_IDS
from src.decision_data import (
    require_evaluation_disjoint,
    validate_decision_frame,
)


def row(**overrides):
    value = {
        "reco_call_id": "call-1",
        "rank_position": 1,
        "context_snapshot": {"x": 1.0},
        "eligible_arms": list(ARM_IDS),
        "arm_id": ARM_IDS[0],
        "ViewItem": 1,
        "reward": 1.0,
        "decision_type": "bandit",
    }
    value.update(overrides)
    return value


def test_decision_rows_require_exact_v1_arm_ids_and_complete_logging():
    record = validate_decision_frame(pd.DataFrame([row()]))[0]
    assert record.eligible_arms == ARM_IDS
    with pytest.raises(ValueError, match="configured v1 arm"):
        validate_decision_frame(pd.DataFrame([row(arm_id="legacy_arm")]))


@pytest.mark.parametrize(
    ("input_row", "message"),
    [
        (row(decision_type="fallback"), "excluded upstream"),
        (row(context_snapshot=None), "valid JSON object"),
        (row(eligible_arms=["user_based", "user_based"]), "unique subset"),
        (row(ViewItem=0, reward=0), "NULL reward"),
        (row(reco_call_id=None), "reco_call_id"),
    ],
)
def test_fallback_and_incomplete_rows_are_not_silently_filtered(input_row, message):
    with pytest.raises(ValueError, match=message):
        validate_decision_frame(pd.DataFrame([input_row]))


def test_duplicate_decision_keys_are_rejected():
    with pytest.raises(ValueError, match="duplicate decision key"):
        validate_decision_frame(pd.DataFrame([row(), row()]))


def test_full_probability_map_is_required_for_evaluation_rows():
    with pytest.raises(ValueError, match="required decision columns"):
        validate_decision_frame(pd.DataFrame([row()]), require_probabilities=True)


def test_evaluation_ids_must_not_appear_in_fitting_data():
    record = validate_decision_frame(pd.DataFrame([row()]))
    with pytest.raises(ValueError, match="overlaps policy fit"):
        require_evaluation_disjoint(record, ("policy fit", record))
    with pytest.raises(ValueError, match="overlaps reward model fit"):
        require_evaluation_disjoint(record, ("reward model fit", record))
