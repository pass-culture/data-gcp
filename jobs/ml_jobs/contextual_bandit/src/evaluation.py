"""Off-policy evaluation from logged actions and scalar logging propensities."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np

from src.policies import BanditPolicy


@dataclass(frozen=True)
class LoggedEvent:
    context_snapshot: Mapping[str, float]
    eligible_arms: Sequence[str]
    arm_id: str
    reward: float
    propensity: float


@dataclass(frozen=True)
class Evaluation:
    ips: float
    dr: float
    n_events: int


RewardModel = Callable[[Mapping[str, float], Sequence[str]], Mapping[str, float]]


def evaluate(
    policy: BanditPolicy, events: Sequence[LoggedEvent], reward_model: RewardModel
) -> Evaluation:
    """Estimate policy value; reward_model must be fitted independently of the evaluation events."""
    if not events:
        raise ValueError("at least one logged event is required")
    ips_terms, dr_terms = [], []
    for event in events:
        if not np.isfinite(event.reward):
            raise ValueError("logged reward must be finite")
        if not np.isfinite(event.propensity) or not 0 < event.propensity <= 1:
            raise ValueError("logged propensity must be in (0, 1]")
        if not event.eligible_arms or len(set(event.eligible_arms)) != len(
            event.eligible_arms
        ):
            raise ValueError("eligible arms must be non-empty and unique")
        if event.arm_id not in event.eligible_arms:
            raise ValueError("logged arm must be eligible")
        probabilities = policy.predict_proba(
            event.context_snapshot, event.eligible_arms
        )
        if set(probabilities) != set(event.eligible_arms):
            raise ValueError(
                "policy must return probabilities for exactly the eligible arms"
            )
        values = np.asarray(list(probabilities.values()), dtype=np.float64)
        if (
            not np.isfinite(values).all()
            or np.any(values < 0)
            or not np.isclose(values.sum(), 1.0)
        ):
            raise ValueError("policy probabilities must be non-negative and sum to one")
        predictions = reward_model(event.context_snapshot, event.eligible_arms)
        if set(predictions) != set(event.eligible_arms) or not all(
            np.isfinite(value) for value in predictions.values()
        ):
            raise ValueError(
                "reward model must provide a finite prediction for every eligible arm"
            )
        weight = probabilities[event.arm_id] / event.propensity
        expected_reward = sum(
            probabilities[arm] * predictions[arm] for arm in probabilities
        )
        ips_terms.append(weight * event.reward)
        dr_terms.append(
            expected_reward + weight * (event.reward - predictions[event.arm_id])
        )
    return Evaluation(float(np.mean(ips_terms)), float(np.mean(dr_terms)), len(events))
