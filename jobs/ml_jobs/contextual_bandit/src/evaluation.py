"""Strict off-policy IPS and doubly robust evaluation for logged decisions."""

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
    selection_probabilities: Mapping[str, float] | None = None
    decision_type: str = "bandit"
    ViewItem: int = 1


@dataclass(frozen=True)
class Evaluation:
    ips: float
    dr: float
    n_events: int
    overlap_verified: bool


RewardModel = Callable[[Mapping[str, float], Sequence[str]], Mapping[str, float]]


def _validate_probability_map(
    probabilities: Mapping[str, float], eligible_arms: Sequence[str]
) -> dict[str, float]:
    if not isinstance(probabilities, Mapping):
        raise ValueError("selection_probabilities must be a mapping")
    if set(probabilities) != set(eligible_arms):
        raise ValueError("selection_probabilities must cover exactly eligible_arms")
    values: dict[str, float] = {}
    for arm, probability in probabilities.items():
        if (
            isinstance(probability, (bool, np.bool_))
            or not isinstance(probability, (int, float, np.integer, np.floating))
            or not np.isfinite(probability)
            or probability < 0
            or probability > 1
        ):
            raise ValueError("logging probabilities must be finite values in [0, 1]")
        values[arm] = float(probability)
    if not np.isclose(sum(values.values()), 1.0):
        raise ValueError("logging probabilities must sum to one")
    return values


def evaluate(
    policy: BanditPolicy,
    events: Sequence[LoggedEvent],
    reward_model: RewardModel,
    *,
    require_overlap: bool = True,
) -> Evaluation:
    """Estimate a fixed policy value from held-out, fully validated logged events.

    The scalar chosen-action propensity is used in the IPS/DR ratio. A full
    ``selection_probabilities`` map is required by default to establish support
    for every action with positive target-policy probability. Set
    ``require_overlap=False`` only for a clearly unverified diagnostic estimate.
    """
    if not events:
        raise ValueError("at least one logged event is required")
    ips_terms, dr_terms = [], []
    overlap_verified = True
    for event in events:
        if not isinstance(event.decision_type, str) or not event.decision_type:
            raise ValueError("decision_type must identify a non-fallback decision")
        if event.decision_type.strip().casefold() == "fallback":
            raise ValueError("fallback rows must be excluded upstream")
        if (
            isinstance(event.ViewItem, (bool, np.bool_))
            or not isinstance(event.ViewItem, (int, np.integer))
            or event.ViewItem != 1
        ):
            raise ValueError("evaluation events must be seen items with ViewItem = 1")
        if (
            isinstance(event.reward, (bool, np.bool_))
            or not isinstance(event.reward, (int, float, np.integer, np.floating))
            or not np.isfinite(event.reward)
        ):
            raise ValueError("logged reward must be finite")
        if (
            isinstance(event.propensity, (bool, np.bool_))
            or not isinstance(event.propensity, (int, float, np.integer, np.floating))
            or not np.isfinite(event.propensity)
            or not 0 < event.propensity <= 1
        ):
            raise ValueError("logged scalar propensity must be in (0, 1]")
        if isinstance(event.eligible_arms, (str, bytes)):
            raise ValueError("eligible_arms must be a non-empty sequence")
        try:
            eligible_arms = tuple(event.eligible_arms)
        except TypeError as exc:
            raise ValueError("eligible_arms must be a non-empty sequence") from exc
        if (
            not eligible_arms
            or any(not isinstance(arm, str) or not arm for arm in eligible_arms)
            or len(set(eligible_arms)) != len(eligible_arms)
        ):
            raise ValueError("eligible_arms must be non-empty and unique")
        if event.arm_id not in eligible_arms:
            raise ValueError("logged arm must be eligible")

        logging_probabilities = event.selection_probabilities
        if logging_probabilities is None:
            if require_overlap:
                raise ValueError(
                    "full selection_probabilities are required to verify overlap"
                )
            overlap_verified = False
        else:
            logging_probabilities = _validate_probability_map(
                logging_probabilities, eligible_arms
            )
            if not np.isclose(logging_probabilities[event.arm_id], event.propensity):
                raise ValueError(
                    "scalar propensity must match the logged arm's probability map value"
                )

        probabilities = policy.predict_proba(event.context_snapshot, eligible_arms)
        try:
            target_probabilities = _validate_probability_map(
                probabilities, eligible_arms
            )
        except ValueError as exc:
            raise ValueError(
                "target policy must return valid probabilities for exactly eligible_arms"
            ) from exc
        if logging_probabilities is not None:
            unsupported_arms = [
                arm
                for arm, target_probability in target_probabilities.items()
                if target_probability > 0 and logging_probabilities[arm] <= 0
            ]
            if unsupported_arms:
                raise ValueError(
                    "logging policy has zero propensity for target-supported arm(s): "
                    f"{sorted(unsupported_arms)}"
                )

        predictions = reward_model(event.context_snapshot, eligible_arms)
        if not isinstance(predictions, Mapping) or set(predictions) != set(
            eligible_arms
        ):
            raise ValueError(
                "reward model must provide a prediction for every eligible arm"
            )
        for value in predictions.values():
            if (
                isinstance(value, (bool, np.bool_))
                or not isinstance(value, (int, float, np.integer, np.floating))
                or not np.isfinite(value)
            ):
                raise ValueError("reward model predictions must be finite numbers")

        weight = target_probabilities[event.arm_id] / event.propensity
        expected_reward = sum(
            target_probabilities[arm] * predictions[arm] for arm in target_probabilities
        )
        ips_terms.append(weight * event.reward)
        dr_terms.append(
            expected_reward + weight * (event.reward - predictions[event.arm_id])
        )
    return Evaluation(
        float(np.mean(ips_terms)),
        float(np.mean(dr_terms)),
        len(events),
        overlap_verified,
    )
