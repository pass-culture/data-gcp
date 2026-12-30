"""Independently fitted disjoint linear reward model for DR evaluation."""

from collections.abc import Mapping, Sequence

import numpy as np
from numpy.typing import NDArray

from src.policies import TrainingExample

FloatArray = NDArray[np.float64]


class DisjointLinearRewardModel:
    """Ridge reward regressions trained separately from evaluation decisions."""

    def __init__(
        self,
        arms: Sequence[str],
        feature_names: Sequence[str],
        *,
        alpha: float = 1.0,
    ) -> None:
        self.arms = tuple(arms)
        self.feature_names = tuple(feature_names)
        if (
            not self.arms
            or any(not isinstance(arm, str) or not arm for arm in self.arms)
            or len(set(self.arms)) != len(self.arms)
        ):
            raise ValueError("arms must be unique non-empty strings")
        if (
            not self.feature_names
            or any(not isinstance(name, str) or not name for name in self.feature_names)
            or len(set(self.feature_names)) != len(self.feature_names)
        ):
            raise ValueError("feature_names must be unique non-empty strings")
        if (
            isinstance(alpha, (bool, np.bool_))
            or not isinstance(alpha, (int, float, np.integer, np.floating))
            or not np.isfinite(alpha)
            or alpha <= 0
        ):
            raise ValueError("alpha must be finite and positive")
        self.alpha = float(alpha)
        self.coefficients: dict[str, FloatArray] = {}

    def _context(self, snapshot: Mapping[str, float]) -> FloatArray:
        if not isinstance(snapshot, Mapping):
            raise ValueError("transformed context must be a feature mapping")
        values = []
        for name in self.feature_names:
            value = snapshot.get(name)
            if (
                isinstance(value, (bool, np.bool_))
                or not isinstance(value, (int, float, np.integer, np.floating))
                or not np.isfinite(value)
            ):
                raise ValueError(f"transformed context feature {name!r} must be finite")
            values.append(float(value))
        return np.asarray(values, dtype=np.float64)

    def fit(self, examples: Sequence[TrainingExample]) -> None:
        sufficient_statistics = {
            arm: (
                np.eye(len(self.feature_names), dtype=np.float64) * self.alpha,
                np.zeros(len(self.feature_names), dtype=np.float64),
                0,
            )
            for arm in self.arms
        }
        for example in examples:
            if (
                isinstance(example.ViewItem, (bool, np.bool_))
                or not isinstance(example.ViewItem, (int, np.integer))
                or example.ViewItem != 1
            ):
                raise ValueError(
                    "reward-model training examples must have ViewItem = 1"
                )
            if example.arm_id not in sufficient_statistics:
                raise ValueError(f"unknown reward-model arm {example.arm_id!r}")
            context = self._context(example.context_snapshot)
            if (
                isinstance(example.reward, (bool, np.bool_))
                or not isinstance(example.reward, (int, float, np.integer, np.floating))
                or not np.isfinite(example.reward)
            ):
                raise ValueError("reward-model training reward must be finite")
            matrix, vector, count = sufficient_statistics[example.arm_id]
            sufficient_statistics[example.arm_id] = (
                matrix + np.outer(context, context),
                vector + float(example.reward) * context,
                count + 1,
            )

        missing_arms = [
            arm for arm, (_, _, count) in sufficient_statistics.items() if count == 0
        ]
        if missing_arms:
            raise ValueError(
                "reward-model fit data must contain seen examples for every arm; "
                f"missing {missing_arms}"
            )
        self.coefficients = {
            arm: np.linalg.solve(matrix, vector)
            for arm, (matrix, vector, _) in sufficient_statistics.items()
        }

    def predict(
        self, snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> dict[str, float]:
        if not self.coefficients:
            raise ValueError("reward model must be fitted before prediction")
        if isinstance(eligible_arms, (str, bytes)):
            raise ValueError("eligible_arms must be a non-empty sequence")
        try:
            eligible = tuple(eligible_arms)
        except TypeError as exc:
            raise ValueError("eligible_arms must be a non-empty sequence") from exc
        if (
            not eligible
            or any(not isinstance(arm, str) or arm not in self.arms for arm in eligible)
            or len(set(eligible)) != len(eligible)
        ):
            raise ValueError("eligible_arms must be non-empty, unique, and known")
        context = self._context(snapshot)
        return {arm: float(self.coefficients[arm] @ context) for arm in eligible}
