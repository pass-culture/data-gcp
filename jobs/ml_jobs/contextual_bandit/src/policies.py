"""Linear contextual bandits using logged snapshot features."""

import json
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from numpy.typing import NDArray

FloatArray = NDArray[np.float64]


@dataclass(frozen=True)
class TrainingExample:
    context_snapshot: Mapping[str, float]
    arm_id: str
    reward: float
    ViewItem: int


@dataclass(frozen=True)
class Selection:
    arm_id: str
    propensity: float


class BanditPolicy(ABC):
    @abstractmethod
    def select_arm(
        self, context_snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> Selection:
        """Select an eligible arm and return its actual selection probability."""

    @abstractmethod
    def predict_proba(
        self, context_snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> dict[str, float]:
        """Return probabilities for all eligible arms."""

    @abstractmethod
    def fit(self, examples: Sequence[TrainingExample]) -> None:
        """Incrementally train on viewed examples."""

    @abstractmethod
    def save(self, path: str | Path) -> None:
        """Save the policy."""

    @classmethod
    @abstractmethod
    def load(cls, path: str | Path) -> "BanditPolicy":
        """Load a policy."""


class LinearBandit(BanditPolicy):
    """Disjoint ridge-regression models, one per arm."""

    def __init__(
        self,
        arms: Sequence[str],
        feature_names: Sequence[str],
        *,
        exploration: float = 1.0,
        seed: int = 0,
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
            isinstance(exploration, (bool, np.bool_))
            or not isinstance(exploration, (int, float, np.integer, np.floating))
            or not np.isfinite(exploration)
            or exploration <= 0
        ):
            raise ValueError("exploration must be finite and positive")
        self.exploration = float(exploration)
        self.seed = seed
        self.rng = np.random.default_rng(seed)
        self.matrices = {arm: np.eye(len(self.feature_names)) for arm in self.arms}
        self.vectors = {arm: np.zeros(len(self.feature_names)) for arm in self.arms}

    def _context(self, snapshot: Mapping[str, float]) -> FloatArray:
        if not isinstance(snapshot, Mapping):
            raise ValueError("context_snapshot must be a mapping of numeric features")
        values = []
        for name in self.feature_names:
            if name not in snapshot:
                raise ValueError(
                    f"context_snapshot is missing required feature {name!r}"
                )
            value = snapshot[name]
            if (
                isinstance(value, (bool, np.bool_))
                or not isinstance(value, (int, float, np.integer, np.floating))
                or not np.isfinite(value)
            ):
                raise ValueError(
                    f"context_snapshot feature {name!r} must be a finite number"
                )
            values.append(float(value))
        return np.asarray(values, dtype=np.float64)

    def _eligible(self, eligible_arms: Sequence[str]) -> tuple[str, ...]:
        if isinstance(eligible_arms, (str, bytes)):
            raise ValueError("eligible_arms must be a non-empty sequence of arm IDs")
        try:
            eligible = tuple(eligible_arms)
        except TypeError as exc:
            raise ValueError(
                "eligible_arms must be a non-empty sequence of arm IDs"
            ) from exc
        if (
            not eligible
            or any(not isinstance(arm, str) or arm not in self.arms for arm in eligible)
            or len(set(eligible)) != len(eligible)
        ):
            raise ValueError("eligible_arms must be non-empty, unique, and known")
        return tuple(arm for arm in self.arms if arm in eligible)

    def fit(self, examples: Sequence[TrainingExample]) -> None:
        # Validate the entire batch before modifying model state.
        updates = []
        for example in examples:
            if (
                isinstance(example.ViewItem, (bool, np.bool_))
                or not isinstance(example.ViewItem, (int, np.integer))
                or example.ViewItem not in (0, 1)
            ):
                raise ValueError("ViewItem must be 0 or 1")
            if example.ViewItem != 1:
                continue
            if example.arm_id not in self.arms:
                raise ValueError("unknown training arm")
            context = self._context(example.context_snapshot)
            if (
                isinstance(example.reward, (bool, np.bool_))
                or not isinstance(example.reward, (int, float, np.integer, np.floating))
                or not np.isfinite(example.reward)
            ):
                raise ValueError("reward must be finite")
            updates.append((example.arm_id, context, float(example.reward)))
        for arm, context, reward in updates:
            self.matrices[arm] += np.outer(context, context)
            self.vectors[arm] += reward * context

    def _parameters(
        self, context: FloatArray, arms: Sequence[str]
    ) -> tuple[FloatArray, FloatArray]:
        means, deviations = [], []
        for arm in arms:
            inverse_context = np.linalg.solve(self.matrices[arm], context)
            means.append(float(self.vectors[arm] @ inverse_context))
            deviations.append(
                float(np.sqrt(max(0.0, context @ inverse_context))) * self.exploration
            )
        return np.asarray(means), np.asarray(deviations)

    def select_arm(
        self, context_snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> Selection:
        probabilities = self.predict_proba(context_snapshot, eligible_arms)
        arms = tuple(probabilities)
        index = int(self.rng.choice(len(arms), p=list(probabilities.values())))
        arm = arms[index]
        return Selection(arm, probabilities[arm])

    def save(self, path: str | Path) -> None:
        state = {
            "algorithm": type(self).__name__,
            "arms": self.arms,
            "feature_names": self.feature_names,
            "exploration": self.exploration,
            "seed": self.seed,
            "rng_state": self.rng.bit_generator.state,
            "matrices": {arm: matrix.tolist() for arm, matrix in self.matrices.items()},
            "vectors": {arm: vector.tolist() for arm, vector in self.vectors.items()},
            **self._extra_state(),
        }
        Path(path).write_text(json.dumps(state, allow_nan=False), encoding="utf-8")

    def _extra_state(self) -> dict[str, Any]:
        return {}

    @classmethod
    def load(cls, path: str | Path) -> "LinearBandit":
        state = json.loads(Path(path).read_text(encoding="utf-8"))
        if state["algorithm"] != cls.__name__:
            raise ValueError(f"saved policy is not {cls.__name__}")
        extra = (
            {"n_samples": state["n_samples"]}
            if cls is ContextualThompsonSampling
            else {}
        )
        policy = cls(
            state["arms"],
            state["feature_names"],
            exploration=state["exploration"],
            seed=state["seed"],
            **extra,
        )
        dimension = len(policy.feature_names)
        for arm in policy.arms:
            matrix = np.asarray(state["matrices"][arm], dtype=np.float64)
            vector = np.asarray(state["vectors"][arm], dtype=np.float64)
            if (
                matrix.shape != (dimension, dimension)
                or vector.shape != (dimension,)
                or not (np.isfinite(matrix).all() and np.isfinite(vector).all())
            ):
                raise ValueError("invalid saved model dimensions or values")
            if not np.allclose(matrix, matrix.T):
                raise ValueError("saved model matrix must be symmetric")
            np.linalg.cholesky(matrix)
            policy.matrices[arm] = matrix
            policy.vectors[arm] = vector
        policy.rng.bit_generator.state = state["rng_state"]
        return policy


class LinUCB(LinearBandit):
    def predict_proba(
        self, context_snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> dict[str, float]:
        arms = self._eligible(eligible_arms)
        means, deviations = self._parameters(self._context(context_snapshot), arms)
        scores = means + deviations
        winners = scores == scores.max()
        return dict(zip(arms, (winners / winners.sum()).tolist(), strict=True))


class ContextualThompsonSampling(LinearBandit):
    """Categorical policy using a fixed Monte Carlo approximation to posterior argmax probabilities."""

    def __init__(
        self,
        arms: Sequence[str],
        feature_names: Sequence[str],
        *,
        exploration: float = 1.0,
        seed: int = 0,
        n_samples: int = 4096,
    ) -> None:
        super().__init__(arms, feature_names, exploration=exploration, seed=seed)
        if (
            not isinstance(n_samples, int)
            or isinstance(n_samples, bool)
            or n_samples < 1
        ):
            raise ValueError("n_samples must be a positive integer")
        self.n_samples = n_samples
        sample_seed = np.random.SeedSequence(seed).spawn(1)[0]
        self._normal_samples = np.random.default_rng(sample_seed).standard_normal(
            (n_samples, len(self.arms))
        )

    def _extra_state(self) -> dict[str, Any]:
        return {"n_samples": self.n_samples}

    def predict_proba(
        self, context_snapshot: Mapping[str, float], eligible_arms: Sequence[str]
    ) -> dict[str, float]:
        arms = self._eligible(eligible_arms)
        means, deviations = self._parameters(self._context(context_snapshot), arms)
        indices = [self.arms.index(arm) for arm in arms]
        scores = means + self._normal_samples[:, indices] * deviations
        winners = scores == scores.max(axis=1, keepdims=True)
        probabilities = (winners / winners.sum(axis=1, keepdims=True)).mean(axis=0)
        probabilities /= probabilities.sum()
        return dict(zip(arms, probabilities.tolist(), strict=True))
