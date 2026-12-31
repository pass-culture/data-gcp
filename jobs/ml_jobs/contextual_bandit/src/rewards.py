"""ADR-001 click-gated reward composition from upstream reward components."""

import math
from dataclasses import dataclass
from numbers import Integral, Real
from typing import Any

import numpy as np


def _binary(value: Any, label: str) -> int:
    if isinstance(value, (bool, np.bool_)):
        return int(value)
    if (
        not isinstance(value, (Integral, np.integer, Real, np.floating))
        or not math.isfinite(value)
        or int(value) != value
        or int(value) not in (0, 1)
    ):
        raise ValueError(f"{label} must be exactly 0 or 1")
    return int(value)


@dataclass(frozen=True)
class RewardWeights:
    """Global reward weights; no item history or diversity formula is computed here."""

    w_click: float = 1.0
    w_div: float = 1.0

    def __post_init__(self) -> None:
        for name, value in (("w_click", self.w_click), ("w_div", self.w_div)):
            if (
                isinstance(value, (bool, np.bool_))
                or not isinstance(value, (int, float, np.integer, np.floating))
                or not np.isfinite(value)
            ):
                raise ValueError(f"{name} must be a finite number")

    def calculate(
        self, view_item: Any, consult_offer: Any, diversity_gain: Any
    ) -> float | None:
        """Apply the exact ADR-001 click gate to upstream-validated components."""
        viewed = _binary(view_item, "ViewItem")
        clicked = _binary(consult_offer, "ConsultOffer")
        if viewed == 0:
            if clicked != 0:
                raise ValueError("ConsultOffer cannot be 1 when ViewItem is 0")
            return None
        if clicked == 0:
            return 0.0
        if (
            isinstance(diversity_gain, (bool, np.bool_))
            or not isinstance(diversity_gain, (int, float, np.integer, np.floating))
            or not np.isfinite(diversity_gain)
            or not 0 <= diversity_gain <= 1
        ):
            raise ValueError("clicked rows need an upstream diversity_gain in [0, 1]")
        return float(self.w_click + self.w_div * diversity_gain)
