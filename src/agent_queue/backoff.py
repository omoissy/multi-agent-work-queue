"""Exponential backoff with jitter. The RNG is injected so runs are reproducible."""

from __future__ import annotations

import random


class Backoff:
    def __init__(
        self,
        base: float = 0.02,
        factor: float = 2.0,
        cap: float = 0.25,
        rng: random.Random | None = None,
    ) -> None:
        self.base = base
        self.factor = factor
        self.cap = cap
        self._rng = rng or random.Random()

    def ceiling(self, attempt: int) -> float:
        return min(self.cap, self.base * self.factor**attempt)

    def delay(self, attempt: int) -> float:
        """Between half and all of the ceiling, so competing agents spread out."""
        return self.ceiling(attempt) * (0.5 + 0.5 * self._rng.random())
