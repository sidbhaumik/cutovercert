"""Does the consumer's model make different decisions on the new table?

The model is scored on four versions of the same customers:
  old     the legacy table
  fixed   the legacy table with its known bugs corrected
  target  that, with the approved changes applied
  new     the new table
Each step has one cause: corrections, then approved changes, then defects.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from .compare import Comparison, SegmentResult
from .contract import Contract

# Takes a frame with the contracted column names; returns one True/False decision per row, in order.
# frame.attrs["snapshot"] holds the snapshot date, for models that need to know which day it is.
Decide = Callable[[pd.DataFrame], np.ndarray]


SIDES = ("old", "fixed", "target", "new")


@dataclass
class Shift:
    changed: int
    gained: int  # not selected before, selected now
    lost: int
    rate: float


@dataclass
class Impact:
    rows: int
    selected_old: int
    selected_new: int
    total: Shift
    corrected: Shift
    approved: Shift
    unexplained: Shift
    segments: list[SegmentResult]  # decisions changed by defects, per segment

    @property
    def worst_segment(self) -> SegmentResult | None:
        return max(self.segments, key=lambda s: s.rate, default=None)


def _shift(before: np.ndarray, after: np.ndarray) -> Shift:
    changed = int((before != after).sum())
    return Shift(
        changed=changed,
        gained=int((~before & after).sum()),
        lost=int((before & ~after).sum()),
        rate=changed / len(before) if len(before) else 0.0,
    )


def measure_impact(contract: Contract, comparison: Comparison, decide: Decide) -> Impact:
    names = [c.name for c in contract.columns]
    pdf = comparison.joined.select(
        *[f"{side}__{n}" for side in SIDES for n in names],
        *[
            F.col(source).cast("string").alias(f"segment__{s}")
            for s, source in comparison.segments.items()
        ],
    ).toPandas()

    def decisions(side: str) -> np.ndarray:
        frame = pdf[[f"{side}__{n}" for n in names]].set_axis(names, axis=1)
        frame.attrs["snapshot"] = comparison.old_snapshots[0]
        out = np.asarray(decide(frame)).astype(bool)
        if out.shape != (len(frame),):
            raise ValueError("The model must return one decision per row")
        return out

    old, fixed, target, new = (decisions(s) for s in SIDES)
    segments = []
    for segment in comparison.segments:
        groups = pd.Series(target != new).groupby(
            pdf[f"segment__{segment}"].astype("string").fillna("(null)").to_numpy()
        )
        segments += [
            SegmentResult(segment, str(value), len(g), int(g.sum())) for value, g in groups
        ]
    return Impact(
        rows=len(pdf),
        selected_old=int(old.sum()),
        selected_new=int(new.sum()),
        total=_shift(old, new),
        corrected=_shift(old, fixed),
        approved=_shift(fixed, target),
        unexplained=_shift(target, new),
        segments=segments,
    )
