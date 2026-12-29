"""Many random migrations, graded against what was planted in each one.

Healthy migrations vary how common the intended differences are. Defective ones also vary how many
customers the defect hits, from a handful to all of them, so small defects are part of the test.
"""

from __future__ import annotations

import json
import math
import multiprocessing
import tempfile
from collections.abc import Iterable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from ..contract import Contract
from ..verdict import BLOCK, adjusted_test_passes
from .generate import DEFECTS, PLANTED_COLUMNS, Mix, customers, legacy_table, modern_table

# The range of severities tried for each defect, sampled evenly on a log scale.
SEVERITY = {
    "regional_feed": (0.005, 0.5),
    "null_to_zero": (0.005, 1.0),
    "timezone_shift": (0.005, 1.0),
    "stale_duplicates": (0.01, 1.0),
    "duplicate_keys": (0.0005, 0.03),
}
TESTS = ("simple_blocked", "adjusted_blocked", "blocked")
FIRST_SEED = 100_000  # clear of the seeds used by the demo, the tests and the model


@dataclass
class Run:
    kind: str  # "healthy" or a defect
    seed: int
    severity: float | None
    affected: int  # customers the defect really changed
    over_limit: bool  # does the true damage exceed a row limit in the contract?
    verdict: str
    blocked: bool
    noticed: bool  # the differences were found and reported on the right columns
    simple_blocked: bool
    adjusted_blocked: bool  # the simple test, after allowing for intended differences


def true_damage(
    contract: Contract, truth: pd.DataFrame, defect: str, severity: float
) -> tuple[int, bool]:
    """Measure the planted damage directly from the data, without using the engine."""
    good, bad = modern_table(truth), modern_table(truth, defect, severity)
    if defect == "duplicate_keys":
        extra = len(bad) - len(good)
        return extra, extra > 0
    specs = {c.name: c for c in contract.columns}
    any_changed = np.zeros(len(truth), dtype=bool)
    over = False
    for name in PLANTED_COLUMNS[defect]:
        a, b = good[specs[name].new], bad[specs[name].new]
        if name == "watch_minutes":
            changed = ((a - b).abs() * 60 > specs[name].tolerance).to_numpy()
        else:
            changed = ((a != b) & ~(a.isna() & b.isna())).to_numpy()
        any_changed |= changed
        over |= changed.mean() > contract.limit_for(specs[name])
        for group in ("region_cd", "plan_cd", "duplicated"):
            worst = pd.Series(changed).groupby(truth[group].to_numpy()).mean().max()
            over |= worst > contract.limits.segment_unexplained_rate
    return int(any_changed.sum()), bool(over)


_worker: dict = {}


def _start_worker(rows: int, cores: int) -> None:
    from ..spark import get_spark
    from .model import RetentionStrategy
    from .run import demo_contract

    _worker.update(
        spark=get_spark(cores), decide=RetentionStrategy(), contract=demo_contract(), rows=rows
    )


def _run(job: tuple[str, int]) -> Run:
    from .run import certify_frames

    kind, seed = job
    contract, defect = _worker["contract"], None if kind == "healthy" else kind
    rng = np.random.default_rng([seed, 1])

    def between(low: float, high: float) -> float:
        return float(np.exp(rng.uniform(np.log(low), np.log(high))))

    mix = Mix(between(0.002, 0.05), between(0.002, 0.05), between(0.002, 0.01))
    truth = customers(_worker["rows"], seed, mix)
    severity = between(*SEVERITY[defect]) if defect else None
    affected, over = true_damage(contract, truth, defect, severity) if defect else (0, False)
    with tempfile.TemporaryDirectory() as folder:
        cert = certify_frames(
            _worker["spark"],
            contract,
            legacy_table(truth),
            modern_table(truth, defect, severity),
            Path(folder),
            _worker["decide"],
        )
    reported = {c.name for c in cert.comparison.columns if c.unexplained}
    if defect == "duplicate_keys":
        noticed = cert.comparison.keys.new_duplicate_keys == affected and not reported
    else:
        noticed = bool(reported) and reported <= PLANTED_COLUMNS.get(kind, set())
    return Run(
        kind=kind,
        seed=seed,
        severity=severity,
        affected=affected,
        over_limit=over,
        verdict=cert.verdict,
        blocked=cert.verdict == BLOCK,
        noticed=noticed,
        simple_blocked=not cert.simple_test_passes,
        adjusted_blocked=not adjusted_test_passes(contract, cert.comparison),
    )


def run_benchmark(healthy: int, per_defect: int, rows: int, jobs: int) -> list[Run]:
    work = [("healthy", FIRST_SEED + i) for i in range(healthy)]
    for n, defect in enumerate(DEFECTS, start=1):
        work += [(defect, FIRST_SEED + 10_000 * n + i) for i in range(per_defect)]
    # Each worker gets its own Spark, so it must not inherit one from this process.
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(jobs, context, _start_worker, (rows, 2)) as pool:
        return list(pool.map(_run, work))


def interval(hits: int, n: int) -> tuple[float, float]:
    """95% Wilson interval: the range of true rates that this many runs is consistent with."""
    if not n:
        return 0.0, 1.0
    z, p = 1.96, hits / n
    middle = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, middle - half), min(1.0, middle + half)


def _count(runs: Iterable[Run], field: str) -> str:
    runs = list(runs)
    return f"{sum(getattr(r, field) for r in runs)} of {len(runs)}" if runs else "none"


def report(runs: list[Run], rows: int) -> str:
    healthy = [r for r in runs if r.kind == "healthy"]
    planted = [r for r in runs if r.kind != "healthy" and r.affected]
    large = [r for r in planted if r.over_limit]
    small = [r for r in planted if not r.over_limit]
    empty = len(runs) - len(healthy) - len(planted)

    def line(label: str, group: list[Run]) -> str:
        low, high = interval(sum(r.blocked for r in group), len(group))
        cells = " | ".join(_count(group, test) for test in TESTS)
        return f"| {label} | {cells} | {low:.0%} to {high:.0%} |"

    out = [
        "# Benchmark",
        "",
        f"{len(runs)} random migrations of {rows:,} customers each: {len(healthy)} healthy, the rest with one planted defect.",
        "Every run also contains the intended differences: renames, new units, an approved logic change and two",
        "accepted corrections to the old table. How common those are, and how many customers each defect hits, is random.",
        "",
        "Three tests are compared:",
        "",
        "- **Simple 99%:** row counts agree within 1%, and every column matches the old table at 99% or better.",
        "- **Adjusted 99%:** the same, but differences the contract explains are allowed. This is a careful manual check.",
        "- **SafeToSwitch:** adds exact keys, limits within every segment, and the effect on model decisions.",
        "",
        "| Blocked | Simple 99% | Adjusted 99% | SafeToSwitch | 95% interval for SafeToSwitch |",
        "|---|---|---|---|---|",
        line("Healthy migrations (should be none)", healthy),
        line("Defects over the contract's row limits (should be all)", large),
        line("Smaller defects, within the row limits", small),
        "",
        f"SafeToSwitch reported the difference on the right columns or keys in {_count(planted, 'noticed')} defective runs.",
        "",
        "The simple test's catches are partly luck: it also blocks many healthy migrations, because it cannot tell an",
        "intended change from a bug. Smaller defects can still be blocked when they move too many decisions. The ones that",
        "are not blocked are inside what the contract allows, and the certificate lists them as unexplained.",
        "",
        "## By defect",
        "",
        "| Over the row limits | Simple 99% | Adjusted 99% | SafeToSwitch |",
        "|---|---|---|---|",
    ]
    for defect in DEFECTS:
        cells = " | ".join(_count([r for r in large if r.kind == defect], t) for t in TESTS)
        out.append(f"| `{defect}` | {cells} |")
    out += [
        "",
        "## Reading this fairly",
        "",
        "- The data and the defects are synthetic, and the same author wrote the generator and the engine. This shows the",
        "  engine does what the contract says. It does not predict detection rates on real migrations.",
        "- Whether a defect is over the limits is measured directly from the generated data, not by the engine.",
        "- The simple test's false alarms depend on how common intended changes are. Here each affects between 0.2% and 5% of customers",
        "  (duplicates: 0.2% to 1%).",
        "- Every defect here is a type the contract covers. A wrong contract, or a column left out of the model's real",
        "  inputs, would not be caught.",
    ]
    if empty:
        out.append(f"- {empty} runs were left out because the defect happened to hit no customers.")
    return "\n".join(out) + "\n"


def write_report(runs: list[Run], rows: int, folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "runs.json").write_text(json.dumps([asdict(r) for r in runs], indent=1) + "\n")
    page = folder / "benchmark.md"
    page.write_text(report(runs, rows))
    return page
