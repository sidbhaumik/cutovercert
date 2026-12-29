"""Demo parallel runs: several days of both tables, with problems that no single day would show."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd
import yaml

from ..contract import Contract, parse_contract
from ..parallel import ParallelCertificate, certify_run
from ..verdict import BLOCK, KEEP_RUNNING, READY
from .generate import SNAPSHOT, customers, legacy_table, modern_table
from .run import contract_text

DAY = timedelta(days=1)
LAST = SNAPSHOT + 4 * DAY  # the first day, 30 November, is a month end

RUNS = {
    "run_clean": "Five days side by side, month end included, all clean and on time.",
    "run_too_short": "Clean so far, but the new table is only three days old.",
    "run_month_end": "On the last day of the month, plan changes due on the 1st are applied a day early.",
    "run_late": "The data is right, but one load finishes after the deadline.",
    "run_drift": "An app update logs dates in UTC, and reaches more customers each day. Every day passes.",
}
FIRST = {"run_too_short": LAST - 2 * DAY}
EXPECTED = {
    "run_clean": (READY, set()),
    "run_too_short": (KEEP_RUNNING, set()),
    "run_month_end": (BLOCK, {"plan"}),
    "run_late": (BLOCK, set()),
    "run_drift": (BLOCK, {"last_active_date"}),
}

# The only checks each run should fail.
REASONS = {
    "run_month_end": {
        "Clean days in a row, up to the latest",
        "A month end is among the clean days",
    },
    "run_late": {"New table on time, latest 5 days"},
    "run_drift": {"last_active_date: differences growing"},
}


@dataclass(frozen=True)
class DemoRun:
    old: pd.DataFrame
    new: pd.DataFrame


def run_contract_text(downstream: list[str] | None = None) -> str:
    raw = yaml.safe_load(contract_text())
    raw["parallel_run"] = {
        "clean_days": 5,
        "include_month_end": True,
        "drift_horizon_days": 30,
        "arrival": {"column": "load_ts", "deadline": "06:00"},
    }
    if downstream:
        raw["downstream"] = downstream
    return yaml.safe_dump(raw, sort_keys=False)


def run_contract() -> Contract:
    return parse_contract(run_contract_text())


def _truth(rows: int, seed: int, day: date) -> pd.DataFrame:
    """The same customers every day, with that day's activity."""
    who = customers(rows, seed)
    what = customers(rows, seed * 1_000 + (day - SNAPSHOT).days + 500)
    keep = ["cust_id", "region_cd", "plan_cd", "tenure_months", "is_merged_account", "roll"]
    what[keep] = who[keep]
    what["last_active_local"] += pd.Timedelta(day - SNAPSHOT)
    return what


def make_run(name: str, rows: int, seed: int) -> DemoRun:
    first = FIRST.get(name, SNAPSHOT)
    days = [SNAPSHOT + i * DAY for i in range((LAST - SNAPSHOT).days + 1)]
    old, new = [], []
    for i, day in enumerate(days):
        truth = _truth(rows, seed, day)
        old.append(legacy_table(truth, day))
        if day < first:
            continue
        if name == "run_drift":
            frame = modern_table(truth, "timezone_shift", 0.002 + 0.002 * i, day)
        else:
            frame = modern_table(truth, None, None, day)
        if name == "run_month_end" and day == SNAPSHOT:
            upgrades = truth["roll"] < 0.006
            frame["plan_tier"] = frame["plan_tier"].where(
                ~upgrades, truth["plan_cd"].map({"B": "standard", "S": "premium", "P": "basic"})
            )
        if name == "run_late" and day == LAST - DAY:
            frame["load_ts"] += pd.Timedelta(hours=5, minutes=20)
        new.append(frame)
    return DemoRun(pd.concat(old, ignore_index=True), pd.concat(new, ignore_index=True))


def certify_demo_run(
    spark, name: str, folder: Path, decide, rows: int, seed: int
) -> ParallelCertificate:
    folder.mkdir(parents=True, exist_ok=True)
    demo = make_run(name, rows, seed)
    frames = []
    for side, frame in (("customer_activity", demo.old), ("customer_activity_v2", demo.new)):
        path = folder / f"{side}.parquet"
        frame.to_parquet(path, index=False, coerce_timestamps="us")
        frames.append(spark.read.parquet(str(path)))
    now = datetime(LAST.year, LAST.month, LAST.day, 12, tzinfo=UTC) + DAY
    return certify_run(run_contract(), *frames, decide, now=now)


def correct_run(name: str, run: ParallelCertificate) -> bool:
    """Right verdict, for the planted reason and no other."""
    if (run.verdict, set(run.failed_columns)) != EXPECTED[name]:
        return False
    bad = [d.day for d in run.bad_days]
    late = [d.day for d in run.days if not d.on_time]
    growing = any(t.crosses_in is not None for t in run.trends)
    return (
        bad == ([SNAPSHOT] if name == "run_month_end" else [])
        and late == ([LAST - DAY] if name == "run_late" else [])
        and growing == (name == "run_drift")
    )
