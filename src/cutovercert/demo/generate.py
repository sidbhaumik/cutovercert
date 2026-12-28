"""Synthetic customer_activity tables, with defects that can be planted in the new one."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd

SNAPSHOT = date(2026, 11, 30)
REGIONS = ["NE", "SE", "MW", "SW", "W", "MTN"]
REGION_SHARE = [0.21, 0.22, 0.20, 0.13, 0.19, 0.05]
REGION_NAMES = dict(
    zip(
        REGIONS, ["northeast", "southeast", "midwest", "southwest", "west", "mountain"], strict=True
    )
)
UTC_OFFSET_HOURS = {"NE": 5, "SE": 5, "MW": 6, "SW": 6, "W": 8, "MTN": 7}
PLANS = ["B", "S", "P"]
PLAN_NAMES = {"B": "basic", "S": "standard", "P": "premium"}

SCENARIOS = {
    "clean": "Renames, new codes, new units, one approved logic change and two accepted corrections.",
    "unaccepted_fix": "The same tables, but the consumer has not accepted the two corrections yet.",
    "undeclared_fix": "The new table fixes an old bug that nobody wrote into the contract.",
    "regional_feed": "One region's partner feed already sends hours, and the new pipeline converts it again.",
    "null_to_zero": "Customers who never answered the survey get a score of 0 instead of null.",
    "timezone_shift": "Last-active date is taken in UTC, so evening activity lands on the next day.",
    "stale_duplicates": "The new table removes the old duplicates, but keeps the outdated copy.",
    "duplicate_keys": "A join in the new pipeline repeats some customers.",
}
# Defects planted in the data, and the default share of eligible customers each one hits.
DEFECTS = {
    "regional_feed": 0.14,
    "null_to_zero": 1.0,
    "timezone_shift": 1.0,
    "stale_duplicates": 1.0,
    "duplicate_keys": 0.004,
}
# The columns each scenario should be blamed on. Used to grade results, never by the engine.
PLANTED_COLUMNS = {
    "undeclared_fix": {"support_tickets"},
    "regional_feed": {"watch_minutes"},
    "null_to_zero": {"survey_score"},
    "timezone_shift": {"last_active_date"},
    "stale_duplicates": {"watch_minutes", "last_active_date"},
    "duplicate_keys": set(),
}


@dataclass(frozen=True)
class Mix:
    """How common the intended differences are, as shares of customers."""

    approved: float = 0.006  # days that the approved change stops counting
    merged: float = 0.014  # merged accounts, whose tickets the old table counts twice
    duplicated: float = 0.005  # customers with a second, outdated row in the old table


def customers(rows: int, seed: int, mix: Mix | None = None) -> pd.DataFrame:
    """The underlying truth that both tables describe, plus whether each customer later churned."""
    mix = mix or Mix()
    rng = np.random.default_rng(seed)
    engagement = rng.normal(0, 1, rows)
    active_days = rng.binomial(30, 1 / (1 + np.exp(-(0.3 + 0.9 * engagement))))
    micro_days = np.where(rng.random(rows) < mix.approved, rng.integers(1, 4, rows), 0)
    days_idle = np.minimum(rng.geometric(1 / (1 + 5 * np.exp(-engagement))), 60)
    survey = np.clip(np.round(7 + 1.3 * engagement + rng.normal(0, 1.5, rows)), 1, 10)
    df = pd.DataFrame(
        {
            "cust_id": np.arange(1, rows + 1) + 1_000_000,
            "region_cd": rng.choice(REGIONS, rows, p=REGION_SHARE),
            "plan_cd": rng.choice(PLANS, rows, p=[0.45, 0.38, 0.17]),
            "tenure_months": rng.integers(1, 97, rows),
            "active_days_30d": active_days,
            "micro_session_days_30d": np.minimum(micro_days, active_days),
            "watch_minutes_30d": np.round(active_days * rng.gamma(4, 20, rows), 1),
            "survey_score": np.where(rng.random(rows) < 0.30, np.nan, survey),
            "support_tickets_90d": rng.poisson(0.5, rows),
            "last_active_local": pd.Timestamp(SNAPSHOT)
            - pd.to_timedelta(days_idle, "D")
            + pd.to_timedelta(24 * rng.beta(6, 2, rows), "h"),
            "roll": rng.random(rows),  # decides which customers a defect hits
        }
    )
    logit = (
        2.2
        - 0.55 * np.log1p(df["watch_minutes_30d"])
        - 0.06 * df["active_days_30d"]
        - 0.012 * df["tenure_months"]
        - 0.25 * (survey - 7)
        + 0.35 * df["support_tickets_90d"]
        + 0.05 * days_idle
    )
    df["churned"] = rng.random(rows) < 1 / (1 + np.exp(-logit))
    df["is_merged_account"] = rng.random(rows) < mix.merged
    df["duplicated"] = rng.random(rows) < mix.duplicated
    return df


def _stale(truth: pd.DataFrame) -> pd.DataFrame:
    """The same customers as an earlier, incomplete load saw them."""
    return truth.assign(
        watch_minutes_30d=(truth["watch_minutes_30d"] * 0.4).round(1),
        last_active_local=truth["last_active_local"] - pd.Timedelta(days=3),
    )


def legacy_table(truth: pd.DataFrame, day: date = SNAPSHOT) -> pd.DataFrame:
    """The old table, with its two long-standing bugs: double-counted tickets and leftover rows."""
    loaded = pd.Timestamp(day) + pd.Timedelta(days=1, hours=3)
    rows = pd.concat(
        [
            _stale(truth[truth["duplicated"]]).assign(etl_loaded_at=loaded - pd.Timedelta(days=1)),
            truth.assign(etl_loaded_at=loaded),
        ],
        ignore_index=True,
    )
    tickets = rows["support_tickets_90d"]
    rows["support_tickets_90d"] = tickets.where(~rows["is_merged_account"], tickets * 2)
    rows["last_active_dt"] = rows["last_active_local"].dt.date
    rows["snapshot_dt"] = day
    return rows.drop(columns=["last_active_local", "roll", "churned", "duplicated"])


def modern_table(
    truth: pd.DataFrame,
    defect: str | None = None,
    severity: float | None = None,
    day: date = SNAPSHOT,
) -> pd.DataFrame:
    """The new table. `severity` is the share of eligible customers that the defect hits."""
    if defect is not None and defect not in DEFECTS:
        raise ValueError(f"Unknown defect {defect!r}. Choose from: {', '.join(DEFECTS)}")
    if defect and severity is None:
        severity = DEFECTS[defect]
    hit = truth["roll"] < (severity or 0)

    if defect == "stale_duplicates":
        truth = truth.where(~(hit & truth["duplicated"]), _stale(truth))
    watch_hours = truth["watch_minutes_30d"] / 60
    survey = truth["survey_score"]
    last_active = truth["last_active_local"]
    if defect == "regional_feed":
        watch_hours = watch_hours.where(~(hit & (truth["region_cd"] == "MTN")), watch_hours / 60)
    elif defect == "null_to_zero":
        survey = survey.where(~(hit & survey.isna()), 0)
    elif defect == "timezone_shift":
        offset = pd.to_timedelta(truth["region_cd"].map(UTC_OFFSET_HOURS), "h")
        last_active = last_active.where(~hit, last_active + offset)

    out = pd.DataFrame(
        {
            "customer_id": truth["cust_id"],
            "region": truth["region_cd"].map(REGION_NAMES),
            "plan_tier": truth["plan_cd"].map(PLAN_NAMES),
            "tenure_months": truth["tenure_months"],
            "qualified_active_days_30d": truth["active_days_30d"] - truth["micro_session_days_30d"],
            "watch_hours_30d": watch_hours.round(6),
            "survey_score": survey,
            "support_tickets_90d": truth["support_tickets_90d"],
            "last_active_date": last_active.dt.date,
            "snapshot_date": day,
            "load_ts": pd.Timestamp(day) + pd.Timedelta(days=1, hours=4),
        }
    )
    if defect == "duplicate_keys":
        out = pd.concat([out, out[hit]], ignore_index=True)
    return out
