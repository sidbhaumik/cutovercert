"""The demo's downstream consumer: a churn model that picks who gets a retention offer."""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from .generate import SNAPSHOT, customers, legacy_table

OFFER_SHARE = 0.15  # the strategy: offers go to the riskiest 15% of the training population


def _features(df: pd.DataFrame) -> pd.DataFrame:
    idle = pd.Timestamp(df.attrs.get("snapshot", SNAPSHOT)) - pd.to_datetime(df["last_active_date"])
    return pd.DataFrame(
        {
            "log_watch": np.log1p(df["watch_minutes"].astype(float)),
            "active_days": df["active_days"].astype(float),
            "tenure": df["tenure_months"].astype(float),
            "survey": df["survey_score"].astype(float),
            "tickets": df["support_tickets"].astype(float),
            "days_idle": idle.dt.days.astype(float),
        }
    )


class RetentionStrategy:
    """Trained once on legacy data from other customers, then frozen, as in production."""

    def __init__(self, seed: int = 9_001, rows: int = 40_000):
        truth = customers(rows, seed)
        # Keep each customer's latest row, so the rows line up with the churn outcomes.
        legacy = legacy_table(truth).sort_values("etl_loaded_at")
        legacy = legacy.drop_duplicates("cust_id", keep="last").sort_values("cust_id")
        legacy = legacy.rename(
            columns={
                "watch_minutes_30d": "watch_minutes",
                "active_days_30d": "active_days",
                "support_tickets_90d": "support_tickets",
                "last_active_dt": "last_active_date",
            }
        )
        self.model = make_pipeline(
            SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(max_iter=1000)
        )
        x = _features(legacy)
        self.model.fit(x, truth["churned"].to_numpy())
        self.cutoff = float(np.quantile(self.model.predict_proba(x)[:, 1], 1 - OFFER_SHARE))

    def __call__(self, df: pd.DataFrame) -> np.ndarray:
        return self.model.predict_proba(_features(df))[:, 1] >= self.cutoff
