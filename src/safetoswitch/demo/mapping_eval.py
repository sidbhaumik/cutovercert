"""How good are the suggestions? Three table pairs with known answers, including look-alike columns."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path

import numpy as np
import pandas as pd

from ..suggest import GOOD_MATCH, Suggestion, SuggestionError, profile, suggest, verify
from .generate import customers, legacy_table, modern_table

ROWS = 2_000


@dataclass
class Case:
    name: str
    old: pd.DataFrame
    new: pd.DataFrame
    truth: dict[str, str | None]  # every old column -> its real replacement, or None


def streaming() -> Case:
    truth = customers(ROWS, 501)
    return Case(
        "streaming",
        legacy_table(truth),
        modern_table(truth),
        {
            "cust_id": "customer_id",
            "region_cd": "region",
            "plan_cd": "plan_tier",
            "tenure_months": "tenure_months",
            "active_days_30d": "qualified_active_days_30d",
            "micro_session_days_30d": None,
            "watch_minutes_30d": "watch_hours_30d",
            "survey_score": "survey_score",
            "support_tickets_90d": "support_tickets_90d",
            "is_merged_account": None,
            "last_active_dt": "last_active_date",
            "etl_loaded_at": None,
            "snapshot_dt": "snapshot_date",
        },
    )


def orders() -> Case:
    rng = np.random.default_rng(502)
    day = pd.Timestamp("2026-11-30")
    status = rng.choice(["O", "S", "C", "R"], ROWS, p=[0.2, 0.6, 0.12, 0.08])
    channel = rng.choice(["W", "A", "P"], ROWS)
    ordered = day - pd.to_timedelta(rng.integers(1, 200, ROWS), "D")
    shipped = pd.Series(ordered + pd.to_timedelta(rng.integers(1, 9, ROWS), "D"))
    shipped = shipped.where(np.isin(status, ["S", "R"]))
    gross = rng.integers(500, 90_000, ROWS)
    discount = np.where(rng.random(ROWS) < 0.4, gross // 10, 0)
    tax = (gross - discount) * 8 // 100
    old = pd.DataFrame(
        {
            "ord_no": np.arange(ROWS) + 70_000,
            "cst_no": rng.integers(1, 900, ROWS) + 10_000,
            "ord_dt": ordered.date,
            "shp_dt": shipped.dt.date,
            "stat_cd": status,
            "chnl": channel,
            "grs_amt": gross / 100,
            "dsc_amt": discount / 100,
            "net_amt": (gross - discount) / 100,
            "tax_amt": tax / 100,
            "whs_cd": rng.choice(["E1", "E2", "W1"], ROWS),
            "crt_usr": rng.choice(["batch", "web"], ROWS),
            "extr_dt": day.date(),
        }
    )
    new = pd.DataFrame(
        {
            "order_id": old["ord_no"],
            "customer_id": old["cst_no"],
            "ordered_on": old["ord_dt"],
            "dispatched_on": old["shp_dt"],
            "order_status": pd.Series(status).map(
                {"O": "open", "S": "shipped", "C": "cancelled", "R": "returned"}
            ),
            "sales_channel": pd.Series(channel).map({"W": "web", "A": "app", "P": "phone"}),
            "amount_after_discount_cents": gross - discount,
            "amount_before_discount_cents": gross,
            "discount_cents": discount,
            "sales_tax_cents": tax,
            "fulfilment_site": old["whs_cd"],
            "as_of_date": day.date(),
            "pipeline_run_id": 881,
        }
    )
    return Case("orders", old, new, dict(zip(old.columns, [
        "order_id", "customer_id", "ordered_on", "dispatched_on", "order_status", "sales_channel",
        "amount_before_discount_cents", "discount_cents", "amount_after_discount_cents",
        "sales_tax_cents", "fulfilment_site", None, "as_of_date",
    ], strict=True)))  # fmt: skip


def sensors() -> Case:
    rng = np.random.default_rng(503)
    day = pd.Timestamp("2026-11-30")
    celsius = np.round(rng.normal(21, 4, ROWS), 2)
    millivolts = rng.integers(2900, 4200, ROWS)
    state = rng.choice([0, 1, 2], ROWS, p=[0.8, 0.15, 0.05])
    old = pd.DataFrame(
        {
            "dev_id": [f"D{i:05d}" for i in range(ROWS)],
            "tmp_f": celsius * 1.8 + 32,
            "hum": np.round(rng.uniform(20, 80, ROWS), 1),
            "bat_mv": millivolts,
            "sts": state,
            "lst_seen": day - pd.to_timedelta(rng.integers(1, 90_000, ROWS), "s"),
            "inst_dt": (day - pd.to_timedelta(rng.integers(90, 900, ROWS), "D")).date,
            "rdg_ct": rng.integers(0, 5000, ROWS),
            "err_ct": rng.integers(0, 40, ROWS),
            "vend_flg": rng.choice(["Y", "N"], ROWS),
            "snap_dt": day.date(),
        }
    )
    new = pd.DataFrame(
        {
            "device_key": old["dev_id"],
            "temperature_c": celsius,
            "target_temperature_c": rng.integers(18, 24, ROWS).astype(float),
            "relative_humidity_pct": old["hum"],
            "battery_volts": millivolts / 1000,
            "battery_cycles": rng.integers(0, 800, ROWS),
            "health": pd.Series(state).map({0: "ok", 1: "warning", 2: "failed"}),
            "last_contact_at": old["lst_seen"],
            "last_serviced_on": (day - pd.to_timedelta(rng.integers(1, 80, ROWS), "D")).date,
            "installed_on": old["inst_dt"],
            "reading_count": old["rdg_ct"],
            "error_count": old["err_ct"],
            "snapshot_date": day.date(),
        }
    )
    return Case("sensors", old, new, dict(zip(old.columns, [
        "device_key", "temperature_c", "relative_humidity_pct", "battery_volts", "health",
        "last_contact_at", "installed_on", "reading_count", "error_count", None, "snapshot_date",
    ], strict=True)))  # fmt: skip


def cases() -> list[Case]:
    return [streaming(), orders(), sensors()]


def by_name(case: Case) -> dict[str, str]:
    """The baseline: pair the most similar names first, with no model."""
    scores = sorted(
        (
            (SequenceMatcher(None, a.lower(), b.lower()).ratio(), a, b)
            for a in case.old.columns
            for b in case.new.columns
        ),
        reverse=True,
    )
    out: dict[str, str] = {}
    for score, a, b in scores:
        if score >= 0.5 and a not in out and b not in out.values():
            out[a] = b
    return out


def mapping(s: Suggestion) -> dict[str, str]:
    out = {p.old: p.new for p in s.pairs} | {s.key[0]: s.key[1]}
    return out | ({s.snapshot[0]: s.snapshot[1]} if s.snapshot else {})


def score(truth: dict[str, str | None], found: dict[str, str]) -> dict[str, int]:
    return {
        "right": sum(v is not None and found.get(k) == v for k, v in truth.items()),
        "wrong": sum(k in found and found[k] != v for k, v in truth.items()),
        "missed": sum(v is not None and k not in found for k, v in truth.items()),
        "partners": sum(v is not None for v in truth.values()),
    }


def _add(total: dict, part: dict) -> None:
    for k, v in part.items():
        total[k] = total.get(k, 0) + v


def evaluate(models: list[str], warehouse: str, cli_profile: str, runs: int, out: Path) -> str:
    from databricks.sdk import WorkspaceClient

    from ..spark import get_spark
    from ..suggest import ask_warehouse

    client = WorkspaceClient(profile=cli_profile)
    spark = get_spark()
    out.mkdir(parents=True, exist_ok=True)
    frames = {}
    baseline: dict[str, int] = {}
    for case in cases():
        paths = out / f"{case.name}_old.parquet", out / f"{case.name}_new.parquet"
        for frame, path in zip((case.old, case.new), paths, strict=True):
            frame.to_parquet(path, index=False, coerce_timestamps="us")
        old, new = (spark.read.parquet(str(p)) for p in paths)
        frames[case.name] = (case, old, new, profile(old), profile(new))
        _add(baseline, score(case.truth, by_name(case)))

    def run(job):
        model, name, number = job
        case, old, new, olds, news = frames[name]
        record = {"model": model, "case": name, "run": number}
        try:
            s = suggest(ask_warehouse(client, warehouse, model), olds, news)
        except (SuggestionError, RuntimeError) as e:
            return record | {"error": str(e)[:300]}
        found = mapping(s)
        e = verify(old, new, s)
        wrong = [p.old for p in s.pairs if case.truth.get(p.old) != p.new]
        right = [p.old for p in s.pairs if case.truth.get(p.old) == p.new]
        return record | {
            "found": found,
            "rejected": s.problems,
            "wrong_columns": wrong,
            "reversed_units": sum("wrong way round" in p.note for p in s.pairs),
            **score(case.truth, found),
            "wrong_and_flagged": sum(e.match[c] < 1 or c in e.better for c in wrong),
            "right_pairs": len(right),
            "right_and_converted": sum(e.match[c] >= GOOD_MATCH for c in right),
        }

    jobs = [(m, name, n) for m in models for name in frames for n in range(runs)]
    with ThreadPoolExecutor(6) as pool:
        records = list(pool.map(run, jobs))
    (out / "runs.json").write_text(json.dumps(records, indent=1) + "\n")

    lines = [
        "| Method | Right partner | Wrong partner | Missed | Wrong ones flagged by the data | Right ones with a working conversion | Failed runs |",
        "|---|---|---|---|---|---|---|",
        f"| Similar names, no model | {baseline['right']} of {baseline['partners']} | {baseline['wrong']} | {baseline['missed']} | not tested | not tested | 0 |",
    ]
    for model in models:
        mine = [r for r in records if r["model"] == model]
        total: dict[str, int] = {}
        for r in mine:
            if "error" not in r:
                _add(total, {k: v for k, v in r.items() if isinstance(v, int) and k != "run"})
        g = dict.fromkeys(("right", "partners", "wrong", "missed", "wrong_and_flagged",
                           "right_and_converted", "right_pairs"), 0) | total  # fmt: skip
        lines.append(
            f"| `{model}` | {g['right']} of {g['partners']} | {g['wrong']} | {g['missed']} "
            f"| {g['wrong_and_flagged']} of {g['wrong']} | {g['right_and_converted']} of {g['right_pairs']} "
            f"| {sum('error' in r for r in mine)} of {len(mine)} |"
        )
    return "\n".join(lines) + "\n"
