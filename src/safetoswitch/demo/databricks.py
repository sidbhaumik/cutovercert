"""The demo in Unity Catalog: create the tables and their consumers, then grade the certificates."""

from __future__ import annotations

from pathlib import Path

import yaml

from ..catalog import quoted
from ..verdict import BLOCK
from .generate import DEFECTS, PLANTED_COLUMNS, SCENARIOS, customers, legacy_table, modern_table
from .parallel import EXPECTED, REASONS, RUNS, make_run, run_contract_text
from .run import contract_text, expected_verdict

FORGOTTEN = "forgotten_consumer"  # clean tables, but lineage finds a reader nobody listed
ALL = [*SCENARIOS, FORGOTTEN]
OLD = "customer_activity"
OLD_DAILY = "customer_daily"  # one snapshot per day, for the parallel runs


def new_name(scenario: str) -> str:
    return f"{OLD_DAILY if scenario in RUNS else OLD}_v2_{scenario}"


def scenario_contract_text(scenario: str) -> str:
    raw = yaml.safe_load(contract_text("clean" if scenario == FORGOTTEN else scenario))
    raw["downstream"] = ["retention_features"]
    if scenario != FORGOTTEN:
        raw["downstream"].append("engagement_report")
    return yaml.safe_dump(raw, sort_keys=False)


def setup(spark, schema: str, volume: str, rows: int, seed: int) -> None:
    def table(name: str) -> str:
        return quoted(f"{schema}.{name}")

    def save(frame, name: str) -> None:
        path = Path(volume) / "staging" / f"{name}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False, coerce_timestamps="us")
        spark.read.parquet(str(path)).write.mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(table(name))

    truth = customers(rows, seed)
    save(legacy_table(truth), OLD)
    # Two downstream consumers. Creating them from the old table is what records lineage.
    spark.sql(
        f"""CREATE OR REPLACE TABLE {table("retention_features")} AS
        SELECT cust_id, tenure_months, watch_minutes_30d, active_days_30d, survey_score,
               support_tickets_90d, last_active_dt
        FROM {table(OLD)}"""
    )
    spark.sql(
        f"""CREATE OR REPLACE TABLE {table("engagement_report")} AS
        SELECT region_cd, plan_cd, avg(watch_minutes_30d) AS avg_watch_minutes
        FROM {table(OLD)} GROUP BY region_cd, plan_cd"""
    )
    contracts = Path(volume) / "contracts"
    contracts.mkdir(parents=True, exist_ok=True)
    for scenario in ALL:
        save(modern_table(truth, scenario if scenario in DEFECTS else None), new_name(scenario))
        (contracts / f"{scenario}.yaml").write_text(scenario_contract_text(scenario))

    for i, name in enumerate(RUNS):
        demo = make_run(name, rows, seed)
        if i == 0:  # every run compares against the same old table
            save(demo.old, OLD_DAILY)
            spark.sql(
                f"""CREATE OR REPLACE TABLE {table("retention_daily")} AS
                SELECT snapshot_dt, cust_id, watch_minutes_30d, active_days_30d, last_active_dt
                FROM {table(OLD_DAILY)}"""
            )
        save(demo.new, new_name(name))
        (contracts / f"{name}.yaml").write_text(run_contract_text(["retention_daily"]))


def grade(spark, schema: str) -> bool:
    """Compare the latest certificate for each scenario with what was planted."""
    good = True
    for scenario in [*ALL, *RUNS]:
        row = (
            spark.table(quoted(f"{schema}.certificates"))
            .where(f"new_table = '{schema}.{new_name(scenario)}'")
            .orderBy("issued_at", "new_version", ascending=False)
            .first()
        )
        if row is None:
            print(f"{scenario}: no certificate")
            good = False
            continue
        if scenario in RUNS:
            ok = (row["verdict"], set(row["failed_columns"])) == EXPECTED[scenario]
            ok &= set(row["failed_checks"]) == REASONS.get(scenario, set())
        elif scenario == FORGOTTEN:
            ok = row["verdict"] == BLOCK and row["failed_checks"] == [
                "Every downstream table is listed"
            ]
        else:
            ok = row["verdict"] == expected_verdict(scenario)
            ok &= set(row["failed_columns"]) == PLANTED_COLUMNS.get(scenario, set())
        good &= ok
        print(
            f"{scenario}: {row['verdict']}, simple test {row['simple_match_test']}, "
            f"{'as planted' if ok else 'WRONG'}, failed: {row['failed_checks']}"
        )
    return good
