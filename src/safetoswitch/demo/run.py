"""Generate a scenario, certify it, and grade the result against what was planted."""

from __future__ import annotations

from importlib.resources import files
from pathlib import Path

import pandas as pd
import yaml

from ..certificate import Certificate, certify
from ..contract import Contract, parse_contract
from ..verdict import BLOCK, PENDING, READY
from .generate import DEFECTS, PLANTED_COLUMNS, customers, legacy_table, modern_table


def contract_text(scenario: str = "clean") -> str:
    text = files("safetoswitch.demo").joinpath("contract.yaml").read_text()
    if scenario in ("unaccepted_fix", "undeclared_fix"):
        raw = yaml.safe_load(text)
        tickets = next(c for c in raw["columns"] if c["name"] == "support_tickets")
        if scenario == "undeclared_fix":
            del tickets["legacy_fix"]
        else:
            del tickets["legacy_fix"]["accepted_by"], raw["legacy_duplicates"]["accepted_by"]
        text = yaml.safe_dump(raw, sort_keys=False)
    return text


def demo_contract(scenario: str = "clean") -> Contract:
    return parse_contract(contract_text(scenario))


def certify_frames(
    spark, contract: Contract, old: pd.DataFrame, new: pd.DataFrame, folder: Path, decide
) -> Certificate:
    folder.mkdir(parents=True, exist_ok=True)
    paths = folder / "customer_activity.parquet", folder / "customer_activity_v2.parquet"
    for frame, path in zip((old, new), paths, strict=True):
        # Spark 3.5 cannot read nanosecond timestamps.
        frame.to_parquet(path, index=False, coerce_timestamps="us")
    return certify(contract, *(spark.read.parquet(str(p)) for p in paths), decide)


def run_scenario(spark, scenario: str, folder: Path, decide, rows: int, seed: int) -> Certificate:
    truth = customers(rows, seed)
    new = modern_table(truth, scenario if scenario in DEFECTS else None)
    return certify_frames(spark, demo_contract(scenario), legacy_table(truth), new, folder, decide)


def expected_verdict(scenario: str) -> str:
    return {"clean": READY, "unaccepted_fix": PENDING}.get(scenario, BLOCK)


def correct(scenario: str, cert: Certificate) -> bool:
    """Right verdict, and the blame lands on the planted columns and no others."""
    if cert.verdict != expected_verdict(scenario):
        return False
    if scenario == "duplicate_keys" and not cert.comparison.keys.new_duplicate_keys:
        return False
    return set(cert.failed_columns) == PLANTED_COLUMNS.get(scenario, set())
