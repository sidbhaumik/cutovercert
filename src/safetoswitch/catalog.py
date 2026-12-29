"""Certify two Unity Catalog tables, and record the result."""

from __future__ import annotations

import importlib
import re
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

from .certificate import Certificate, certify, evidence_sha256, summary, write
from .contract import load_contract
from .lineage import wait_for_consumers
from .parallel import ParallelCertificate, certify_run, write_run
from .parallel import summary as run_summary

RESULT_SCHEMA = """certificate_id string, evidence_sha256 string,
issued_at string, contract string, contract_sha256 string, old_table string,
old_version long, new_table string, new_version long, verdict string, simple_match_test string,
summary string, failed_checks array<string>, failed_columns array<string>, page string"""


def progress(step: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {step}", flush=True)


def quoted(name: str) -> str:
    parts = name.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"{name!r}: give a full table name, as catalog.schema.table")
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def read_pinned(spark, name: str):
    """The table at its current version, so writes during the run cannot change the answer."""
    version = spark.sql(f"DESCRIBE HISTORY {quoted(name)} LIMIT 1").first()["version"]
    return spark.sql(f"SELECT * FROM {quoted(name)} VERSION AS OF {int(version)}"), int(version)


def load_model(path: str):
    """'package.module:factory' -> factory(), which returns the consumer's decision function."""
    module, _, factory = path.partition(":")
    if not factory:
        raise ValueError(f"{path!r}: give the model as package.module:factory")
    return getattr(importlib.import_module(module), factory)()


def workspace_get():
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient().api_client
    return lambda path, query: client.do("GET", path, query=query)


def describe(cert: Certificate | ParallelCertificate) -> str:
    return run_summary(cert) if isinstance(cert, ParallelCertificate) else summary(cert)


def certify_tables(
    spark,
    contract_path: str,
    old: str,
    new: str,
    model: str,
    out: str,
    results: str | None = None,
    lineage_wait: float = 600,
    get=None,
    start: date | None = None,
) -> Certificate | ParallelCertificate:
    progress("Reading the tables")
    contract = replace(load_contract(contract_path), old_table=old, new_table=new)
    if start and not contract.parallel_run:
        raise ValueError("A start day only applies to a contract with a parallel_run section")
    old_df, old_version = read_pinned(spark, old)
    new_df, new_version = read_pinned(spark, new)
    progress("Reading lineage")
    lineage = wait_for_consumers(get or workspace_get(), contract, old, new, lineage_wait)
    progress("Training or loading the model")
    decide = load_model(model)
    progress("Comparing the tables")
    versions = {"old": old_version, "new": new_version}
    if contract.parallel_run:
        cert = certify_run(
            contract, old_df, new_df, decide, lineage, versions, start=start, progress=progress
        )
    else:
        cert = certify(contract, old_df, new_df, decide, lineage, versions)
    progress("Writing the certificate")
    # One folder per certificate, so a later run never overwrites the evidence of an earlier one.
    stamp = re.sub(r"\D", "", cert.issued_at)
    folder = Path(out) / new.split(".")[-1] / f"{stamp}_v{old_version}_v{new_version}_{cert.id[:8]}"
    page = write_run(cert, folder) if contract.parallel_run else write(cert, folder)
    if results:
        record = page.with_name("certificate.json")
        row = (
            cert.id,
            evidence_sha256(page.read_bytes(), record.read_bytes()),
            cert.issued_at,
            contract.name,
            contract.sha256,
            old,
            old_version,
            new,
            new_version,
            cert.verdict,
            "pass" if cert.simple_test_passes else "fail",
            describe(cert),
            [c.name for c in cert.failed],
            cert.failed_columns,
            str(page),
        )
        frame = spark.createDataFrame([row], RESULT_SCHEMA)
        frame.write.mode("append").option("mergeSchema", "true").saveAsTable(quoted(results))
    progress("Done")
    return cert


def create_signoff_tables(
    spark, schema: str, owners: list[str], consumers: list[str], app_principal: str | None
) -> None:
    """Tables behind the sign-off app, and the least access the app needs to use them."""
    signoffs, approvers = quoted(f"{schema}.signoffs"), quoted(f"{schema}.approvers")
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {signoffs} (
            event_id STRING NOT NULL, certificate_id STRING NOT NULL, evidence_sha256 STRING NOT NULL,
            role STRING NOT NULL, decision STRING NOT NULL, decided_by STRING NOT NULL,
            accepted_fixes ARRAY<STRING>, note STRING, decided_at TIMESTAMP NOT NULL)
        COMMENT 'Every sign-off decision. Rows are only ever added.'
        TBLPROPERTIES ('delta.appendOnly' = 'true')"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {approvers} (role STRING NOT NULL, email STRING NOT NULL)
        COMMENT 'Who may sign, and as what: owner or consumer.'"""
    )
    if not spark.table(approvers).limit(1).count():  # later edits to this table are kept
        rows = [("owner", e) for e in owners] + [("consumer", e) for e in consumers]
        if rows:
            spark.createDataFrame(rows, "role string, email string").write.mode(
                "append"
            ).saveAsTable(approvers)
    if app_principal:
        who = "`" + app_principal.replace("`", "``") + "`"
        parent = quoted(f"{schema}.x").rsplit(".", 1)[0]
        spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {parent} TO {who}")
        spark.sql(f"GRANT MODIFY ON TABLE {signoffs} TO {who}")
