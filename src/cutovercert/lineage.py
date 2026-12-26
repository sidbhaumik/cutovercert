"""Who reads the old table? Asked of Unity Catalog, then checked against the contract."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

from .contract import Contract

# Takes an API path and its query, returns the decoded JSON.
Get = Callable[[str, dict], dict]


@dataclass
class Consumer:
    table: str
    columns: list[str]  # contracted names of the columns it reads
    listed: bool


@dataclass
class Lineage:
    consumers: list[Consumer]
    not_seen: list[str]  # listed in the contract, but absent from lineage


def full_name(name: str, beside: str) -> str:
    """Complete a bare table name with the catalog and schema of the table it sits beside."""
    parts = name.split(".")
    return ".".join([*beside.split(".")[: 3 - len(parts)], *parts]).lower()


def _table_name(info: dict) -> str:
    return ".".join(str(info.get(k, "")) for k in ("catalog_name", "schema_name", "name")).lower()


def find_consumers(get: Get, contract: Contract, old: str, new: str) -> Lineage:
    """Tables one step downstream of `old`. The replacement table itself does not count."""
    found = get("/api/2.0/lineage-tracking/table-lineage", {"table_name": old})
    tables = {
        _table_name(d["tableInfo"]) for d in found.get("downstreams", []) if d.get("tableInfo")
    }
    reads: dict[str, set[str]] = {t: set() for t in tables}
    for column in contract.columns:
        found = get(
            "/api/2.0/lineage-tracking/column-lineage",
            {"table_name": old, "column_name": column.old},
        )
        for d in found.get("downstream_cols", []):
            info = {
                "catalog_name": d.get("catalog_name"),
                "schema_name": d.get("schema_name"),
                "name": d.get("table_name"),
            }
            reads.setdefault(_table_name(info), set()).add(column.name)

    ignore = {old.lower(), new.lower()}
    listed = {full_name(n, old) for n in contract.downstream}
    order = [c.name for c in contract.columns]
    return Lineage(
        consumers=[
            Consumer(t, sorted(cols, key=order.index), t in listed)
            for t, cols in sorted(reads.items())
            if t not in ignore
        ],
        not_seen=sorted(listed - set(reads)),
    )


def wait_for_consumers(
    get: Get,
    contract: Contract,
    old: str,
    new: str,
    wait_seconds: float,
    pause: float = 15,
) -> Lineage:
    """Lineage arrives late. Wait until every listed table shows up, or the time runs out."""
    deadline = time.monotonic() + wait_seconds
    while True:
        lineage = find_consumers(get, contract, old, new)
        if not lineage.not_seen or time.monotonic() >= deadline:
            return lineage
        time.sleep(min(pause, max(0.0, deadline - time.monotonic())))
