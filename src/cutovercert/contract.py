"""The agreement between the table's owner and one consumer, loaded from YAML."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field, fields
from pathlib import Path

import yaml

from .review import approvers, unapproved


class ContractError(ValueError):
    """The contract is incomplete or contradicts itself."""


@dataclass(frozen=True)
class ApprovedChange:
    id: str
    reason: str
    expected: str  # Spark SQL over the old table: what the new value should be


@dataclass(frozen=True)
class LegacyFix:
    """A bug in the old table that the new table corrects."""

    id: str
    reason: str
    affected_when: str  # Spark SQL over the old table: which rows are wrong
    correct_value: str  # Spark SQL over the old table: what they should have been
    accepted_by: str | None = None


@dataclass(frozen=True)
class LegacyDuplicates:
    """Repeated keys in the old table, and the rule for which row is the real one."""

    id: str
    reason: str
    keep_latest: str  # old-table column; the row with the highest value is kept
    accepted_by: str | None = None


@dataclass(frozen=True)
class Column:
    name: str
    old: str
    new: str
    new_as_old: str | None = None  # Spark SQL over the new table, giving the old table's terms
    value_map: dict | None = None  # old code -> new code
    tolerance: float = 0.0
    unexplained_rate: float | None = None
    approved_change: ApprovedChange | None = None
    legacy_fix: LegacyFix | None = None


@dataclass(frozen=True)
class Limits:
    simple_match_rate: float
    unexplained_rate: float
    segment_unexplained_rate: float
    decision_change_rate: float
    unexplained_decision_change_rate: float
    segment_unexplained_decision_change_rate: float


@dataclass(frozen=True)
class Contract:
    name: str
    consumer: str
    old_table: str
    new_table: str
    key: dict
    snapshot: dict
    segments: list[str]
    limits: Limits
    columns: list[Column]
    retired_columns: list[str] = field(default_factory=list)
    added_columns: list[str] = field(default_factory=list)
    legacy_duplicates: LegacyDuplicates | None = None
    downstream: list[str] = field(default_factory=list)  # tables known to read the old table
    mapping_review: dict | None = None  # present when a model suggested the mappings
    sha256: str = ""

    @property
    def mapping_note(self) -> str:
        if not self.mapping_review:
            return ""
        people = ", ".join(approvers({"mapping_review": self.mapping_review}))
        by = self.mapping_review.get("suggested_by", "a model")
        return f"Column mappings were suggested by {by} and approved by {people}."

    def limit_for(self, column: Column) -> float:
        if column.unexplained_rate is None:
            return self.limits.unexplained_rate
        return column.unexplained_rate


def _build(cls, data, where: str):
    if not isinstance(data, dict):
        raise ContractError(f"{where}: expected a set of named fields")
    unknown = set(data) - {f.name for f in fields(cls)}
    if unknown:
        raise ContractError(f"{where}: unknown field(s) {', '.join(sorted(map(str, unknown)))}")
    try:
        return cls(**data)
    except TypeError as e:
        raise ContractError(f"{where}: {e}") from None


def parse_contract(text: str) -> Contract:
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise ContractError("contract: expected a set of named fields")
    if raw.get("mapping_review") is not None:
        waiting = unapproved(raw)
        if waiting:
            raise ContractError(
                f"This is a draft. A person still has to approve: {', '.join(waiting)}. "
                "Run `cutovercert review` on it"
            )

    columns = []
    for item in raw.get("columns") or []:
        item = dict(item)
        where = f"column {item.get('name', '?')}"
        if item.get("approved_change") is not None:
            item["approved_change"] = _build(ApprovedChange, item["approved_change"], where)
        if item.get("legacy_fix") is not None:
            item["legacy_fix"] = _build(LegacyFix, item["legacy_fix"], where)
        columns.append(_build(Column, item, where))
    limits = _build(Limits, raw.get("limits"), "limits")
    if raw.get("legacy_duplicates") is not None:
        raw["legacy_duplicates"] = _build(
            LegacyDuplicates, raw["legacy_duplicates"], "legacy_duplicates"
        )
    contract = _build(
        Contract,
        raw
        | {
            "columns": columns,
            "limits": limits,
            "sha256": hashlib.sha256(text.encode()).hexdigest(),
        },
        "contract",
    )

    if not columns:
        raise ContractError("contract: list at least one column")
    names = [c.name for c in columns]
    if len(set(names)) != len(names):
        raise ContractError("contract: column names must be unique")
    for side in ("key", "snapshot"):
        if set(getattr(contract, side) or {}) != {"old", "new"}:
            raise ContractError(f"{side}: give both an old and a new column")
    if "history" in names:
        raise ContractError("contract: the column name history is reserved")
    missing = set(contract.segments) - set(names)
    if missing:
        raise ContractError(f"segments: not contracted columns: {', '.join(sorted(missing))}")
    rates = [(f.name, getattr(limits, f.name)) for f in fields(Limits)]
    rates += [(c.name, contract.limit_for(c)) for c in columns]
    for name, rate in rates:
        if isinstance(rate, bool) or not isinstance(rate, int | float) or not 0 <= rate <= 1:
            raise ContractError(f"{name}: a rate must be a number between 0 and 1")
    for c in columns:
        if c.approved_change and c.legacy_fix:
            raise ContractError(f"column {c.name}: use approved_change or legacy_fix, not both")
        if c.value_map and c.new_as_old:
            raise ContractError(f"column {c.name}: use value_map or new_as_old, not both")
        if c.value_map and len(set(c.value_map.values())) != len(c.value_map):
            raise ContractError(f"column {c.name}: two old codes map to the same new code")
    return contract


def load_contract(path: str | Path) -> Contract:
    return parse_contract(Path(path).read_text())
