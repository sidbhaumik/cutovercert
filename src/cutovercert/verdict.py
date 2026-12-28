"""Turn evidence into checks, and checks into a verdict. Fixed rules only."""

from __future__ import annotations

from dataclasses import dataclass

from .compare import Comparison
from .contract import Contract
from .impact import Impact
from .lineage import Lineage

READY = "READY FOR SIGN-OFF"
PENDING = "NEEDS ACCEPTANCE"
KEEP_RUNNING = "KEEP RUNNING"  # a parallel run with no defects, but not enough days yet
BLOCK = "BLOCK"


@dataclass
class Check:
    name: str
    passed: bool
    found: str
    limit: str
    column: str | None = None
    pending: bool = False  # not a defect: waiting for the consumer to accept a correction
    fix: str | None = None  # the correction this check is about
    waiting: bool = False  # not a defect: needs more days of data

    @property
    def failed(self) -> bool:
        return not (self.passed or self.pending or self.waiting)


def pct(rate: float) -> str:
    """A percentage that never rounds a real difference away to 0% or 100%."""
    if 0 < rate < 0.0001:
        return "<0.01%"
    if 0.9999 < rate < 1:
        return ">99.99%"
    return f"{rate:.2%}"


def simple_test_passes(contract: Contract, comparison: Comparison) -> bool:
    """The familiar test: row counts agree, and every column matches, at the agreed rate."""
    rate, k = contract.limits.simple_match_rate, comparison.keys
    counts_agree = min(k.old_rows, k.new_rows) >= rate * max(k.old_rows, k.new_rows)
    return k.matched > 0 and counts_agree and all(c.match_rate >= rate for c in comparison.columns)


def adjusted_test_passes(contract: Contract, comparison: Comparison) -> bool:
    """A stronger baseline: the same test, but differences the contract explains are allowed."""
    rate, k = contract.limits.simple_match_rate, comparison.keys
    old_rows = k.old_rows - k.old_duplicate_keys if contract.legacy_duplicates else k.old_rows
    counts_agree = min(old_rows, k.new_rows) >= rate * max(old_rows, k.new_rows)
    return (
        k.matched > 0
        and counts_agree
        and all(1 - c.unexplained_rate >= rate for c in comparison.columns)
    )


def lineage_checks(lineage: Lineage) -> list[Check]:
    checks = []
    unlisted = [c.table for c in lineage.consumers if not c.listed]
    checks.append(
        Check(
            "Every downstream table is listed",
            not unlisted,
            ("Not in the contract: " + ", ".join(unlisted))
            if unlisted
            else f"{len(lineage.consumers)} found, all listed",
            "None unlisted",
        )
    )
    checks.append(
        Check(
            "Lineage is complete enough to trust",
            not lineage.not_seen,
            ("Listed but not seen: " + ", ".join(lineage.not_seen))
            if lineage.not_seen
            else "Every listed table was seen",
            "All listed tables seen",
        )
    )
    return checks


def run_checks(
    contract: Contract, cmp: Comparison, impact: Impact | None, lineage: Lineage | None = None
) -> list[Check]:
    lim = contract.limits
    k = cmp.keys
    checks = []

    same = len(cmp.old_snapshots) == 1 and cmp.old_snapshots == cmp.new_snapshots
    found = cmp.old_snapshots[0] if same else f"old {cmp.old_snapshots}, new {cmp.new_snapshots}"
    checks.append(Check("Same single snapshot", same, found, "One shared date"))

    unlisted = [f"old.{n}" for n in cmp.unlisted_old] + [f"new.{n}" for n in cmp.unlisted_new]
    checks.append(
        Check(
            "Every column accounted for",
            not unlisted,
            ", ".join(unlisted) or "All listed",
            "None unlisted",
        )
    )

    if lineage:
        checks += lineage_checks(lineage)

    problems = {
        "null keys": k.old_null_keys + k.new_null_keys,
        "unresolved duplicate keys in old": k.old_unresolved_duplicates,
        "duplicate keys in new": k.new_duplicate_keys,
        "missing from new": k.missing_from_new,
        "extra in new": k.extra_in_new,
    }
    bad = [f"{n:,} {label}" for label, n in problems.items() if n]
    checks.append(
        Check(
            "Keys match one to one",
            not bad and k.matched > 0,
            "; ".join(bad) or f"{k.matched:,} matched",
            "No exceptions",
        )
    )

    corrections = [
        (x.legacy_fix, r.corrected, f"{r.corrected:,} values corrected in {x.name}")
        for x, r in zip(contract.columns, cmp.columns, strict=True)
        if x.legacy_fix
    ]
    if contract.legacy_duplicates:
        n = k.old_duplicate_keys - k.old_unresolved_duplicates
        corrections.append((contract.legacy_duplicates, n, f"{n:,} duplicated keys resolved"))
    for fix, count, found in corrections:
        if count:
            who = (fix.accepted_by or "").strip()
            checks.append(
                Check(
                    f"{fix.id}: correction to the old table accepted",
                    bool(who),
                    f"{found}. " + (f"Accepted by {who}" if who else "Not yet accepted"),
                    "Accepted by the consumer",
                    pending=not who,
                    fix=fix.id,
                )
            )

    for spec, col in zip(contract.columns, cmp.columns, strict=True):
        limit = contract.limit_for(spec)
        checks.append(
            Check(
                f"{col.name}: unexplained differences",
                col.unexplained_rate <= limit,
                f"{pct(col.unexplained_rate)} ({col.unexplained:,} rows)",
                f"At most {pct(limit)}",
                col.name,
            )
        )
        worst = col.worst_segment
        if worst:
            # A column that allows nothing overall allows nothing in a segment either.
            limit = lim.segment_unexplained_rate if limit else 0
            checks.append(
                Check(
                    f"{col.name}: worst segment",
                    worst.rate <= limit,
                    f"{pct(worst.rate)} in {worst.label}" if worst.unexplained else "None",
                    f"At most {pct(limit)}",
                    col.name,
                )
            )

    if impact is None:
        checks.append(
            Check("Downstream decisions", False, "Model was not run", "Model must be run")
        )
        return checks
    checks.append(
        Check(
            "Decisions changed, all causes",
            impact.total.rate <= lim.decision_change_rate,
            f"{pct(impact.total.rate)} ({impact.total.changed:,} customers)",
            f"At most {pct(lim.decision_change_rate)}",
        )
    )
    checks.append(
        Check(
            "Decisions changed by defects",
            impact.unexplained.rate <= lim.unexplained_decision_change_rate,
            f"{pct(impact.unexplained.rate)} ({impact.unexplained.changed:,} customers)",
            f"At most {pct(lim.unexplained_decision_change_rate)}",
        )
    )
    worst = impact.worst_segment
    if worst:
        checks.append(
            Check(
                "Decisions changed by defects: worst segment",
                worst.rate <= lim.segment_unexplained_decision_change_rate,
                f"{pct(worst.rate)} in {worst.label}" if worst.unexplained else "None",
                f"At most {pct(lim.segment_unexplained_decision_change_rate)}",
            )
        )
    return checks


def verdict(checks: list[Check]) -> str:
    if not checks or any(c.failed for c in checks):
        return BLOCK
    if any(c.waiting for c in checks):
        return KEEP_RUNNING
    return PENDING if any(c.pending for c in checks) else READY
