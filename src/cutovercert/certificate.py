"""Run a certification and write it up as one page of HTML and a JSON record."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from html import escape
from pathlib import Path

from .compare import Comparison, compare
from .contract import Contract
from .impact import Decide, Impact, measure_impact
from .lineage import Lineage
from .verdict import (
    KEEP_RUNNING,
    PENDING,
    READY,
    Check,
    pct,
    run_checks,
    simple_test_passes,
    verdict,
)


@dataclass
class Certificate:
    contract: Contract
    comparison: Comparison
    impact: Impact | None
    checks: list[Check]
    verdict: str
    simple_test_passes: bool
    issued_at: str
    lineage: Lineage | None = None
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    versions: dict | None = None  # Delta versions compared, when the tables have them

    @property
    def failed(self) -> list[Check]:
        return [c for c in self.checks if c.failed]

    @property
    def pending(self) -> list[Check]:
        return [c for c in self.checks if c.pending]

    @property
    def failed_columns(self) -> list[str]:
        return sorted({c.column for c in self.failed if c.column})


def certify(
    contract: Contract,
    old,
    new,
    decide: Decide | None = None,
    lineage: Lineage | None = None,
    versions: dict | None = None,
) -> Certificate:
    cmp = compare(contract, old, new)
    try:
        impact = measure_impact(contract, cmp, decide) if decide and cmp.keys.matched else None
    finally:
        if cmp.joined.is_cached:
            cmp.joined.unpersist()
    checks = run_checks(contract, cmp, impact, lineage)
    return Certificate(
        contract=contract,
        comparison=cmp,
        impact=impact,
        checks=checks,
        verdict=verdict(checks),
        simple_test_passes=simple_test_passes(contract, cmp),
        issued_at=datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        lineage=lineage,
        versions=versions,
    )


def summary(cert: Certificate) -> str:
    impact = cert.impact
    if cert.verdict == PENDING:
        return (
            "No defects found. The new table corrects errors in the old one, and the consumer still "
            f"has to accept {len(cert.pending)} of those corrections."
        )
    if cert.verdict == READY:
        text = (
            "Every difference between the tables is equivalent, an approved change or an accepted "
            "correction to the old table."
        )
        if impact:
            text += (
                f" Approved changes move {impact.approved.changed:,} of {impact.rows:,} decisions, "
                f"and corrections move {impact.corrected.changed:,}."
            )
        return text
    lead = (
        "Every column matches the old table at the agreed rate, so a simple match test would pass this table. "
        if cert.simple_test_passes
        else ""
    )
    columns = cert.failed_columns
    text = lead + f"{len(cert.failed)} of {len(cert.checks)} checks failed"
    text += f", involving {', '.join(columns)}." if columns else "."
    unlisted = [c.table for c in cert.lineage.consumers if not c.listed] if cert.lineage else []
    if unlisted:
        text += f" Not in the contract, but reading the old table: {', '.join(unlisted)}."
    if impact and impact.unexplained.changed:
        u = impact.unexplained
        text += (
            f" Defects would change {u.changed:,} customer decisions: "
            f"{u.gained:,} newly selected and {u.lost:,} dropped."
        )
    return text


def to_dict(cert: Certificate) -> dict:
    c = cert.comparison
    return {
        "certificate_id": cert.id,
        "verdict": cert.verdict,
        "issued_at": cert.issued_at,
        "summary": summary(cert),
        "contract": {
            "name": cert.contract.name,
            "consumer": cert.contract.consumer,
            "old_table": cert.contract.old_table,
            "new_table": cert.contract.new_table,
            "sha256": cert.contract.sha256,
        },
        "versions": cert.versions,
        "lineage": asdict(cert.lineage) if cert.lineage else None,
        "snapshots": {"old": c.old_snapshots, "new": c.new_snapshots},
        "simple_match_test": "pass" if cert.simple_test_passes else "fail",
        "checks": [asdict(x) for x in cert.checks],
        "keys": asdict(c.keys),
        "columns": [asdict(x) for x in c.columns],
        "impact": asdict(cert.impact) if cert.impact else None,
    }


CSS = """
:root{--ink:#17212b;--muted:#5b6773;--line:#dce1e6;--ok:#17693f;--bad:#a3231f;--wait:#8a5a00}
*{box-sizing:border-box}
body{margin:0;background:#eef1f4;color:var(--ink);font:15px/1.5 system-ui,sans-serif}
main{max-width:920px;margin:32px auto;padding:40px 48px;background:#fff;border:1px solid var(--line)}
h1{font-size:22px;margin:0}h2{font-size:16px;margin:32px 0 8px}
p{margin:6px 0}.muted{color:var(--muted)}
.verdict{margin:24px 0;padding:18px 22px;color:#fff;background:var(--bad)}
.verdict.ok{background:var(--ok)}.verdict.pending{background:var(--wait)}
.verdict strong{display:block;font-size:26px;line-height:1.25}.verdict p{margin:8px 0 0}
.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;font-size:14px}
th,td{padding:7px 14px 7px 0;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}
th{color:var(--muted);font-weight:600}
.n{text-align:right;font-variant-numeric:tabular-nums}
.pass{color:var(--ok);font-weight:600}.fail{color:var(--bad);font-weight:700}.wait{color:var(--wait);font-weight:700}
.sign{display:grid;grid-template-columns:1fr 1fr;gap:36px;margin-top:44px}
.sign div{border-top:1px solid var(--ink);padding-top:6px}
code{font-size:13px;overflow-wrap:anywhere}
@media(max-width:640px){main{margin:0;padding:24px 18px;border:0}.sign{grid-template-columns:1fr}}
@media print{body{background:#fff}main{margin:0;padding:0;border:0;max-width:none}
.verdict{-webkit-print-color-adjust:exact;print-color-adjust:exact}tr{break-inside:avoid}}
"""


def _table(head: list[tuple[str, bool]], rows: list[list[str]]) -> str:
    """Cells must already be safe HTML. The flag marks a numeric column."""
    cls = [' class="n"' if numeric else "" for _, numeric in head]
    top = "".join(f"<th{k}>{escape(h)}</th>" for (h, _), k in zip(head, cls, strict=True))
    body = "".join(
        "<tr>" + "".join(f"<td{k}>{v}</td>" for v, k in zip(r, cls, strict=True)) + "</tr>"
        for r in rows
    )
    return f'<div class="scroll"><table><thead><tr>{top}</tr></thead><tbody>{body}</tbody></table></div>'


def _short(value: str | None) -> str:
    """Trim floating-point noise for display. The JSON keeps the full value."""
    if value is None:
        return "null"
    whole, dot, decimals = value.partition(".")
    if dot and len(decimals) > 4 and whole.lstrip("-").isdigit() and decimals.isdigit():
        return f"{float(value):.4f}"
    return value


def checks_section(checks: list[Check]) -> str:
    e = escape
    status = {True: '<span class="pass">Pass</span>', False: '<span class="fail">Fail</span>'}
    accept = '<span class="wait">Accept?</span>'
    more = '<span class="wait">Needs more days</span>'
    # Passing column checks are summed up in one line; the column evidence and the JSON have them all.
    shown = [x for x in checks if not x.passed or not x.column]
    hidden = len(checks) - len(shown)
    note = f'<p class="muted">{hidden} column checks also passed.</p>' if hidden else ""
    rows = [
        [
            e(x.name),
            e(x.found),
            e(x.limit),
            accept if x.pending else more if x.waiting else status[x.passed],
        ]
        for x in sorted(shown, key=lambda x: x.passed)
    ]
    head = [("Check", False), ("Found", False), ("Limit", False), ("Result", False)]
    return f"<h2>Checks</h2>{_table(head, rows)}{note}"


def lineage_section(lineage: Lineage | None) -> str:
    e = escape
    if not lineage:
        return ""
    return (
        "<h2>Who reads the old table</h2>"
        + _table(
            [("Table", False), ("Contracted columns it reads", False), ("In contract", False)],
            [
                [
                    e(x.table),
                    e(", ".join(x.columns) or "None"),
                    "Yes" if x.listed else '<span class="fail">No</span>',
                ]
                for x in lineage.consumers
            ],
        )
        + '<p class="muted">Found in Unity Catalog lineage, one step downstream. Reads from outside '
        "Databricks do not appear there.</p>"
    )


def examples_section(cmp: Comparison, title: str = "<h2>Unexplained examples</h2>") -> str:
    e = escape
    rows = [
        [e(x.name), e(str(r["key"])), e(_short(r["should_be"])), e(_short(r["is"]))]
        for x in cmp.columns
        for r in x.examples
    ]
    head = [("Column", False), ("Key", False), ("Should be", True), ("Is", True)]
    return title + _table(head, rows) if rows else ""


def agreed_section(c: Contract) -> str:
    """What the contract already allows: approved changes, and corrections to the old table."""
    e = escape
    parts = []
    changes = [
        [
            e(x.approved_change.id),
            e(x.name),
            e(x.approved_change.reason),
            f"<code>{e(x.approved_change.expected)}</code>",
        ]
        for x in c.columns
        if x.approved_change
    ]
    if changes:
        parts.append(
            "<h2>Approved changes</h2>"
            + _table(
                [
                    ("ID", False),
                    ("Column", False),
                    ("Reason", False),
                    ("New value must equal", False),
                ],
                changes,
            )
        )

    fixes = [
        [e(f.id), e(where), e(f.reason), e((f.accepted_by or "").strip() or "Not yet")]
        for f, where in [(x.legacy_fix, x.name) for x in c.columns]
        + [(c.legacy_duplicates, "duplicate rows")]
        if f
    ]
    if fixes:
        parts.append(
            "<h2>Corrections to the old table</h2>"
            + _table(
                [("ID", False), ("Where", False), ("Reason", False), ("Accepted by", False)], fixes
            )
        )
    return "".join(parts)


def document(cert, text: str, body: str, scope: str) -> str:
    """The page around the evidence. `body` must already be safe HTML."""
    e, c = escape, cert.contract
    versions = ""
    if cert.versions:
        versions = f" Delta versions: old {cert.versions['old']}, new {cert.versions['new']}."
    tone = {READY: " ok", PENDING: " pending", KEEP_RUNNING: " pending"}.get(cert.verdict, "")
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{e(cert.verdict)}: {e(c.name)}</title><style>{CSS}</style></head><body><main>
<h1>{e(c.name)}</h1>
<p class="muted">{e(c.old_table)} to {e(c.new_table)}, for {e(c.consumer)}</p>
<div class="verdict{tone}"><strong>{e(cert.verdict)}</strong><p>{e(text)}</p></div>
{body}
<h2>What this does not prove</h2>
<p>Matching the old table does not show the old table was right. This covers only the columns, segments and model
in the contract, for {e(scope)}.</p>
<div class="sign"><div>Table owner, date</div><div>Consumer, date</div></div>
<p class="muted" style="margin-top:32px">{e(c.mapping_note)} Certificate <code>{e(cert.id)}</code>, issued {e(cert.issued_at)}.{e(versions)} Contract <code>{e(c.sha256)}</code></p>
</main></body></html>
"""


def to_html(cert: Certificate) -> str:
    c, cmp, impact = cert.contract, cert.comparison, cert.impact
    e = escape
    checks = checks_section(cert.checks)

    def worst(col) -> str:
        s = col.worst_segment
        return f"{e(s.label)} ({pct(s.rate)})" if s and s.unexplained else "None"

    columns = _table(
        [
            ("Column", False),
            ("Matches old", True),
            ("Expected", True),
            ("Corrected", True),
            ("Unexplained", True),
            ("Worst segment", False),
        ],
        [
            [
                e(x.name),
                pct(x.match_rate),
                f"{x.expected:,}",
                f"{x.corrected:,}",
                f"{x.unexplained:,}",
                worst(x),
            ]
            for x in cmp.columns
        ],
    )

    parts = [f"{checks}<h2>Column evidence</h2>{columns}"]
    if impact:
        rows = [
            [label, f"{s.changed:,}", pct(s.rate), f"{s.gained:,}", f"{s.lost:,}"]
            for label, s in (
                ("Corrections to the old table", impact.corrected),
                ("Approved changes", impact.approved),
                ("Defects", impact.unexplained),
                ("Net effect of switching", impact.total),
            )
        ]
        parts.append(
            f"<h2>Effect on {e(c.consumer)}</h2>"
            f"<p>The model selects {impact.selected_old:,} of {impact.rows:,} customers on the old table "
            f"and {impact.selected_new:,} on the new one.</p>"
            + _table(
                [
                    ("Cause", False),
                    ("Decisions changed", True),
                    ("Rate", True),
                    ("Newly selected", True),
                    ("Dropped", True),
                ],
                rows,
            )
        )
    parts.append(lineage_section(cert.lineage))
    parts.append(examples_section(cmp))
    parts.append(agreed_section(c))

    simple = "would pass" if cert.simple_test_passes else "would fail"
    intro = (
        "<p>A simple test, with row counts and every column matching the old table at "
        f"{pct(c.limits.simple_match_rate)} or better, <b>{simple}</b> this table.</p>"
    )
    scope = f"the snapshot {', '.join(cmp.old_snapshots)}"
    return document(cert, summary(cert), intro + "".join(parts), scope)


def evidence_sha256(page: bytes, record: bytes) -> str:
    """One fingerprint for both files. The sign-off app recomputes it before anyone signs."""
    return hashlib.sha256(
        hashlib.sha256(page).digest() + hashlib.sha256(record).digest()
    ).hexdigest()


def write_files(page: str, record: dict, folder: Path) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "certificate.json").write_text(json.dumps(record, indent=2) + "\n")
    path = folder / "certificate.html"
    path.write_text(page)
    return path


def write(cert: Certificate, folder: Path) -> Path:
    return write_files(to_html(cert), to_dict(cert), folder)
