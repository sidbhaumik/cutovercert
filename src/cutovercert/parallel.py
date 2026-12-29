"""Certify several days of a parallel run together.

Each day is certified exactly as it would be on its own. This module judges the days as a sequence:
enough clean days in a row, a month end among them, data on time, and no difference growing towards
its limit.
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from html import escape
from pathlib import Path
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from scipy import stats

from .certificate import (
    Certificate,
    _table,
    agreed_section,
    certify,
    checks_section,
    document,
    examples_section,
    lineage_section,
    to_dict,
    write_files,
)
from .contract import Arrival, Contract, ContractError
from .impact import Decide
from .lineage import Lineage
from .verdict import BLOCK, KEEP_RUNNING, PENDING, READY, Check, lineage_checks, pct, verdict

DAY = timedelta(days=1)
DRIFT_CONFIDENCE = 0.999  # one-sided: how sure a trend must be before it can block


@dataclass
class Day:
    day: date
    certificate: Certificate | None = None  # None when one of the tables has no rows for the day
    missing: str = ""
    arrived: datetime | None = None
    deadline: datetime | None = None

    @property
    def clean(self) -> bool:
        """No defects. A correction still waiting to be accepted does not count against the day."""
        return bool(self.certificate) and self.certificate.verdict in (READY, PENDING)

    @property
    def late_by(self) -> timedelta | None:
        """Negative when early. None when there is no deadline or no load time."""
        return self.arrived - self.deadline if self.arrived and self.deadline else None

    @property
    def on_time(self) -> bool:
        return not self.deadline or (self.late_by is not None and self.late_by <= timedelta(0))


@dataclass
class Trend:
    """One difference rate over the latest days."""

    label: str
    column: str | None  # None for decisions
    limit: float
    rates: list[float]
    rows: int  # the fewest rows on any of the days
    slope: float = 0.0  # change per day
    level: float = 0.0  # fitted rate on the last day
    crosses_in: float | None = (
        None  # days until the limit, set only when the rise is certain enough
    )

    @property
    def where(self) -> str:
        return self.label.partition(" in ")[2] or "Overall"

    @property
    def share_of_limit(self) -> float:
        return self.rates[-1] / self.limit


@dataclass
class ParallelCertificate:
    contract: Contract
    days: list[Day]
    streak: list[Day]
    trends: list[Trend]
    checks: list[Check]
    verdict: str
    issued_at: str
    earliest: date | None  # when still too short: the first day that could complete the run
    lineage: Lineage | None = None
    versions: dict | None = None
    id: str = field(default_factory=lambda: uuid.uuid4().hex)

    @property
    def failed(self) -> list[Check]:
        return [c for c in self.checks if c.failed]

    @property
    def pending(self) -> list[Check]:
        return [c for c in self.checks if c.pending]

    @property
    def bad_days(self) -> list[Day]:
        return [d for d in self.days if not d.clean]

    @property
    def simple_test_passes(self) -> bool:
        return all(d.certificate and d.certificate.simple_test_passes for d in self.days)

    @property
    def failed_columns(self) -> list[str]:
        if self.verdict != BLOCK:  # an older bad day may lie outside the days that count
            return []
        columns = {c.column for c in self.failed if c.column}
        for d in self.bad_days:
            columns |= set(d.certificate.failed_columns) if d.certificate else set()
        return sorted(columns)


def is_month_end(day: date) -> bool:
    return (day + DAY).day == 1


def _month_end_on_or_after(day: date) -> date:
    while not is_month_end(day):
        day += DAY
    return day


def _month_end_on_or_before(day: date) -> date:
    return day if is_month_end(day) else day.replace(day=1) - DAY


def _day_of(column: str):
    return F.col(column).cast("date")


def _days_in(df: DataFrame, column: str) -> tuple[set[date], int]:
    """The days in a table, and how many rows have no day."""
    rows = df.groupBy(_day_of(column).alias("day")).count().collect()
    return {r["day"] for r in rows if r["day"]}, sum(r["count"] for r in rows if not r["day"])


def _deadline(rule: Arrival, day: date) -> datetime:
    at = time.fromisoformat(rule.deadline)
    return datetime.combine(day + rule.days_after * DAY, at, ZoneInfo(rule.timezone))


def _arrivals(new: DataFrame, contract: Contract, start: date) -> dict[date, datetime | None]:
    """When the last row of each day was loaded. None if any row has no load time."""
    rule = contract.parallel_run.arrival
    types = {n.lower(): t for n, t in new.dtypes}
    kind = types.get(rule.column.lower())
    if kind not in ("timestamp", "timestamp_ntz"):
        raise ContractError(
            f"parallel_run: arrival column {rule.column} must be a timestamp in the new table, "
            f"but is {kind or 'missing'}"
        )
    loaded = F.col(rule.column)
    # A plain timestamp is a moment in time. One without a timezone is read in the contract's.
    value = F.unix_micros(loaded) if kind == "timestamp" else loaded.cast("string")
    day = _day_of(contract.snapshot["new"])
    rows = (
        new.where(day >= F.lit(start))
        .groupBy(day.alias("day"))
        .agg(F.max(value).alias("last"), F.count(F.when(loaded.isNull(), 1)).alias("unknown"))
        .collect()
    )
    zone = ZoneInfo(rule.timezone)
    out: dict[date, datetime | None] = {}
    for r in rows:
        if r["unknown"] or r["last"] is None:
            out[r["day"]] = None
        elif kind == "timestamp":
            moment = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=r["last"])
            out[r["day"]] = moment.astimezone(zone)
        else:
            out[r["day"]] = datetime.fromisoformat(r["last"]).replace(tzinfo=zone)
    return out


def _measures(contract: Contract, cert: Certificate) -> dict[tuple, tuple[float, int, float]]:
    """Every rate with a limit above zero: (column or None, where) -> (rate, rows, limit)."""
    lim = contract.limits
    out = {}
    for spec, col in zip(contract.columns, cert.comparison.columns, strict=True):
        if limit := contract.limit_for(spec):
            out[spec.name, ""] = col.unexplained_rate, col.rows, limit
            for s in col.segments:
                out[spec.name, s.label] = s.rate, s.rows, lim.segment_unexplained_rate
    if cert.impact:
        i = cert.impact
        out[None, ""] = i.unexplained.rate, i.rows, lim.unexplained_decision_change_rate
        for s in i.segments:
            out[None, s.label] = s.rate, s.rows, lim.segment_unexplained_decision_change_rate
    return {k: v for k, v in out.items() if v[2]}


def fit_trend(trend: Trend, horizon: int) -> Trend:
    """Fit a straight line. `crosses_in` is set only if the rise is real and reaches the limit in time.

    A handful of points says little about its own noise, so the uncertainty is never taken to be less
    than what the number of rows alone would cause.
    """
    n = len(trend.rates)
    trend.level = trend.rates[-1]
    if n < 3 or max(trend.rates) == min(trend.rates):
        return trend
    line = stats.linregress(range(n), trend.rates)
    trend.slope = float(line.slope)
    trend.level = float(line.intercept + line.slope * (n - 1))
    mean = sum(trend.rates) / n
    spread = n * (n * n - 1) / 12  # sum of squared distances of 0..n-1 from their middle
    from_counting = math.sqrt(mean * (1 - mean) / trend.rows / spread)
    error = max(float(line.stderr), from_counting)
    real = trend.slope > float(stats.norm.ppf(DRIFT_CONFIDENCE)) * error
    if real and trend.level + trend.slope * horizon > trend.limit:
        trend.crosses_in = max(0.0, (trend.limit - trend.level) / trend.slope)
    return trend


def find_trends(contract: Contract, days: list[Day], horizon: int) -> list[Trend]:
    """Trends for every rate present on all of the days, the most urgent first."""
    daily = [_measures(contract, d.certificate) for d in days]
    out = []
    for key in daily[0]:
        if all(key in m for m in daily):
            column, where = key
            label = (column or "Decisions changed by defects") + (f" in {where}" if where else "")
            rates = [m[key][0] for m in daily]
            rows = min(m[key][1] for m in daily)
            out.append(fit_trend(Trend(label, column, daily[0][key][2], rates, rows), horizon))
    return sorted(
        out,
        key=lambda t: (t.crosses_in is None, t.crosses_in or 0, -t.share_of_limit),
    )


def _duration(gap: timedelta) -> str:
    minutes = round(abs(gap).total_seconds() / 60)
    hours, minutes = divmod(minutes, 60)
    return " ".join([f"{hours} h"] * bool(hours) + [f"{minutes} min"] * bool(minutes or not hours))


def _about(days: float) -> str:
    n = max(1, round(days))
    return f"about {n} {'day' if n == 1 else 'days'}"


def _listed(days: list[Day]) -> str:
    shown = ", ".join(str(d.day) for d in days[:5])
    return shown + (f" and {len(days) - 5} more" if len(days) > 5 else "")


def _run_checks(
    contract: Contract, days: list[Day], streak: list[Day], trends: list[Trend], undated: int
) -> tuple[list[Check], date | None]:
    rule = contract.parallel_run
    bad = [d for d in days if not d.clean]
    checks = [
        Check(
            "Every row has a snapshot date",
            not undated,
            f"{undated:,} rows without one" if undated else "All dated",
            "No exceptions",
        )
    ]

    enough = len(streak) >= rule.clean_days
    if len(streak) == 0:
        found = "None: the latest day is not clean"
    else:
        found = f"{len(streak)}, from {streak[0].day} to {streak[-1].day}"
    if bad and not enough:
        found += f". Not clean: {_listed(bad)}"
    checks.append(
        Check(
            "Clean days in a row, up to the latest",
            enough,
            found,
            f"At least {rule.clean_days}",
            waiting=not enough and not bad,
        )
    )

    month_end = next((d.day for d in reversed(streak) if is_month_end(d.day)), None)
    if rule.include_month_end:
        found = str(month_end) if month_end else "None yet"
        if bad and not month_end:
            found = f"None. {_listed(bad)} broke the run"
        checks.append(
            Check(
                "A month end is among the clean days",
                bool(month_end),
                found,
                "At least one",
                waiting=not month_end and not bad,
            )
        )

    if rule.arrival:
        recent = [d for d in days[-rule.clean_days :] if d.certificate]
        late = [d for d in recent if not d.on_time]
        if late:
            found = "; ".join(
                f"{d.day}: "
                + (f"{_duration(d.late_by)} late" if d.arrived else "load time unknown")
                for d in late
            )
        elif recent:
            tightest = max(d.late_by for d in recent)
            found = f"{len(recent)} of {len(recent)} days. Closest: {_duration(tightest)} to spare"
        else:
            found = "No days to check"
        zone = rule.arrival.timezone
        after = {0: "the same day", 1: "the next day"}.get(
            rule.arrival.days_after, f"{rule.arrival.days_after} days later"
        )
        checks.append(
            Check(
                f"New table on time, latest {rule.clean_days} days",
                bool(recent) and not late,
                found,
                f"By {rule.arrival.deadline} {zone}, {after}",
            )
        )

    if rule.drift_horizon_days and enough:
        name, limit = (
            "No difference is growing towards its limit",
            f"None within {rule.drift_horizon_days} days",
        )
        growing = [t for t in trends if t.crosses_in is not None]
        # One line per column: the most urgent place comes first in `trends`.
        for column in dict.fromkeys(t.column for t in growing):
            same = [t for t in growing if t.column == column]
            t = same[0]
            also = f". Also growing in {len(same) - 1} other places" if len(same) > 1 else ""
            checks.append(
                Check(
                    f"{column}: differences growing"
                    if column
                    else "Decisions changed by defects: growing",
                    False,
                    f"{t.where}: {pct(t.rates[0])} to {pct(t.rates[-1])} in {len(t.rates)} days. "
                    f"At this pace it passes {pct(t.limit)} in {_about(t.crosses_in)}{also}",
                    f"Not within {rule.drift_horizon_days} days",
                    column,
                )
            )
        if not growing:
            checks.append(Check(name, True, f"{len(trends)} rates tracked, none growing", limit))

    # The same correction comes up every day; the consumer accepts it once.
    fixes: dict[str, Check] = {}
    for d in days:
        for c in d.certificate.checks if d.certificate else []:
            if c.fix:
                fixes[c.fix] = Check(**asdict(c) | {"found": f"On {d.day}, {c.found}"})
    checks += fixes.values()

    earliest = None
    if not bad and any(c.waiting for c in checks):
        first = streak[0].day
        earliest = max(first + (rule.clean_days - 1) * DAY, days[-1].day)
        if rule.include_month_end and not month_end:
            earliest = max(earliest, _month_end_on_or_after(first))
    return checks, earliest


def certify_run(
    contract: Contract,
    old: DataFrame,
    new: DataFrame,
    decide: Decide | None = None,
    lineage: Lineage | None = None,
    versions: dict | None = None,
    *,
    start: date | None = None,
    now: datetime | None = None,
    progress: Callable[[str], None] = lambda step: None,
) -> ParallelCertificate:
    """Certify the latest days of two tables that hold one snapshot per calendar day.

    The days are not a free choice, so nobody can pick a good week: they run up to the old table's
    latest day, and reach back as far as the contract needs. `start` can only add earlier days.
    """
    rule = contract.parallel_run
    if not rule:
        raise ContractError("parallel_run: the contract does not describe a parallel run")
    old_days, old_undated = _days_in(old, contract.snapshot["old"])
    new_days, new_undated = _days_in(new, contract.snapshot["new"])
    if not old_days or not new_days or min(new_days) > max(old_days):
        raise ValueError("The two tables have no day in common, so there is nothing to compare")

    end = max(old_days)
    # The newest day may simply not be due yet. Only a deadline can tell that apart from a failure.
    if (
        end not in new_days
        and rule.arrival
        and (now or datetime.now(UTC)) <= _deadline(rule.arrival, end)
        and end > min(new_days)
    ):
        end -= DAY
    first = end - (rule.clean_days - 1) * DAY
    if rule.include_month_end:
        first = min(first, _month_end_on_or_before(end))
    if start:
        first = min(first, start)
    first = max(first, min(new_days))  # the parallel run began with the new table's first day

    arrivals = _arrivals(new, contract, first) if rule.arrival else {}
    days = []
    day = first
    while day <= end:
        d = Day(day)
        if rule.arrival:
            d.arrived, d.deadline = arrivals.get(day), _deadline(rule.arrival, day)
        absent = [n for n, have in (("old", old_days), ("new", new_days)) if day not in have]
        if absent:
            d.missing = f"No rows in the {' or '.join(absent)} table"
        else:
            progress(f"Certifying {day}")
            d.certificate = certify(
                contract,
                old.where(_day_of(contract.snapshot["old"]) == F.lit(day)),
                new.where(_day_of(contract.snapshot["new"]) == F.lit(day)),
                decide,
            )
        days.append(d)
        day += DAY

    streak: list[Day] = []
    for d in reversed(days):
        if not d.clean:
            break
        streak.insert(0, d)
    trends = []
    if rule.drift_horizon_days and len(streak) >= rule.clean_days:
        trends = find_trends(contract, streak[-rule.clean_days :], rule.drift_horizon_days)
    checks, earliest = _run_checks(contract, days, streak, trends, old_undated + new_undated)
    if lineage:
        checks += lineage_checks(lineage)
    result = verdict(checks)
    return ParallelCertificate(
        contract=contract,
        days=days,
        streak=streak,
        trends=trends,
        checks=checks,
        verdict=result,
        issued_at=datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        earliest=earliest if result == KEEP_RUNNING else None,
        lineage=lineage,
        versions=versions,
    )


def summary(run: ParallelCertificate) -> str:
    n, first, last = len(run.streak), run.days[0].day, run.days[-1].day
    if run.verdict == KEEP_RUNNING:
        return (
            f"No defects in {n} {'day' if n == 1 else 'days'}, but that is not enough evidence yet. "
            f"The earliest day that could complete the run is {run.earliest}, if every day until "
            "then is clean."
        )
    if run.verdict in (READY, PENDING):
        ends = [d.day for d in run.streak if is_month_end(d.day)]
        text = f"{n} clean days in a row, from {run.streak[0].day} to {last}"
        text += f", including the month end {ends[-1]}." if ends else "."
        if run.verdict == PENDING:
            text += f" The consumer still has to accept {len(run.pending)} corrections to the old table."
        return text
    latest = run.days[-1].certificate
    text = "The latest day would pass on its own. " if latest and latest.verdict == READY else ""
    text += f"The run from {first} to {last} does not:"
    reasons = []
    if any(c.failed and c.name.startswith(("Clean days", "A month end")) for c in run.checks):
        failed = [c for d in run.bad_days if d.certificate for c in d.certificate.failed]
        what = sorted({c.column or c.name.split(":")[0] for c in failed})
        where = f" ({', '.join(what)})" if what else ""
        reasons.append(f"{_listed(run.bad_days)} not clean{where}")
    late = [c for c in run.failed if c.name.startswith("New table on time")]
    if late:
        reasons.append(f"the new table missed its deadline ({late[0].found})")
    growing = [t for t in run.trends if t.crosses_in is not None]
    if growing:
        t = growing[0]
        what = f"unexplained differences in {t.label}" if t.column else t.label.lower()
        reasons.append(f"{what} are growing and pass their limit in {_about(t.crosses_in)}")
    known = ("Clean days", "A month end", "New table on time")
    others = [
        c.name
        for c in run.failed
        if not c.name.startswith(known) and not c.name.endswith("growing")
    ]
    reasons += [f"failed: {name}" for name in others]
    return f"{text} {'; '.join(reasons)}."


def _moment(at: datetime | None) -> str | None:
    return at.isoformat() if at else None


def run_to_dict(run: ParallelCertificate) -> dict:
    c = run.contract
    return {
        "certificate_id": run.id,
        "kind": "parallel_run",
        "verdict": run.verdict,
        "issued_at": run.issued_at,
        "summary": summary(run),
        "contract": {
            "name": c.name,
            "consumer": c.consumer,
            "old_table": c.old_table,
            "new_table": c.new_table,
            "sha256": c.sha256,
        },
        "parallel_run": asdict(c.parallel_run),
        "versions": run.versions,
        "lineage": asdict(run.lineage) if run.lineage else None,
        "simple_match_test": "pass" if run.simple_test_passes else "fail",
        "earliest_complete": str(run.earliest) if run.earliest else None,
        "checks": [asdict(x) for x in run.checks],
        "trends": [asdict(t) for t in run.trends],
        "days": [
            {
                "day": str(d.day),
                "clean": d.clean,
                "missing": d.missing or None,
                "arrived": _moment(d.arrived),
                "deadline": _moment(d.deadline),
                "on_time": d.on_time if d.deadline else None,
                "certificate": to_dict(d.certificate) if d.certificate else None,
            }
            for d in run.days
        ],
    }


def _days_table(run: ParallelCertificate) -> str:
    e = escape
    arrival = run.contract.parallel_run.arrival
    head = [("Day", False), ("Result", False)]
    head += [("Arrived", False)] if arrival else []
    head += [("Simple test", False), ("Decisions changed by defects", True), ("What failed", False)]
    rows = []
    for d in run.days:
        good = '<span class="pass">Clean</span>'
        bad = f'<span class="fail">{"Missing" if d.missing else "Not clean"}</span>'
        row = [
            f"{d.day:%a} {d.day}" + (" <b>(month end)</b>" if is_month_end(d.day) else ""),
            good if d.clean else bad,
        ]
        if arrival:
            text = "" if d.missing else "Unknown"
            if d.arrived:
                shown = f"{d.arrived:%H:%M}" + (
                    f" on {d.arrived.date()}" if d.arrived.date() != d.deadline.date() else ""
                )
                text = shown + ("" if d.on_time else f", {_duration(d.late_by)} late")
            row.append(text if d.on_time or d.missing else f'<span class="fail">{text}</span>')
        cert = d.certificate
        if not cert:
            row += ["", "", e(d.missing)]
        else:
            changed = f"{cert.impact.unexplained.changed:,}" if cert.impact else "Not run"
            what = "; ".join(f"{c.name} {c.found}" for c in cert.failed[:3])
            more = len(cert.failed) - 3
            what += f"; and {more} more" if more > 0 else ""
            row += ["Pass" if cert.simple_test_passes else "Fail", changed, e(what)]
        rows.append(row)
    return "<h2>Day by day</h2>" + _table(head, rows)


def _chart(run: ParallelCertificate) -> str:
    """The most urgent rate, day by day, against its limit."""
    if not run.trends or not max(run.trends[0].rates):
        return ""
    t = run.trends[0]
    n = len(t.rates)
    days = run.streak[-n:]
    ahead = min(t.crosses_in, 3 * n) if t.crosses_in is not None else 0
    left, right, top, bottom, width, height = 62, 24, 26, 34, 820, 240
    span = max(n - 1 + ahead, 1)
    peak = 1.15 * max(t.limit, *t.rates)

    def x(i: float) -> float:
        return round(left + i / span * (width - left - right), 1)

    def y(rate: float) -> float:
        return round(height - bottom - rate / peak * (height - top - bottom), 1)

    points = " ".join(f"{x(i)},{y(r)}" for i, r in enumerate(t.rates))
    color = "#a3231f" if t.crosses_in is not None else "#2b5c8a"
    marks = "".join(
        f'<circle cx="{x(i)}" cy="{y(r)}" r="4" fill="{color}"><title>{d.day}: {pct(r)}</title></circle>'
        for i, (d, r) in enumerate(zip(days, t.rates, strict=True))
    )
    ahead_line = ""
    if ahead:
        end = t.level + t.slope * ahead
        ahead_line = (
            f'<line x1="{x(n - 1)}" y1="{y(t.rates[-1])}" x2="{x(n - 1 + ahead)}" y2="{y(end)}" '
            f'stroke="{color}" stroke-width="2" stroke-dasharray="5 5"/>'
            f'<text x="{x(n - 1 + ahead)}" y="{height - 12}" text-anchor="end">'
            f"{_about(t.crosses_in)} later</text>"
        )
    # Label only the first and last day when a projection squeezes the measured days together.
    labels = "".join(
        f'<text x="{x(i)}" y="{height - 12}" text-anchor="{"start" if i == 0 else "middle"}">{d.day:%b %d}</text>'
        for i, d in enumerate(days)
        if i in (0, n - 1) or (not ahead and n <= 10)
    )
    label = escape(t.label)
    caption = (
        "The dashed line continues the trend to the limit."
        if ahead
        else "This is the rate closest to its limit. It is not growing."
    )
    return (
        f'<h2>Closest to its limit: {label}{"" if t.column is None else ", unexplained differences"}</h2><svg viewBox="0 0 {width} {height}" width="100%" '
        f'role="img" aria-label="{label}: {pct(t.rates[0])} to {pct(t.rates[-1])}, limit {pct(t.limit)}" '
        'font-family="system-ui,sans-serif" font-size="13" fill="#5b6773">'
        f'<line x1="{left}" y1="{y(0)}" x2="{width - right}" y2="{y(0)}" stroke="#dce1e6"/>'
        f'<line x1="{left}" y1="{y(t.limit)}" x2="{width - right}" y2="{y(t.limit)}" stroke="#17212b"/>'
        f'<text x="{left}" y="{y(t.limit) - 7}" fill="#17212b">Limit</text>'
        f'<text x="{left - 8}" y="{y(t.limit) + 4}" text-anchor="end">{pct(t.limit)}</text>'
        f'<text x="{left - 8}" y="{y(0) + 4}" text-anchor="end">0%</text>'
        f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="2"/>'
        f'{ahead_line}{marks}{labels}</svg><p class="muted">{caption}</p>'
    )


def run_to_html(run: ParallelCertificate) -> str:
    c = run.contract
    passes = sum(bool(d.certificate and d.certificate.simple_test_passes) for d in run.days)
    intro = (
        f"<p>A simple test, with every column matching the old table at "
        f"{pct(c.limits.simple_match_rate)} or better, <b>would pass {passes} of these "
        f"{len(run.days)} days</b>.</p>"
    )
    examples = "".join(
        examples_section(d.certificate.comparison, f"<h2>Unexplained examples, {d.day}</h2>")
        for d in run.bad_days[-3:]
        if d.certificate
    )
    body = (
        intro
        + checks_section(run.checks)
        + _days_table(run)
        + _chart(run)
        + lineage_section(run.lineage)
        + examples
        + agreed_section(c)
    )
    scope = f"the daily snapshots from {run.days[0].day} to {run.days[-1].day}"
    return document(run, summary(run), body, scope)


def write_run(run: ParallelCertificate, folder: Path) -> Path:
    return write_files(run_to_html(run), run_to_dict(run), folder)
