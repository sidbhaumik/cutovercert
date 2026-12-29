"""Parallel runs: which days count, and how a sequence of days is judged."""

import json
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_engine import CONTRACT

from safetoswitch import parallel
from safetoswitch.catalog import certify_tables
from safetoswitch.contract import ContractError, parse_contract
from safetoswitch.demo.model import RetentionStrategy
from safetoswitch.demo.parallel import REASONS, RUNS, certify_demo_run, correct_run
from safetoswitch.lineage import Consumer, Lineage
from safetoswitch.parallel import Trend, certify_run, fit_trend, summary, write_run
from safetoswitch.verdict import BLOCK, KEEP_RUNNING, PENDING, READY, Check

RUN = """
parallel_run:
  clean_days: 3
  include_month_end: true
  arrival: {column: loaded, deadline: "06:00"}
added_columns: [loaded]
"""
OLD_SCHEMA = "id long, grp string, amount double, days int, d date"
NEW_SCHEMA = OLD_SCHEMA + ", loaded timestamp_ntz"
NOON = datetime(2026, 12, 20, 12, tzinfo=UTC)


def days(first, last):
    return [first + timedelta(i) for i in range((last - first).days + 1)]


NOV28, NOV30, DEC1, DEC2, DEC3 = (
    date(2026, 11, 28),
    date(2026, 11, 30),
    *(date(2026, 12, i) for i in (1, 2, 3)),
)


def tables(spark, old_days, new_days, wrong=(), loaded=None):
    """One customer a day. On `wrong` days the new amount is off."""
    loaded = loaded or {}
    old = [(1, "X", 30.0, 5, d) for d in old_days]
    new = [
        (
            1,
            "ex",
            10.0 if d in wrong else 30.0,
            4,
            d,
            loaded.get(d, datetime(d.year, d.month, d.day, 4) + timedelta(1)),
        )
        for d in new_days
    ]
    return spark.createDataFrame(old, OLD_SCHEMA), spark.createDataFrame(new, NEW_SCHEMA)


@pytest.fixture
def quick(monkeypatch):
    """Replace the one-day certifier: these tests are about the sequence, not the comparison."""
    seen = []

    def certify(contract, old, new, decide):
        row = new.first()
        seen.append(row["d"])
        good = row["amount"] == 30.0
        checks = [] if good else [Check("amount: x", False, "", "", "amount")]
        return SimpleNamespace(
            verdict=READY if good else BLOCK,
            checks=checks,
            failed=checks,
            failed_columns=[] if good else ["amount"],
            simple_test_passes=True,
            impact=None,
            comparison=SimpleNamespace(columns=[]),
        )

    monkeypatch.setattr(parallel, "certify", certify)
    return seen


def run(frames, now=NOON, text=RUN, **more):
    return certify_run(parse_contract(CONTRACT + text), *frames, now=now, **more)


def failed(result):
    return [c.name.split(",")[0] for c in result.failed]


def test_reaches_back_to_the_month_end(spark, quick):
    result = run(tables(spark, days(NOV28, DEC3), days(NOV28, DEC3)))
    assert result.verdict == READY
    assert quick == days(NOV30, DEC3)  # not the older days, which the contract does not need


def test_start_adds_days_but_cannot_remove_them(spark, quick):
    frames = tables(spark, days(NOV28, DEC3), days(NOV28, DEC3), wrong=[NOV28])
    assert run(frames, start=NOV28).verdict == READY  # an old bad day outside the run is only shown
    assert quick == days(NOV28, DEC3)
    quick.clear()
    run(frames, start=DEC3)
    assert quick == days(NOV30, DEC3)


def test_too_short_says_when_it_could_be_ready(spark, quick):
    result = run(tables(spark, days(NOV28, DEC3), days(DEC2, DEC3)))
    assert result.verdict == KEEP_RUNNING
    assert result.earliest == date(2026, 12, 31)
    assert not result.failed
    no_month_end = RUN.replace("include_month_end: true", "include_month_end: false")
    result = run(tables(spark, days(NOV28, DEC3), days(DEC2, DEC3)), text=no_month_end)
    assert result.earliest == date(2026, 12, 4)


def test_bad_month_end_blocks_even_after_clean_days(spark, quick):
    result = run(tables(spark, days(NOV28, DEC3), days(NOV28, DEC3), wrong=[NOV30]))
    assert result.verdict == BLOCK
    assert failed(result) == ["A month end is among the clean days"]
    assert result.failed_columns == ["amount"]
    assert "would pass on its own" in summary(result)


@pytest.mark.parametrize("gone_from", ["old", "new"])
def test_missing_day_blocks(spark, quick, gone_from):
    some = [NOV30, DEC1, DEC3]
    everything = days(NOV30, DEC3)
    pair = (some, everything) if gone_from == "old" else (everything, some)
    result = run(tables(spark, *pair))
    assert result.verdict == BLOCK
    assert [d.missing for d in result.days if d.missing] == [f"No rows in the {gone_from} table"]


def test_latest_day_missing_only_counts_after_its_deadline(spark, quick):
    frames = tables(spark, days(NOV30, DEC3), days(NOV30, DEC2))
    due = datetime(2026, 12, 4, 6, tzinfo=UTC)
    assert run(frames, now=due).verdict == READY
    assert run(frames, now=due + timedelta(seconds=1)).verdict == BLOCK


def test_late_and_unknown_loads_block(spark, quick):
    span = days(NOV30, DEC3)
    exactly = datetime(2026, 12, 4, 6)
    assert run(tables(spark, span, span, loaded={DEC3: exactly})).verdict == READY
    late = run(tables(spark, span, span, loaded={DEC3: exactly + timedelta(minutes=90)}))
    assert failed(late) == ["New table on time"]
    assert "2026-12-03: 1 h 30 min late" in late.failed[0].found
    # A reload overwrites the load time, so only the latest days are held to the deadline.
    assert run(tables(spark, span, span, loaded={NOV30: exactly})).verdict == READY
    old, new = tables(spark, span, span)
    new = new.selectExpr("id", "grp", "amount", "days", "d", "cast(null as timestamp_ntz) loaded")
    assert failed(run((old, new))) == ["New table on time"]


def test_deadline_uses_the_contract_timezone(spark, quick):
    span = days(NOV30, DEC3)
    text = RUN.replace('"06:00"', '"06:00", timezone: America/New_York')
    old, new = tables(spark, span, span, loaded={DEC3: datetime(2026, 12, 4, 10, 30)})
    # As a moment in UTC, 10:30 is 05:30 in New York. Without a timezone, it is 10:30 there.
    moment = new.withColumn("loaded", new["loaded"].cast("timestamp"))
    assert run((old, moment), text=text).verdict == READY
    assert run((old, new), text=text).verdict == BLOCK


def test_rows_without_a_date_block(spark, quick):
    old, new = tables(spark, days(NOV30, DEC3), days(NOV30, DEC3))
    extra = new.limit(1).selectExpr("id", "grp", "amount", "days", "cast(null as date) d", "loaded")
    assert failed(run((old, new.union(extra)))) == ["Every row has a snapshot date"]


def test_nothing_in_common_is_an_error(spark, quick):
    with pytest.raises(ValueError, match="no day in common"):
        run(tables(spark, [NOV30], [DEC1]))
    with pytest.raises(ContractError, match="must be a timestamp"):
        run(tables(spark, [NOV30], [NOV30]), text=RUN.replace("column: loaded", "column: days"))


def test_unlisted_reader_blocks_the_run(spark, quick):
    lineage = Lineage([Consumer("a.b.c", [], False)], [])
    result = run(tables(spark, days(NOV30, DEC3), days(NOV30, DEC3)), lineage=lineage)
    assert failed(result) == ["Every downstream table is listed"]


def test_real_days_and_repeated_corrections(spark, tmp_path):
    """No stand-in: each day goes through the real certifier, and its correction is accepted once."""
    text = (CONTRACT + RUN).replace(
        "    approved_change: {id: C1, reason: r, expected: days - 1}",
        "    legacy_fix: {id: F1, reason: r, affected_when: days = 5, correct_value: days - 1}",
    )
    frames = tables(spark, days(NOV30, DEC3), days(NOV30, DEC3))
    asked = []

    def decide(df):
        asked.append(df.attrs["snapshot"])
        return (df["amount"] > 20).to_numpy()

    result = certify_run(parse_contract(text), *frames, decide, now=NOON)
    assert result.verdict == PENDING
    assert [c.fix for c in result.pending] == ["F1"]
    assert sorted(set(asked)) == [str(d) for d in days(NOV30, DEC3)]
    page = write_run(result, tmp_path).read_text()
    assert "&lt;b&gt;tiny" in page and "<b>tiny" not in page
    record = json.loads((tmp_path / "certificate.json").read_text())
    assert record["verdict"] == PENDING and len(record["days"]) == 4
    assert record["days"][0]["certificate"]["verdict"] == PENDING


def fitted(rates, rows=50_000, limit=0.01):
    return fit_trend(Trend("x", "x", limit, rates, rows), 30)


def test_trends():
    assert fitted([0.001, 0.002, 0.003, 0.004, 0.005]).crosses_in == pytest.approx(5)
    assert fitted([0.005, 0.004, 0.003, 0.002, 0.001]).crosses_in is None  # shrinking
    assert fitted([0.004] * 5).crosses_in is None
    assert fitted([0.0] * 5).crosses_in is None
    assert fitted([0.004, 0.0041, 0.0039, 0.0042, 0.004]).crosses_in is None  # wobble
    assert fitted([0.0001, 0.0002, 0.0003, 0.0004, 0.0005]).crosses_in is None  # beyond the horizon
    # The same rise in a small group is within what chance alone would do.
    assert fitted([0.001, 0.002, 0.003, 0.004, 0.005], rows=300).crosses_in is None


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("clean_days: 3", "clean_days: 0", "clean_days"),
        ("clean_days: 3", "clean_days: 3\n  drift_horizon_days: 30", "5 or more"),
        ('"06:00"', "10:30", "in quotes"),
        ('"06:00"', '"06:00", timezone: Mars/Base', "unknown timezone"),
        ("include_month_end: true", "include_month_end: sometimes", "true or false"),
        ("include_month_end: true", "month_end: true", "unknown field"),
    ],
)
def test_bad_settings_are_refused(old, new, message):
    assert old in RUN
    with pytest.raises(ContractError, match=message):
        parse_contract(CONTRACT + RUN.replace(old, new))


def test_certify_command_path(spark, quick, monkeypatch, tmp_path):
    """The Unity Catalog entry point picks the parallel run from the contract alone."""
    old, new = tables(spark, days(NOV30, DEC3), days(NOV30, DEC3))
    monkeypatch.setattr(
        "safetoswitch.catalog.read_pinned", lambda _, name: (old if name == "c.s.a" else new, 3)
    )
    monkeypatch.setattr("safetoswitch.catalog.load_model", lambda path: None)
    monkeypatch.setattr("safetoswitch.catalog.wait_for_consumers", lambda *a: Lineage([], []))
    monkeypatch.setattr(parallel, "to_dict", lambda cert: {})
    contract = tmp_path / "contract.yaml"
    contract.write_text(CONTRACT + RUN)
    result = certify_tables(
        spark, str(contract), "c.s.a", "c.s.b", "m:f", str(tmp_path), get=lambda *a: {}
    )
    assert result.verdict == READY and result.versions == {"old": 3, "new": 3}
    assert len(list(tmp_path.glob("b/*/certificate.json"))) == 1
    contract.write_text(CONTRACT)
    with pytest.raises(ValueError, match="parallel_run"):
        certify_tables(spark, str(contract), "c.s.a", "c.s.b", "m:f", str(tmp_path), start=DEC1)


@pytest.fixture(scope="module")
def strategy():
    return RetentionStrategy()


@pytest.mark.parametrize("name", RUNS)
def test_demo_runs(spark, strategy, tmp_path, name):
    result = certify_demo_run(spark, name, tmp_path, strategy, 20_000, 7)
    assert correct_run(name, result), (result.verdict, summary(result))
    assert {c.name for c in result.failed} == REASONS.get(name, set())
    if name != "run_clean":
        # The point of a parallel run: the latest day alone would have been signed off.
        assert result.days[-1].certificate.verdict == READY
