"""Small hand-made tables where the right answer is obvious."""

import pytest

from safetoswitch.certificate import certify, summary, to_html
from safetoswitch.contract import parse_contract
from safetoswitch.lineage import Consumer, Lineage
from safetoswitch.verdict import BLOCK, PENDING, READY, pct

CONTRACT = """
name: "<b>tiny</b>"
consumer: test
old_table: a
new_table: b
key: {old: id, new: id}
snapshot: {old: d, new: d}
segments: [grp]
limits:
  simple_match_rate: 0.99
  unexplained_rate: 0
  segment_unexplained_rate: 0
  decision_change_rate: 1
  unexplained_decision_change_rate: 0
  segment_unexplained_decision_change_rate: 0
columns:
  - {name: grp, old: grp, new: grp, value_map: {X: ex, Y: why}}
  - {name: amount, old: amount, new: amount, tolerance: 0.01}
  - name: days
    old: days
    new: days
    approved_change: {id: C1, reason: r, expected: days - 1}
"""
SCHEMA = "id long, grp string, amount double, days int, d string"
OLD = [(1, "X", 10.0, 5, "d1"), (2, "Y", None, 6, "d1"), (3, None, 30.0, 7, "d1")]
NEW = [(1, "ex", 10.001, 4, "d1"), (2, "why", None, 5, "d1"), (3, None, 30.0, 6, "d1")]


def decide(df):
    return (df["amount"].fillna(0) > 20).to_numpy()


def run(spark, old=OLD, new=NEW, model=decide, new_schema=SCHEMA):
    return certify(
        parse_contract(CONTRACT),
        spark.createDataFrame(old, SCHEMA),
        spark.createDataFrame(new, new_schema),
        model,
    )


def failed(cert):
    return {c.name for c in cert.failed}


def test_equivalent_and_expected(spark):
    cert = run(spark)
    assert cert.verdict == READY
    days = cert.comparison.columns[2]
    assert (days.expected, days.unexplained) == (3, 0)
    assert not cert.simple_test_passes  # a simple test cannot tell an approved change from a bug


def test_approved_change_not_applied_is_unexplained(spark):
    cert = run(spark, new=[NEW[0], NEW[1], (3, None, 30.0, 7, "d1")])
    assert cert.verdict == BLOCK
    assert cert.failed_columns == ["days"]


@pytest.mark.parametrize("amount", [0.0, 0.005])
def test_null_is_not_zero(spark, amount):
    cert = run(spark, new=[NEW[0], (2, "why", amount, 5, "d1"), NEW[2]])
    assert cert.failed_columns == ["amount"]


def test_code_outside_the_map_is_not_a_null(spark):
    cert = run(spark, new=[*NEW[:2], (3, "zed", 30.0, 6, "d1")])
    assert cert.failed_columns == ["grp"]
    assert cert.comparison.columns[0].examples[0]["is"] == "unmapped:zed"


def test_key_problems_block(spark):
    cert = run(
        spark, new=[NEW[0], NEW[0], NEW[1], (4, "ex", 1.0, 1, "d1"), (None, "ex", 1.0, 1, "d1")]
    )
    k = cert.comparison.keys
    assert (k.new_duplicate_keys, k.missing_from_new, k.extra_in_new, k.new_null_keys) == (
        1,
        1,
        1,
        1,
    )
    assert k.matched == 1  # the duplicated key is not compared
    assert "Keys match one to one" in failed(cert)


def test_different_snapshots_block(spark):
    cert = run(spark, new=[(*r[:4], "d2") for r in NEW])
    assert failed(cert) == {"Same single snapshot"}


def test_unlisted_column_blocks(spark):
    cert = run(spark, new=[(*r, 1) for r in NEW], new_schema=SCHEMA + ", surprise int")
    assert failed(cert) == {"Every column accounted for"}


def test_model_must_run(spark):
    assert failed(run(spark, model=None)) == {"Downstream decisions"}


def test_no_matching_rows_blocks(spark):
    cert = run(spark, new=[])
    assert cert.verdict == BLOCK
    assert not cert.simple_test_passes
    assert "BLOCK" in to_html(cert)


def test_html_is_escaped(spark):
    page = to_html(run(spark))
    assert "<b>tiny</b>" not in page
    assert "&lt;b&gt;tiny" in page


def test_percentages_never_hide_a_difference():
    assert pct(0) == "0.00%"
    assert pct(1e-6) == "<0.01%"
    assert pct(1 - 1e-6) == ">99.99%"
    assert pct(1) == "100.00%"


FIX = CONTRACT.replace(
    "  - {name: amount, old: amount, new: amount, tolerance: 0.01}",
    """  - name: amount
    old: amount
    new: amount
    legacy_fix: {id: F1, reason: r, affected_when: days = 7, correct_value: amount / 2, accepted_by: WHO}""",
)
DUPES = CONTRACT + (
    "legacy_duplicates: {id: F2, reason: r, keep_latest: loaded, accepted_by: WHO}\n"
    "retired_columns: [loaded]\n"
)


def run_with(spark, text, old, new, old_schema=SCHEMA):
    return certify(
        parse_contract(text),
        spark.createDataFrame(old, old_schema),
        spark.createDataFrame(new, SCHEMA),
        decide,
    )


FIXED = [(1, "ex", 10.0, 4, "d1"), (2, "why", None, 5, "d1"), (3, None, 15.0, 6, "d1")]


@pytest.mark.parametrize(("who", "verdict"), [("Pat", READY), ("null", PENDING), ("' '", PENDING)])
def test_legacy_fix_waits_for_acceptance(spark, who, verdict):
    cert = run_with(spark, FIX.replace("WHO", who), OLD, FIXED)
    assert cert.verdict == verdict
    assert cert.comparison.columns[1].corrected == 1
    assert cert.impact.corrected.lost == 1  # 30 was over the cutoff only because of the old bug
    assert cert.impact.unexplained.changed == 0


def test_bug_carried_into_the_new_table_blocks(spark):
    cert = run_with(spark, FIX.replace("WHO", "null"), OLD, [*FIXED[:2], (3, None, 30.0, 6, "d1")])
    assert cert.verdict == BLOCK  # a real defect outranks a pending acceptance
    assert cert.failed_columns == ["amount"]


OLD_SCHEMA = SCHEMA + ", loaded int"
LOADED = [(*r, 2) for r in OLD]


def test_latest_duplicate_is_kept(spark):
    old = [*LOADED, (1, "X", 99.0, 5, "d1", 1)]
    cert = run_with(spark, DUPES.replace("WHO", "Pat"), old, NEW, OLD_SCHEMA)
    assert cert.verdict == READY
    k = cert.comparison.keys
    assert (k.old_duplicate_keys, k.old_unresolved_duplicates, k.matched) == (1, 0, 3)


def test_keeping_the_wrong_duplicate_blocks(spark):
    old = [*LOADED, (1, "X", 99.0, 5, "d1", 1)]
    new = [(1, "ex", 99.0, 4, "d1"), *NEW[1:]]
    cert = run_with(spark, DUPES.replace("WHO", "Pat"), old, new, OLD_SCHEMA)
    assert cert.failed_columns == ["amount"]
    rates = {s.value: s.rate for s in cert.comparison.columns[1].segments}
    assert (rates["duplicated in old"], rates["single in old"]) == (1, 0)


@pytest.mark.parametrize(("amount", "unresolved"), [(10.0, 0), (99.0, 1)])
def test_tied_duplicates(spark, amount, unresolved):
    old = [*LOADED, (1, "X", amount, 5, "d1", 2)]
    cert = run_with(spark, DUPES.replace("WHO", "Pat"), old, NEW, OLD_SCHEMA)
    assert cert.comparison.keys.old_unresolved_duplicates == unresolved
    assert (cert.verdict == BLOCK) == bool(unresolved)


def test_old_duplicates_without_a_rule_block(spark):
    cert = run_with(spark, CONTRACT, [*OLD, OLD[0]], NEW)
    assert "Keys match one to one" in failed(cert)


@pytest.mark.parametrize(
    ("consumers", "not_seen", "expected"),
    [
        ([Consumer("c.s.x", ["amount"], True)], [], set()),
        ([Consumer("c.s.x", ["amount"], False)], [], {"Every downstream table is listed"}),
        ([], ["c.s.x"], {"Lineage is complete enough to trust"}),
    ],
)
def test_lineage_gates_the_verdict(spark, consumers, not_seen, expected):
    cert = certify(
        parse_contract(CONTRACT),
        spark.createDataFrame(OLD, SCHEMA),
        spark.createDataFrame(NEW, SCHEMA),
        decide,
        Lineage(consumers, not_seen),
        {"old": 3, "new": 0},
    )
    assert failed(cert) == expected
    page = to_html(cert)
    assert "Delta versions: old 3, new 0" in page
    assert ("c.s.x" in page) == bool(consumers or not_seen)
    unlisted = any(not c.listed for c in consumers)
    assert ("reading the old table: c.s.x" in summary(cert)) == unlisted
