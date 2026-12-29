"""The grader has to be right before its grades mean anything. No Spark needed."""

import pytest

from safetoswitch.demo.benchmark import Run, interval, report, true_damage
from safetoswitch.demo.generate import DEFECTS, Mix, customers, legacy_table, modern_table
from safetoswitch.demo.run import demo_contract

TRUTH = customers(5_000, 3, Mix(duplicated=0.02))


@pytest.mark.parametrize("defect", DEFECTS)
def test_true_damage_grows_with_severity(defect):
    contract = demo_contract()
    assert true_damage(contract, TRUTH, defect, 0.0) == (0, False)
    some, _ = true_damage(contract, TRUTH, defect, 0.5)
    most, over = true_damage(contract, TRUTH, defect, 1.0)
    assert 0 < some < most
    assert over


def test_old_table_has_its_two_bugs():
    old = legacy_table(TRUTH)
    assert len(old) == len(TRUTH) + TRUTH["duplicated"].sum()
    latest = old.sort_values("etl_loaded_at").drop_duplicates("cust_id", keep="last")
    latest = latest.sort_values("cust_id").reset_index(drop=True)
    merged = TRUTH["is_merged_account"]
    assert (latest["support_tickets_90d"] == TRUTH["support_tickets_90d"] * (1 + merged)).all()
    assert (latest["watch_minutes_30d"] == TRUTH["watch_minutes_30d"]).all()


def test_defects_do_not_alter_the_truth():
    before = TRUTH.copy()
    for defect in DEFECTS:
        modern_table(TRUTH, defect, 1.0)
    assert TRUTH.equals(before)


def test_interval():
    low, high = interval(0, 50)
    assert low == 0 and 0.06 < high < 0.08
    low, high = interval(50, 50)
    assert 0.92 < low < 0.94 and high == 1


def test_report_counts_misses():
    def run(kind, affected, over, blocked):
        return Run(kind, 1, 0.1, affected, over, "", blocked, True, False, False)

    text = report(
        [
            run("healthy", 0, False, True),
            run("healthy", 0, False, False),
            run("null_to_zero", 90, True, True),
            run("null_to_zero", 80, True, False),
            run("null_to_zero", 0, False, False),
        ],
        100,
    )
    assert "should be none) | 0 of 2 | 0 of 2 | 1 of 2 |" in text
    assert "should be all) | 0 of 2 | 0 of 2 | 1 of 2 |" in text
    assert "1 runs were left out" in text
