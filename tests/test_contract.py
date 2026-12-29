from importlib.resources import files

import pytest

from safetoswitch.contract import ContractError, parse_contract

TEXT = files("safetoswitch.demo").joinpath("contract.yaml").read_text()


def test_demo_contract_loads():
    c = parse_contract(TEXT)
    assert len(c.columns) == 8
    assert len(c.sha256) == 64
    by_name = {x.name: x for x in c.columns}
    assert c.limit_for(by_name["region"]) == 0
    assert c.limit_for(by_name["watch_minutes"]) == 0.01


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("tolerance: 0.01", "tolerence: 0.01", "unknown field"),
        ("segments: [region, plan]", "segments: [country]", "not contracted columns"),
        ("simple_match_rate: 0.99", "simple_match_rate: 99", "between 0 and 1"),
        ("name: survey_score", "name: plan", "must be unique"),
        ("    affected_when: is_merged_account\n".replace("    ", "      "), "", "affected_when"),
        (
            "    unexplained_rate: 0.002",
            "    approved_change: {id: a, reason: b, expected: c}",
            "not both",
        ),
        ("name: tenure_months", "name: history", "reserved"),
        ("S: standard", "S: basic", "same new code"),
        ("key: {old: cust_id, new: customer_id}", "key: {old: cust_id}", "both an old and a new"),
        ("  decision_change_rate: 0.02", "  # removed", "decision_change_rate"),
    ],
)
def test_bad_contracts_are_refused(old, new, message):
    assert old in TEXT
    with pytest.raises(ContractError, match=message):
        parse_contract(TEXT.replace(old, new, 1))
