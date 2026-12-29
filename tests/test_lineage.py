"""Lineage rules, against recorded API shapes. No Spark or workspace needed."""

import pytest

from safetoswitch.contract import parse_contract
from safetoswitch.demo.databricks import FORGOTTEN, scenario_contract_text
from safetoswitch.lineage import find_consumers, full_name, wait_for_consumers

OLD, NEW = "c.s.customer_activity", "c.s.customer_activity_v2"
FEATURES = {"catalog_name": "c", "schema_name": "s", "name": "retention_features"}
REPORT = {"catalog_name": "c", "schema_name": "s", "name": "engagement_report"}
ITSELF = {"catalog_name": "c", "schema_name": "s", "name": "customer_activity_v2"}


def api(*tables):
    def get(path, query):
        assert query["table_name"] == OLD
        if path.endswith("table-lineage"):
            jobs = [{"jobInfos": [{"job_id": 1}]}]
            return {"downstreams": [{"tableInfo": t} for t in tables] + jobs} if tables else {}
        if query["column_name"] != "watch_minutes_30d":
            return {}
        return {
            "downstream_cols": [
                {
                    "catalog_name": t["catalog_name"],
                    "schema_name": t["schema_name"],
                    "table_name": t["name"],
                }
                for t in tables
            ]
        }

    return get


def contract(scenario="clean"):
    return parse_contract(scenario_contract_text(scenario))


def test_listed_consumers():
    found = find_consumers(api(FEATURES, REPORT, ITSELF), contract(), OLD, NEW)
    assert [c.table for c in found.consumers] == ["c.s.engagement_report", "c.s.retention_features"]
    assert all(c.listed and c.columns == ["watch_minutes"] for c in found.consumers)
    assert not found.not_seen


def test_unlisted_consumer_is_flagged():
    found = find_consumers(api(FEATURES, REPORT), contract(FORGOTTEN), OLD, NEW)
    assert {c.table: c.listed for c in found.consumers} == {
        "c.s.engagement_report": False,
        "c.s.retention_features": True,
    }


def test_waits_for_late_lineage():
    answers = [api(), api(FEATURES), api(FEATURES, REPORT)]
    state = {"calls": 0}

    def get(path, query):
        if path.endswith("table-lineage"):
            state["calls"] += 1
        return answers[state["calls"] - 1](path, query)

    found = wait_for_consumers(get, contract(), OLD, NEW, wait_seconds=5, pause=0.01)
    assert state["calls"] == 3
    assert not found.not_seen


def test_gives_up_and_says_so():
    found = wait_for_consumers(api(), contract(), OLD, NEW, wait_seconds=0)
    assert found.not_seen == ["c.s.engagement_report", "c.s.retention_features"]


@pytest.mark.parametrize("name", ["t", "s.t", "C.S.T"])
def test_full_name(name):
    assert full_name(name, "c.s.other") == "c.s.t"
