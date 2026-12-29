"""Every demo scenario, end to end."""

import json

import pytest

from safetoswitch.certificate import write
from safetoswitch.demo.generate import SCENARIOS
from safetoswitch.demo.model import RetentionStrategy
from safetoswitch.demo.run import correct, run_scenario


@pytest.fixture(scope="module")
def strategy():
    return RetentionStrategy()


@pytest.mark.parametrize("seed", [7, 21])
@pytest.mark.parametrize("scenario", SCENARIOS)
def test_verdict_matches_what_was_planted(spark, strategy, tmp_path, scenario, seed):
    cert = run_scenario(spark, scenario, tmp_path, strategy, 50_000, seed)
    assert correct(scenario, cert), (cert.verdict, cert.failed)
    if scenario == "regional_feed":
        # The headline: the usual test passes, and customers would still have been affected.
        assert cert.simple_test_passes
        assert cert.impact.unexplained.changed > 0
        assert cert.impact.worst_segment.value == "MTN"
    if scenario == "stale_duplicates":
        assert cert.simple_test_passes
        assert cert.comparison.columns[3].worst_segment.value == "duplicated in old"
    if scenario == "clean":
        assert cert.impact.unexplained.changed == 0
        assert cert.impact.approved.changed > 0
        assert cert.impact.corrected.changed > 0
    record = json.loads((write(cert, tmp_path).parent / "certificate.json").read_text())
    assert record["verdict"] == cert.verdict
