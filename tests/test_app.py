"""The sign-off app: its rules, and the API around them. No Spark or workspace needed."""

import json
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "app"))
from fastapi.testclient import TestClient  # noqa: E402
from signoff import Certificate, Event, status  # noqa: E402
from store import DatabricksStore, DemoStore  # noqa: E402

from app import create_app, fingerprint, from_environment  # noqa: E402
from safetoswitch.certificate import evidence_sha256  # noqa: E402

OWNER, CONSUMER, BOTH, VISITOR = DemoStore.PEOPLE
PENDING = [
    {"fix": "FIX-1", "found": "9 values corrected. Not yet accepted", "pending": True},
    {"fix": None, "found": "ok", "pending": False},
]


@pytest.fixture
def site(tmp_path):
    for name, verdict, checks in [
        ("ready", "READY FOR SIGN-OFF", []),
        ("fixes", "NEEDS ACCEPTANCE", PENDING),
        ("bad", "BLOCK", []),
        ("short", "KEEP RUNNING", []),
        ("odd", "SOMETHING NEW", []),
    ]:
        folder = tmp_path / name
        folder.mkdir()
        record = {
            "certificate_id": name,
            "issued_at": "2026-12-26 18:00 UTC",
            "contract": {"name": "c", "old_table": "a.old", "new_table": "a.new"},
            "verdict": verdict,
            "simple_match_test": "pass",
            "summary": "s",
            "checks": checks,
        }
        (folder / "certificate.json").write_text(json.dumps(record))
        (folder / "certificate.html").write_text("<p>evidence</p>")
    store = DemoStore(tmp_path, fingerprint)
    client = TestClient(create_app(store, demo=True), raise_server_exceptions=False)
    return client, store, tmp_path


def sign(client, cert, who, role, decision="approve", note="", fixes=(), headers=None):
    return client.post(
        f"/api/certificates/{cert}/decisions",
        json={"role": role, "decision": decision, "note": note, "accepted_fixes": list(fixes)},
        headers={"X-Demo-User": who, "X-Requested-With": "safetoswitch"} | (headers or {}),
    )


def state(client, cert):
    body = client.get("/api/certificates", headers={"X-Demo-User": VISITOR}).json()
    return next(c["status"] for c in body["certificates"] if c["id"] == cert)


def test_two_people_approve(site):
    client, store, _ = site
    assert state(client, "ready") == "Waiting for both"
    assert sign(client, "ready", OWNER, "owner").status_code == 200
    assert state(client, "ready") == "Waiting for consumer"
    assert sign(client, "ready", CONSUMER, "consumer").status_code == 200
    assert state(client, "ready") == "Approved"
    assert [e.decided_by for e in store.events()] == [OWNER, CONSUMER]


def test_one_person_cannot_sign_both(site):
    client, store, _ = site
    sign(client, "ready", BOTH, "owner")
    refused = sign(client, "ready", BOTH, "consumer")
    assert refused.status_code == 409 and "second person" in refused.json()["detail"]
    assert len(store.events()) == 1


def test_simultaneous_signatures_by_one_person_do_not_approve():
    cert = Certificate("x", "", "", "", "o", 1, "n", 1, "READY FOR SIGN-OFF", "pass", "", "")
    events = [Event(r, "x", "", r, "approve", BOTH, decided_at="1") for r in ("owner", "consumer")]
    assert status(cert, events, True, two_person=True) == "Needs a second person"
    assert status(cert, events, True, two_person=False) == "Approved"


def test_blocked_cannot_be_signed(site):
    client, store, _ = site
    for decision in ("approve", "reject"):
        assert sign(client, "bad", OWNER, "owner", decision, "x").status_code == 409
    assert state(client, "bad") == "Blocked" and not store.events()


@pytest.mark.parametrize(
    ("cert", "shown"), [("short", "Keep running"), ("odd", "Blocked"), ("bad", "Blocked")]
)
@pytest.mark.parametrize("decision", ["approve", "reject"])
def test_only_finished_verdicts_can_be_signed(site, cert, shown, decision):
    client, store, _ = site
    assert state(client, cert) == shown
    assert sign(client, cert, OWNER, "owner", decision, note="why").status_code == 409
    assert store.events() == []


def test_consumer_must_accept_corrections(site):
    client, store, _ = site
    refused = sign(client, "fixes", CONSUMER, "consumer")
    assert refused.status_code == 409 and "FIX-1" in refused.json()["detail"]
    assert sign(client, "fixes", OWNER, "owner").status_code == 200  # not the owner's to accept
    assert sign(client, "fixes", CONSUMER, "consumer", fixes=["FIX-1", "FAKE"]).status_code == 200
    assert store.events()[-1].accepted_fixes == ["FIX-1"]
    assert state(client, "fixes") == "Approved"


@pytest.mark.parametrize(
    ("who", "role"), [(OWNER, "consumer"), (VISITOR, "owner"), (OWNER, "boss")]
)
def test_only_listed_approvers_sign(site, who, role):
    assert sign(site[0], "ready", who, role).status_code == 409
    assert not site[1].events()


def test_reject_needs_a_reason_and_can_be_reversed(site):
    client, store, _ = site
    assert sign(client, "ready", OWNER, "owner", "reject", "  ").status_code == 409
    assert sign(client, "ready", OWNER, "owner", "reject", "too soon").status_code == 200
    assert state(client, "ready") == "Rejected"
    assert sign(client, "ready", OWNER, "owner").status_code == 200
    assert state(client, "ready") == "Waiting for consumer"
    assert [e.decision for e in store.events()] == ["reject", "approve"]  # both stay in the history


def test_double_click_is_recorded_once(site):
    client, store, _ = site
    assert [sign(client, "ready", OWNER, "owner").status_code for _ in range(2)] == [200, 409]
    assert len(store.events()) == 1


def test_changed_table_cannot_be_approved(site):
    client, store, _ = site
    store.changed = ["a.new"]
    assert "Changed since" in sign(client, "ready", OWNER, "owner").json()["detail"]
    assert sign(client, "ready", OWNER, "owner", "reject", "it changed").status_code == 200


def test_edited_evidence_cannot_be_signed_or_shown(site):
    client, store, folder = site
    (folder / "ready" / "certificate.html").write_text("<p>all fine, honest</p>")
    assert sign(client, "ready", OWNER, "owner").status_code == 409
    assert client.get("/api/certificates/ready/page").status_code == 409
    assert not store.events()


def test_older_certificate_cannot_be_signed(site):
    client, store, _ = site
    old = next(c for c in store._certificates if c.id == "ready")
    store._certificates.insert(0, Certificate(**vars(old) | {"id": "newer"}))
    assert state(client, old.id) == "Replaced"
    assert "newer" in sign(client, old.id, OWNER, "owner").json()["detail"]


def test_requests_need_sign_in_and_the_app_header(site):
    client, store, _ = site
    assert client.get("/api/certificates").status_code == 401
    assert (
        sign(client, "ready", OWNER, "owner", headers={"X-Requested-With": ""}).status_code == 403
    )
    # Outside demo mode, the demo header counts for nothing.
    real = TestClient(create_app(store, demo=False))
    assert real.get("/api/certificates", headers={"X-Demo-User": OWNER}).status_code == 401
    assert real.get("/api/certificates", headers={"X-Forwarded-Email": OWNER}).status_code == 200
    assert real.get("/api/people").json() == []


def test_demo_mode_refuses_to_run_on_databricks(monkeypatch, tmp_path):
    monkeypatch.setenv("SAFETOSWITCH_DEMO", str(tmp_path))
    monkeypatch.setenv("DATABRICKS_APP_NAME", "x")
    with pytest.raises(RuntimeError, match="must not run on Databricks"):
        from_environment()


def test_page_is_sandboxed(site):
    page = site[0].get("/api/certificates/ready/page")
    assert "sandbox" in page.headers["content-security-policy"]
    assert re.search("evidence", page.text)


def test_fingerprint_matches_the_certifier():
    assert fingerprint(b"a", b"b") == evidence_sha256(b"a", b"b") != fingerprint(b"ab", b"")


def test_store_stays_inside_its_volume():
    store = DatabricksStore("w", "/Volumes/c/s/files", client=object())
    assert store.schema == "c.s"
    cert = Certificate(
        "x", "", "", "", "o", 1, "n", 1, "BLOCK", "", "", "/Volumes/c/s/files/../x.html"
    )
    with pytest.raises(ValueError, match="outside"):
        store.evidence(cert)
