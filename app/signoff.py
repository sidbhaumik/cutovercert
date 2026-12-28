"""The sign-off rules. No web and no database, so every rule can be tested on its own."""

from __future__ import annotations

from dataclasses import dataclass, field

ROLES = ("owner", "consumer")
APPROVE, REJECT = "approve", "reject"
# Anything else is refused, including a verdict this app does not know.
SIGNABLE = ("READY FOR SIGN-OFF", "NEEDS ACCEPTANCE")


class Refused(Exception):
    """The decision breaks a rule. The message is shown to the person."""


@dataclass(frozen=True)
class Certificate:
    id: str
    evidence_sha256: str
    issued_at: str
    contract: str
    old_table: str
    old_version: int | None
    new_table: str
    new_version: int | None
    verdict: str
    simple_match_test: str
    summary: str
    page: str


@dataclass(frozen=True)
class Event:
    event_id: str
    certificate_id: str
    evidence_sha256: str
    role: str
    decision: str
    decided_by: str
    accepted_fixes: list[str] = field(default_factory=list)
    note: str = ""
    decided_at: str = ""


def newest(certificates: list[Certificate]) -> dict[str, str]:
    """The latest certificate id for each new table. Expects newest first."""
    out: dict[str, str] = {}
    for c in certificates:
        out.setdefault(c.new_table, c.id)
    return out


def current(events: list[Event], certificate_id: str) -> dict[str, Event | None]:
    """The decision that stands for each role: the latest one. Earlier ones stay in the history."""
    out: dict[str, Event | None] = dict.fromkeys(ROLES)
    for e in sorted(events, key=lambda e: (e.decided_at, e.event_id)):
        if e.certificate_id == certificate_id and e.role in out:
            out[e.role] = e
    return out


def status(cert: Certificate, events: list[Event], is_newest: bool, two_person: bool) -> str:
    if cert.verdict not in SIGNABLE:
        return "Keep running" if cert.verdict == "KEEP RUNNING" else "Blocked"
    stands = current(events, cert.id)
    if any(e and e.decision == REJECT for e in stands.values()):
        return "Rejected"
    waiting = [r for r in ROLES if not stands[r]]
    if not waiting:
        # Checked again here, in case both roles signed at the same moment.
        if two_person and len({e.decided_by.lower() for e in stands.values()}) < 2:
            return "Needs a second person"
        return "Approved"
    if not is_newest:
        return "Replaced"
    return "Waiting for both" if len(waiting) == 2 else f"Waiting for {waiting[0]}"


def check(
    cert: Certificate,
    events: list[Event],
    *,
    is_newest: bool,
    two_person: bool,
    user: str,
    user_roles: set[str],
    role: str,
    decision: str,
    note: str,
    accepted: set[str],
    pending_fixes: set[str],
) -> None:
    """Raise Refused unless this person may record this decision now."""
    if role not in ROLES or decision not in (APPROVE, REJECT):
        raise Refused("Unknown role or decision.")
    if role not in user_roles:
        raise Refused(f"{user} is not listed as {role} in the approvers table.")
    if cert.verdict == "KEEP RUNNING":
        raise Refused("This parallel run is too short to sign. Certify it again after more days.")
    if cert.verdict not in SIGNABLE:
        raise Refused("A blocked certificate cannot be signed. Fix the table and certify it again.")
    if not is_newest:
        raise Refused("A newer certificate exists for this table. Review that one instead.")
    stands = current(events, cert.id)
    mine = stands[role]
    if mine and mine.decision == decision and mine.decided_by.lower() == user.lower():
        raise Refused(f"You have already recorded this decision as {role}.")
    if decision == REJECT:
        if not note.strip():
            raise Refused("Say why you are rejecting it.")
        return
    other = stands[ROLES[1 - ROLES.index(role)]]
    if (
        two_person
        and other
        and other.decision == APPROVE
        and other.decided_by.lower() == user.lower()
    ):
        raise Refused(
            "You already signed for the other role. A second person has to sign this one."
        )
    if role == "consumer" and pending_fixes - accepted:
        missing = ", ".join(sorted(pending_fixes - accepted))
        raise Refused(f"Accept each correction to the old table first: {missing}.")
