"""Approval of suggested mappings, by a person, one at a time.

Each approval is tied to the exact mapping it was given for. Editing the mapping cancels it.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable

MAPPING_FIELDS = ("old", "new", "new_as_old", "value_map", "tolerance")


def _items(raw: dict) -> dict[str, object]:
    """Everything a person has to approve, and the exact content that they approve."""
    out: dict[str, object] = {"key": raw.get("key"), "snapshot": raw.get("snapshot")}
    for c in raw.get("columns") or []:
        out[f"columns.{c.get('name')}"] = {f: c[f] for f in MAPPING_FIELDS if c.get(f) is not None}
    out["retired_columns"] = raw.get("retired_columns") or []
    out["added_columns"] = raw.get("added_columns") or []
    return out


def _fingerprint(content: object) -> str:
    text = json.dumps(content, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def unapproved(raw: dict) -> list[str]:
    """Items with no approval, or whose approval was for something else."""
    recorded = (raw.get("mapping_review") or {}).get("items") or {}
    waiting = []
    for name, content in _items(raw).items():
        entry = recorded.get(name) or {}
        if not str(entry.get("approved_by") or "").strip() or entry.get("approved") != _fingerprint(
            content
        ):
            waiting.append(name)
    return waiting


def approvers(raw: dict) -> list[str]:
    items = (raw.get("mapping_review") or {}).get("items") or {}
    return sorted({str(i["approved_by"]) for i in items.values() if i.get("approved_by")})


def _show(content: object) -> str:
    if isinstance(content, dict) and "old" in content:
        text = f"{content['old']} -> {content['new']}"
        if content.get("new_as_old"):
            text += f"\n    old value = {content['new_as_old']} (tolerance {content.get('tolerance', 0)})"
        if content.get("value_map"):
            text += "\n    codes: " + ", ".join(
                f"{k} = {v}" for k, v in content["value_map"].items()
            )
        return text
    if isinstance(content, list):
        return ", ".join(map(str, content)) or "(none)"
    return str(content)


def review(
    raw: dict,
    reviewer: str,
    ask: Callable[[str], str] = input,
    say: Callable[[str], None] = print,
) -> int:
    """Walk through what is waiting. Returns how many items still need approval."""
    if not reviewer.strip():
        raise ValueError("Say who is reviewing")
    items = raw.setdefault("mapping_review", {}).setdefault("items", {})
    content = _items(raw)
    for name in unapproved(raw):
        entry = items.setdefault(name, {})
        say(f"\n{name}: {_show(content[name])}")
        if entry.get("approved_by"):
            say("    CHECK: changed since it was approved. The evidence may be out of date")
            entry.pop("approved_by"), entry.pop("approved", None)
        say(
            f"    {entry.get('evidence', 'No evidence: this was not suggested, it was added by hand')}"
        )
        if entry.get("reason"):
            say(f"    Model's reason: {entry['reason']}")
        answer = ask("    Approve? [y/N/q] ").strip().lower()
        if answer in ("q", "quit"):
            break
        if answer in ("y", "yes"):
            entry |= {"approved_by": reviewer.strip(), "approved": _fingerprint(content[name])}
    return len(unapproved(raw))
