"""Where certificates and decisions live: Unity Catalog when deployed, local files in the demo."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path

from signoff import Certificate, Event

# Table operations that rearrange files without changing any row.
MAINTENANCE = ("OPTIMIZE", "VACUUM START", "VACUUM END", "COMPUTE STATS", "ANALYZE")


def quoted(name: str) -> str:
    parts = name.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"{name!r} is not a full table name")
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


class DatabricksStore:
    def __init__(self, warehouse_id: str, files: str, client=None):
        from databricks.sdk import WorkspaceClient

        self.client = client or WorkspaceClient()
        self.warehouse_id = warehouse_id
        self.files = files.rstrip("/")
        root, volumes, catalog, schema, _ = self.files.split("/")
        if root or volumes != "Volumes":
            raise ValueError(f"{files!r}: expected /Volumes/catalog/schema/volume")
        self.schema = f"{catalog}.{schema}"

    def _table(self, name: str) -> str:
        return quoted(f"{self.schema}.{name}")

    def _sql(self, statement: str, **params: str) -> list[dict]:
        from databricks.sdk.service.sql import (
            Disposition,
            Format,
            StatementParameterListItem,
            StatementState,
        )

        api = self.client.statement_execution
        r = api.execute_statement(
            statement=statement,
            warehouse_id=self.warehouse_id,
            parameters=[StatementParameterListItem(name=k, value=v) for k, v in params.items()],
            wait_timeout="30s",
            format=Format.JSON_ARRAY,
            disposition=Disposition.INLINE,
        )
        deadline = time.monotonic() + 60
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
            if time.monotonic() > deadline:
                api.cancel_execution(r.statement_id)
                raise TimeoutError("The SQL warehouse took too long to answer")
            time.sleep(1)
            r = api.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(r.status.error.message if r.status.error else "The query failed")
        if not r.manifest or not r.manifest.schema or not r.manifest.schema.columns:
            return []
        names = [c.name for c in r.manifest.schema.columns]
        rows = list((r.result and r.result.data_array) or [])
        chunk = r.result and r.result.next_chunk_index
        while chunk:
            part = api.get_statement_result_chunk_n(r.statement_id, chunk)
            rows += part.data_array or []
            chunk = part.next_chunk_index
        return [dict(zip(names, row, strict=True)) for row in rows]

    def certificates(self) -> list[Certificate]:
        rows = self._sql(
            f"""SELECT certificate_id AS id, evidence_sha256, issued_at, contract, old_table,
                old_version, new_table, new_version, verdict, simple_match_test, summary, page
            FROM {self._table("certificates")} WHERE certificate_id IS NOT NULL
            ORDER BY issued_at DESC, certificates.new_version DESC LIMIT 1000"""
        )
        numbers = ("old_version", "new_version")
        return [
            Certificate(**{k: int(v) if k in numbers else v for k, v in r.items()}) for r in rows
        ]

    def events(self) -> list[Event]:
        rows = self._sql(
            f"""SELECT event_id, certificate_id, evidence_sha256, role, decision, decided_by,
                to_json(accepted_fixes) AS accepted_fixes, coalesce(note, '') AS note,
                date_format(to_utc_timestamp(decided_at, current_timezone()),
                            "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'") AS decided_at
            FROM {self._table("signoffs")}"""
        )
        return [
            Event(**r | {"accepted_fixes": json.loads(r["accepted_fixes"] or "[]")}) for r in rows
        ]

    def roles(self, user: str) -> set[str]:
        rows = self._sql(
            f"SELECT role FROM {self._table('approvers')} WHERE lower(email) = lower(:user)",
            user=user,
        )
        return {r["role"] for r in rows}

    def evidence(self, cert: Certificate) -> tuple[bytes, bytes]:
        if not cert.page.startswith(self.files + "/") or ".." in cert.page:
            raise ValueError("The certificate points outside the certificates volume")
        paths = cert.page, cert.page.removesuffix(".html") + ".json"
        return tuple(self.client.files.download(p).contents.read() for p in paths)

    def changed_tables(self, cert: Certificate) -> list[str]:
        """Tables whose rows may differ from the certified version."""
        ops = ", ".join(f"'{o}'" for o in MAINTENANCE)
        changed = []
        for name, version in (
            (cert.old_table, cert.old_version),
            (cert.new_table, cert.new_version),
        ):
            rows = self._sql(
                f"""SELECT count_if(version > {int(version)} AND operation NOT IN ({ops})) AS later,
                    max(version) AS latest FROM (DESCRIBE HISTORY {quoted(name)})"""
            )
            # A latest version below the certified one means the table was dropped and recreated.
            if int(rows[0]["later"]) or int(rows[0]["latest"]) < version:
                changed.append(name)
        return changed

    def add(self, e: Event) -> None:
        self._sql(
            f"""INSERT INTO {self._table("signoffs")}
                (event_id, certificate_id, evidence_sha256, role, decision, decided_by,
                 accepted_fixes, note, decided_at)
            VALUES (:event_id, :certificate_id, :evidence, :role, :decision, :decided_by,
                    from_json(:fixes, 'array<string>'), :note, current_timestamp())""",
            event_id=e.event_id,
            certificate_id=e.certificate_id,
            evidence=e.evidence_sha256,
            role=e.role,
            decision=e.decision,
            decided_by=e.decided_by,
            fixes=json.dumps(e.accepted_fixes),
            note=e.note,
        )


class DemoStore:
    """Certificates written by `safetoswitch demo`. Decisions are lost when the app stops."""

    PEOPLE = {
        "olivia@example.com": {"owner"},
        "chen@example.com": {"consumer"},
        "sam@example.com": {"owner", "consumer"},
        "visitor@example.com": set(),
    }

    def __init__(self, folder: Path, fingerprint):
        self._events: list[Event] = []
        self.changed: list[str] = []
        self._certificates = []
        for record in sorted(folder.glob("*/certificate.json")):
            r = json.loads(record.read_text())
            if "certificate_id" not in r:
                continue
            page = record.with_suffix(".html")
            self._certificates.append(
                Certificate(
                    id=r["certificate_id"],
                    evidence_sha256=fingerprint(page.read_bytes(), record.read_bytes()),
                    issued_at=r["issued_at"],
                    contract=r["contract"]["name"],
                    old_table=r["contract"]["old_table"],
                    old_version=None,
                    # The local scenarios share one table name; keep them apart in the list.
                    new_table=f"{r['contract']['new_table']}_{record.parent.name}",
                    new_version=None,
                    verdict=r["verdict"],
                    simple_match_test=r["simple_match_test"],
                    summary=r["summary"],
                    page=str(page),
                )
            )

    def certificates(self) -> list[Certificate]:
        return list(self._certificates)

    def events(self) -> list[Event]:
        return list(self._events)

    def roles(self, user: str) -> set[str]:
        return self.PEOPLE.get(user, set())

    def evidence(self, cert: Certificate) -> tuple[bytes, bytes]:
        page = Path(cert.page)
        return page.read_bytes(), page.with_suffix(".json").read_bytes()

    def changed_tables(self, cert: Certificate) -> list[str]:
        return self.changed

    def add(self, e: Event) -> None:
        now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self._events.append(Event(**vars(e) | {"decided_at": now}))
