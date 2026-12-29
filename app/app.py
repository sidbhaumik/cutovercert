"""The sign-off app: review a certificate, approve or reject it, and see who decided what."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from signoff import Certificate, Event, Refused, check, newest, status
from store import DatabricksStore, DemoStore

log = logging.getLogger("safetoswitch")
STATIC = Path(__file__).parent / "static"


def fingerprint(page: bytes, record: bytes) -> str:
    """Must match safetoswitch.certificate.evidence_sha256."""
    return hashlib.sha256(
        hashlib.sha256(page).digest() + hashlib.sha256(record).digest()
    ).hexdigest()


class Decision(BaseModel):
    role: str
    decision: str
    note: str = Field("", max_length=2000)
    accepted_fixes: list[str] = Field(default_factory=list, max_length=100)


def create_app(store, *, demo: bool = False, two_person: bool = True) -> FastAPI:
    app = FastAPI(title="SafeToSwitch sign-off", docs_url=None, redoc_url=None, openapi_url=None)
    pool = ThreadPoolExecutor(8)

    def user(
        x_forwarded_email: str | None = Header(None), x_demo_user: str | None = Header(None)
    ) -> str:
        # Databricks Apps sets x-forwarded-email itself, after sign-in, and replaces any sent value.
        who = x_demo_user if demo else x_forwarded_email
        if not who or (demo and who not in DemoStore.PEOPLE):
            raise HTTPException(401, "Sign in to continue.")
        return who.lower()

    def find(certificates: list[Certificate], certificate_id: str) -> Certificate:
        for c in certificates:
            if c.id == certificate_id:
                return c
        raise HTTPException(404, "No such certificate.")

    def evidence(cert: Certificate) -> tuple[bytes, dict]:
        page, record = store.evidence(cert)
        if fingerprint(page, record) != cert.evidence_sha256:
            raise HTTPException(
                409, "The evidence files changed after this certificate was issued."
            )
        return page, json.loads(record)

    def pending(record: dict) -> list[dict]:
        return [
            {"id": c["fix"], "found": c["found"].removesuffix(". Not yet accepted")}
            for c in record["checks"]
            if c["pending"]
        ]

    @app.exception_handler(Exception)
    def unexpected(request: Request, error: Exception):
        log.error("%s %s failed", request.method, request.url.path, exc_info=error)
        return JSONResponse({"detail": "Something went wrong. The app log has the details."}, 500)

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cache-Control"] = "no-store"
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; frame-ancestors 'self'; base-uri 'none'; form-action 'none'",
        )
        return response

    @app.get("/")
    def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/static/{name}")
    def static(name: str):
        if name not in ("app.js", "app.css"):
            raise HTTPException(404)
        return FileResponse(STATIC / name)

    @app.get("/api/people")
    def people():
        """Only the local demo can switch between people."""
        return list(DemoStore.PEOPLE) if demo else []

    @app.get("/api/certificates")
    def certificates(who: str = Depends(user)):
        found, history, roles = (
            f.result()
            for f in (
                pool.submit(store.certificates),
                pool.submit(store.events),
                pool.submit(store.roles, who),
            )
        )
        latest = newest(found)
        known = {c.id: c for c in found}
        return {
            "user": who,
            "roles": sorted(roles),
            "two_person": two_person,
            "certificates": [
                {
                    **asdict(c),
                    "newest": latest[c.new_table] == c.id,
                    "status": status(c, history, latest[c.new_table] == c.id, two_person),
                }
                for c in found
            ],
            "history": [
                {**asdict(e), "new_table": known[e.certificate_id].new_table}
                for e in sorted(history, key=lambda e: e.decided_at, reverse=True)
                if e.certificate_id in known
            ],
        }

    @app.get("/api/certificates/{certificate_id}")
    def certificate(certificate_id: str, who: str = Depends(user)):
        cert = find(store.certificates(), certificate_id)
        files, changed = pool.submit(evidence, cert), pool.submit(store.changed_tables, cert)
        return {"pending_fixes": pending(files.result()[1]), "changed_tables": changed.result()}

    @app.get("/api/certificates/{certificate_id}/page")
    def page(certificate_id: str, x_forwarded_email: str | None = Header(None)):
        # Opened in a frame, which cannot send the demo header. Databricks sends its own header.
        if not demo:
            user(x_forwarded_email)
        body, _ = evidence(find(store.certificates(), certificate_id))
        policy = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'self'; sandbox"
        return Response(body, media_type="text/html", headers={"Content-Security-Policy": policy})

    @app.post("/api/certificates/{certificate_id}/decisions")
    def decide(
        certificate_id: str,
        body: Decision,
        who: str = Depends(user),
        x_requested_with: str | None = Header(None),
    ):
        if x_requested_with != "safetoswitch":  # other sites cannot send this header
            raise HTTPException(403, "Use the app to record a decision.")
        found = store.certificates()
        cert = find(found, certificate_id)
        _, record = evidence(cert)
        fixes = {f["id"] for f in pending(record)}
        try:
            check(
                cert,
                store.events(),
                is_newest=newest(found)[cert.new_table] == cert.id,
                two_person=two_person,
                user=who,
                user_roles=store.roles(who),
                role=body.role,
                decision=body.decision,
                note=body.note,
                accepted=set(body.accepted_fixes),
                pending_fixes=fixes,
            )
            if body.decision == "approve" and (changed := store.changed_tables(cert)):
                raise Refused(
                    f"Changed since it was certified: {', '.join(changed)}. Certify it again."
                )
        except Refused as e:
            raise HTTPException(409, str(e)) from None
        accepts = body.role == "consumer" and body.decision == "approve"
        event = Event(
            event_id=uuid.uuid4().hex,
            certificate_id=cert.id,
            evidence_sha256=cert.evidence_sha256,
            role=body.role,
            decision=body.decision,
            decided_by=who,
            accepted_fixes=sorted(fixes) if accepts else [],
            note=body.note.strip(),
        )
        store.add(event)
        return {"event_id": event.event_id}

    return app


def from_environment() -> FastAPI:
    two_person = os.environ.get("TWO_PERSON_RULE", "true").lower() != "false"
    folder = os.environ.get("SAFETOSWITCH_DEMO")
    if folder:
        if "DATABRICKS_APP_NAME" in os.environ:
            raise RuntimeError("Demo mode has no sign-in, so it must not run on Databricks")
        return create_app(DemoStore(Path(folder), fingerprint), demo=True, two_person=two_person)
    store = DatabricksStore(os.environ["DATABRICKS_WAREHOUSE_ID"], os.environ["SAFETOSWITCH_FILES"])
    return create_app(store, two_person=two_person)


def __getattr__(name: str):
    """Build the app when a server asks for `app:app`, so tests can import this file freely."""
    if name == "app":
        globals()["app"] = from_environment()
        return globals()["app"]
    raise AttributeError(name)
