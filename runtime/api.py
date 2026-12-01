"""Authenticated HTTP API for the OpenMontage headless runtime."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from runtime.models import JobRecord, ProductionRequest
from runtime.postgres_store import JobConcurrencyError, PostgresJobStore
from runtime.service import HeadlessRuntime
from runtime.store import JobAlreadyExists, JobNotFound, JobStoreError


MAX_REQUEST_BYTES = 2 * 1024 * 1024
_IDEMPOTENCY_KEY_MAX = 200


class _RequestBodyTooLarge(Exception):
    pass


class RequestBodyLimitMiddleware:
    """Enforce the request limit even when Content-Length is absent."""

    def __init__(self, app: Any, *, max_bytes: int = MAX_REQUEST_BYTES) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or scope.get("path") != "/v1/jobs" or scope.get("method") != "POST":
            await self.app(scope, receive, send)
            return

        headers = {key.lower(): value for key, value in scope.get("headers", [])}
        raw_length = headers.get(b"content-length")
        if raw_length:
            try:
                if int(raw_length) > self.max_bytes:
                    await self._reject(send)
                    return
            except ValueError:
                await self._reject(send, 400, b'{"detail":"Invalid Content-Length"}')
                return

        received = 0

        async def limited_receive() -> dict[str, Any]:
            nonlocal received
            message = await receive()
            if message.get("type") == "http.request":
                received += len(message.get("body", b""))
                if received > self.max_bytes:
                    raise _RequestBodyTooLarge
            return message

        try:
            await self.app(scope, limited_receive, send)
        except _RequestBodyTooLarge:
            await self._reject(send)

    @staticmethod
    async def _reject(send: Any, code: int = 413, body: bytes = b'{"detail":"Request body too large"}') -> None:
        await send({"type": "http.response.start", "status": code, "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())]})
        await send({"type": "http.response.body", "body": body})


class ApprovalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    approved: bool
    note: str = Field(default="", max_length=2000)


class CancelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    note: str = Field(default="", max_length=2000)


def _job_id_for_idempotency_key(key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:40]
    return f"api_{digest}"


def create_app(
    runtime: HeadlessRuntime | None = None,
    *,
    api_key: str | None = None,
    on_job_submitted: Any | None = None,
) -> FastAPI:
    """Build the API with injected runtime dependencies.

    Production defaults to PostgreSQL. The database migration must be applied
    before serving requests. API authentication is mandatory and never falls
    back to an unauthenticated mode.
    """
    configured_key = api_key if api_key is not None else os.environ.get("OPENMONTAGE_API_KEY", "")
    if not configured_key or len(configured_key) < 32:
        raise RuntimeError(
            "OPENMONTAGE_API_KEY must be configured with at least 32 characters"
        )

    if runtime is None:
        runtime = HeadlessRuntime(store=PostgresJobStore(), prepare_workspace=False)

    app = FastAPI(
        title="OpenMontage Runtime API",
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.add_middleware(RequestBodyLimitMiddleware)
    app.state.runtime = runtime

    async def authenticate(
        authorization: str | None = Header(default=None),
    ) -> None:
        scheme, separator, supplied = (authorization or "").partition(" ")
        if (
            not separator
            or scheme.lower() != "bearer"
            or not supplied
            or not hmac.compare_digest(supplied, configured_key)
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing API credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )

    @app.exception_handler(JobNotFound)
    async def not_found_handler(_: Request, exc: JobNotFound) -> JSONResponse:
        return JSONResponse(status_code=404, content={"detail": str(exc)})

    @app.exception_handler(JobConcurrencyError)
    async def concurrency_handler(_: Request, __: JobConcurrencyError) -> JSONResponse:
        return JSONResponse(
            status_code=409,
            content={"detail": "Job was updated concurrently; fetch its latest state"},
        )

    @app.exception_handler(JobStoreError)
    async def store_error_handler(_: Request, __: JobStoreError) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": "Job storage unavailable"})

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(
        "/v1/jobs",
        response_model=JobRecord,
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=[Depends(authenticate)],
    )
    async def submit_job(
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> JobRecord | JSONResponse:
        if (
            not idempotency_key
            or not idempotency_key.strip()
            or len(idempotency_key) > _IDEMPOTENCY_KEY_MAX
        ):
            raise HTTPException(
                status_code=400,
                detail="A non-empty Idempotency-Key header (max 200 characters) is required",
            )

        content_length = request.headers.get("content-length")
        if content_length:
            try:
                if int(content_length) > MAX_REQUEST_BYTES:
                    raise HTTPException(status_code=413, detail="Request body too large")
            except ValueError:
                raise HTTPException(status_code=400, detail="Invalid Content-Length")

        raw = await request.body()
        try:
            payload = json.loads(raw)
            production_request = ProductionRequest.model_validate(payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise HTTPException(status_code=400, detail="Request body must be valid JSON")
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail=exc.errors(include_input=False, include_context=False))

        expected_job_id = _job_id_for_idempotency_key(idempotency_key.strip())
        production_request = production_request.model_copy(
            update={"job_id": expected_job_id}
        )
        try:
            existing = runtime.get_job(expected_job_id)
        except JobNotFound:
            existing = None

        if existing is not None:
            if existing.request.model_dump(mode="json") != production_request.model_dump(mode="json"):
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency-Key was already used with a different request",
                )
            return JSONResponse(
                status_code=200,
                content=existing.model_dump(mode="json"),
                headers={"Idempotency-Replayed": "true"},
            )

        try:
            created = runtime.submit(production_request)
            if on_job_submitted is not None:
                on_job_submitted(created)
            return created
        except JobAlreadyExists:
            existing = runtime.get_job(expected_job_id)
            if existing.request.model_dump(mode="json") != production_request.model_dump(mode="json"):
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency-Key was already used with a different request",
                )
            return JSONResponse(
                status_code=200,
                content=existing.model_dump(mode="json"),
                headers={"Idempotency-Replayed": "true"},
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    @app.get(
        "/v1/jobs",
        response_model=list[JobRecord],
        dependencies=[Depends(authenticate)],
    )
    async def list_jobs(limit: int = Query(default=50, ge=1, le=100)) -> list[JobRecord]:
        try:
            return runtime.list_jobs(limit=limit)
        except NotImplementedError:
            raise HTTPException(status_code=501, detail="Job listing is not supported by this store")

    @app.get(
        "/v1/jobs/{job_id}",
        response_model=JobRecord,
        dependencies=[Depends(authenticate)],
    )
    async def get_job(job_id: str) -> JobRecord:
        return runtime.get_job(job_id)

    @app.get(
        "/v1/jobs/{job_id}/result",
        dependencies=[Depends(authenticate)],
    )
    async def get_result(job_id: str) -> dict[str, Any]:
        job = runtime.get_job(job_id)
        return {
            "job_id": job.job_id,
            "status": job.status.value,
            "result": job.result,
            "usage": job.usage.model_dump(mode="json"),
            "error": job.last_error,
        }

    @app.post(
        "/v1/jobs/{job_id}/approval",
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=[Depends(authenticate)],
    )
    async def decide_approval(job_id: str, decision: ApprovalRequest) -> dict[str, str]:
        try:
            command_id = runtime.store.enqueue_command(
                job_id, "approve" if decision.approved else "reject", decision.note,
            )
        except JobNotFound:
            raise
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {
            "command_id": command_id, "job_id": job_id,
            "action": "approve" if decision.approved else "reject",
            "status": "queued",
        }

    @app.post(
        "/v1/jobs/{job_id}/cancel",
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=[Depends(authenticate)],
    )
    async def cancel_job(job_id: str, decision: CancelRequest | None = None) -> dict[str, str]:
        note = decision.note if decision is not None else ""
        try:
            command_id = runtime.store.enqueue_command(job_id, "cancel", note)
        except JobNotFound:
            raise
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return {
            "command_id": command_id, "job_id": job_id,
            "action": "cancel", "status": "queued",
        }

    return app

