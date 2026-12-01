"""PostgreSQL job persistence and transactional outbox implementation.

The psycopg 3 driver is imported lazily so local JSON-only development does not
need a database driver installed. Job creation and its dispatch event are
committed in one transaction.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Protocol

from runtime.models import JobRecord
from runtime.store import JobAlreadyExists, JobNotFound, JobStoreError, _JOB_ID_RE


class JobConcurrencyError(JobStoreError):
    """Raised when a stale worker attempts to overwrite a newer job revision."""


@dataclass(frozen=True)
class OutboxEvent:
    outbox_id: int
    job_id: str
    attempts: int
    lock_token: str


class OutboxStore(Protocol):
    def claim_outbox(self, *, limit: int = 50, lease_seconds: int = 60) -> list[OutboxEvent]: ...
    def mark_outbox_delivered(self, event: OutboxEvent) -> bool: ...
    def retry_outbox(self, event: OutboxEvent, *, available_at: datetime, error: str) -> bool: ...


class PostgresJobStore:
    """Multi-process JobStore backed by PostgreSQL.

    Set OPENMONTAGE_DATABASE_URL to a dedicated PostgreSQL database. The
    adapter expects psycopg 3 (`pip install 'psycopg[binary]>=3.1'`).
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        connection_factory: Callable[[], Any] | None = None,
    ) -> None:
        self.dsn = dsn or os.environ.get("OPENMONTAGE_DATABASE_URL", "")
        if connection_factory is None and not self.dsn:
            raise ValueError("Set OPENMONTAGE_DATABASE_URL for PostgreSQL persistence")
        self._connection_factory = connection_factory

    def _connect(self) -> Any:
        if self._connection_factory is not None:
            return self._connection_factory()
        try:
            import psycopg
        except ImportError as exc:
            raise JobStoreError(
                "PostgreSQL support requires psycopg 3; install 'psycopg[binary]>=3.1'"
            ) from exc
        return psycopg.connect(self.dsn)

    @staticmethod
    def _validate_job_id(job_id: str) -> None:
        if not isinstance(job_id, str) or not _JOB_ID_RE.fullmatch(job_id):
            raise ValueError("Invalid job_id")

    @staticmethod
    def _decode_record(value: Any) -> JobRecord:
        if isinstance(value, str):
            value = json.loads(value)
        return JobRecord.model_validate(value)

    @staticmethod
    def _is_unique_violation(exc: Exception) -> bool:
        return getattr(exc, "sqlstate", None) == "23505"

    def initialize(self) -> None:
        """Apply the idempotent base schema migration."""
        migration = Path(__file__).with_name("migrations") / "0001_runtime.sql"
        statements = [part.strip() for part in migration.read_text(encoding="utf-8").split(";") if part.strip()]
        with self._connect() as connection:
            with connection.cursor() as cursor:
                for statement in statements:
                    cursor.execute(statement)

    def create(self, record: JobRecord) -> None:
        self._validate_job_id(record.job_id)
        payload = record.model_dump_json()
        try:
            with self._connect() as connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """INSERT INTO openmontage_jobs
                           (job_id, project_id, status, revision, created_at, updated_at, record)
                           VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)""",
                        (record.job_id, record.project_id, record.status.value,
                         record.revision, record.created_at, record.updated_at, payload),
                    )
                    cursor.execute(
                        """INSERT INTO openmontage_outbox
                           (event_type, aggregate_id, payload)
                           VALUES (%s, %s, %s::jsonb)""",
                        ("job.queued", record.job_id, json.dumps({"job_id": record.job_id})),
                    )
        except Exception as exc:
            if self._is_unique_violation(exc):
                raise JobAlreadyExists(f"Job already exists: {record.job_id}") from exc
            raise

    def get(self, job_id: str) -> JobRecord:
        self._validate_job_id(job_id)
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT record FROM openmontage_jobs WHERE job_id = %s", (job_id,))
                row = cursor.fetchone()
        if row is None:
            raise JobNotFound(f"Job not found: {job_id}")
        return self._decode_record(row[0])

    def save(self, record: JobRecord) -> None:
        self._validate_job_id(record.job_id)
        expected_revision = record.revision - 1
        if expected_revision < 1:
            raise ValueError("Saved job revisions must advance from revision 1")
        payload = record.model_dump_json()
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_jobs
                       SET project_id = %s, status = %s, revision = %s,
                           updated_at = %s, record = %s::jsonb
                       WHERE job_id = %s AND revision = %s""",
                    (record.project_id, record.status.value, record.revision,
                     record.updated_at, payload, record.job_id, expected_revision),
                )
                if cursor.rowcount == 0:
                    cursor.execute("SELECT 1 FROM openmontage_jobs WHERE job_id = %s", (record.job_id,))
                    if cursor.fetchone() is None:
                        raise JobNotFound(f"Job not found: {record.job_id}")
                    raise JobConcurrencyError(
                        f"Job {record.job_id} changed since revision {expected_revision}"
                    )

    def exists(self, job_id: str) -> bool:
        self._validate_job_id(job_id)
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1 FROM openmontage_jobs WHERE job_id = %s", (job_id,))
                return cursor.fetchone() is not None

    def list(self, *, limit: int = 100) -> list[JobRecord]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT record FROM openmontage_jobs ORDER BY created_at DESC LIMIT %s",
                    (limit,),
                )
                rows = cursor.fetchall()
        return [self._decode_record(row[0]) for row in rows]

    def claim_outbox(self, *, limit: int = 50, lease_seconds: int = 60) -> list[OutboxEvent]:
        if limit < 1 or lease_seconds < 1:
            raise ValueError("limit and lease_seconds must be at least 1")
        lock_token = str(uuid.uuid4())
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """WITH picked AS (
                           SELECT id FROM openmontage_outbox
                           WHERE delivered_at IS NULL AND available_at <= NOW()
                             AND (locked_until IS NULL OR locked_until < NOW())
                           ORDER BY id
                           FOR UPDATE SKIP LOCKED
                           LIMIT %s
                       )
                       UPDATE openmontage_outbox AS outbox
                       SET locked_until = NOW() + (%s * INTERVAL '1 second'),
                           lock_token = %s::uuid,
                           attempts = outbox.attempts + 1
                       FROM picked
                       WHERE outbox.id = picked.id
                       RETURNING outbox.id, outbox.payload->>'job_id',
                                 outbox.attempts, outbox.lock_token::text""",
                    (limit, lease_seconds, lock_token),
                )
                rows = cursor.fetchall()
        return [OutboxEvent(int(row[0]), str(row[1]), int(row[2]), str(row[3])) for row in rows]

    def mark_outbox_delivered(self, event: OutboxEvent) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_outbox
                       SET delivered_at = NOW(), locked_until = NULL,
                           lock_token = NULL, last_error = NULL
                       WHERE id = %s AND lock_token = %s::uuid AND delivered_at IS NULL""",
                    (event.outbox_id, event.lock_token),
                )
                return cursor.rowcount == 1

    def retry_outbox(self, event: OutboxEvent, *, available_at: datetime, error: str) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_outbox
                       SET available_at = %s, locked_until = NULL,
                           lock_token = NULL, last_error = %s
                       WHERE id = %s AND lock_token = %s::uuid AND delivered_at IS NULL""",
                    (available_at, error[:2000], event.outbox_id, event.lock_token),
                )
                return cursor.rowcount == 1
