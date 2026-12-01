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

from runtime.commands import JobCommand
from runtime.models import JobRecord
from runtime.store import JobAlreadyExists, JobNotFound, JobStoreError, _JOB_ID_RE
from runtime.webhooks import WebhookEvent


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
        migrations = sorted(Path(__file__).with_name("migrations").glob("*.sql"))
        with self._connect() as connection:
            with connection.cursor() as cursor:
                for migration in migrations:
                    statements = [part.strip() for part in migration.read_text(encoding="utf-8").split(";") if part.strip()]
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
                        """INSERT INTO openmontage_job_queue (job_id, available_at)
                           VALUES (%s, NOW())""",
                        (record.job_id,),
                    )
                    self._insert_webhook_event(cursor, record, "job.queued")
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
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT record FROM openmontage_jobs WHERE job_id = %s FOR UPDATE",
                    (record.job_id,),
                )
                previous_row = cursor.fetchone()
                if previous_row is None:
                    raise JobNotFound(f"Job not found: {record.job_id}")
                previous = self._decode_record(previous_row[0])
                if record.status.value == "completed":
                    cursor.execute(
                        """SELECT 1 FROM openmontage_job_commands
                           WHERE job_id = %s AND action = 'cancel'
                             AND status IN ('pending', 'processing')
                           LIMIT 1""",
                        (record.job_id,),
                    )
                    if cursor.fetchone() is not None:
                        record.status = type(record.status).CANCELLED
                        record.current_stage = None
                        record.last_error = "Cancellation requested"
                if previous.revision != expected_revision:
                    raise JobConcurrencyError(
                        f"Job {record.job_id} changed since revision {expected_revision}"
                    )
                payload = record.model_dump_json()
                cursor.execute(
                    """UPDATE openmontage_jobs
                       SET project_id = %s, status = %s, revision = %s,
                           updated_at = %s, record = %s::jsonb
                       WHERE job_id = %s AND revision = %s""",
                    (record.project_id, record.status.value, record.revision,
                     record.updated_at, payload, record.job_id, expected_revision),
                )
                if cursor.rowcount == 0:
                    raise JobConcurrencyError(
                        f"Job {record.job_id} changed since revision {expected_revision}"
                    )
                state_changed = (
                    previous.status != record.status
                    or previous.current_stage != record.current_stage
                    or previous.stage_statuses != record.stage_statuses
                    or previous.result != record.result
                    or previous.last_error != record.last_error
                )
                if state_changed:
                    self._insert_webhook_event(cursor, record, self._event_type(record))

    @staticmethod
    def _event_type(record: JobRecord) -> str:
        return {
            "queued": "job.queued",
            "planning": "job.started",
            "running": "job.progress",
            "awaiting_approval": "job.awaiting_approval",
            "completed": "job.completed",
            "failed": "job.failed",
            "cancelled": "job.cancelled",
        }.get(record.status.value, "job.updated")

    @staticmethod
    def _insert_webhook_event(cursor: Any, record: JobRecord, event_type: str) -> None:
        event_id = str(uuid.uuid4())
        payload = {
            "id": event_id,
            "type": event_type,
            "created_at": record.updated_at.isoformat(),
            "data": {
                "job_id": record.job_id,
                "project_id": record.project_id,
                "status": record.status.value,
                "revision": record.revision,
                "current_stage": record.current_stage,
                "stage_statuses": {key: value.value for key, value in record.stage_statuses.items()},
                "result": record.result,
                "usage": record.usage.model_dump(mode="json"),
                "error": record.last_error,
            },
        }
        cursor.execute(
            """INSERT INTO openmontage_webhook_outbox
               (event_id, job_id, event_type, payload)
               VALUES (%s::uuid, %s, %s, %s::jsonb)""",
            (event_id, record.job_id, event_type, json.dumps(payload)),
        )

    def enqueue_command(self, job_id: str, action: str, note: str = "") -> str:
        self._validate_job_id(job_id)
        if action not in {"approve", "reject", "cancel"}:
            raise ValueError("Unsupported job command")
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT status FROM openmontage_jobs WHERE job_id = %s FOR UPDATE",
                    (job_id,),
                )
                row = cursor.fetchone()
                if row is None:
                    raise JobNotFound(f"Job not found: {job_id}")
                status = row[0].value if hasattr(row[0], "value") else str(row[0])
                if action in {"approve", "reject"} and status != "awaiting_approval":
                    raise ValueError("Job is not waiting for stage approval")
                if action == "cancel" and status in {"completed", "failed", "cancelled"}:
                    raise ValueError("Job is already in a terminal state")
                command_id = str(uuid.uuid4())
                try:
                    cursor.execute(
                        """INSERT INTO openmontage_job_commands
                           (command_id, job_id, action, note)
                           VALUES (%s::uuid, %s, %s, %s)""",
                        (command_id, job_id, action, note),
                    )
                except Exception as exc:
                    if self._is_unique_violation(exc):
                        raise ValueError("A control command is already pending for this job") from exc
                    raise
                # A job paused at an approval gate has an acknowledged queue row.
                # Reopen it so a worker can consume the durable command.
                cursor.execute(
                    """UPDATE openmontage_job_queue
                       SET status = 'ready', available_at = NOW(),
                           lease_until = NULL, lock_token = NULL, updated_at = NOW()
                       WHERE job_id = %s AND status IN ('done', 'dead')""",
                    (job_id,),
                )
        return command_id

    def claim_command(self, job_id: str, *, lease_seconds: int = 60) -> JobCommand | None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be at least 1")
        token = str(uuid.uuid4())
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """WITH picked AS (
                           SELECT command_id FROM openmontage_job_commands
                           WHERE job_id = %s AND available_at <= NOW()
                             AND (status = 'pending' OR
                                  (status = 'processing' AND lease_until < NOW()))
                           ORDER BY created_at, command_id
                           FOR UPDATE SKIP LOCKED LIMIT 1
                       )
                       UPDATE openmontage_job_commands AS commands
                       SET status = 'processing',
                           attempts = commands.attempts + 1,
                           lease_until = NOW() + (%s * INTERVAL '1 second'),
                           lock_token = %s::uuid
                       FROM picked WHERE commands.command_id = picked.command_id
                       RETURNING commands.command_id::text, commands.job_id,
                                 commands.action, commands.note, commands.lock_token::text""",
                    (job_id, lease_seconds, token),
                )
                row = cursor.fetchone()
        if row is None:
            return None
        return JobCommand(str(row[0]), str(row[1]), str(row[2]), str(row[3]), str(row[4]))

    def complete_command(self, command: JobCommand) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_job_commands
                       SET status = 'completed', completed_at = NOW(),
                           lease_until = NULL, lock_token = NULL
                       WHERE command_id = %s::uuid AND status = 'processing'
                         AND lock_token = %s::uuid AND lease_until > NOW()""",
                    (command.command_id, command.lock_token),
                )
                return cursor.rowcount == 1

    def claim_webhook_events(self, *, limit: int = 25, lease_seconds: int = 60) -> list[WebhookEvent]:
        if limit < 1 or lease_seconds < 1:
            raise ValueError("limit and lease_seconds must be at least 1")
        lock_token = str(uuid.uuid4())
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """WITH picked AS (
                           SELECT event_id FROM openmontage_webhook_outbox
                           WHERE delivered_at IS NULL AND dead_lettered_at IS NULL
                             AND available_at <= NOW()
                             AND (locked_until IS NULL OR locked_until < NOW())
                           ORDER BY created_at, event_id
                           LIMIT %s FOR UPDATE SKIP LOCKED
                       )
                       UPDATE openmontage_webhook_outbox AS events
                       SET locked_until = NOW() + (%s * INTERVAL '1 second'),
                           lock_token = %s::uuid, attempts = events.attempts + 1
                       FROM picked WHERE events.event_id = picked.event_id
                       RETURNING events.event_id::text, events.job_id, events.event_type,
                                 events.payload, events.attempts, events.lock_token::text""",
                    (limit, lease_seconds, lock_token),
                )
                rows = cursor.fetchall()
        result = []
        for row in rows:
            payload = row[3]
            if isinstance(payload, str):
                payload = json.loads(payload)
            result.append(WebhookEvent(str(row[0]), str(row[1]), str(row[2]), payload, int(row[4]), str(row[5])))
        return result

    def mark_webhook_delivered(self, event: WebhookEvent) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_webhook_outbox
                       SET delivered_at = NOW(), locked_until = NULL,
                           lock_token = NULL, last_error = NULL
                       WHERE event_id = %s::uuid AND lock_token = %s::uuid
                         AND delivered_at IS NULL AND dead_lettered_at IS NULL""",
                    (event.event_id, event.lock_token),
                )
                return cursor.rowcount == 1

    def retry_webhook(self, event: WebhookEvent, *, available_at: datetime, error: str) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_webhook_outbox
                       SET available_at = %s, locked_until = NULL,
                           lock_token = NULL, last_error = %s
                       WHERE event_id = %s::uuid AND lock_token = %s::uuid
                         AND delivered_at IS NULL AND dead_lettered_at IS NULL""",
                    (available_at, error[:2000], event.event_id, event.lock_token),
                )
                return cursor.rowcount == 1

    def dead_letter_webhook(self, event: WebhookEvent, *, error: str) -> bool:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_webhook_outbox
                       SET dead_lettered_at = NOW(), locked_until = NULL,
                           lock_token = NULL, last_error = %s
                       WHERE event_id = %s::uuid AND lock_token = %s::uuid
                         AND delivered_at IS NULL AND dead_lettered_at IS NULL""",
                    (error[:2000], event.event_id, event.lock_token),
                )
                return cursor.rowcount == 1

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
