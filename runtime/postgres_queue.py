"""Durable PostgreSQL-backed job queue with leased, concurrent worker claims."""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

from runtime.postgres_store import PostgresJobStore


@dataclass(frozen=True)
class JobLease:
    job_id: str
    attempts: int
    lease_until: float
    lock_token: str


class JobQueue(Protocol):
    def claim(self, *, now: float, lease_seconds: int) -> JobLease | None: ...
    def heartbeat(self, lease: JobLease, *, lease_until: float) -> bool: ...
    def acknowledge(self, lease: JobLease) -> bool: ...
    def retry(self, lease: JobLease, *, available_at: float, max_attempts: int) -> bool: ...
    def reclaim_expired(self, *, now: float, limit: int = 100, max_attempts: int = 3) -> list[str]: ...


class PostgresJobQueue:
    """Claim queued jobs directly from Neon/PostgreSQL using SKIP LOCKED.

    Queue state lives in `openmontage_job_queue`; job payloads and execution
    history remain in `openmontage_jobs`. Every claim is fenced by a UUID token
    so a worker whose lease expired cannot acknowledge or retry a newer claim.
    """

    def __init__(self, store: PostgresJobStore) -> None:
        self.store = store

    @staticmethod
    def _dt(epoch: float) -> datetime:
        return datetime.fromtimestamp(epoch, tz=timezone.utc)

    def enqueue(self, job_id: str, *, available_at: float | None = None) -> bool:
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO openmontage_job_queue (job_id, available_at)
                       VALUES (%s, %s) ON CONFLICT (job_id) DO NOTHING""",
                    (job_id, self._dt(available_at if available_at is not None else time.time())),
                )
                return cursor.rowcount == 1

    def claim(self, *, now: float, lease_seconds: int) -> JobLease | None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be at least 1")
        token = str(uuid.uuid4())
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """WITH picked AS (
                           SELECT job_id FROM openmontage_job_queue
                           WHERE status = 'ready' AND available_at <= %s
                           ORDER BY available_at, created_at, job_id
                           FOR UPDATE SKIP LOCKED LIMIT 1
                       )
                       UPDATE openmontage_job_queue AS q
                       SET status = 'processing', attempts = q.attempts + 1,
                           lease_until = %s + (%s * INTERVAL '1 second'),
                           lock_token = %s::uuid, updated_at = NOW()
                       FROM picked WHERE q.job_id = picked.job_id
                       RETURNING q.job_id, q.attempts, EXTRACT(EPOCH FROM q.lease_until), q.lock_token::text""",
                    (self._dt(now), self._dt(now), lease_seconds, token),
                )
                row = cursor.fetchone()
        if row is None:
            return None
        return JobLease(str(row[0]), int(row[1]), float(row[2]), str(row[3]))

    def heartbeat(self, lease: JobLease, *, lease_until: float) -> bool:
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_job_queue SET lease_until = %s, updated_at = NOW()
                       WHERE job_id = %s AND status = 'processing' AND lock_token = %s::uuid
                         AND lease_until > NOW()""",
                    (self._dt(lease_until), lease.job_id, lease.lock_token),
                )
                return cursor.rowcount == 1

    def acknowledge(self, lease: JobLease) -> bool:
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_job_queue AS queue
                       SET status = CASE WHEN EXISTS (
                               SELECT 1 FROM openmontage_job_commands AS commands
                               WHERE commands.job_id = queue.job_id
                                 AND commands.status IN ('pending', 'processing')
                           ) THEN 'ready' ELSE 'done' END,
                           available_at = NOW(), lease_until = NULL, lock_token = NULL,
                           last_error = NULL, updated_at = NOW()
                       WHERE queue.job_id = %s AND queue.status = 'processing'
                         AND queue.lock_token = %s::uuid
                         AND queue.lease_until > NOW()""",
                    (lease.job_id, lease.lock_token),
                )
                return cursor.rowcount == 1

    def retry(self, lease: JobLease, *, available_at: float, max_attempts: int) -> bool:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """UPDATE openmontage_job_queue
                       SET status = CASE WHEN attempts >= %s THEN 'dead' ELSE 'ready' END,
                           available_at = %s, lease_until = NULL, lock_token = NULL,
                           last_error = 'worker execution failed', updated_at = NOW()
                       WHERE job_id = %s AND status = 'processing' AND lock_token = %s::uuid
                         AND lease_until > NOW()
                       RETURNING status""",
                    (max_attempts, self._dt(available_at), lease.job_id, lease.lock_token),
                )
                row = cursor.fetchone()
                if row and row[0] == 'dead':
                    self._mark_job_failed(cursor, lease.job_id, 'Worker retry limit exhausted')
                return row is not None

    @staticmethod
    def _mark_job_failed(cursor: Any, job_id: str, reason: str) -> None:
        cursor.execute(
            """UPDATE openmontage_jobs
               SET status = 'failed', revision = revision + 1, updated_at = NOW(),
                   record = jsonb_set(
                       jsonb_set(
                           jsonb_set(
                               jsonb_set(record, '{status}', to_jsonb('failed'::text)),
                               '{revision}', to_jsonb(revision + 1)
                           ),
                           '{updated_at}', to_jsonb(NOW())
                       ),
                       '{last_error}', to_jsonb(%s::text)
                   )
               WHERE job_id = %s AND status NOT IN
                   ('completed', 'failed', 'cancelled', 'awaiting_approval')
               RETURNING record""",
            (reason, job_id),
        )
        row = cursor.fetchone()
        if not row:
            return
        record = row[0]
        if isinstance(record, str):
            record = json.loads(record)
        cursor.execute(
            """WITH event AS (SELECT gen_random_uuid() AS event_id)
               INSERT INTO openmontage_webhook_outbox
                   (event_id, job_id, event_type, payload)
               SELECT event_id, %s, 'job.failed',
                   jsonb_build_object(
                       'id', event_id::text,
                       'type', 'job.failed',
                       'created_at', NOW(),
                       'data', jsonb_build_object(
                           'job_id', %s,
                           'project_id', %s,
                           'status', 'failed',
                           'revision', %s,
                           'current_stage', %s::jsonb,
                           'stage_statuses', %s::jsonb,
                           'result', %s::jsonb,
                           'usage', %s::jsonb,
                           'error', %s
                       )
                   )
               FROM event""",
            (
                job_id, job_id, record.get('project_id'), record.get('revision'),
                json.dumps(record.get('current_stage')),
                json.dumps(record.get('stage_statuses', {})),
                json.dumps(record.get('result', {})),
                json.dumps(record.get('usage', {})),
                reason,
            ),
        )

    def reclaim_expired(self, *, now: float, limit: int = 100, max_attempts: int = 3) -> list[str]:
        if limit < 1 or max_attempts < 1:
            raise ValueError("limit and max_attempts must be at least 1")
        with self.store._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """WITH expired AS (
                           SELECT job_id FROM openmontage_job_queue
                           WHERE status = 'processing' AND lease_until <= %s
                           ORDER BY lease_until, job_id
                           FOR UPDATE SKIP LOCKED LIMIT %s
                       )
                       UPDATE openmontage_job_queue AS q
                       SET status = CASE WHEN q.attempts >= %s THEN 'dead' ELSE 'ready' END,
                           lease_until = NULL, lock_token = NULL,
                           last_error = 'worker lease expired', updated_at = NOW()
                       FROM expired WHERE q.job_id = expired.job_id
                       RETURNING q.job_id, q.status""",
                    (self._dt(now), limit, max_attempts),
                )
                rows = cursor.fetchall()
                for job_id, status in rows:
                    if status == 'dead':
                        self._mark_job_failed(cursor, str(job_id), 'Worker lease expired after retry limit')
                return [str(row[0]) for row in rows]
