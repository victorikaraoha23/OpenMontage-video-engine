"""Queue consumer that delegates actual stage execution to StageExecutionEngine."""
from __future__ import annotations

import threading
import time
from typing import Any

from runtime.executor import StageExecutionEngine
from runtime.models import JobStatus
from runtime.postgres_queue import JobLease, JobQueue


class QueueWorker:
    """Run one claimed job with renewable, token-fenced PostgreSQL leases."""

    _ACK_STATUSES = {
        JobStatus.COMPLETED, JobStatus.FAILED,
        JobStatus.CANCELLED, JobStatus.AWAITING_APPROVAL,
    }

    def __init__(
        self, queue: JobQueue, engine: StageExecutionEngine, *,
        lease_seconds: int = 120, max_attempts: int = 3,
        retry_delay_seconds: int = 30, clock: Any = time.time,
    ) -> None:
        if lease_seconds < 3:
            raise ValueError("lease_seconds must be at least 3")
        if max_attempts < 1 or retry_delay_seconds < 0:
            raise ValueError("max_attempts must be positive and retry delay non-negative")
        self.queue, self.engine = queue, engine
        self.lease_seconds, self.max_attempts = lease_seconds, max_attempts
        self.retry_delay_seconds, self.clock = retry_delay_seconds, clock

    def run_once(self) -> str | None:
        now = self.clock()
        self.queue.reclaim_expired(now=now, limit=100, max_attempts=self.max_attempts)
        lease = self.queue.claim(now=now, lease_seconds=self.lease_seconds)
        if lease is None:
            return None
        stop_heartbeat = threading.Event()
        heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, args=(lease, stop_heartbeat),
            name=f"openmontage-lease-{lease.job_id}", daemon=True,
        )
        heartbeat_thread.start()
        try:
            job = self.engine.run_job(lease.job_id)
            if job.status in self._ACK_STATUSES:
                self.queue.acknowledge(lease)
            else:
                self.queue.retry(
                    lease, available_at=self.clock() + self.retry_delay_seconds,
                    max_attempts=self.max_attempts,
                )
        except Exception:
            self.queue.retry(
                lease, available_at=self.clock() + self.retry_delay_seconds,
                max_attempts=self.max_attempts,
            )
            raise
        finally:
            stop_heartbeat.set()
            heartbeat_thread.join(timeout=max(1.0, self.lease_seconds / 3))
        return lease.job_id

    def _heartbeat_loop(self, lease: JobLease, stop: threading.Event) -> None:
        interval = max(1.0, self.lease_seconds / 3)
        while not stop.wait(interval):
            try:
                if not self.queue.heartbeat(
                    lease, lease_until=self.clock() + self.lease_seconds,
                ):
                    return
            except Exception:
                # Lease expiry is recovered by another worker; never execute twice here.
                return
