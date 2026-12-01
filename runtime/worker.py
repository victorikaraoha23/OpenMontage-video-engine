"""Queue consumer that delegates actual stage execution to StageExecutionEngine."""

from __future__ import annotations

import threading
import time
from typing import Any

from runtime.executor import StageExecutionEngine
from runtime.models import JobStatus
from runtime.queue import JobQueue, JobLease


class QueueWorker:
    """Run one claimed job at a time with renewable Redis visibility leases."""

    _ACK_STATUSES = {
        JobStatus.COMPLETED,
        JobStatus.FAILED,
        JobStatus.CANCELLED,
        JobStatus.AWAITING_APPROVAL,
    }

    def __init__(
        self,
        queue: JobQueue,
        engine: StageExecutionEngine,
        *,
        lease_seconds: int = 120,
        max_attempts: int = 3,
        retry_delay_seconds: int = 30,
        clock: Any = time.time,
    ) -> None:
        if lease_seconds < 3:
            raise ValueError("lease_seconds must be at least 3")
        if max_attempts < 1 or retry_delay_seconds < 0:
            raise ValueError("max_attempts must be positive and retry delay non-negative")
        self.queue = queue
        self.engine = engine
        self.lease_seconds = lease_seconds
        self.max_attempts = max_attempts
        self.retry_delay_seconds = retry_delay_seconds
        self.clock = clock

    def run_once(self) -> str | None:
        """Claim and process one job; return its ID, or None when queue is empty."""
        now = self.clock()
        # Recover jobs whose previous worker died or lost its lease. The Lua
        # operation is atomic, so multiple workers may safely run this sweep.
        self.queue.reclaim_expired(now=now, limit=100)
        lease = self.queue.claim(now=now, lease_seconds=self.lease_seconds)
        if lease is None:
            return None

        stop_heartbeat = threading.Event()
        heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(lease, stop_heartbeat),
            name=f"openmontage-lease-{lease.job_id}",
            daemon=True,
        )
        heartbeat_thread.start()
        try:
            job = self.engine.run_job(lease.job_id)
            if job.status in self._ACK_STATUSES:
                self.queue.acknowledge(lease.job_id)
            else:
                self.queue.retry(
                    lease.job_id,
                    available_at=self.clock() + self.retry_delay_seconds,
                    max_attempts=self.max_attempts,
                )
        except Exception:
            self.queue.retry(
                lease.job_id,
                available_at=self.clock() + self.retry_delay_seconds,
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
                renewed = self.queue.heartbeat(
                    lease.job_id,
                    lease_until=self.clock() + self.lease_seconds,
                )
                if not renewed:
                    return
            except Exception:
                # The lease will eventually expire and be recovered. Do not
                # start a second execution here or mask the stage result.
                return
