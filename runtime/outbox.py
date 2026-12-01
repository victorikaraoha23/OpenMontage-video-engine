"""Reliable PostgreSQL-outbox to Redis queue dispatcher."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from runtime.postgres_store import OutboxStore
from runtime.queue import JobQueue


@dataclass(frozen=True)
class DispatchReport:
    claimed: int
    delivered: int
    retried: int


class OutboxDispatcher:
    """Publish committed job events to Redis with safe at-least-once delivery."""

    def __init__(
        self,
        store: OutboxStore,
        queue: JobQueue,
        *,
        lease_seconds: int = 60,
        base_retry_seconds: int = 5,
        max_retry_seconds: int = 300,
        clock: Any = lambda: datetime.now(timezone.utc),
    ) -> None:
        if lease_seconds < 1 or base_retry_seconds < 1 or max_retry_seconds < base_retry_seconds:
            raise ValueError("Invalid outbox lease or retry configuration")
        self.store = store
        self.queue = queue
        self.lease_seconds = lease_seconds
        self.base_retry_seconds = base_retry_seconds
        self.max_retry_seconds = max_retry_seconds
        self.clock = clock

    def dispatch_once(self, *, limit: int = 50) -> DispatchReport:
        events = self.store.claim_outbox(limit=limit, lease_seconds=self.lease_seconds)
        delivered = retried = 0
        for event in events:
            try:
                # False means the job ID is already known to the queue; the
                # permanent Redis dedupe marker makes this safe after ack too.
                self.queue.enqueue(event.job_id)
                if self.store.mark_outbox_delivered(event):
                    delivered += 1
            except Exception as exc:
                delay = min(
                    self.max_retry_seconds,
                    self.base_retry_seconds * (2 ** min(max(event.attempts - 1, 0), 10)),
                )
                retry_at = self.clock() + timedelta(seconds=delay)
                if self.store.retry_outbox(
                    event, available_at=retry_at,
                    error=f"{type(exc).__name__}: {exc}",
                ):
                    retried += 1
        return DispatchReport(claimed=len(events), delivered=delivered, retried=retried)
