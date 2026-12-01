from datetime import datetime, timedelta, timezone

from runtime.outbox import OutboxDispatcher
from runtime.postgres_store import OutboxEvent


class FakeOutboxStore:
    def __init__(self, events):
        self.events = list(events)
        self.delivered = []
        self.retried = []

    def claim_outbox(self, **kwargs):
        return self.events

    def mark_outbox_delivered(self, event):
        self.delivered.append(event)
        return True

    def retry_outbox(self, event, **kwargs):
        self.retried.append((event, kwargs))
        return True


class FakeQueue:
    def __init__(self, error=None):
        self.error = error
        self.enqueued = []

    def enqueue(self, job_id):
        self.enqueued.append(job_id)
        if self.error:
            raise self.error
        return True


def test_outbox_dispatcher_publishes_and_marks_delivered():
    event = OutboxEvent(1, "job_1", 1, "lock-1")
    store = FakeOutboxStore([event])
    queue = FakeQueue()
    dispatcher = OutboxDispatcher(store, queue)

    report = dispatcher.dispatch_once(limit=10)

    assert report.claimed == 1
    assert report.delivered == 1
    assert report.retried == 0
    assert queue.enqueued == ["job_1"]
    assert store.delivered == [event]


def test_outbox_dispatcher_schedules_exponential_retry():
    event = OutboxEvent(2, "job_2", 3, "lock-2")
    store = FakeOutboxStore([event])
    queue = FakeQueue(RuntimeError("Redis unavailable"))
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    dispatcher = OutboxDispatcher(
        store, queue, base_retry_seconds=5, max_retry_seconds=60, clock=lambda: now
    )

    report = dispatcher.dispatch_once()

    assert report.delivered == 0
    assert report.retried == 1
    retried_event, kwargs = store.retried[0]
    assert retried_event == event
    assert kwargs["available_at"] == now + timedelta(seconds=20)
    assert "Redis unavailable" in kwargs["error"]


def test_outbox_dispatcher_caps_backoff():
    event = OutboxEvent(3, "job_3", 50, "lock-3")
    store = FakeOutboxStore([event])
    dispatcher = OutboxDispatcher(
        store, FakeQueue(RuntimeError("offline")), base_retry_seconds=5,
        max_retry_seconds=30,
        clock=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    dispatcher.dispatch_once()
    assert store.retried[0][1]["available_at"].second == 30
