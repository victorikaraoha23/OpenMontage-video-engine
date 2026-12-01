from types import SimpleNamespace

from runtime.models import JobStatus
from runtime.postgres_queue import JobLease
from runtime.worker import QueueWorker


class FakeQueue:
    def __init__(self, lease):
        self.lease = lease
        self.acked = []
        self.retried = []
        self.heartbeats = []

    def reclaim_expired(self, **kwargs):
        self.reclaimed = kwargs
        return []

    def claim(self, **kwargs):
        return self.lease

    def acknowledge(self, lease):
        self.acked.append(lease)
        return True

    def retry(self, lease, **kwargs):
        self.retried.append((lease, kwargs))
        return True

    def heartbeat(self, lease, **kwargs):
        self.heartbeats.append((lease, kwargs))
        return True
        return True


class FakeEngine:
    def __init__(self, status=None, error=None):
        self.status = status
        self.error = error
        self.calls = []

    def run_job(self, job_id):
        self.calls.append(job_id)
        if self.error:
            raise self.error
        return SimpleNamespace(status=self.status)


def test_worker_acknowledges_completed_job():
    queue = FakeQueue(JobLease("job_1", 1, 130, "token-1"))
    engine = FakeEngine(JobStatus.COMPLETED)
    worker = QueueWorker(queue, engine, lease_seconds=30, clock=lambda: 100)

    assert worker.run_once() == "job_1"
    assert engine.calls == ["job_1"]
    assert queue.acked == [queue.lease]
    assert queue.retried == []


def test_worker_parks_job_waiting_for_human_approval():
    queue = FakeQueue(JobLease("job_2", 1, 130, "token-2"))
    worker = QueueWorker(queue, FakeEngine(JobStatus.AWAITING_APPROVAL), lease_seconds=30)

    worker.run_once()
    assert queue.acked == [queue.lease]
    assert queue.retried == []


def test_worker_retries_unexpected_execution_error():
    queue = FakeQueue(JobLease("job_3", 2, 130, "token-3"))
    worker = QueueWorker(
        queue, FakeEngine(error=RuntimeError("worker crashed")),
        lease_seconds=30, retry_delay_seconds=15, clock=lambda: 100,
    )

    try:
        worker.run_once()
    except RuntimeError as exc:
        assert str(exc) == "worker crashed"
    else:
        raise AssertionError("worker error should propagate")
    assert queue.acked == []
    assert queue.retried == [(queue.lease, {"available_at": 115, "max_attempts": 3})]


def test_worker_returns_none_when_queue_empty():
    queue = FakeQueue(None)
    worker = QueueWorker(queue, FakeEngine(), lease_seconds=30)
    assert worker.run_once() is None
