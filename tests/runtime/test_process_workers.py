import logging

import pytest

from runtime import dispatcher_worker, execution_worker


def test_dispatcher_worker_logs_counts_and_stops_cleanly(monkeypatch, caplog):
    class Dispatcher:
        calls = 0
        def dispatch_once(self):
            self.calls += 1
            if self.calls == 1:
                return type("Report", (), {"claimed": 2, "delivered": 2, "retried": 0})()
            return type("Report", (), {"claimed": 0, "delivered": 0, "retried": 0})()

    monkeypatch.setattr(dispatcher_worker, "build_dispatcher", Dispatcher)
    monkeypatch.setattr(
        dispatcher_worker.time, "sleep",
        lambda _: (_ for _ in ()).throw(KeyboardInterrupt()),
    )
    with caplog.at_level(logging.INFO, logger="openmontage.dispatcher_worker"):
        dispatcher_worker.run_forever()
    assert "claimed=2 delivered=2 retried=0" in caplog.text


def test_execution_worker_logs_job_attempt_and_stops_cleanly(monkeypatch, caplog):
    class Worker:
        calls = 0
        def run_once(self):
            self.calls += 1
            return "job_123" if self.calls == 1 else None

    monkeypatch.setattr(execution_worker, "build_worker", Worker)
    monkeypatch.setattr(
        execution_worker.time, "sleep",
        lambda _: (_ for _ in ()).throw(KeyboardInterrupt()),
    )
    with caplog.at_level(logging.INFO, logger="openmontage.execution_worker"):
        execution_worker.run_forever()
    assert "job_id=job_123" in caplog.text


@pytest.mark.parametrize("module", [dispatcher_worker, execution_worker])
def test_process_workers_reject_too_fast_poll_interval(module):
    with pytest.raises(ValueError, match="at least 0.1"):
        module.run_forever(poll_interval_seconds=0.01)


def test_build_worker_wires_durable_runtime_and_queue(monkeypatch):
    calls = {}
    class Store:
        def __init__(self): calls["store"] = True
    class Runtime:
        def __init__(self, store): calls["runtime_store"] = store
    class Backend:
        def __init__(self): calls["backend"] = True
    class Executor:
        def __init__(self, backend): calls["executor_backend"] = backend
    class Engine:
        def __init__(self, runtime, executor):
            calls["engine_runtime"] = runtime
            calls["engine_executor"] = executor
    class Queue:
        def __init__(self): calls["queue"] = True
    class Worker:
        def __init__(self, queue, engine, **kwargs):
            calls.update(queue=queue, engine=engine, kwargs=kwargs)

    for name, value in {
        "PostgresJobStore": Store,
        "HeadlessRuntime": Runtime,
        "OpenAICompatibleAgentBackend": Backend,
        "AgentStageExecutor": Executor,
        "StageExecutionEngine": Engine,
        "UpstashRedisQueue": Queue,
        "QueueWorker": Worker,
    }.items():
        monkeypatch.setattr(execution_worker, name, value)
    monkeypatch.setenv("OPENMONTAGE_WORKER_LEASE_SECONDS", "90")
    worker = execution_worker.build_worker()
    assert isinstance(worker, Worker)
    assert calls["runtime_store"] is not None
    assert calls["kwargs"] == {
        "lease_seconds": 90,
        "max_attempts": 3,
        "retry_delay_seconds": 30,
    }
