import logging
import pytest
from runtime import webhook_worker

def test_worker_logs_batch_counts_without_sensitive_data(monkeypatch, caplog):
    class Store:
        def initialize(self): pass
    class Dispatcher:
        def __init__(self, store): self.calls = 0
        def dispatch_once(self):
            self.calls += 1
            if self.calls == 1:
                return {"claimed": 2, "delivered": 1, "retried": 1, "dead_lettered": 0}
            return {"claimed": 0, "delivered": 0, "retried": 0, "dead_lettered": 0}
    monkeypatch.setattr(webhook_worker, "PostgresJobStore", Store)
    monkeypatch.setattr(webhook_worker, "WebhookDispatcher", Dispatcher)
    monkeypatch.setattr(webhook_worker.time, "sleep", lambda _: (_ for _ in ()).throw(KeyboardInterrupt()))
    with caplog.at_level(logging.INFO, logger="openmontage.webhook_worker"):
        webhook_worker.run_forever()
    assert "claimed=2 delivered=1 retried=1 dead_lettered=0" in caplog.text

def test_worker_rejects_unreasonable_poll_interval():
    with pytest.raises(ValueError, match="at least 0.1"):
        webhook_worker.run_forever(poll_interval_seconds=0.01)
