"""Standalone polling process for durable webhook delivery."""
from __future__ import annotations
import os
import time
from runtime.postgres_store import PostgresJobStore
from runtime.webhooks import WebhookDispatcher

def run_forever(*, poll_interval_seconds: float = 2.0) -> None:
    if poll_interval_seconds < 0.1:
        raise ValueError("poll interval must be at least 0.1 seconds")
    store = PostgresJobStore()
    store.initialize()
    dispatcher = WebhookDispatcher(store)
    while True:
        try:
            report = dispatcher.dispatch_once()
            if report["claimed"] == 0:
                time.sleep(poll_interval_seconds)
        except KeyboardInterrupt:
            return
        except Exception:
            # Never log payloads, signatures, endpoint credentials, or secrets.
            time.sleep(poll_interval_seconds)

def main() -> None:
    interval = float(os.environ.get("OPENMONTAGE_WEBHOOK_POLL_SECONDS", "2"))
    run_forever(poll_interval_seconds=interval)

if __name__ == "__main__":
    main()
