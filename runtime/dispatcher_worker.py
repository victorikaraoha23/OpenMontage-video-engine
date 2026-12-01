"""Standalone PostgreSQL-outbox to Upstash Redis dispatcher process."""
from __future__ import annotations

import logging
import os
import time

from runtime.outbox import OutboxDispatcher
from runtime.postgres_store import PostgresJobStore
from runtime.queue import UpstashRedisQueue

logger = logging.getLogger("openmontage.dispatcher_worker")


def build_dispatcher() -> OutboxDispatcher:
    """Build production dependencies; schema migrations remain an explicit step."""
    return OutboxDispatcher(PostgresJobStore(), UpstashRedisQueue())


def run_forever(*, poll_interval_seconds: float = 1.0) -> None:
    if poll_interval_seconds < 0.1:
        raise ValueError("poll interval must be at least 0.1 seconds")
    dispatcher = build_dispatcher()
    logger.info("Queue dispatcher started; poll_interval_seconds=%s", poll_interval_seconds)
    while True:
        try:
            report = dispatcher.dispatch_once()
            if report.claimed:
                logger.info(
                    "Queue dispatch batch: claimed=%d delivered=%d retried=%d",
                    report.claimed, report.delivered, report.retried,
                )
            else:
                time.sleep(poll_interval_seconds)
        except KeyboardInterrupt:
            logger.info("Queue dispatcher stopping")
            return
        except Exception as exc:
            # Keep credentials, URLs, SQL details, and provider data out of logs.
            logger.error("Queue dispatcher iteration failed (%s)", type(exc).__name__)
            time.sleep(poll_interval_seconds)


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("OPENMONTAGE_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    interval = float(os.environ.get("OPENMONTAGE_DISPATCH_POLL_SECONDS", "1"))
    run_forever(poll_interval_seconds=interval)


if __name__ == "__main__":
    main()
