"""Standalone polling process for durable webhook delivery."""
from __future__ import annotations
import logging, os, time
from runtime.postgres_store import PostgresJobStore
from runtime.webhooks import WebhookDispatcher
logger = logging.getLogger("openmontage.webhook_worker")

def run_forever(*, poll_interval_seconds: float = 2.0) -> None:
    if poll_interval_seconds < 0.1:
        raise ValueError("poll interval must be at least 0.1 seconds")
    # Fail fast if database, HTTPS destination, or signing secret is misconfigured.
    store = PostgresJobStore()
    store.initialize()
    dispatcher = WebhookDispatcher(store)
    logger.info("Webhook delivery worker started; poll_interval_seconds=%s", poll_interval_seconds)
    while True:
        try:
            report = dispatcher.dispatch_once()
            if report["claimed"]:
                logger.info("Webhook delivery batch finished: claimed=%d delivered=%d retried=%d dead_lettered=%d",
                    report["claimed"], report["delivered"], report["retried"], report["dead_lettered"])
            else:
                time.sleep(poll_interval_seconds)
        except KeyboardInterrupt:
            logger.info("Webhook delivery worker stopping")
            return
        except Exception as exc:
            # Exception messages may expose URLs or request details; log only the class.
            logger.error("Webhook delivery worker iteration failed (%s)", type(exc).__name__)
            time.sleep(poll_interval_seconds)

def main() -> None:
    logging.basicConfig(level=os.environ.get("OPENMONTAGE_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    interval = float(os.environ.get("OPENMONTAGE_WEBHOOK_POLL_SECONDS", "2"))
    run_forever(poll_interval_seconds=interval)

if __name__ == "__main__":
    main()
