"""Standalone production queue consumer for OpenMontage pipeline execution."""
from __future__ import annotations

import logging
import os
import time

from runtime.agent_backend import OpenAICompatibleAgentBackend
from runtime.executor import AgentStageExecutor, StageExecutionEngine
from runtime.postgres_store import PostgresJobStore
from runtime.queue import UpstashRedisQueue
from runtime.service import HeadlessRuntime
from runtime.worker import QueueWorker

logger = logging.getLogger("openmontage.execution_worker")


def build_worker() -> QueueWorker:
    """Wire the durable store, isolated Redis queue, agent, and stage engine."""
    store = PostgresJobStore()
    runtime = HeadlessRuntime(store=store)
    backend = OpenAICompatibleAgentBackend()
    engine = StageExecutionEngine(runtime, AgentStageExecutor(backend))
    queue = UpstashRedisQueue()
    return QueueWorker(
        queue,
        engine,
        lease_seconds=int(os.environ.get("OPENMONTAGE_WORKER_LEASE_SECONDS", "120")),
        max_attempts=int(os.environ.get("OPENMONTAGE_WORKER_MAX_ATTEMPTS", "3")),
        retry_delay_seconds=int(os.environ.get("OPENMONTAGE_WORKER_RETRY_SECONDS", "30")),
    )


def run_forever(*, poll_interval_seconds: float = 1.0) -> None:
    if poll_interval_seconds < 0.1:
        raise ValueError("poll interval must be at least 0.1 seconds")
    worker = build_worker()
    logger.info("Execution worker started; poll_interval_seconds=%s", poll_interval_seconds)
    while True:
        try:
            job_id = worker.run_once()
            if job_id is None:
                time.sleep(poll_interval_seconds)
            else:
                logger.info("Execution worker finished queue attempt for job_id=%s", job_id)
        except KeyboardInterrupt:
            logger.info("Execution worker stopping")
            return
        except Exception as exc:
            # Worker exceptions may contain third-party response details; log only type.
            logger.error("Execution worker iteration failed (%s)", type(exc).__name__)
            time.sleep(poll_interval_seconds)


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("OPENMONTAGE_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    interval = float(os.environ.get("OPENMONTAGE_WORKER_POLL_SECONDS", "1"))
    run_forever(poll_interval_seconds=interval)


if __name__ == "__main__":
    main()
