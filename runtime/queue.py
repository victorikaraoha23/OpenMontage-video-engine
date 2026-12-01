"""Upstash Redis REST queue adapter for headless production jobs.

The queue stores job identifiers only. Job payloads and execution history stay
in the configured JobStore; this avoids duplicating mutable job records in Redis.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Any, Protocol

import requests


class QueueError(RuntimeError):
    """Raised when a queue operation cannot be completed safely."""


@dataclass(frozen=True)
class JobLease:
    job_id: str
    attempts: int
    lease_until: float


class JobQueue(Protocol):
    def enqueue(self, job_id: str, *, available_at: float | None = None) -> bool: ...
    def claim(self, *, now: float, lease_seconds: int) -> JobLease | None: ...
    def heartbeat(self, job_id: str, *, lease_until: float) -> bool: ...
    def acknowledge(self, job_id: str) -> bool: ...
    def retry(self, job_id: str, *, available_at: float, max_attempts: int) -> bool: ...
    def reclaim_expired(self, *, now: float, limit: int = 100) -> list[str]: ...


class UpstashRedisQueue:
    """Redis sorted-set queue using Upstash's HTTPS REST API.

    Configure OPENMONTAGE_REDIS_REST_URL and OPENMONTAGE_REDIS_REST_TOKEN.
    Lua scripts make claim, lease renewal, retry, and lease recovery atomic.
    """

    _ENQUEUE = """
    if redis.call('ZSCORE', KEYS[1], ARGV[1]) or
       redis.call('ZSCORE', KEYS[2], ARGV[1]) or
       redis.call('ZSCORE', KEYS[3], ARGV[1]) then return 0 end
    redis.call('HDEL', KEYS[4], ARGV[1])
    return redis.call('ZADD', KEYS[1], 'NX', ARGV[2], ARGV[1])
    """
    _CLAIM = """
    local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
    if #jobs == 0 then return nil end
    local job = jobs[1]
    if redis.call('ZREM', KEYS[1], job) == 0 then return nil end
    redis.call('ZADD', KEYS[2], ARGV[2], job)
    local attempts = redis.call('HINCRBY', KEYS[3], job, 1)
    return {job, tostring(attempts)}
    """
    _HEARTBEAT = """
    if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
      return redis.call('ZADD', KEYS[1], 'XX', ARGV[2], ARGV[1])
    end
    return 0
    """
    _ACK = """
    local removed = redis.call('ZREM', KEYS[1], ARGV[1])
    if removed == 1 then redis.call('HDEL', KEYS[2], ARGV[1]) end
    return removed
    """
    _RETRY = """
    local attempts = tonumber(redis.call('HGET', KEYS[3], ARGV[1]) or '0')
    redis.call('ZREM', KEYS[1], ARGV[1])
    if attempts >= tonumber(ARGV[3]) then
      redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
      return 0
    end
    redis.call('ZADD', KEYS[4], ARGV[2], ARGV[1])
    return 1
    """
    _RECLAIM = """
    local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
    for _, job in ipairs(jobs) do
      if redis.call('ZREM', KEYS[1], job) == 1 then
        redis.call('ZADD', KEYS[2], ARGV[1], job)
      end
    end
    return jobs
    """

    def __init__(
        self,
        *,
        url: str | None = None,
        token: str | None = None,
        namespace: str = "openmontage:jobs",
        timeout_seconds: float = 10.0,
        session: Any | None = None,
    ) -> None:
        self.url = (url or os.environ.get("OPENMONTAGE_REDIS_REST_URL", "")).rstrip("/")
        self.token = token or os.environ.get("OPENMONTAGE_REDIS_REST_TOKEN", "")
        if not self.url or not self.token:
            raise ValueError(
                "Set OPENMONTAGE_REDIS_REST_URL and OPENMONTAGE_REDIS_REST_TOKEN"
            )
        if not self.url.startswith("https://"):
            raise ValueError("Upstash REST URL must use HTTPS to protect the bearer token")
        if not namespace or any(ch.isspace() for ch in namespace):
            raise ValueError("namespace must be a non-empty Redis key prefix")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self.keys = {
            "ready": f"{namespace}:ready",
            "processing": f"{namespace}:processing",
            "attempts": f"{namespace}:attempts",
            "dead": f"{namespace}:dead",
        }
        self.timeout_seconds = timeout_seconds
        self.session = session or requests.Session()

    def _command(self, *parts: Any) -> Any:
        try:
            response = self.session.post(
                self.url,
                json=list(parts),
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise QueueError(f"Upstash Redis request failed: {type(exc).__name__}") from exc
        if not isinstance(payload, dict) or payload.get("error"):
            detail = payload.get("error", "invalid Redis response") if isinstance(payload, dict) else "invalid Redis response"
            raise QueueError(f"Upstash Redis command failed: {detail}")
        return payload.get("result")

    def _eval(self, script: str, keys: list[str], args: list[Any]) -> Any:
        return self._command("EVAL", script, len(keys), *keys, *args)

    def enqueue(self, job_id: str, *, available_at: float | None = None) -> bool:
        score = available_at if available_at is not None else time.time()
        result = self._eval(
            self._ENQUEUE,
            [self.keys["ready"], self.keys["processing"], self.keys["dead"], self.keys["attempts"]],
            [job_id, score],
        )
        return bool(int(result or 0))

    def claim(self, *, now: float, lease_seconds: int) -> JobLease | None:
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be at least 1")
        lease_until = now + lease_seconds
        result = self._eval(
            self._CLAIM,
            [self.keys["ready"], self.keys["processing"], self.keys["attempts"]],
            [now, lease_until],
        )
        if not result:
            return None
        return JobLease(str(result[0]), int(result[1]), lease_until)

    def heartbeat(self, job_id: str, *, lease_until: float) -> bool:
        result = self._eval(self._HEARTBEAT, [self.keys["processing"]], [job_id, lease_until])
        return bool(int(result or 0))

    def acknowledge(self, job_id: str) -> bool:
        result = self._eval(self._ACK, [self.keys["processing"], self.keys["attempts"]], [job_id])
        return bool(int(result or 0))

    def retry(self, job_id: str, *, available_at: float, max_attempts: int) -> bool:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        result = self._eval(
            self._RETRY,
            [self.keys["processing"], self.keys["dead"], self.keys["attempts"], self.keys["ready"]],
            [job_id, available_at, max_attempts],
        )
        return bool(int(result or 0))

    def reclaim_expired(self, *, now: float, limit: int = 100) -> list[str]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        result = self._eval(
            self._RECLAIM,
            [self.keys["processing"], self.keys["ready"]],
            [now, limit],
        )
        return [str(item) for item in (result or [])]
