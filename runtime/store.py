"""Durable local job-store adapter.

This JSON-backed adapter is intentionally small and dependency-free. It is
suitable for the first headless-runtime milestone and local development.
The service depends on the store contract, so PostgreSQL can replace this
adapter without changing the runtime API.
"""

from __future__ import annotations

import json
import os
import re
import threading
import uuid
from pathlib import Path
from typing import Protocol

from runtime.models import JobRecord


_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class JobStoreError(RuntimeError):
    """Base error raised by a job-store adapter."""


class JobNotFound(JobStoreError):
    """Raised when a requested job does not exist."""


class JobAlreadyExists(JobStoreError):
    """Raised when a job ID is submitted more than once."""


class JobStore(Protocol):
    """Storage contract required by HeadlessRuntime."""

    def create(self, record: JobRecord) -> None: ...
    def get(self, job_id: str) -> JobRecord: ...
    def save(self, record: JobRecord) -> None: ...
    def exists(self, job_id: str) -> bool: ...


class JsonJobStore:
    """Atomic JSON persistence for development and single-node use.

    This adapter protects threads in one process. It is not a distributed
    queue or a multi-process locking system; production workers should use a
    transactional PostgreSQL adapter and a separate queue.
    """

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root).expanduser().resolve()
        self.jobs_dir = self.root / "jobs"
        self.jobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()

    def _path(self, job_id: str) -> Path:
        if not isinstance(job_id, str) or not _JOB_ID_RE.fullmatch(job_id):
            raise ValueError("Invalid job_id")
        return self.jobs_dir / f"{job_id}.json"

    def exists(self, job_id: str) -> bool:
        with self._lock:
            return self._path(job_id).is_file()

    def create(self, record: JobRecord) -> None:
        path = self._path(record.job_id)
        with self._lock:
            if path.exists():
                raise JobAlreadyExists(f"Job already exists: {record.job_id}")
            self._write(path, record)

    def get(self, job_id: str) -> JobRecord:
        path = self._path(job_id)
        with self._lock:
            if not path.is_file():
                raise JobNotFound(f"Job not found: {job_id}")
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                return JobRecord.model_validate(payload)
            except (OSError, json.JSONDecodeError, ValueError) as exc:
                raise JobStoreError(f"Could not read job {job_id}: {exc}") from exc

    def save(self, record: JobRecord) -> None:
        path = self._path(record.job_id)
        with self._lock:
            if not path.is_file():
                raise JobNotFound(f"Job not found: {record.job_id}")
            self._write(path, record)

    def list(self, *, limit: int = 100) -> list[JobRecord]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        with self._lock:
            records = []
            for path in self.jobs_dir.glob("*.json"):
                try:
                    payload = json.loads(path.read_text(encoding="utf-8"))
                    records.append(JobRecord.model_validate(payload))
                except (OSError, json.JSONDecodeError, ValueError):
                    continue
            records.sort(key=lambda item: item.created_at, reverse=True)
            return records[:limit]

    @staticmethod
    def _write(path: Path, record: JobRecord) -> None:
        payload = record.model_dump(mode="json")
        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            with temporary.open("w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
