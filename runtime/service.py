"""Application service for submitting and inspecting headless jobs."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lib.checkpoint import init_project
from lib.paths import REPO_ROOT
from runtime.models import JobRecord, JobStatus, ProductionRequest, StageStatus
from runtime.planner import build_execution_plan
from runtime.store import JobAlreadyExists, JobStore, JsonJobStore


class HeadlessRuntime:
    """Prepare durable production jobs without an interactive coding agent.

    This first milestone establishes the job contract, workspace creation,
    pipeline planning, and persistence. It does not claim to execute creative
    stages yet; a pluggable stage executor and queue are the next milestones.
    """

    def __init__(
        self,
        store: JobStore | None = None,
        *,
        runtime_dir: Path | str | None = None,
        prepare_workspace: bool = True,
    ) -> None:
        if store is not None and runtime_dir is not None:
            raise ValueError("Pass either store or runtime_dir, not both")
        if store is None:
            root = runtime_dir or os.environ.get(
                "OPENMONTAGE_RUNTIME_DIR", str(REPO_ROOT / ".runtime")
            )
            store = JsonJobStore(root)
        self.store = store
        self.prepare_workspace = prepare_workspace

    def submit(self, request: ProductionRequest | dict[str, Any]) -> JobRecord:
        """Validate a request, prepare its workspace, and persist the job."""
        if not isinstance(request, ProductionRequest):
            request = ProductionRequest.model_validate(request)

        if self.store.exists(request.job_id):
            raise JobAlreadyExists(f"Job already exists: {request.job_id}")

        plan = build_execution_plan(request.pipeline_type)

        # Local/single-process callers prepare immediately. Cloud API callers
        # can defer filesystem work to the single serialized execution worker.
        if self.prepare_workspace:
            init_project(
                request.project_id,
                title=request.title,
                pipeline_type=request.pipeline_type,
            )

        now = datetime.now(timezone.utc)
        record = JobRecord(
            job_id=request.job_id,
            project_id=request.project_id,
            status=JobStatus.QUEUED,
            request=request,
            plan=plan,
            stage_statuses={
                stage.name: StageStatus.PENDING for stage in plan.stages
            },
            created_at=now,
            updated_at=now,
        )
        self.store.create(record)
        return record

    def get_job(self, job_id: str) -> JobRecord:
        """Return a persisted job or raise JobNotFound."""
        return self.store.get(job_id)

    def list_jobs(self, *, limit: int = 100) -> list[JobRecord]:
        """List persisted jobs when the configured store supports listing."""
        list_method = getattr(self.store, "list", None)
        if not callable(list_method):
            raise NotImplementedError(
                "The configured job store does not support listing"
            )
        return list_method(limit=limit)
