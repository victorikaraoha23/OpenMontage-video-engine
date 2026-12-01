"""Sequential stage execution with checkpoint-backed recovery and approval gates.

The engine is deliberately provider-neutral. A StageExecutor adapter supplies
the creative/agent implementation; this module owns lifecycle, ordering,
artifact contracts, persistence, and human-approval enforcement.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol

from lib.checkpoint import init_project, read_checkpoint, write_checkpoint
from lib.paths import PROJECTS_DIR, REPO_ROOT
from lib.pipeline_loader import load_pipeline
from runtime.models import JobRecord, JobStatus, StagePlan, StageStatus
from runtime.service import HeadlessRuntime
from tools.base_tool import BaseTool, ToolStatus
from tools.tool_registry import ToolRegistry, registry as default_tool_registry


class StageExecutionError(RuntimeError):
    """Raised when a stage cannot safely execute or satisfy its contract."""


@dataclass(frozen=True)
class StageContext:
    """All trusted context passed to one stage implementation."""

    job: JobRecord
    stage: StagePlan
    project_dir: Path
    user_input: dict[str, Any]
    prior_artifacts: dict[str, Any]
    pipeline_manifest: dict[str, Any]
    usage_callback: Callable[[dict[str, Any]], None] | None = None


@dataclass
class StageResult:
    """Structured output returned by a stage implementation."""

    artifacts: dict[str, Any] = field(default_factory=dict)
    summary: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    success: bool = True
    error: str | None = None


class StageExecutor(Protocol):
    """Adapter contract for an LLM agent or deterministic stage worker."""

    def execute(self, context: StageContext) -> StageResult: ...


class AgentBackend(Protocol):
    """Model/agent adapter that receives only manifest-authorized tools."""

    def execute_stage(
        self,
        context: StageContext,
        *,
        instructions: str,
        tools: Mapping[str, BaseTool],
    ) -> StageResult: ...


class AgentStageExecutor:
    """Load a stage-director skill and expose only its declared tools to a backend."""

    def __init__(
        self,
        backend: AgentBackend,
        *,
        tool_registry: ToolRegistry | None = None,
        repo_root: Path | str | None = None,
    ) -> None:
        self.backend = backend
        self.tool_registry = tool_registry or default_tool_registry
        self.repo_root = Path(repo_root) if repo_root else REPO_ROOT

    def execute(self, context: StageContext) -> StageResult:
        instructions = self._load_instructions(context.stage.skill)
        allowed_names = set(context.stage.tools_available)
        allowed_names.update(context.stage.required_tools)
        allowed_names.update(context.stage.optional_tools)
        allowed_names.update(context.stage.preferred_tools)
        allowed_names.update(context.stage.fallback_tools)

        self.tool_registry.ensure_discovered()
        available: dict[str, BaseTool] = {}
        for name in sorted(allowed_names):
            tool = self.tool_registry.get(name)
            if tool is not None and tool.get_status() == ToolStatus.AVAILABLE:
                available[name] = tool

        missing_required = set(context.stage.required_tools) - set(available)
        for name in tuple(missing_required):
            fallback = self.tool_registry.find_fallback(name)
            if (
                fallback is not None
                and fallback.name in allowed_names
                and fallback.get_status() == ToolStatus.AVAILABLE
            ):
                available[fallback.name] = fallback
                missing_required.discard(name)

        if missing_required:
            raise StageExecutionError(
                f"Stage {context.stage.name!r} is missing required available tools: "
                f"{sorted(missing_required)}"
            )

        # The backend cannot discover or call tools outside this mapping through
        # the StageExecutor contract. It remains responsible for validating
        # model-requested arguments against each tool's input_schema.
        return self.backend.execute_stage(
            context,
            instructions=instructions,
            tools=available,
        )

    def _load_instructions(self, skill: str | None) -> str:
        if not skill:
            return ""
        relative = Path(skill)
        if relative.suffix == "":
            relative = relative.with_suffix(".md")
        skills_root = (self.repo_root / "skills").resolve()
        skill_path = (skills_root / relative).resolve()
        try:
            skill_path.relative_to(skills_root)
        except ValueError as exc:
            raise StageExecutionError(
                f"Stage skill path escapes the skills directory: {skill!r}"
            ) from exc
        if not skill_path.is_file():
            raise StageExecutionError(f"Stage skill file not found: {skill_path}")
        return skill_path.read_text(encoding="utf-8")


class StageExecutionEngine:
    """Run a job's stages in manifest order and persist every transition.

    A manifest-declared approval gate is never bypassed, including when the
    request uses approval_mode="automatic". The request's "human_review"
    setting adds a gate to every stage. Jobs resume from their own checkpoints
    after a process restart; checkpoints from another job are not reused.
    """

    def __init__(
        self,
        runtime: HeadlessRuntime,
        executor: StageExecutor,
        *,
        projects_dir: Path | str | None = None,
    ) -> None:
        self.runtime = runtime
        self.executor = executor
        self.projects_dir = Path(projects_dir) if projects_dir else PROJECTS_DIR

    def run_job(self, job_id: str) -> JobRecord:
        """Execute pending stages until completion, failure, or approval."""
        job = self.runtime.get_job(job_id)
        active_stage: StagePlan | None = None
        try:
            if self._process_control_command(job):
                return self.runtime.get_job(job_id)
            if job.status in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}:
                return job
            if job.status == JobStatus.AWAITING_APPROVAL:
                return job
            manifest = load_pipeline(job.request.pipeline_type)
            project_dir = self.projects_dir / job.project_id
            if not project_dir.is_dir():
                # Cloud API submission persists only the job in Neon. The
                # serialized worker creates the workspace on its mounted
                # volume, avoiding concurrent API/worker volume writers.
                init_project(
                    job.project_id, title=job.request.title,
                    pipeline_type=job.request.pipeline_type,
                    pipeline_dir=self.projects_dir,
                )

            artifacts = self._completed_artifacts(job)
            job.status = JobStatus.RUNNING
            job.last_error = None
            if job.started_at is None:
                job.started_at = datetime.now(timezone.utc)
            self._save(job)

            for stage in job.plan.stages:
                if self._process_control_command(job):
                    return self.runtime.get_job(job_id)
                if job.status == JobStatus.AWAITING_APPROVAL:
                    return job
                elapsed_seconds = (datetime.now(timezone.utc) - (job.started_at or job.created_at)).total_seconds()
                if elapsed_seconds > job.request.budget.max_runtime_seconds:
                    raise StageExecutionError("Job exceeded its wall-clock runtime budget")
                active_stage = stage
                checkpoint = self._job_checkpoint(job, stage.name)
                if checkpoint and checkpoint.get("status") == "completed":
                    artifacts.update(checkpoint.get("artifacts", {}))
                    job.stage_statuses[stage.name] = StageStatus.COMPLETED
                    self._save(job)
                    continue
                if checkpoint and checkpoint.get("status") == "awaiting_human":
                    job.current_stage = stage.name
                    job.stage_statuses[stage.name] = StageStatus.AWAITING_APPROVAL
                    job.status = JobStatus.AWAITING_APPROVAL
                    self._save(job)
                    return job

                missing = [
                    name for name in stage.required_artifacts_in
                    if name not in artifacts
                ]
                if missing:
                    raise StageExecutionError(
                        f"Stage {stage.name!r} is missing required input artifacts: {missing}"
                    )

                job.current_stage = stage.name
                job.stage_statuses[stage.name] = StageStatus.RUNNING
                self._save(job)

                job.stage_attempts[stage.name] = job.stage_attempts.get(stage.name, 0) + 1
                self._save(job)

                context = StageContext(
                    job=job,
                    stage=stage,
                    project_dir=project_dir,
                    user_input=dict(job.request.input),
                    prior_artifacts=dict(artifacts),
                    pipeline_manifest=manifest,
                    usage_callback=lambda delta: self._record_usage(job, delta),
                )
                result = self.executor.execute(context)
                if self._process_control_command(job):
                    return self.runtime.get_job(job_id)
                elapsed_seconds = (datetime.now(timezone.utc) - (job.started_at or job.created_at)).total_seconds()
                if elapsed_seconds > job.request.budget.max_runtime_seconds:
                    raise StageExecutionError("Job exceeded its wall-clock runtime budget")
                if not isinstance(result, StageResult):
                    raise StageExecutionError(
                        f"Executor returned {type(result).__name__}; expected StageResult"
                    )
                if not result.success:
                    raise StageExecutionError(
                        result.error or f"Stage {stage.name!r} reported failure"
                    )
                if not isinstance(result.artifacts, dict):
                    raise StageExecutionError(
                        f"Stage {stage.name!r} artifacts must be an object"
                    )

                missing_outputs = [
                    name for name in stage.produces
                    if name not in result.artifacts
                ]
                if missing_outputs:
                    raise StageExecutionError(
                        f"Stage {stage.name!r} did not produce declared artifacts: "
                        f"{missing_outputs}"
                    )

                requires_approval = (
                    stage.human_approval_default
                    or job.request.approval_mode == "human_review"
                )
                checkpoint_status = "awaiting_human" if requires_approval else "completed"
                metadata = {
                    **result.metadata,
                    "runtime_job_id": job.job_id,
                    "stage_attempt": job.stage_attempts.get(stage.name, 1),
                    "stage_summary": result.summary,
                    "request_mode": job.request.mode,
                }
                write_checkpoint(
                    self.projects_dir,
                    job.project_id,
                    stage.name,
                    checkpoint_status,
                    result.artifacts,
                    pipeline_type=job.request.pipeline_type,
                    checkpoint_policy=manifest.get("default_checkpoint_policy", "guided"),
                    human_approval_required=requires_approval,
                    human_approved=False,
                    metadata=metadata,
                )

                artifacts.update(result.artifacts)
                if requires_approval:
                    job.stage_statuses[stage.name] = StageStatus.AWAITING_APPROVAL
                    job.status = JobStatus.AWAITING_APPROVAL
                    self._save(job)
                    return job

                job.stage_statuses[stage.name] = StageStatus.COMPLETED
                self._save(job)

            if self._process_control_command(job):
                return self.runtime.get_job(job_id)
            if job.status == JobStatus.AWAITING_APPROVAL:
                return job
            job.status = JobStatus.COMPLETED
            job.current_stage = None
            job.result = {
                "project_id": job.project_id,
                "pipeline_type": job.request.pipeline_type,
                "completed_stages": [
                    stage.name for stage in job.plan.stages
                    if job.stage_statuses.get(stage.name) == StageStatus.COMPLETED
                ],
            }
            self._save(job)
            return job
        except Exception as exc:
            if active_stage is not None:
                job.stage_statuses[active_stage.name] = StageStatus.FAILED
                try:
                    write_checkpoint(
                        self.projects_dir,
                        job.project_id,
                        active_stage.name,
                        "failed",
                        {},
                        pipeline_type=job.request.pipeline_type,
                        error=str(exc),
                        metadata={
                            "runtime_job_id": job.job_id,
                            "stage_attempt": job.stage_attempts.get(active_stage.name, 0),
                            "failure_type": type(exc).__name__,
                        },
                    )
                except Exception:
                    pass
            job.status = JobStatus.FAILED
            job.last_error = str(exc)
            self._save(job)
            return job

    def _process_control_command(self, job: JobRecord) -> bool:
        claim = getattr(self.runtime.store, "claim_command", None)
        if not callable(claim):
            return False
        command = claim(job.job_id)
        if command is None:
            return False
        completed = False
        try:
            if command.action == "cancel":
                if job.status not in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}:
                    if job.current_stage and job.stage_statuses.get(job.current_stage) in {
                        StageStatus.RUNNING, StageStatus.AWAITING_APPROVAL,
                    }:
                        job.stage_statuses[job.current_stage] = StageStatus.SKIPPED
                    job.status = JobStatus.CANCELLED
                    job.current_stage = None
                    job.last_error = command.note or "Cancellation requested"
                    self._save(job)
                completed = True
                return True
            if command.action in {"approve", "reject"}:
                if job.status == JobStatus.AWAITING_APPROVAL:
                    self._apply_approval_decision(
                        job, approved=command.action == "approve", note=command.note,
                    )
                elif job.status not in {JobStatus.RUNNING, JobStatus.COMPLETED, JobStatus.FAILED}:
                    raise StageExecutionError("Job is not in a state that can accept approval")
                completed = True
                return False
            raise StageExecutionError("Unsupported control command")
        finally:
            if completed:
                complete = getattr(self.runtime.store, "complete_command", None)
                if callable(complete):
                    complete(command)

    def approve_stage(
        self,
        job_id: str,
        *,
        approved: bool,
        note: str = "",
    ) -> JobRecord:
        """Synchronous compatibility helper; production API uses durable commands."""
        job = self.runtime.get_job(job_id)
        self._apply_approval_decision(job, approved=approved, note=note)
        if job.status in {JobStatus.FAILED, JobStatus.CANCELLED}:
            return job
        return self.run_job(job_id)

    def _apply_approval_decision(
        self, job: JobRecord, *, approved: bool, note: str = "",
    ) -> None:
        if job.status != JobStatus.AWAITING_APPROVAL or not job.current_stage:
            raise StageExecutionError("Job is not waiting for stage approval")
        stage_name = job.current_stage
        checkpoint = self._job_checkpoint(job, stage_name)
        if not checkpoint or checkpoint.get("status") != "awaiting_human":
            # Idempotent replay after a crash between checkpoint and command ack.
            if checkpoint and checkpoint.get("status") == "completed" and approved:
                job.stage_statuses[stage_name] = StageStatus.COMPLETED
                job.status = JobStatus.RUNNING
                self._save(job)
                return
            if checkpoint and checkpoint.get("status") == "failed" and not approved:
                job.stage_statuses[stage_name] = StageStatus.FAILED
                job.status = JobStatus.FAILED
                job.last_error = note or f"Stage {stage_name!r} was rejected"
                self._save(job)
                return
            raise StageExecutionError(
                f"No pending approval checkpoint exists for stage {stage_name!r}"
            )
        if not approved:
            write_checkpoint(
                self.projects_dir, job.project_id, stage_name, "failed",
                checkpoint.get("artifacts", {}),
                pipeline_type=job.request.pipeline_type,
                checkpoint_policy=checkpoint.get("checkpoint_policy", "guided"),
                human_approval_required=bool(checkpoint.get("human_approval_required", True)),
                error=note or "Stage rejected during human review",
                metadata=checkpoint.get("metadata", {}),
            )
            job.stage_statuses[stage_name] = StageStatus.FAILED
            job.status = JobStatus.FAILED
            job.last_error = note or f"Stage {stage_name!r} was rejected"
            self._save(job)
            return
        write_checkpoint(
            self.projects_dir, job.project_id, stage_name, "completed",
            checkpoint.get("artifacts", {}),
            pipeline_type=job.request.pipeline_type,
            checkpoint_policy=checkpoint.get("checkpoint_policy", "guided"),
            human_approval_required=True, human_approved=True,
            review={"decision": "approved", "note": note},
            metadata=checkpoint.get("metadata", {}),
        )
        job.stage_statuses[stage_name] = StageStatus.COMPLETED
        job.status = JobStatus.RUNNING
        self._save(job)

    def _job_checkpoint(self, job: JobRecord, stage_name: str) -> dict[str, Any] | None:
        checkpoint = read_checkpoint(self.projects_dir, job.project_id, stage_name)
        if not checkpoint:
            return None
        metadata = checkpoint.get("metadata") or {}
        if metadata.get("runtime_job_id") != job.job_id:
            return None
        return checkpoint

    def _completed_artifacts(self, job: JobRecord) -> dict[str, Any]:
        artifacts: dict[str, Any] = {}
        for stage in job.plan.stages:
            checkpoint = self._job_checkpoint(job, stage.name)
            if checkpoint and checkpoint.get("status") == "completed":
                artifacts.update(checkpoint.get("artifacts", {}))
        return artifacts

    def _record_usage(self, job: JobRecord, delta: dict[str, Any]) -> None:
        """Persist one provider-call usage delta immediately, including failed stages."""
        job.usage.model_calls += int(delta.get("model_calls", 0))
        job.usage.input_tokens += int(delta.get("input_tokens", 0))
        job.usage.estimated_input_tokens += int(delta.get("estimated_input_tokens", 0))
        job.usage.output_tokens += int(delta.get("output_tokens", 0))
        job.usage.estimated_output_tokens += int(delta.get("estimated_output_tokens", 0))
        job.usage.reported_cost_usd += float(delta.get("reported_cost_usd", 0.0))
        job.usage.unpriced_calls += int(delta.get("unpriced_calls", 0))
        for model_name, model_usage in delta.get("by_model", {}).items():
            current = job.usage.by_model.setdefault(model_name, {
                "calls": 0, "input_tokens": 0, "output_tokens": 0,
                "reported_cost_usd": 0.0,
            })
            for key in current:
                current[key] = current.get(key, 0) + model_usage.get(key, 0)
        self._save(job)

    def _save(self, job: JobRecord) -> None:
        job.updated_at = datetime.now(timezone.utc)
        job.revision += 1
        self.runtime.store.save(job)
