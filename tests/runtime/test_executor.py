from __future__ import annotations

from pathlib import Path

import pytest

from runtime.executor import StageExecutionEngine, StageResult
from runtime.models import JobStatus, ProductionRequest, StageStatus
from runtime.service import HeadlessRuntime
from runtime.store import JsonJobStore


class FakeExecutor:
    def __init__(self):
        self.calls = []

    def execute(self, context):
        self.calls.append(context.stage.name)
        if context.stage.name == "research":
            return StageResult(
                artifacts={"research_brief": {"topic": "test"}},
                summary="Research complete",
            )
        return StageResult(
            artifacts={"script": {"body": "A short test script"}},
            summary="Script complete",
        )


@pytest.fixture
def runtime_job(tmp_path, monkeypatch):
    import runtime.service as service_module

    projects_dir = tmp_path / "projects"
    projects_dir.mkdir()
    monkeypatch.setattr(
        service_module,
        "init_project",
        lambda project_id, **kwargs: projects_dir / project_id,
    )
    runtime = HeadlessRuntime(store=JsonJobStore(tmp_path / "jobs"))
    job = runtime.submit(
        ProductionRequest(
            project_id="stage-engine-test",
            pipeline_type="framework-smoke",
            title="Stage engine test",
            approval_mode="automatic",
        )
    )
    (projects_dir / job.project_id).mkdir()
    return runtime, job, projects_dir


def _patch_checkpoints(monkeypatch):
    checkpoints = {}

    def fake_write(root, project_id, stage, status, artifacts, **kwargs):
        checkpoints[(project_id, stage)] = {
            "status": status,
            "artifacts": artifacts,
            "metadata": kwargs.get("metadata", {}),
            "checkpoint_policy": kwargs.get("checkpoint_policy", "guided"),
            "human_approval_required": kwargs.get("human_approval_required", False),
            "pipeline_type": kwargs.get("pipeline_type"),
        }
        return Path(root) / project_id / f"checkpoint_{stage}.json"

    def fake_read(root, project_id, stage):
        return checkpoints.get((project_id, stage))

    monkeypatch.setattr("runtime.executor.write_checkpoint", fake_write)
    monkeypatch.setattr("runtime.executor.read_checkpoint", fake_read)
    return checkpoints


def test_run_job_stops_at_manifest_approval_gate(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    checkpoints = _patch_checkpoints(monkeypatch)
    executor = FakeExecutor()
    engine = StageExecutionEngine(runtime, executor, projects_dir=projects_dir)

    pending = engine.run_job(job.job_id)

    assert pending.status == JobStatus.AWAITING_APPROVAL
    assert pending.current_stage == "research"
    assert pending.stage_attempts["research"] == 1
    assert pending.stage_statuses["research"] == StageStatus.AWAITING_APPROVAL
    assert executor.calls == ["research"]
    assert checkpoints[(job.project_id, "research")]["status"] == "awaiting_human"


def test_approval_resumes_next_stage_and_preserves_gate(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    checkpoints = _patch_checkpoints(monkeypatch)
    executor = FakeExecutor()
    engine = StageExecutionEngine(runtime, executor, projects_dir=projects_dir)

    pending = engine.run_job(job.job_id)
    assert pending.status == JobStatus.AWAITING_APPROVAL

    pending = engine.approve_stage(job.job_id, approved=True, note="Looks good")
    assert pending.status == JobStatus.AWAITING_APPROVAL
    assert pending.current_stage == "script"
    assert pending.stage_statuses["research"] == StageStatus.COMPLETED
    assert pending.stage_statuses["script"] == StageStatus.AWAITING_APPROVAL
    assert executor.calls == ["research", "script"]
    assert checkpoints[(job.project_id, "research")]["status"] == "completed"


def test_rejecting_stage_fails_job(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    checkpoints = _patch_checkpoints(monkeypatch)
    engine = StageExecutionEngine(runtime, FakeExecutor(), projects_dir=projects_dir)

    engine.run_job(job.job_id)
    rejected = engine.approve_stage(job.job_id, approved=False, note="Needs changes")

    assert rejected.status == JobStatus.FAILED
    assert rejected.stage_statuses["research"] == StageStatus.FAILED
    assert rejected.last_error == "Needs changes"
    assert checkpoints[(job.project_id, "research")]["status"] == "failed"


def test_stage_output_contract_failure_marks_job_failed(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)

    class MissingOutput:
        def execute(self, context):
            return StageResult(artifacts={})

    engine = StageExecutionEngine(runtime, MissingOutput(), projects_dir=projects_dir)
    failed = engine.run_job(job.job_id)

    assert failed.status == JobStatus.FAILED
    assert failed.stage_attempts["research"] == 1
    assert "research_brief" in failed.last_error


def test_agent_stage_executor_loads_skill_and_only_exposes_declared_tools(
    runtime_job, tmp_path
):
    from runtime.executor import AgentStageExecutor, StageContext
    from runtime.models import StagePlan
    from tools.base_tool import ToolStatus

    runtime, job, projects_dir = runtime_job
    skills = tmp_path / "skills" / "pipelines" / "demo"
    skills.mkdir(parents=True)
    (skills / "research-director.md").write_text(
        "Research instructions", encoding="utf-8"
    )

    class FakeTool:
        def __init__(self, name):
            self.name = name

        def get_status(self):
            return ToolStatus.AVAILABLE

    class FakeRegistry:
        def __init__(self):
            self.tools = {
                "allowed_tool": FakeTool("allowed_tool"),
                "unlisted_admin_tool": FakeTool("unlisted_admin_tool"),
            }

        def ensure_discovered(self):
            return None

        def get(self, name):
            return self.tools.get(name)

        def find_fallback(self, name):
            return None

    class FakeBackend:
        def execute_stage(self, context, *, instructions, tools):
            assert instructions == "Research instructions"
            assert set(tools) == {"allowed_tool"}
            return StageResult(artifacts={"research_brief": {"topic": "test"}})

    context = StageContext(
        job=job,
        stage=StagePlan(
            name="research",
            skill="pipelines/demo/research-director",
            tools_available=["allowed_tool"],
            required_tools=["allowed_tool"],
        ),
        project_dir=projects_dir / job.project_id,
        user_input={},
        prior_artifacts={},
        pipeline_manifest={},
    )
    executor = AgentStageExecutor(
        FakeBackend(), tool_registry=FakeRegistry(), repo_root=tmp_path
    )

    result = executor.execute(context)
    assert result.artifacts["research_brief"]["topic"] == "test"


def test_agent_stage_executor_rejects_skill_path_traversal(runtime_job, tmp_path):
    from runtime.executor import AgentStageExecutor, StageContext, StageExecutionError
    from runtime.models import StagePlan

    runtime, job, projects_dir = runtime_job

    class FakeRegistry:
        def ensure_discovered(self):
            return None

    context = StageContext(
        job=job,
        stage=StagePlan(name="research", skill="../outside"),
        project_dir=projects_dir / job.project_id,
        user_input={},
        prior_artifacts={},
        pipeline_manifest={},
    )
    executor = AgentStageExecutor(
        object(), tool_registry=FakeRegistry(), repo_root=tmp_path
    )

    with pytest.raises(StageExecutionError, match="escapes"):
        executor._load_instructions(context.stage.skill)


def test_agent_stage_executor_fails_closed_for_missing_required_tool(
    runtime_job, tmp_path
):
    from runtime.executor import AgentStageExecutor, StageContext, StageExecutionError
    from runtime.models import StagePlan

    runtime, job, projects_dir = runtime_job

    class FakeRegistry:
        def ensure_discovered(self):
            return None

        def get(self, name):
            return None

        def find_fallback(self, name):
            return None

    context = StageContext(
        job=job,
        stage=StagePlan(
            name="research",
            required_tools=["required_provider"],
            tools_available=["required_provider"],
        ),
        project_dir=projects_dir / job.project_id,
        user_input={},
        prior_artifacts={},
        pipeline_manifest={},
    )
    executor = AgentStageExecutor(
        object(), tool_registry=FakeRegistry(), repo_root=tmp_path
    )

    with pytest.raises(StageExecutionError, match="required available tools"):
        executor.execute(context)



def test_stage_usage_is_persisted_on_job(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)

    class UsageExecutor:
        def execute(self, context):
            context.usage_callback({
                "model_calls": 2,
                "input_tokens": 100,
                "estimated_input_tokens": 90,
                "output_tokens": 40,
                "estimated_output_tokens": 35,
                "reported_cost_usd": 0.003,
                "unpriced_calls": 0,
                "by_model": {"test-model": {
                    "calls": 2, "input_tokens": 100,
                    "output_tokens": 40, "reported_cost_usd": 0.003,
                }},
            })
            return StageResult(artifacts={"research_brief": {"topic": "test"}})

    engine = StageExecutionEngine(runtime, UsageExecutor(), projects_dir=projects_dir)
    completed = engine.run_job(job.job_id)

    assert completed.usage.model_calls == 2
    assert completed.usage.input_tokens == 100
    assert completed.usage.estimated_input_tokens == 90
    assert completed.usage.output_tokens == 40
    assert completed.usage.reported_cost_usd == 0.003
    assert completed.usage.by_model["test-model"]["calls"] == 2
    assert runtime.get_job(job.job_id).usage.model_calls == 2


def test_usage_is_persisted_even_when_stage_fails(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)

    class FailingUsageExecutor:
        def execute(self, context):
            context.usage_callback({
                "model_calls": 1, "input_tokens": 12,
                "estimated_input_tokens": 10, "output_tokens": 4,
                "estimated_output_tokens": 3, "reported_cost_usd": 0.001,
                "unpriced_calls": 0, "by_model": {},
            })
            raise RuntimeError("budget stopped the stage")

    engine = StageExecutionEngine(runtime, FailingUsageExecutor(), projects_dir=projects_dir)
    failed = engine.run_job(job.job_id)

    assert failed.status == JobStatus.FAILED
    assert failed.usage.model_calls == 1
    assert failed.usage.reported_cost_usd == 0.001


def test_durable_cancel_command_stops_before_running_stages(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)
    command_id = runtime.store.enqueue_command(job.job_id, "cancel", "Stop this job")
    engine = StageExecutionEngine(runtime, FakeExecutor(), projects_dir=projects_dir)
    cancelled = engine.run_job(job.job_id)
    assert cancelled.status == JobStatus.CANCELLED
    assert cancelled.last_error == "Stop this job"
    assert runtime.store.claim_command(job.job_id) is None


def test_durable_approval_command_resumes_without_api_execution(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)
    executor = FakeExecutor()
    engine = StageExecutionEngine(runtime, executor, projects_dir=projects_dir)
    pending = engine.run_job(job.job_id)
    assert pending.status == JobStatus.AWAITING_APPROVAL
    runtime.store.enqueue_command(job.job_id, "approve", "Approved from workflow")
    resumed = engine.run_job(job.job_id)
    assert resumed.status == JobStatus.AWAITING_APPROVAL
    assert resumed.current_stage == "script"
    assert executor.calls == ["research", "script"]


def test_cancel_command_received_during_stage_is_observed_after_tool_returns(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)

    class CancellingExecutor:
        def execute(self, context):
            runtime.store.enqueue_command(context.job.job_id, "cancel", "Cancel after current tool")
            return StageResult(artifacts={"research_brief": {"topic": "test"}})

    engine = StageExecutionEngine(runtime, CancellingExecutor(), projects_dir=projects_dir)
    cancelled = engine.run_job(job.job_id)
    assert cancelled.status == JobStatus.CANCELLED
    assert cancelled.stage_statuses["research"] == StageStatus.SKIPPED
    assert cancelled.last_error == "Cancel after current tool"


def test_durable_rejection_command_fails_waiting_job(runtime_job, monkeypatch):
    runtime, job, projects_dir = runtime_job
    _patch_checkpoints(monkeypatch)
    engine = StageExecutionEngine(runtime, FakeExecutor(), projects_dir=projects_dir)
    pending = engine.run_job(job.job_id)
    assert pending.status == JobStatus.AWAITING_APPROVAL
    runtime.store.enqueue_command(job.job_id, "reject", "Revise this stage")
    rejected = engine.run_job(job.job_id)
    assert rejected.status == JobStatus.FAILED
    assert rejected.last_error == "Revise this stage"
    assert rejected.stage_statuses["research"] == StageStatus.FAILED


def test_engine_initializes_missing_workspace_on_worker_volume(tmp_path, monkeypatch):
    runtime = HeadlessRuntime(
        store=JsonJobStore(tmp_path / "jobs"),
        prepare_workspace=False,
    )
    job = runtime.submit(
        ProductionRequest(
            job_id="job_worker_workspace",
            project_id="project_worker_workspace",
            pipeline_type="framework-smoke",
            title="Worker-created workspace",
            approval_mode="automatic",
        )
    )
    projects_dir = tmp_path / "projects"
    initialized = []

    def fake_init(project_id, *, title, pipeline_type, pipeline_dir):
        path = Path(pipeline_dir) / project_id
        path.mkdir(parents=True, exist_ok=True)
        initialized.append((project_id, title, pipeline_type))
        return path

    monkeypatch.setattr("runtime.executor.init_project", fake_init)
    _patch_checkpoints(monkeypatch)
    engine = StageExecutionEngine(runtime, FakeExecutor(), projects_dir=projects_dir)
    result = engine.run_job(job.job_id)
    assert initialized == [(job.project_id, job.request.title, job.request.pipeline_type)]
    assert result.status in {JobStatus.AWAITING_APPROVAL, JobStatus.COMPLETED}
