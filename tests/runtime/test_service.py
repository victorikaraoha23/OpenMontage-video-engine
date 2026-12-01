from runtime.models import JobStatus, ProductionRequest
from runtime.service import HeadlessRuntime
from runtime.store import JsonJobStore


def test_headless_runtime_submits_and_persists_job(tmp_path, monkeypatch):
    created = {}

    def fake_init_project(project_id, *, title, pipeline_type, **kwargs):
        created.update(
            project_id=project_id,
            title=title,
            pipeline_type=pipeline_type,
        )
        return tmp_path / project_id

    monkeypatch.setattr("runtime.service.init_project", fake_init_project)

    runtime = HeadlessRuntime(store=JsonJobStore(tmp_path / "runtime"))
    request = ProductionRequest(
        job_id="job_service_001",
        project_id="project_service_001",
        pipeline_type="framework-smoke",
        title="Headless smoke test",
    )

    submitted = runtime.submit(request)
    loaded = runtime.get_job(request.job_id)

    assert submitted.status == JobStatus.QUEUED
    assert loaded.job_id == request.job_id
    assert loaded.plan.pipeline_type == "framework-smoke"
    assert all(status.value == "pending" for status in loaded.stage_statuses.values())
    assert created == {
        "project_id": request.project_id,
        "title": request.title,
        "pipeline_type": request.pipeline_type,
    }


def test_headless_runtime_can_defer_workspace_creation(tmp_path, monkeypatch):
    called = []
    monkeypatch.setattr(
        "runtime.service.init_project",
        lambda *args, **kwargs: called.append((args, kwargs)),
    )
    runtime = HeadlessRuntime(
        store=JsonJobStore(tmp_path / "runtime"),
        prepare_workspace=False,
    )
    request = ProductionRequest(
        job_id="job_deferred_workspace",
        project_id="project_deferred_workspace",
        pipeline_type="framework-smoke",
        title="Deferred workspace",
    )
    record = runtime.submit(request)
    assert record.status == JobStatus.QUEUED
    assert called == []
