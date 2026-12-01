import pytest

from runtime.models import ExecutionPlan, JobRecord, JobStatus, ProductionRequest
from runtime.store import JobAlreadyExists, JobNotFound, JsonJobStore


def make_record(job_id="job_001"):
    request = ProductionRequest(
        job_id=job_id,
        project_id=f"project_{job_id}",
        pipeline_type="framework-smoke",
        title="Runtime store test",
    )
    plan = ExecutionPlan(
        pipeline_type="framework-smoke",
        stages=[{"name": "smoke"}],
    )
    return JobRecord(
        job_id=job_id,
        project_id=request.project_id,
        status=JobStatus.QUEUED,
        request=request,
        plan=plan,
        stage_statuses={"smoke": "pending"},
    )


def test_json_job_store_round_trip(tmp_path):
    store = JsonJobStore(tmp_path)
    record = make_record()
    store.create(record)

    loaded = store.get(record.job_id)
    assert loaded.job_id == record.job_id
    assert loaded.status == JobStatus.QUEUED
    assert loaded.plan.stages[0].name == "smoke"


def test_json_job_store_rejects_duplicate_ids(tmp_path):
    store = JsonJobStore(tmp_path)
    record = make_record()
    store.create(record)

    with pytest.raises(JobAlreadyExists):
        store.create(record)


def test_json_job_store_missing_job(tmp_path):
    store = JsonJobStore(tmp_path)
    with pytest.raises(JobNotFound):
        store.get("missing")


def test_json_job_store_rejects_path_traversal(tmp_path):
    store = JsonJobStore(tmp_path)
    with pytest.raises(ValueError):
        store.get("../outside")
