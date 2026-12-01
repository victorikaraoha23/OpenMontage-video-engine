from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from runtime.api import create_app
from runtime.service import HeadlessRuntime
from runtime.store import JsonJobStore


@pytest.fixture
def client(tmp_path):
    runtime = HeadlessRuntime(store=JsonJobStore(tmp_path / "jobs"))
    app = create_app(runtime, api_key="x" * 40)
    return TestClient(app), runtime


def headers(key="x" * 40, idem="workflow-run-001"):
    return {"Authorization": f"Bearer {key}", "Idempotency-Key": idem}


def request_body():
    return {
        "project_id": "api-project-001",
        "pipeline_type": "animated-explainer",
        "title": "API submission test",
        "input": {"topic": "Test topic"},
        "approval_mode": "automatic",
    }


def test_api_requires_long_configured_key():
    with pytest.raises(RuntimeError):
        create_app(HeadlessRuntime(runtime_dir="/tmp/openmontage-api-test"), api_key="short")


def test_authentication_fails_closed(client):
    test_client, _ = client
    assert test_client.get("/v1/jobs").status_code == 401
    response = test_client.get("/v1/jobs", headers={"Authorization": "Basic abc"})
    assert response.status_code == 401


def test_submit_and_idempotent_replay(client):
    test_client, runtime = client
    first = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    assert first.status_code == 202
    job_id = first.json()["job_id"]
    assert runtime.get_job(job_id).status.value == "queued"

    replay = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    assert replay.status_code == 200
    assert replay.headers["Idempotency-Replayed"] == "true"
    assert replay.json()["job_id"] == job_id


def test_idempotency_key_cannot_be_reused_for_different_payload(client):
    test_client, _ = client
    assert test_client.post("/v1/jobs", headers=headers(), json=request_body()).status_code == 202
    changed = request_body()
    changed["title"] = "Different payload"
    response = test_client.post("/v1/jobs", headers=headers(), json=changed)
    assert response.status_code == 409


def test_submit_requires_idempotency_key(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs",
        headers={"Authorization": "Bearer " + "x" * 40},
        json=request_body(),
    )
    assert response.status_code == 400


def test_submit_rejects_oversized_body(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs",
        headers={**headers(), "Content-Length": str(2 * 1024 * 1024 + 1)},
        content=b"{}",
    )
    assert response.status_code == 413


def test_job_status_and_result_endpoints(client):
    test_client, _ = client
    submitted = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    job_id = submitted.json()["job_id"]

    status_response = test_client.get(f"/v1/jobs/{job_id}", headers=headers())
    assert status_response.status_code == 200
    assert status_response.json()["status"] == "queued"

    result_response = test_client.get(f"/v1/jobs/{job_id}/result", headers=headers())
    assert result_response.status_code == 200
    assert result_response.json()["status"] == "queued"
    assert result_response.json()["result"] == {}


def test_list_jobs(client):
    test_client, _ = client
    test_client.post("/v1/jobs", headers=headers(), json=request_body())
    response = test_client.get("/v1/jobs?limit=10", headers=headers())
    assert response.status_code == 200
    assert len(response.json()) == 1


def test_missing_job_returns_404(client):
    test_client, _ = client
    response = test_client.get("/v1/jobs/not-a-real-job", headers=headers())
    assert response.status_code == 404


def test_approval_endpoint_enqueues_durable_command(client):
    test_client, runtime = client
    submitted = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    job_id = submitted.json()["job_id"]
    # Move the local test job to the approval gate before submitting the decision.
    job = runtime.get_job(job_id)
    from runtime.models import JobStatus
    job.status = JobStatus.AWAITING_APPROVAL
    job.current_stage = job.plan.stages[0].name
    job.revision += 1
    runtime.store.save(job)
    response = test_client.post(
        f"/v1/jobs/{job_id}/approval", headers=headers(),
        json={"approved": True, "note": "Looks good"},
    )
    assert response.status_code == 202
    assert response.json()["action"] == "approve"
    command = runtime.store.claim_command(job_id)
    assert command is not None and command.action == "approve"
    assert runtime.store.complete_command(command)


def test_cancel_endpoint_enqueues_command_and_rejects_terminal_jobs(client):
    test_client, runtime = client
    submitted = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    job_id = submitted.json()["job_id"]
    response = test_client.post(
        f"/v1/jobs/{job_id}/cancel", headers=headers(),
        json={"note": "Cancel from n8n"},
    )
    assert response.status_code == 202
    command = runtime.store.claim_command(job_id)
    assert command is not None and command.action == "cancel"
    assert runtime.store.complete_command(command)
    job = runtime.get_job(job_id)
    from runtime.models import JobStatus
    job.status = JobStatus.COMPLETED
    job.revision += 1
    runtime.store.save(job)
    rejected = test_client.post(f"/v1/jobs/{job_id}/cancel", headers=headers())
    assert rejected.status_code == 409



def test_invalid_production_request_returns_structured_422(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs",
        headers=headers(),
        json={"project_id": "bad/path", "pipeline_type": "BAD", "title": ""},
    )
    assert response.status_code == 422
    assert isinstance(response.json()["detail"], list)


def test_cancel_unknown_job_returns_404(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs/not-a-real-job/cancel", headers=headers(),
        json={"note": "Stop"},
    )
    assert response.status_code == 404


def test_submission_callback_runs_only_for_new_job(tmp_path):
    runtime = HeadlessRuntime(store=JsonJobStore(tmp_path / "callback-jobs"))
    submitted = []
    app = create_app(runtime, api_key="x" * 40, on_job_submitted=submitted.append)
    test_client = TestClient(app)

    first = test_client.post("/v1/jobs", headers=headers(), json=request_body())
    replay = test_client.post("/v1/jobs", headers=headers(), json=request_body())

    assert first.status_code == 202
    assert replay.status_code == 200
    assert len(submitted) == 1
    assert submitted[0].job_id == first.json()["job_id"]
