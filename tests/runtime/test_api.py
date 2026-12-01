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


def test_approval_endpoint_routes_to_execution_engine(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs/job_missing/approval",
        headers=headers(),
        json={"approved": True},
    )
    assert response.status_code == 404



def test_invalid_production_request_returns_structured_422(client):
    test_client, _ = client
    response = test_client.post(
        "/v1/jobs",
        headers=headers(),
        json={"project_id": "bad/path", "pipeline_type": "BAD", "title": ""},
    )
    assert response.status_code == 422
    assert isinstance(response.json()["detail"], list)
