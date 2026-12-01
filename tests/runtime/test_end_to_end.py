"""End-to-end API -> queue -> stages -> approval -> completion webhook test.

All providers and network delivery are deterministic fakes. This verifies the
production orchestration contract without external API calls or media spend.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from runtime import service as runtime_service
from runtime.api import create_app
from runtime.executor import StageExecutionEngine, StageResult
from runtime.models import JobStatus
from runtime.postgres_queue import JobLease
from runtime.service import HeadlessRuntime
from runtime.store import JsonJobStore
from runtime.webhooks import WebhookDispatcher, verify_signature
from runtime.worker import QueueWorker

API_KEY = "e" * 48
WEBHOOK_SECRET = "w" * 48


def _research_brief() -> dict:
    return {
        "version": "1.0",
        "topic": "A deterministic test topic",
        "research_date": "2026-12-01",
        "landscape": {
            "existing_content": [
                {"title": f"Existing item {i}", "source": "test", "angle": "overview", "what_it_covers": "A test summary"}
                for i in range(3)
            ],
            "saturated_angles": ["generic overview"],
            "underserved_gaps": ["practical implementation details"],
        },
        "data_points": [
            {"claim": f"Test claim {i}", "source_url": f"https://example.com/source-{i}", "credibility": "secondary_source"}
            for i in range(3)
        ],
        "audience_insights": {
            "common_questions": ["What is it?", "How does it work?", "When should it be used?"],
            "misconceptions": [],
            "knowledge_level": "Beginner",
        },
        "angles_discovered": [
            {"name": f"Test angle {i}", "hook": "A concrete test hook", "type": "evergreen", "why_now": "Useful for deterministic testing"}
            for i in range(3)
        ],
        "sources": [
            {"url": f"https://example.com/{i}", "title": f"Source {i}", "used_for": "test fixture"}
            for i in range(5)
        ],
    }


def _script() -> dict:
    return {
        "version": "1.0",
        "title": "A deterministic short test",
        "total_duration_seconds": 5,
        "sections": [
            {"id": "intro", "text": "This is a deterministic runtime test.", "start_seconds": 0, "end_seconds": 5}
        ],
    }


class DeterministicStageExecutor:
    def __init__(self):
        self.calls: list[str] = []

    def execute(self, context):
        self.calls.append(context.stage.name)
        if context.stage.name == "research":
            return StageResult({"research_brief": _research_brief()}, "Research fixture generated")
        if context.stage.name == "script":
            assert "research_brief" in context.prior_artifacts
            return StageResult({"script": _script()}, "Script fixture generated")
        raise AssertionError(f"Unexpected stage: {context.stage.name}")


class LocalQueue:
    """Small deterministic queue implementing the worker's lease contract."""
    def __init__(self):
        self.ready: list[str] = []
        self.current: JobLease | None = None
        self.counter = 0

    def enqueue(self, job_id: str):
        self.ready.append(job_id)

    def reclaim_expired(self, **kwargs):
        return []

    def claim(self, *, now: float, lease_seconds: int):
        if self.current is not None or not self.ready:
            return None
        self.counter += 1
        job_id = self.ready.pop(0)
        self.current = JobLease(job_id, 1, now + lease_seconds, f"lease-{self.counter}")
        return self.current

    def heartbeat(self, lease, **kwargs):
        return self.current == lease

    def acknowledge(self, lease):
        if self.current != lease:
            return False
        self.current = None
        return True

    def retry(self, lease, **kwargs):
        if self.current != lease:
            return False
        self.current = None
        self.ready.append(lease.job_id)
        return True


class WebhookCaptureStore:
    def __init__(self):
        self.events = []
        self.delivered = []
        self.retried = []
        self.dead = []

    def enqueue_completed(self, job):
        event_id = "evt-" + job.job_id
        self.events.append(SimpleNamespace(
            event_id=event_id,
            job_id=job.job_id,
            event_type="job.completed",
            payload={
                "id": event_id,
                "type": "job.completed",
                "created_at": datetime.now(timezone.utc).isoformat(),
                "data": {
                    "job_id": job.job_id,
                    "project_id": job.project_id,
                    "status": job.status.value,
                    "result": job.result,
                },
            },
            attempts=1,
            lock_token="test-lock",
        ))

    def claim_webhook_events(self, **kwargs):
        claimed, self.events = self.events, []
        return claimed

    def mark_webhook_delivered(self, event):
        self.delivered.append(event)
        return True

    def retry_webhook(self, event, **kwargs):
        self.retried.append(event)
        return True

    def dead_letter_webhook(self, event, **kwargs):
        self.dead.append(event)
        return True


class FakeWebhookResponse:
    status_code = 204


class CapturingHTTPSession:
    def __init__(self):
        self.calls = []

    def post(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return FakeWebhookResponse()


def test_api_to_worker_approval_completion_and_signed_webhook(tmp_path, monkeypatch):
    projects_root = tmp_path / "projects"

    def init_test_project(project_id, **kwargs):
        project_dir = projects_root / project_id
        for subdir in ("artifacts", "assets/images", "assets/video", "assets/audio", "assets/music", "renders"):
            (project_dir / subdir).mkdir(parents=True, exist_ok=True)
        (project_dir / "project.json").write_text(json.dumps({"project_id": project_id}), encoding="utf-8")
        return project_dir

    monkeypatch.setattr(runtime_service, "init_project", init_test_project)
    store = JsonJobStore(tmp_path / "runtime")
    runtime = HeadlessRuntime(store=store)
    client = TestClient(create_app(runtime, api_key=API_KEY))
    request = {
        "project_id": "e2e-project",
        "pipeline_type": "framework-smoke",
        "title": "End-to-end runtime test",
        "input": {"topic": "Deterministic testing"},
        "approval_mode": "automatic",
    }
    auth = {"Authorization": f"Bearer {API_KEY}", "Idempotency-Key": "e2e-run-001"}

    submitted = client.post("/v1/jobs", headers=auth, json=request)
    assert submitted.status_code == 202
    job_id = submitted.json()["job_id"]
    assert client.get(f"/v1/jobs/{job_id}", headers=auth).json()["status"] == "queued"

    stage_executor = DeterministicStageExecutor()
    engine = StageExecutionEngine(runtime, stage_executor, projects_dir=projects_root)
    queue = LocalQueue()
    worker = QueueWorker(queue, engine, lease_seconds=30, retry_delay_seconds=0)

    # First stage executes and correctly parks at its manifest approval gate.
    queue.enqueue(job_id)
    assert worker.run_once() == job_id
    job = runtime.get_job(job_id)
    assert job.status == JobStatus.AWAITING_APPROVAL
    assert job.current_stage == "research"
    assert stage_executor.calls == ["research"]

    # Approval is persisted through the HTTP API, then consumed by a worker.
    approved = client.post(
        f"/v1/jobs/{job_id}/approval", headers=auth,
        json={"approved": True, "note": "Research approved"},
    )
    assert approved.status_code == 202
    queue.enqueue(job_id)
    worker.run_once()
    job = runtime.get_job(job_id)
    assert job.status == JobStatus.AWAITING_APPROVAL
    assert job.current_stage == "script"
    assert stage_executor.calls == ["research", "script"]

    # Approve the final stage and complete the job.
    approved = client.post(
        f"/v1/jobs/{job_id}/approval", headers=auth,
        json={"approved": True, "note": "Script approved"},
    )
    assert approved.status_code == 202
    queue.enqueue(job_id)
    worker.run_once()
    job = runtime.get_job(job_id)
    assert job.status == JobStatus.COMPLETED
    assert job.result["completed_stages"] == ["research", "script"]
    assert (projects_root / job.project_id / "project.json").is_file()
    assert (projects_root / job.project_id / "checkpoint_research.json").is_file()
    assert (projects_root / job.project_id / "checkpoint_script.json").is_file()

    # Deliver a completion callback through the same signed dispatcher used by
    # the production webhook worker; no network request leaves this test.
    webhook_store = WebhookCaptureStore()
    webhook_store.enqueue_completed(job)
    session = CapturingHTTPSession()
    dispatcher = WebhookDispatcher(
        webhook_store,
        url="https://n8n.example.test/webhook/openmontage",
        secret=WEBHOOK_SECRET,
        session=session,
        timestamp_clock=lambda: 1796124420,
    )
    report = dispatcher.dispatch_once()
    assert report == {"claimed": 1, "delivered": 1, "retried": 0, "dead_lettered": 0}
    assert len(session.calls) == 1
    _, sent = session.calls[0]
    assert sent["headers"]["X-OpenMontage-Event"] == "job.completed"
    assert verify_signature(
        WEBHOOK_SECRET,
        sent["headers"]["X-OpenMontage-Signature"],
        sent["data"],
        now=1796124420,
    )
    assert webhook_store.delivered

    result = client.get(f"/v1/jobs/{job_id}/result", headers=auth)
    assert result.status_code == 200
    assert result.json()["status"] == "completed"
