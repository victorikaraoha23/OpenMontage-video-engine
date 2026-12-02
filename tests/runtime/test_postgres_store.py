import json

import pytest

from runtime.models import ExecutionPlan, JobRecord, JobStatus, ProductionRequest
from runtime.postgres_store import (
    JobConcurrencyError,
    OutboxEvent,
    PostgresJobStore,
)
from runtime.store import JobAlreadyExists, JobNotFound


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rowcount = 1
        self._one = None
        self._all = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        self.connection.statements.append((query, params))
        normalized = " ".join(query.split())
        if normalized.startswith("SELECT record"):
            self._one = self.connection.one
        elif normalized.startswith("SELECT 1"):
            self._one = self.connection.exists_row
        elif normalized.startswith("WITH picked"):
            self._all = self.connection.all_rows
            self._one = self.connection.one
        elif normalized.startswith("SELECT status FROM openmontage_jobs"):
            self._one = self.connection.one
        elif normalized.startswith("SELECT 1 FROM openmontage_job_commands"):
            self._one = self.connection.one
        elif normalized.startswith("UPDATE openmontage_jobs"):
            self.rowcount = self.connection.update_rowcount
        elif normalized.startswith("UPDATE openmontage_job_commands"):
            self.rowcount = self.connection.update_rowcount
        elif normalized.startswith("UPDATE openmontage_job_queue"):
            self.rowcount = self.connection.update_rowcount
        elif normalized.startswith("UPDATE openmontage_job_commands") or normalized.startswith("WITH picked AS"):
            self._one = self.connection.one
        elif normalized.startswith("UPDATE openmontage_outbox"):
            self.rowcount = self.connection.update_rowcount
        if self.connection.fail_on and self.connection.fail_on in normalized:
            raise self.connection.fail_error

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._all


class FakeConnection:
    def __init__(self, *, one=None, exists_row=(1,), all_rows=None,
                 update_rowcount=1, fail_on=None, fail_error=None):
        self.one = one
        self.exists_row = exists_row
        self.all_rows = all_rows or []
        self.update_rowcount = update_rowcount
        self.fail_on = fail_on
        self.fail_error = fail_error
        self.statements = []
        self.committed = False
        self.rolled_back = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.committed = exc_type is None
        self.rolled_back = exc_type is not None
        return False

    def cursor(self):
        return FakeCursor(self)


class UniqueViolation(Exception):
    sqlstate = "23505"


def make_record(job_id="job_pg_001"):
    request = ProductionRequest(
        job_id=job_id, project_id="project_pg_001",
        pipeline_type="framework-smoke", title="Postgres store test",
    )
    return JobRecord(
        job_id=job_id, project_id=request.project_id,
        status=JobStatus.QUEUED, request=request,
        plan=ExecutionPlan(pipeline_type=request.pipeline_type, stages=[{"name": "smoke"}]),
        stage_statuses={"smoke": "pending"},
    )


def test_postgres_store_requires_explicit_dsn(monkeypatch):
    monkeypatch.delenv("OPENMONTAGE_DATABASE_URL", raising=False)
    with pytest.raises(ValueError, match="OPENMONTAGE_DATABASE_URL"):
        PostgresJobStore(dsn="")


def test_postgres_create_writes_job_queue_and_webhook_in_same_transaction():
    connection = FakeConnection()
    store = PostgresJobStore(connection_factory=lambda: connection)
    record = make_record()

    store.create(record)

    assert connection.committed is True
    assert len(connection.statements) == 3
    assert "INSERT INTO openmontage_jobs" in connection.statements[0][0]
    assert "INSERT INTO openmontage_job_queue" in connection.statements[1][0]
    assert connection.statements[1][1] == (record.job_id,)
    assert "INSERT INTO openmontage_webhook_outbox" in connection.statements[2][0]


def test_postgres_create_rolls_back_job_when_queue_insert_fails():
    connection = FakeConnection(fail_on="INSERT INTO openmontage_job_queue", fail_error=RuntimeError("db down"))
    store = PostgresJobStore(connection_factory=lambda: connection)

    with pytest.raises(RuntimeError, match="db down"):
        store.create(make_record())
    assert connection.rolled_back is True


def test_postgres_unique_violation_maps_to_duplicate_job():
    connection = FakeConnection(fail_on="INSERT INTO openmontage_jobs", fail_error=UniqueViolation("duplicate"))
    store = PostgresJobStore(connection_factory=lambda: connection)
    with pytest.raises(JobAlreadyExists):
        store.create(make_record())


def test_postgres_get_decodes_job_record():
    record = make_record()
    connection = FakeConnection(one=(record.model_dump(mode="json"),))
    store = PostgresJobStore(connection_factory=lambda: connection)

    loaded = store.get(record.job_id)
    assert loaded.job_id == record.job_id
    assert loaded.status == JobStatus.QUEUED


def test_postgres_get_missing_job():
    connection = FakeConnection(one=None)
    store = PostgresJobStore(connection_factory=lambda: connection)
    with pytest.raises(JobNotFound):
        store.get("job_pg_001")


def test_postgres_save_uses_optimistic_revision_check():
    previous = make_record()
    connection = FakeConnection(one=(previous.model_dump(mode="json"),), update_rowcount=1)
    store = PostgresJobStore(connection_factory=lambda: connection)
    record = make_record()
    record.revision = 2
    record.status = JobStatus.RUNNING
    record.current_stage = "smoke"

    store.save(record)

    query, params = connection.statements[1]
    assert "WHERE job_id = %s AND revision = %s" in query
    assert params[-1] == 1
    assert "INSERT INTO openmontage_webhook_outbox" in connection.statements[2][0]


def test_postgres_save_does_not_emit_webhook_for_usage_only_revision():
    previous = make_record()
    connection = FakeConnection(one=(previous.model_dump(mode="json"),), update_rowcount=1)
    store = PostgresJobStore(connection_factory=lambda: connection)
    record = make_record()
    record.revision = 2
    record.usage.model_calls = 1
    store.save(record)
    assert not any("INSERT INTO openmontage_webhook_outbox" in query for query, _ in connection.statements)


def test_postgres_save_detects_stale_revision():
    previous = make_record()
    connection = FakeConnection(one=(previous.model_dump(mode="json"),), update_rowcount=0)
    store = PostgresJobStore(connection_factory=lambda: connection)
    record = make_record()
    record.revision = 2

    with pytest.raises(JobConcurrencyError):
        store.save(record)


def test_postgres_claim_outbox_returns_leased_events():
    connection = FakeConnection(all_rows=[(12, "job_12", 2, "lease-token")])
    store = PostgresJobStore(connection_factory=lambda: connection)

    events = store.claim_outbox(limit=4, lease_seconds=45)

    assert events == [OutboxEvent(12, "job_12", 2, "lease-token")]
    query, params = connection.statements[0]
    assert "FOR UPDATE SKIP LOCKED" in query
    assert params[:2] == (4, 45)


def test_postgres_outbox_ack_and_retry_are_lock_token_guarded():
    connection = FakeConnection()
    store = PostgresJobStore(connection_factory=lambda: connection)
    event = OutboxEvent(5, "job_5", 1, "lease-token")

    assert store.mark_outbox_delivered(event) is True
    assert "lock_token = %s::uuid" in connection.statements[0][0]
    assert store.retry_outbox(event, available_at=make_record().updated_at, error="offline") is True
    assert "lock_token = %s::uuid" in connection.statements[1][0]


def test_postgres_initialize_runs_schema_statements():
    connection = FakeConnection()
    store = PostgresJobStore(connection_factory=lambda: connection)
    store.initialize()
    assert any("CREATE TABLE IF NOT EXISTS openmontage_jobs" in q for q, _ in connection.statements)
    assert any("CREATE TABLE IF NOT EXISTS openmontage_outbox" in q for q, _ in connection.statements)
    assert any("CREATE TABLE IF NOT EXISTS openmontage_webhook_outbox" in q for q, _ in connection.statements)
    assert any("CREATE TABLE IF NOT EXISTS openmontage_job_queue" in q for q, _ in connection.statements)
    assert any("CREATE TABLE IF NOT EXISTS openmontage_job_commands" in q for q, _ in connection.statements)


def test_postgres_webhook_claim_ack_retry_and_dead_letter():
    payload = {"id": "event-1", "type": "job.completed", "data": {"job_id": "job_pg_001"}}
    connection = FakeConnection(all_rows=[("event-1", "job_pg_001", "job.completed", payload, 2, "lease-token")])
    store = PostgresJobStore(connection_factory=lambda: connection)
    events = store.claim_webhook_events(limit=3, lease_seconds=40)
    assert len(events) == 1
    assert events[0].event_type == "job.completed"
    assert events[0].payload == payload
    assert "FOR UPDATE SKIP LOCKED" in connection.statements[0][0]
    event = events[0]
    assert store.mark_webhook_delivered(event)
    assert "lock_token = %s::uuid" in connection.statements[1][0]
    assert store.retry_webhook(event, available_at=make_record().updated_at, error="retry")
    assert store.dead_letter_webhook(event, error="exhausted")
    assert "dead_lettered_at = NOW()" in connection.statements[3][0]


def test_postgres_event_type_tracks_job_status():
    record = make_record()
    record.status = JobStatus.COMPLETED
    assert PostgresJobStore._event_type(record) == "job.completed"


def test_enqueue_approval_command_is_durable_and_reopens_paused_queue_row():
    connection = FakeConnection(one=("awaiting_approval",))
    store = PostgresJobStore(connection_factory=lambda: connection)
    command_id = store.enqueue_command("job_pg_001", "approve", "approved")
    assert command_id
    assert "INSERT INTO openmontage_job_commands" in connection.statements[1][0]
    assert "UPDATE openmontage_job_queue" in connection.statements[2][0]


def test_claim_and_complete_command_use_leased_lock_token():
    connection = FakeConnection(one=("command-1", "job_pg_001", "cancel", "stop", "token-1"))
    store = PostgresJobStore(connection_factory=lambda: connection)
    command = store.claim_command("job_pg_001")
    assert command is not None
    assert command.action == "cancel"
    assert "FOR UPDATE SKIP LOCKED" in connection.statements[0][0]
    assert store.complete_command(command)
    assert "lock_token = %s::uuid" in connection.statements[1][0]


def test_cancel_command_overrides_racing_completion():
    previous = make_record()
    previous.status = JobStatus.RUNNING
    connection = FakeConnection(one=(previous.model_dump(mode="json"),), update_rowcount=1)
    store = PostgresJobStore(connection_factory=lambda: connection)
    record = make_record()
    record.status = JobStatus.COMPLETED
    record.revision = 2
    store.save(record)
    assert record.status == JobStatus.CANCELLED
    assert record.last_error == "Cancellation requested"
    assert any("SELECT 1 FROM openmontage_job_commands" in q for q, _ in connection.statements)
