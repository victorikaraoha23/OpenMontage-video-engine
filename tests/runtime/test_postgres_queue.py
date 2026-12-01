from runtime.postgres_queue import JobLease, PostgresJobQueue


class Cursor:
    def __init__(self, row=None, rows=None, rowcount=1):
        self.row, self.rows, self.rowcount = row, rows or [], rowcount
        self.statements = []
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def execute(self, query, params=None): self.statements.append((query, params))
    def fetchone(self): return self.row
    def fetchall(self): return self.rows


class Connection:
    def __init__(self, cursor): self.c = cursor
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def cursor(self): return self.c


class Store:
    def __init__(self, cursor): self.c = cursor
    def _connect(self): return Connection(self.c)


def test_claim_uses_skip_locked_and_returns_fenced_lease():
    cursor = Cursor(("job_1", 2, 200.0, "token-1"))
    lease = PostgresJobQueue(Store(cursor)).claim(now=100, lease_seconds=100)
    assert lease == JobLease("job_1", 2, 200.0, "token-1")
    sql = cursor.statements[0][0]
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "lock_token = %s::uuid" in sql


def test_heartbeat_ack_and_retry_are_fenced_by_claim_token():
    cursor = Cursor(row=("ready",))
    queue = PostgresJobQueue(Store(cursor))
    lease = JobLease("job_1", 1, 200.0, "token-1")
    assert queue.heartbeat(lease, lease_until=250)
    assert queue.acknowledge(lease)
    assert queue.retry(lease, available_at=300, max_attempts=3)
    assert all("lock_token = %s::uuid" in sql for sql, _ in cursor.statements)
    assert cursor.statements[2][1][0] == 3


def test_expired_lease_recovery_uses_skip_locked_and_attempt_limit():
    cursor = Cursor(rows=[("job_1", "ready"), ("job_2", "ready")])
    recovered = PostgresJobQueue(Store(cursor)).reclaim_expired(now=500, limit=20, max_attempts=4)
    assert recovered == ["job_1", "job_2"]
    sql, params = cursor.statements[0]
    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "CASE WHEN q.attempts >= %s THEN 'dead' ELSE 'ready' END" in sql
    assert params[2] == 4


def test_enqueue_is_idempotent():
    cursor = Cursor(rowcount=0)
    assert PostgresJobQueue(Store(cursor)).enqueue("job_1", available_at=100) is False
    assert "ON CONFLICT (job_id) DO NOTHING" in cursor.statements[0][0]


def test_retry_limit_marks_job_failed_and_emits_webhook():
    class SequencedCursor(Cursor):
        def __init__(self):
            super().__init__()
            self.responses = [("dead",), ({
                "project_id": "project_1", "revision": 4, "current_stage": None,
                "stage_statuses": {}, "result": {}, "usage": {},
            },)]
        def fetchone(self):
            return self.responses.pop(0) if self.responses else None

    cursor = SequencedCursor()
    lease = JobLease("job_1", 3, 200.0, "token-1")
    assert PostgresJobQueue(Store(cursor)).retry(
        lease, available_at=300, max_attempts=3,
    )
    statements = [sql for sql, _ in cursor.statements]
    assert any("UPDATE openmontage_jobs" in sql and "status = 'failed'" in sql for sql in statements)
    assert any("INSERT INTO openmontage_webhook_outbox" in sql for sql in statements)
