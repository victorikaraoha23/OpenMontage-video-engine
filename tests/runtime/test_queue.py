from runtime.queue import JobLease, QueueError, UpstashRedisQueue


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, results):
        self.results = list(results)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return FakeResponse({"result": self.results.pop(0)})


def test_upstash_queue_enqueue_is_namespaced_and_idempotent():
    session = FakeSession([1, 0])
    queue = UpstashRedisQueue(
        url="https://redis.example.com", token="secret", namespace="om:test", session=session
    )

    assert queue.enqueue("job_1", available_at=100) is True
    assert queue.enqueue("job_1", available_at=100) is False
    command = session.calls[0][1]["json"]
    assert command[0] == "EVAL"
    assert "om:test:ready" in command
    assert "om:test:processing" in command
    assert "secret" not in str(command)
    assert session.calls[0][1]["headers"]["Authorization"] == "Bearer secret"


def test_upstash_queue_claim_and_lease_lifecycle():
    session = FakeSession([["job_2", "3"], 1, 1, ["job_3", "job_4"]])
    queue = UpstashRedisQueue(
        url="https://redis.example.com", token="secret", session=session
    )

    lease = queue.claim(now=10, lease_seconds=30)
    assert lease == JobLease(job_id="job_2", attempts=3, lease_until=40)
    assert queue.heartbeat("job_2", lease_until=70) is True
    assert queue.acknowledge("job_2") is True
    assert queue.reclaim_expired(now=80, limit=2) == ["job_3", "job_4"]


def test_upstash_queue_retry_reports_dead_letter_result():
    session = FakeSession([1, 0])
    queue = UpstashRedisQueue(
        url="https://redis.example.com", token="secret", session=session
    )
    assert queue.retry("job_5", available_at=200, max_attempts=3) is True
    assert queue.retry("job_6", available_at=200, max_attempts=3) is False


def test_upstash_queue_requires_credentials():
    try:
        UpstashRedisQueue(url="", token="")
    except ValueError as exc:
        assert "OPENMONTAGE_REDIS_REST_URL" in str(exc)
    else:
        raise AssertionError("missing credentials should fail closed")


def test_upstash_queue_wraps_http_errors_without_leaking_token():
    class BrokenSession:
        def post(self, *args, **kwargs):
            import requests
            raise requests.Timeout("request timed out")

    queue = UpstashRedisQueue(
        url="https://redis.example.com", token="do-not-leak", session=BrokenSession()
    )
    try:
        queue.enqueue("job_7")
    except QueueError as exc:
        assert "do-not-leak" not in str(exc)
        assert "Timeout" in str(exc)
    else:
        raise AssertionError("HTTP error should be surfaced")


def test_upstash_queue_rejects_insecure_http_url():
    try:
        UpstashRedisQueue(url="http://redis.example.com", token="secret")
    except ValueError as exc:
        assert "HTTPS" in str(exc)
    else:
        raise AssertionError("insecure HTTP URLs must be rejected")


def test_enqueue_uses_permanent_known_job_deduplication_marker():
    session = FakeSession([1, 0])
    queue = UpstashRedisQueue(
        url="https://redis.example.com", token="secret", namespace="om:test", session=session
    )
    assert queue.enqueue("job_once", available_at=10) is True
    assert queue.enqueue("job_once", available_at=10) is False
    command = session.calls[0][1]["json"]
    assert "om:test:known" in command
    script = command[1]
    assert "SISMEMBER" in script
    assert "SADD" in script
