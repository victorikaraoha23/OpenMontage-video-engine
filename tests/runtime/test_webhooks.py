from datetime import datetime, timedelta, timezone
import json

import pytest
import requests

from runtime.webhooks import WebhookDispatcher, signature_for, verify_signature


SECRET = "s" * 48
EVENT = {
    "id": "evt_123",
    "type": "job.completed",
    "created_at": "2026-12-01T10:00:00+00:00",
    "data": {"job_id": "job_123", "status": "completed"},
}


class FakeStore:
    def __init__(self, events):
        self.events = list(events)
        self.delivered, self.retried, self.dead = [], [], []

    def claim_webhook_events(self, **kwargs):
        return self.events

    def mark_webhook_delivered(self, event):
        self.delivered.append(event)
        return True

    def retry_webhook(self, event, **kwargs):
        self.retried.append((event, kwargs))
        return True

    def dead_letter_webhook(self, event, **kwargs):
        self.dead.append((event, kwargs))
        return True


class FakeResponse:
    status_code = 204

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self, error=None):
        self.error, self.calls = error, []

    def post(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.error:
            raise self.error
        return FakeResponse()


def event(attempts=1):
    from runtime.webhooks import WebhookEvent
    return WebhookEvent("evt_123", "job_123", "job.completed", EVENT, attempts, "lease-token")


def test_signature_verification_accepts_valid_and_rejects_modified_payload():
    body = json.dumps(EVENT, separators=(",", ":"), sort_keys=True).encode()
    signature = signature_for(SECRET, "1764583200", body)
    assert verify_signature(SECRET, signature, body, now=1764583200)
    assert not verify_signature(SECRET, signature, body + b" ", now=1764583200)
    assert not verify_signature(SECRET, signature, body, now=1764583601)
    assert not verify_signature(SECRET, "bad", body, now=1764583200)


def test_dispatcher_sends_signed_event_and_marks_delivered():
    store, session = FakeStore([event()]), FakeSession()
    dispatcher = WebhookDispatcher(
        store, url="https://n8n.example/webhook/openmontage", secret=SECRET,
        session=session, timestamp_clock=lambda: 1764583200,
    )
    report = dispatcher.dispatch_once()
    assert report == {"claimed": 1, "delivered": 1, "retried": 0, "dead_lettered": 0}
    assert len(store.delivered) == 1
    args, kwargs = session.calls[0]
    assert args[0] == "https://n8n.example/webhook/openmontage"
    assert kwargs["allow_redirects"] is False
    headers = kwargs["headers"]
    assert headers["X-OpenMontage-Event"] == "job.completed"
    assert verify_signature(SECRET, headers["X-OpenMontage-Signature"], kwargs["data"], now=1764583200)


def test_dispatcher_retries_transient_delivery_failure():
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    store = FakeStore([event(attempts=2)])
    dispatcher = WebhookDispatcher(
        store, url="https://n8n.example/hook", secret=SECRET,
        session=FakeSession(requests.Timeout("timeout")),
        clock=lambda: now, base_retry_seconds=5,
    )
    report = dispatcher.dispatch_once()
    assert report["retried"] == 1
    assert store.retried[0][1]["available_at"] == now + timedelta(seconds=10)


def test_dispatcher_dead_letters_after_attempt_limit():
    store = FakeStore([event(attempts=3)])
    dispatcher = WebhookDispatcher(
        store, url="https://n8n.example/hook", secret=SECRET,
        session=FakeSession(RuntimeError("endpoint unavailable")), max_attempts=3,
    )
    report = dispatcher.dispatch_once()
    assert report["dead_lettered"] == 1
    assert len(store.dead) == 1


@pytest.mark.parametrize("url", ["http://n8n.example/hook", "not-a-url", ""])
def test_dispatcher_requires_https_destination(url):
    with pytest.raises(ValueError, match="HTTPS"):
        WebhookDispatcher(FakeStore([]), url=url, secret=SECRET)


def test_dispatcher_requires_strong_secret():
    with pytest.raises(ValueError, match="32 characters"):
        WebhookDispatcher(FakeStore([]), url="https://n8n.example/hook", secret="weak")



def test_dispatcher_retries_non_2xx_response():
    class RedirectResponse:
        status_code = 307
        def raise_for_status(self):
            return None

    class RedirectSession:
        def post(self, *args, **kwargs):
            return RedirectResponse()

    store = FakeStore([event()])
    dispatcher = WebhookDispatcher(
        store, url="https://n8n.example/hook", secret=SECRET,
        session=RedirectSession(),
    )
    report = dispatcher.dispatch_once()
    assert report["retried"] == 1
    assert not store.delivered
