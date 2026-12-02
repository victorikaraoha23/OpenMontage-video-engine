"""Signed, retryable webhook delivery for workflow clients."""
from __future__ import annotations
import hashlib, hmac, json, os, time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol
from urllib.parse import urlparse
import requests

@dataclass(frozen=True)
class WebhookEvent:
    event_id: str
    job_id: str
    event_type: str
    payload: dict[str, Any]
    attempts: int
    lock_token: str

class WebhookDeliveryStore(Protocol):
    def claim_webhook_events(self, *, limit: int = 25, lease_seconds: int = 60) -> list[WebhookEvent]: ...
    def mark_webhook_delivered(self, event: WebhookEvent) -> bool: ...
    def retry_webhook(self, event: WebhookEvent, *, available_at: datetime, error: str) -> bool: ...
    def dead_letter_webhook(self, event: WebhookEvent, *, error: str) -> bool: ...

def signature_for(secret: str, timestamp: str, body: bytes) -> str:
    signed = timestamp.encode("ascii") + b"." + body
    digest = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"

def verify_signature(secret: str, signature: str, body: bytes, *, tolerance_seconds: int = 300, now: int | None = None) -> bool:
    try:
        fields = dict(part.split("=", 1) for part in signature.split(","))
        timestamp, supplied = fields["t"], fields["v1"]
        stamp = int(timestamp)
    except (ValueError, KeyError, TypeError):
        return False
    current = int(time.time()) if now is None else now
    if abs(current - stamp) > tolerance_seconds:
        return False
    expected = signature_for(secret, timestamp, body).split(",v1=", 1)[1]
    return hmac.compare_digest(supplied, expected)

class WebhookDispatcher:
    """Deliver persisted lifecycle events with signed at-least-once semantics."""
    def __init__(self, store: WebhookDeliveryStore, *, url: str | None = None, secret: str | None = None,
                 session: Any = None, timeout_seconds: float = 10, lease_seconds: int = 60,
                 max_attempts: int = 12, base_retry_seconds: int = 5, max_retry_seconds: int = 900,
                 clock: Any = lambda: datetime.now(timezone.utc), timestamp_clock: Any = time.time) -> None:
        self.url = url if url is not None else os.environ.get("OPENMONTAGE_WEBHOOK_URL", "")
        self.secret = secret if secret is not None else os.environ.get("OPENMONTAGE_WEBHOOK_SECRET", "")
        parsed = urlparse(self.url)
        if parsed.scheme != "https" or not parsed.netloc:
            raise ValueError("OPENMONTAGE_WEBHOOK_URL must be an HTTPS URL")
        if not self.secret or len(self.secret) < 32:
            raise ValueError("OPENMONTAGE_WEBHOOK_SECRET must contain at least 32 characters")
        if timeout_seconds <= 0 or lease_seconds < 1 or max_attempts < 1:
            raise ValueError("Invalid webhook timeout, lease, or retry limit")
        if base_retry_seconds < 1 or max_retry_seconds < base_retry_seconds:
            raise ValueError("Invalid webhook retry configuration")
        self.store, self.session = store, session or requests.Session()
        self.timeout_seconds, self.lease_seconds = timeout_seconds, lease_seconds
        self.max_attempts, self.base_retry_seconds = max_attempts, base_retry_seconds
        self.max_retry_seconds, self.clock, self.timestamp_clock = max_retry_seconds, clock, timestamp_clock

    def dispatch_once(self, *, limit: int = 25) -> dict[str, int]:
        events = self.store.claim_webhook_events(limit=limit, lease_seconds=self.lease_seconds)
        delivered = retried = dead_lettered = 0
        for event in events:
            body = json.dumps(event.payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
            timestamp = str(int(self.timestamp_clock()))
            headers = {
                "Content-Type": "application/json",
                "User-Agent": "OpenMontage-Webhooks/1.0",
                "X-OpenMontage-Event-Id": event.event_id,
                "X-OpenMontage-Event": event.event_type,
                "X-OpenMontage-Timestamp": timestamp,
                "X-OpenMontage-Signature": signature_for(self.secret, timestamp, body),
            }
            try:
                response = self.session.post(self.url, data=body, headers=headers,
                                             timeout=self.timeout_seconds, allow_redirects=False)
                if not 200 <= response.status_code < 300:
                    raise requests.HTTPError(f"Webhook endpoint returned HTTP {response.status_code}")
                if self.store.mark_webhook_delivered(event):
                    delivered += 1
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"[:2000]
                if event.attempts >= self.max_attempts:
                    if self.store.dead_letter_webhook(event, error=error):
                        dead_lettered += 1
                    continue
                delay = min(self.max_retry_seconds, self.base_retry_seconds * (2 ** min(event.attempts - 1, 10)))
                if self.store.retry_webhook(event, available_at=self.clock() + timedelta(seconds=delay), error=error):
                    retried += 1
        return {"claimed": len(events), "delivered": delivered, "retried": retried, "dead_lettered": dead_lettered}
