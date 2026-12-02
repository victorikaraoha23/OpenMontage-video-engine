"""Durable control commands for running production jobs."""
from __future__ import annotations
from dataclasses import dataclass


@dataclass(frozen=True)
class JobCommand:
    command_id: str
    job_id: str
    action: str
    note: str
    lock_token: str
