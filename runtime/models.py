"""Typed contracts shared by headless runtime components."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_PIPELINE_RE = re.compile(r"^[a-z][a-z0-9-]{0,63}$")


class JobStatus(str, Enum):
    QUEUED = "queued"
    PLANNING = "planning"
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class StageStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class ExecutionBudget(BaseModel):
    """Hard per-job ceilings for model inference and elapsed runtime."""

    model_config = ConfigDict(extra="forbid")

    max_cost_usd: float | None = Field(default=None, gt=0)
    max_model_calls: int = Field(default=100, ge=1, le=10000)
    max_input_tokens: int = Field(default=500_000, ge=1)
    max_output_tokens: int = Field(default=100_000, ge=1)
    max_runtime_seconds: int = Field(default=7_200, ge=1, le=86_400)


class UsageTotals(BaseModel):
    """Provider-reported usage accumulated for one durable job."""

    model_config = ConfigDict(extra="forbid")

    model_calls: int = Field(default=0, ge=0)
    input_tokens: int = Field(default=0, ge=0)
    estimated_input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    estimated_output_tokens: int = Field(default=0, ge=0)
    reported_cost_usd: float = Field(default=0.0, ge=0)
    unpriced_calls: int = Field(default=0, ge=0)
    by_model: dict[str, dict[str, int | float]] = Field(default_factory=dict)


class ProductionRequest(BaseModel):
    """Normalized request accepted from n8n or another workflow client."""

    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(default_factory=lambda: f"job_{uuid.uuid4().hex}")
    project_id: str
    pipeline_type: str
    title: str
    input: dict[str, Any] = Field(default_factory=dict)
    mode: Literal[
        "full_auto", "assisted", "component", "template", "batch"
    ] = "full_auto"
    approval_mode: Literal["human_review", "automatic"] = "human_review"
    metadata: dict[str, Any] = Field(default_factory=dict)
    budget: ExecutionBudget = Field(default_factory=ExecutionBudget)

    @field_validator("job_id", "project_id")
    @classmethod
    def validate_identifier(cls, value: str) -> str:
        if not _IDENTIFIER_RE.fullmatch(value) or value in {".", ".."}:
            raise ValueError(
                "Identifiers must be 1-128 characters using letters, numbers, "
                "periods, underscores, or hyphens; path separators are forbidden"
            )
        return value

    @field_validator("pipeline_type")
    @classmethod
    def validate_pipeline_type(cls, value: str) -> str:
        if not _PIPELINE_RE.fullmatch(value):
            raise ValueError(
                "pipeline_type must be a lowercase pipeline slug "
                "(letters, numbers, and hyphens)"
            )
        return value

    @field_validator("title")
    @classmethod
    def validate_title(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("title must not be empty")
        if len(value) > 240:
            raise ValueError("title must be 240 characters or fewer")
        return value


class StagePlan(BaseModel):
    """Typed view of one stage declared by a pipeline manifest."""

    model_config = ConfigDict(extra="forbid")

    name: str
    skill: str | None = None
    required_artifacts_in: list[str] = Field(default_factory=list)
    optional_artifacts_in: list[str] = Field(default_factory=list)
    produces: list[str] = Field(default_factory=list)
    required_tools: list[str] = Field(default_factory=list)
    optional_tools: list[str] = Field(default_factory=list)
    preferred_tools: list[str] = Field(default_factory=list)
    fallback_tools: list[str] = Field(default_factory=list)
    tools_available: list[str] = Field(default_factory=list)
    checkpoint_required: bool = True
    human_approval_default: bool = False
    review_focus: list[str] = Field(default_factory=list)
    success_criteria: list[str] = Field(default_factory=list)


class ExecutionPlan(BaseModel):
    """Validated pipeline plan persisted with the job for reproducibility."""

    model_config = ConfigDict(extra="forbid")

    pipeline_type: str
    pipeline_version: str | None = None
    description: str = ""
    category: str | None = None
    required_skills: list[str] = Field(default_factory=list)
    stages: list[StagePlan]
    budget_default_usd: float | None = None
    max_revisions_per_stage: int | None = None
    max_send_backs: int | None = None
    max_wall_time_minutes: int | None = None


class JobRecord(BaseModel):
    """Durable job state. Updates use atomic file replacement."""

    model_config = ConfigDict(extra="forbid")

    job_id: str
    project_id: str
    status: JobStatus = JobStatus.QUEUED
    request: ProductionRequest
    plan: ExecutionPlan
    stage_statuses: dict[str, StageStatus] = Field(default_factory=dict)
    stage_attempts: dict[str, int] = Field(default_factory=dict)
    current_stage: str | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    started_at: datetime | None = None
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    last_error: str | None = None
    result: dict[str, Any] = Field(default_factory=dict)
    revision: int = 1
    usage: UsageTotals = Field(default_factory=UsageTotals)
