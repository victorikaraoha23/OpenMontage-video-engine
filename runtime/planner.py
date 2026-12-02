"""Translate OpenMontage YAML manifests into typed runtime plans."""

from __future__ import annotations

from typing import Any

from lib.pipeline_loader import load_pipeline
from runtime.models import ExecutionPlan, StagePlan


def _strings(value: Any) -> list[str]:
    """Return non-empty string entries from an optional manifest field."""
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str) and item.strip()]


def build_execution_plan(pipeline_type: str) -> ExecutionPlan:
    """Load and validate a pipeline using OpenMontage's canonical loader.

    Planning deliberately does not discover or execute tools. Capability
    discovery and stage execution belong to a worker, not this planner.
    """
    manifest = load_pipeline(pipeline_type)
    orchestration = manifest.get("orchestration") or {}
    stages = []

    for stage in manifest.get("stages", []):
        stages.append(
            StagePlan(
                name=stage["name"],
                skill=stage.get("skill"),
                required_artifacts_in=_strings(stage.get("required_artifacts_in")),
                optional_artifacts_in=_strings(stage.get("optional_artifacts_in")),
                produces=_strings(stage.get("produces")),
                required_tools=_strings(stage.get("required_tools")),
                optional_tools=_strings(stage.get("optional_tools")),
                preferred_tools=_strings(stage.get("preferred_tools")),
                fallback_tools=_strings(stage.get("fallback_tools")),
                tools_available=_strings(stage.get("tools_available")),
                checkpoint_required=bool(stage.get("checkpoint_required", True)),
                human_approval_default=bool(stage.get("human_approval_default", False)),
                review_focus=_strings(stage.get("review_focus")),
                success_criteria=_strings(stage.get("success_criteria")),
            )
        )

    if not stages:
        raise ValueError(f"Pipeline {pipeline_type!r} declares no stages")

    return ExecutionPlan(
        pipeline_type=manifest.get("name", pipeline_type),
        pipeline_version=str(manifest["version"]) if manifest.get("version") else None,
        description=str(manifest.get("description") or ""),
        category=manifest.get("category"),
        required_skills=_strings(manifest.get("required_skills")),
        stages=stages,
        budget_default_usd=orchestration.get("budget_default_usd"),
        max_revisions_per_stage=orchestration.get("max_revisions_per_stage"),
        max_send_backs=orchestration.get("max_send_backs"),
        max_wall_time_minutes=orchestration.get("max_wall_time_minutes"),
    )
