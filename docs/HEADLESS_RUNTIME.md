# Headless Runtime

## Purpose

The headless runtime is the application-facing execution foundation for
OpenMontage. It accepts normalized production requests from n8n and other
workflow clients without requiring an interactive coding-assistant session.

The runtime preserves OpenMontage's existing creative operating model:
pipeline manifests, stage-director skills, tool contracts, artifact schemas,
and checkpoint governance remain the production source of truth.

## Implemented

- Strict, versionable ProductionRequest, job, stage, and execution-plan contracts.
- Safe job and project identifiers (path separators are rejected).
- Translation of existing YAML pipeline manifests into typed execution plans.
- Reuse of lib.checkpoint.init_project for canonical project workspaces.
- Atomic JSON job persistence behind a replaceable JobStore protocol.
- Job lookup and listing.
- Sequential stage orchestration through an injected StageExecutor adapter.
- AgentStageExecutor skill loading and manifest-scoped tool exposure for a future model backend.
- Manifest-declared required input and output artifact checks.
- Canonical checkpoint writes, job-specific checkpoint recovery, and persisted lifecycle transitions.
- Manifest approval gates, optional human review for every stage, approval/resume, and rejection handling.

## Stage executor adapter

The engine deliberately separates orchestration from the model/provider
implementation. AgentStageExecutor loads the stage's declared Markdown skill,
resolves only the tools listed by that stage in its pipeline manifest, and
passes both to an injected AgentBackend. The backend receives a StageContext
containing the job request, current stage, project directory, user input,
prior artifacts, and pipeline manifest. It returns a StageResult containing
artifacts, summary, and metadata.

This keeps the runtime compatible with different model vendors and
agent frameworks. The backend is an explicit dependency: no fake/default
agent is silently substituted. The backend must still validate tool-call
arguments against each tool's input_schema and return schema-valid artifacts.

## Approval rules

A stage is gated when its manifest sets human_approval_default to true.
The request's approval_mode "human_review" adds a gate to every stage.
approval_mode "automatic" does not override a gate declared by the pipeline
manifest. Approval writes the canonical completed checkpoint with
human_approved=true; rejection fails the job.

## Local development usage

    from runtime import HeadlessRuntime, ProductionRequest
    from runtime import StageExecutionEngine, StageResult

    class ExampleExecutor:
        def execute(self, context):
            artifacts = build_schema_valid_artifacts(context)
            return StageResult(
                artifacts=artifacts,
                summary="Research stage complete",
            )

    runtime = HeadlessRuntime()
    job = runtime.submit(
        ProductionRequest(
            project_id="campaign-2026-001",
            pipeline_type="animated-explainer",
            title="AI agents explained",
            input={"topic": "How AI agents work", "duration_seconds": 60},
            mode="full_auto",
            approval_mode="human_review",
        )
    )
    engine = StageExecutionEngine(runtime, ExampleExecutor())
    job = engine.run_job(job.job_id)

Submission prepares and persists a queued job; it does not start execution.
Execution begins only when a worker or caller invokes run_job.

## Deliberate limitations and next milestones

This is an orchestration harness with a skill/tool-restricted agent adapter,
not yet a concrete LLM backend. A configured AgentBackend implementation
must be supplied by the API/worker layer. The
current JSON store is for development and single-process use; it is not safe
for multiple distributed workers.

Next milestones:

1. Implement a concrete AgentBackend that performs model inference, tool-call
   execution, bounded retries, and schema-valid artifact generation.
2. Add PostgreSQL persistence, Redis dispatch, worker leases/heartbeats,
   bounded retries, and safe cancellation.
3. Expose authenticated, versioned HTTP endpoints for submit, status, approval,
   and cancellation.
4. Add signed progress/completion webhooks for n8n.
5. Add end-to-end pipeline tests that produce and render a real short video.

This milestone does not yet run the full OpenMontage creative pipeline
end-to-end or render a video.\n