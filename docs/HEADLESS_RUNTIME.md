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
- Persisted per-stage attempt counters and failure classification in failed checkpoints.
- Bounded retries for transient model-provider network failures, HTTP 429, and HTTP 5xx responses; permanent 4xx errors fail immediately. Tool execution is not automatically retried.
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

## Concrete AI backend

`OpenAICompatibleAgentBackend` implements the agent inference/tool loop using
the OpenAI-compatible Chat Completions API. It can target OpenRouter, another
compatible hosted endpoint, or a local compatible server. The default base
URL is OpenRouter; the API key and model are always explicit configuration.

Configure these environment variables in the worker environment (never commit
secrets):

- `OPENMONTAGE_AGENT_API_KEY` — provider API key or local endpoint token.
- `OPENMONTAGE_AGENT_MODEL` — exact model identifier supported by that endpoint.
- `OPENMONTAGE_AGENT_BASE_URL` — optional; defaults to
  `https://openrouter.ai/api/v1`.

Example wiring:

    from runtime import (
        AgentStageExecutor,
        HeadlessRuntime,
        OpenAICompatibleAgentBackend,
        StageExecutionEngine,
    )

    backend = OpenAICompatibleAgentBackend()
    executor = AgentStageExecutor(backend)
    engine = StageExecutionEngine(HeadlessRuntime(), executor)

The backend executes only tool functions passed by `AgentStageExecutor`,
validates model arguments against each tool's JSON schema, enforces a bounded
tool-call/turn count, and validates every returned artifact against the
canonical `schemas/artifacts/*.schema.json` contract. It fails closed on
unauthorized tools, malformed arguments, missing artifacts, and schema errors.
The current adapter uses non-streaming chat completions; provider-specific
features are intentionally not required. Provider inference retries default to
two retries with exponential backoff. Each stage also has a 900-second
cooperative execution budget by default (configurable with max_stage_seconds);
the backend checks the deadline between model turns and after tool calls, and
passes the remaining time to provider requests. A synchronous tool already in
progress cannot be forcibly interrupted by this in-process adapter. Retries
apply only to inference requests
(network failures, HTTP 429, and HTTP 5xx), never to tool execution; this avoids
repeating potentially non-idempotent external actions. Set max_retries=0 to
disable retries when constructing the backend. Each stage attempt is persisted
before execution and recorded in its checkpoint metadata for audit/recovery.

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

This is an orchestration harness with a concrete OpenAI-compatible model
backend and a skill/tool-restricted agent adapter. Provider credentials and
model configuration must be supplied by the worker environment. The current
JSON store is for development and single-process use; it is not safe for
multiple distributed workers.

Next milestones:

1. Add per-job model/cost budgets and provider-specific capability negotiation.
2. Add PostgreSQL persistence, Redis dispatch, worker leases/heartbeats,
   and safe cancellation.
3. Expose authenticated, versioned HTTP endpoints for submit, status, approval,
   and cancellation.
4. Add signed progress/completion webhooks for n8n.
5. Add end-to-end pipeline tests that produce and render a real short video.

This milestone does not yet run the full OpenMontage creative pipeline
end-to-end or render a video.
