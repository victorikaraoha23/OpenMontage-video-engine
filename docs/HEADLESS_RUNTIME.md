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
- Atomic JSON development persistence and a PostgreSQL production JobStore adapter.
- Transactional outbox events written atomically with PostgreSQL job creation.
- Leased outbox dispatch from PostgreSQL to the Upstash Redis queue.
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
2. Expose authenticated, versioned HTTP endpoints for submit, status, approval,
   and cancellation.
3. Add signed progress/completion webhooks for n8n.
4. Add end-to-end pipeline tests that produce and render a real short video.

This milestone does not yet run the full OpenMontage creative pipeline
end-to-end or render a video.

## Upstash queue and worker dispatch

`UpstashRedisQueue` is the Redis transport adapter for asynchronous job IDs.
It uses the Upstash HTTPS REST API and the existing `requests` dependency; it
does not require a Redis TCP connection or an additional Python package. Set
these secrets in the worker environment (never commit them):

- `OPENMONTAGE_REDIS_REST_URL` — the dedicated Upstash Redis REST URL.
- `OPENMONTAGE_REDIS_REST_TOKEN` — the matching REST token.

The adapter uses a configurable key namespace (default `openmontage:jobs`)
and sorted sets for ready, processing, and dead-letter jobs, a hash for
attempt counts, and a permanent `known` set for job-ID deduplication. Keeping
the deduplication marker after acknowledgement is important: a delayed
outbox retry must not re-enqueue a job that a worker has already completed.
Atomic Lua scripts provide idempotent enqueue, claim, lease renewal,
acknowledgement, retry/dead-letter routing, and expired-lease recovery. Redis
contains job IDs and queue metadata only; the job request,
execution plan, stage state, and artifacts remain in the JobStore/project
workspace. Do not point this adapter at another application's Redis database.

`QueueWorker.run_once()` recovers expired leases, claims one job, renews its
lease in a background heartbeat while the stage engine is running, and then
acknowledges terminal or approval-waiting jobs. Unexpected worker exceptions
are retried with a delay; attempts at or above `max_attempts` are routed to the
dead-letter sorted set. Pipeline execution failures recorded by the stage
engine are terminal and are acknowledged; model inference retries remain the
agent backend's responsibility. The queue is at-least-once: workers and tools
must remain idempotent, and stage checkpoints are the recovery boundary.

Example wiring (the API/submitter enqueues the job ID after durable job
creation):

    from runtime import (
        HeadlessRuntime,
        OpenAICompatibleAgentBackend,
        AgentStageExecutor,
        StageExecutionEngine,
        UpstashRedisQueue,
        QueueWorker,
    )

    runtime = HeadlessRuntime()  # JSON store is local/single-process only
    queue = UpstashRedisQueue()
    engine = StageExecutionEngine(
        runtime, AgentStageExecutor(OpenAICompatibleAgentBackend())
    )
    worker = QueueWorker(queue, engine)
    # queue.enqueue(job.job_id) after the job has been durably created
    worker.run_once()

This milestone supplies the queue adapter and worker consumer, but does not
connect to a live Redis database and does not yet provide a production-safe
job store. The existing JSON store remains development/single-process only;
PostgreSQL persistence and a transactional outbox are required before
multi-worker production deployment. The submit API, authentication, signed
n8n callbacks, and full rendered-video E2E remain subsequent milestones.


## PostgreSQL persistence and transactional outbox

`PostgresJobStore` is the production multi-process JobStore adapter. Configure
`OPENMONTAGE_DATABASE_URL` with a dedicated PostgreSQL connection string (for
example, a dedicated Neon database/branch for this application). The driver is
`psycopg` 3 and is declared in `requirements.txt`. Never reuse the database or
credentials of another project.

Run the idempotent schema migration before starting API or worker processes:

    from runtime import PostgresJobStore

    store = PostgresJobStore()
    store.initialize()

The migration creates `openmontage_jobs` and `openmontage_outbox`. A call to
`store.create(job)` inserts the complete versioned job record and its
`job.queued` outbox event in the **same PostgreSQL transaction**. If either
insert fails, both roll back. Job updates use optimistic revision checks so a
stale worker cannot silently overwrite a newer persisted revision.

The outbox dispatcher claims rows with `FOR UPDATE SKIP LOCKED`, a lease, and a
per-claim lock token. It publishes the job ID to Redis and then marks the
outbox event delivered. If the process crashes after Redis accepts the job
but before PostgreSQL records delivery, the event is retried; the Redis
permanent job-ID dedupe marker makes that replay safe. Delivery is therefore
at-least-once across systems, with idempotent enqueue—not a claim of a
cross-database exactly-once transaction.

Example wiring:

    from runtime import (
        AgentStageExecutor, HeadlessRuntime, OpenAICompatibleAgentBackend,
        OutboxDispatcher, PostgresJobStore, QueueWorker,
        StageExecutionEngine, UpstashRedisQueue,
    )

    store = PostgresJobStore()
    store.initialize()  # deployment/migration step; run once before serving
    runtime = HeadlessRuntime(store=store)
    queue = UpstashRedisQueue()
    dispatcher = OutboxDispatcher(store, queue)
    engine = StageExecutionEngine(
        runtime, AgentStageExecutor(OpenAICompatibleAgentBackend())
    )
    worker = QueueWorker(queue, engine)

    # API process: runtime.submit(request) creates job + outbox atomically.
    # Dispatcher process: dispatcher.dispatch_once() publishes pending jobs.
    # Worker process: worker.run_once() claims and executes a queued job.

The dispatcher should run continuously (or on a short polling schedule) as a
separate process. `JsonJobStore` remains available for local development only;
use `PostgresJobStore` for shared API/dispatcher/worker deployments. Live Neon
connectivity and real Redis dispatch are intentionally not exercised by the
unit suite; configure credentials only in the deployment environment.


## Per-job execution budgets and usage accounting

Every ProductionRequest accepts an optional budget object. Defaults are
100 model calls, 500,000 estimated/reported input tokens, 100,000
estimated/reported output tokens, and two hours from the first worker execution start. Callers may
override these ceilings with max_model_calls, max_input_tokens,
max_output_tokens, and max_runtime_seconds. max_cost_usd is optional.

The OpenAI-compatible backend checks model-call, input-token, and output-token
ceilings before each request, sends a bounded max_tokens, and reconciles
provider usage when returned. When token usage is omitted, prompt/response
sizes are conservatively estimated and stored separately from provider-reported
token counts. Usage is persisted in JobRecord.usage, including per-model
breakdowns, reported cost, and calls whose cost was not reported.

max_cost_usd is enforced against provider-reported model-inference cost only.
Cost is only known after a provider response, so the final inference call can
exceed the configured cap before the backend can stop the job. If a provider
does not return a cost for a call, a job that requested a cost cap stops rather
than continuing with unverifiable spend. This is not a full
production-cost ceiling: image/video generation, TTS, storage, and other tool
costs are not yet aggregated into this runtime budget. Those tools retain
their existing OpenMontage cost tracking and need a separate integration before
a job-wide media-production cost guarantee can be claimed. No token-price
catalog or guessed provider pricing is used.
